//! The watcher of the working tree of a `sync` connection (workspace design D3).
//!
//! Notes takes file changes only from the working tree, never from the output of `ob`. The watcher
//! reads inotify events of the tree on Linux, and reads the whole tree at its start, after a full
//! event queue, and every [`RESCAN_INTERVAL`], which finds what an event did not report. A new
//! directory makes the watcher read that directory only, and a removed directory makes it check the
//! files that it knew under it. Each read of the tree runs on the blocking pool. A file is settled
//! when its size and
//! modification time have not changed for [`SETTLE_WINDOW`]. Each settled state of a file becomes
//! one revision: the watcher copies the bytes into the blob root and sends
//! [`TreeChange::Revision`]. A state that already became a revision does not become one again.
//!
//! A file that leaves the tree is reported as removed only after [`RENAME_WINDOW`]. When a new path
//! with the same bytes settles before that, the two are one [`TreeChange::Renamed`] (see [`Held`]).
//!
//! The watcher reads regular files only, and never through a symbolic link or outside the tree: it
//! opens each component of a path with `O_NOFOLLOW`, from the root of the tree. The state of a file is the `fstat` of the open file, and the bytes
//! of a revision come from the same open file. The watcher opens the root of the tree once, at its
//! start, without following a link, and keeps it open. Every read starts from that root, not from
//! the path of the tree. So a link in the tree, or in place of the tree, never makes a revision of a
//! file outside it. The inotify watches use paths, but they only tell the watcher which path to
//! read. Other platforms than Linux have
//! no inotify, and there the watcher only rescans. Paths are not logged: a file name is the owner's
//! content.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::ffi::OsStr;
use std::fs::File;
use std::os::fd::{AsFd as _, BorrowedFd, OwnedFd};
use std::os::unix::ffi::OsStrExt as _;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use ratatoskr_notes_index::paths::nfc_path;
use rustix::fs::{AtFlags, Dir, FileType, OFlags};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use crate::blobs::{BlobStore, StoredBlob};

mod held;

use held::Held;
pub use held::{MAX_HOLD, RENAME_WINDOW};

/// How long the size and the modification time of a file must stay the same before the file is
/// settled.
pub const SETTLE_WINDOW: Duration = Duration::from_secs(2);

/// How often the watcher reads the whole tree.
pub const RESCAN_INTERVAL: Duration = Duration::from_mins(15);

/// One change of the working tree.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TreeChange {
    /// A file has a new settled state. Its bytes are in the blob root under `digest`.
    Revision {
        /// The path of the file, relative to the root of the tree.
        path: PathBuf,
        /// The lowercase hex SHA-256 of the bytes.
        digest: String,
        /// The number of bytes.
        length: u64,
    },
    /// A file that became a revision is no longer in the tree.
    Removed {
        /// The path of the file, relative to the root of the tree.
        path: PathBuf,
    },
    /// A file that became a revision is at another path now, with the same bytes.
    Renamed {
        /// The path before, relative to the root of the tree.
        from: PathBuf,
        /// The path now.
        to: PathBuf,
        /// The lowercase hex SHA-256 of the bytes.
        digest: String,
        /// The number of bytes.
        length: u64,
    },
}

/// Watch `tree` until `stop`, and send each change to `changes`. The watcher also stops when the
/// receiver of `changes` is dropped.
#[must_use]
pub fn watch(
    tree: PathBuf,
    blobs: BlobStore,
    changes: mpsc::Sender<TreeChange>,
    stop: CancellationToken,
) -> JoinHandle<()> {
    watch_reporting(tree, blobs, BTreeMap::new(), changes, stop, None)
}

/// [`watch`], with the files that were recorded before this start, and send `()` on `first_scan`
/// once, when the first full read of the tree ended and each file that it found settled: each
/// revision of that read is on `changes` before it.
///
/// `known` maps the NFC path of each recorded file to its SHA-256. A known file that the first full
/// read does not find left the tree while nothing watched it.
#[must_use]
pub fn watch_reporting(
    tree: PathBuf,
    blobs: BlobStore,
    known: BTreeMap<String, String>,
    changes: mpsc::Sender<TreeChange>,
    stop: CancellationToken,
    mut first_scan: Option<oneshot::Sender<()>>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let root = match beneath::open_root(&tree) {
            Ok(root) => Arc::new(root),
            Err(error) => {
                tracing::error!(%error, "the working tree cannot be opened, or it is a symbolic link; the watcher stops");
                return;
            }
        };
        let mut events = events::Events::open();
        let mut watcher = Watcher {
            tree,
            root,
            blobs,
            changes,
            known,
            settled: HashMap::new(),
            pending: HashMap::new(),
            held: Held::default(),
        };
        // The first tick is at once: the read of the tree at the start.
        let mut rescan = tokio::time::interval(RESCAN_INTERVAL);
        rescan.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut scanned = false;
        loop {
            if scanned
                && watcher.pending.is_empty()
                && let Some(first_scan) = first_scan.take()
            {
                let _ = first_scan.send(());
            }
            let next_due = watcher.next_due();
            tokio::select! {
                biased;
                () = stop.cancelled() => return,
                _ = rescan.tick() => {
                    watcher.scan(&mut events, PathBuf::new()).await;
                    scanned = true;
                }
                notice = events.next() => match notice {
                    events::Notice::Path(path) => watcher.observe(path),
                    events::Notice::Directory(path) => watcher.scan(&mut events, path).await,
                    events::Notice::DirectoryGone(path) => watcher.directory_gone(&path),
                    events::Notice::Rescan => watcher.scan(&mut events, PathBuf::new()).await,
                },
                // A file that settles now can be the new path of a removal that is due now.
                () = sleep_until(next_due) => {
                    if !(watcher.settle().await && watcher.release().await) {
                        return;
                    }
                }
            }
        }
    })
}

/// Sleep until `due`, or for ever when nothing is due.
async fn sleep_until(due: Option<Instant>) {
    match due {
        Some(due) => tokio::time::sleep_until(due).await,
        None => std::future::pending().await,
    }
}

/// The size and the modification time of a regular file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct FileState {
    length: u64,
    modified: Option<SystemTime>,
}

impl FileState {
    /// The state of an open file, or `None` when it is not a regular file.
    fn of(file: &File) -> Option<Self> {
        let metadata = file.metadata().ok()?;
        metadata.is_file().then(|| Self {
            length: metadata.len(),
            modified: metadata.modified().ok(),
        })
    }
}

/// Open the regular file at `path` of the tree, never through a symbolic link and never outside
/// the tree, and take its state from the open file.
fn open_file(root: BorrowedFd<'_>, path: &Path) -> Option<(File, FileState)> {
    let file = File::from(beneath::open(root, path, OFlags::RDONLY | OFlags::NONBLOCK).ok()?);
    let state = FileState::of(&file)?;
    Some((file, state))
}

/// Copy the file at `path` of the tree into the blob root when it is still in the settled state
/// `state`, before and after the copy, which reads the same open file. `None` when the file
/// changed or left the tree. It blocks.
fn copy_settled(
    root: BorrowedFd<'_>,
    blobs: &BlobStore,
    path: &Path,
    state: FileState,
) -> std::io::Result<Option<StoredBlob>> {
    let Some((file, before)) = open_file(root, path) else {
        return Ok(None);
    };
    if before != state {
        return Ok(None);
    }
    let blob = blobs.store_open_file(&file)?;
    Ok((FileState::of(&file) == Some(state)).then_some(blob))
}

/// What a read of a part of the tree found.
#[derive(Debug, Default)]
struct Found {
    /// Each directory that was read.
    directories: Vec<PathBuf>,
    /// Each regular file and its state.
    files: Vec<(PathBuf, FileState)>,
    /// A directory could not be read, so a file that is not in `files` can still be in the tree.
    incomplete: bool,
}

/// Read the directory `top` of the tree and every directory under it. It blocks.
fn walk(root: BorrowedFd<'_>, top: PathBuf) -> Found {
    let mut found = Found::default();
    let mut open = vec![top];
    while let Some(directory) = open.pop() {
        let opened = beneath::open(root, &directory, OFlags::RDONLY | OFlags::DIRECTORY)
            .and_then(|descriptor| Ok(Dir::new(descriptor)?));
        let mut entries = match opened {
            Ok(entries) => entries,
            Err(error) => {
                tracing::warn!(%error, "a directory of a working tree could not be read");
                found.incomplete = true;
                continue;
            }
        };
        while let Some(Ok(entry)) = entries.read() {
            let name = OsStr::from_bytes(entry.file_name().to_bytes());
            if name == "." || name == ".." {
                continue;
            }
            let path = directory.join(name);
            match kind_of(&entries, name, entry.file_type()) {
                FileType::Directory => open.push(path),
                // The temporary file of a write of notes lives only until its rename.
                FileType::RegularFile if crate::sync_write::is_write_part(&path) => {}
                FileType::RegularFile => {
                    if let Some((_, state)) = open_file(root, &path) {
                        found.files.push((path, state));
                    }
                }
                _ => {}
            }
        }
        found.directories.push(directory);
    }
    found
}

/// The type of an entry of `directory`. A file system that does not give the type in the entry
/// gives it to `fstatat`, which does not follow a symbolic link.
fn kind_of(directory: &Dir, name: &OsStr, kind: FileType) -> FileType {
    if kind != FileType::Unknown {
        return kind;
    }
    directory
        .fd()
        .and_then(|descriptor| rustix::fs::statat(descriptor, name, AtFlags::SYMLINK_NOFOLLOW))
        .map_or(FileType::Unknown, |stat| {
            FileType::from_raw_mode(stat.st_mode)
        })
}

/// A file whose state changed and is not settled yet.
#[derive(Debug, Clone, Copy)]
struct Pending {
    /// The state when it last changed.
    seen: FileState,
    /// When the state is settled if it does not change again.
    due: Instant,
}

/// A file that became a revision.
#[derive(Debug)]
struct Settled {
    /// Its state then. `None` for a file that was recorded before this start: it is read again.
    state: Option<FileState>,
    /// The SHA-256 of the revision.
    digest: String,
}

/// The state of one watcher. Each method that sends returns `false` when the receiver is gone.
struct Watcher {
    /// The path of the tree, for the inotify watches only.
    tree: PathBuf,
    /// The root of the tree, opened once at the start without following a link. Every file and
    /// every directory is opened beneath it.
    root: Arc<OwnedFd>,
    blobs: BlobStore,
    changes: mpsc::Sender<TreeChange>,
    /// The files that were recorded before this start, until the first complete read of the tree.
    known: BTreeMap<String, String>,
    /// Each file that became a revision and is in the tree.
    settled: HashMap<PathBuf, Settled>,
    pending: HashMap<PathBuf, Pending>,
    /// Each file that became a revision and left the tree, until its removal is reported.
    held: Held,
}

impl Watcher {
    /// The state of a regular file of the tree, or `None` when it is not one.
    fn stat(&self, path: &Path) -> Option<FileState> {
        open_file(self.root.as_fd(), path).map(|(_, state)| state)
    }

    /// The earliest time at which a pending file is settled or a removal is reported.
    fn next_due(&self) -> Option<Instant> {
        self.pending
            .values()
            .map(|pending| pending.due)
            .chain(self.held.next_due())
            .min()
    }

    /// Whether the file at `path` became a revision in the state `state`.
    fn is_settled(&self, path: &Path, state: FileState) -> bool {
        self.settled
            .get(path)
            .is_some_and(|settled| settled.state == Some(state))
    }

    /// A file of the tree may have changed.
    fn observe(&mut self, path: PathBuf) {
        if crate::sync_write::is_write_part(&path) {
            return;
        }
        let state = self.stat(&path);
        self.observe_state(path, state);
    }

    /// A file of the tree has the state `state` now, or is not a regular file of the tree.
    fn observe_state(&mut self, path: PathBuf, state: Option<FileState>) {
        match state {
            Some(state) if self.pending.get(&path).is_some_and(|p| p.seen == state) => {}
            Some(state) if self.is_settled(&path, state) => {
                self.pending.remove(&path);
            }
            Some(state) => {
                let due = Instant::now() + SETTLE_WINDOW;
                self.pending.insert(path, Pending { seen: state, due });
            }
            None => self.removed(&path),
        }
    }

    /// A file is not in the tree. It was removed only when it became a revision before. The removal
    /// is held, because the same bytes can come at another path.
    fn removed(&mut self, path: &Path) {
        self.pending.remove(path);
        if let Some(settled) = self.settled.remove(path) {
            self.held.hold(path.to_owned(), settled.digest);
        }
    }

    /// Report each removal whose time ended.
    async fn release(&mut self) -> bool {
        for path in self.held.take_due() {
            if self
                .changes
                .send(TreeChange::Removed { path })
                .await
                .is_err()
            {
                return false;
            }
        }
        true
    }

    /// Compare the files that were recorded before this start with the first complete read of the
    /// tree. `ob` writes the tree also while the service is stopped, so a known file can be gone.
    fn compare_known(&mut self, found: &Found) {
        if found.incomplete {
            return;
        }
        for (path, _) in &found.files {
            let digest = path
                .to_str()
                .and_then(|path| self.known.remove(&nfc_path(path)));
            if let Some(digest) = digest {
                let recorded = Settled {
                    state: None,
                    digest,
                };
                self.settled.entry(path.clone()).or_insert(recorded);
            }
        }
        for (path, digest) in std::mem::take(&mut self.known) {
            self.held.hold(PathBuf::from(path), digest);
        }
    }

    /// Read the directory `top` of the tree and every directory under it on the blocking pool:
    /// watch each directory, observe each file, and check each known file under `top` that the
    /// read did not find. The empty path is the whole tree.
    async fn scan(&mut self, events: &mut events::Events, top: PathBuf) {
        let root = Arc::clone(&self.root);
        let walked = tokio::task::spawn_blocking({
            let top = top.clone();
            move || walk(root.as_fd(), top)
        })
        .await;
        let found = match walked {
            Ok(found) => found,
            Err(error) => {
                tracing::error!(%error, "a read of a working tree stopped");
                return;
            }
        };
        for directory in &found.directories {
            events.watch_directory(&self.tree, directory);
        }
        if top.as_os_str().is_empty() {
            self.compare_known(&found);
        }
        let seen: HashSet<&PathBuf> = found.files.iter().map(|(path, _)| path).collect();
        let missing: Vec<PathBuf> = self
            .known_under(&top)
            .into_iter()
            .filter(|path| !seen.contains(path))
            .collect();
        for (path, state) in found.files {
            self.observe_state(path, Some(state));
        }
        for path in missing {
            self.observe(path);
        }
    }

    /// A directory left the tree: check each file under it that the watcher knows.
    fn directory_gone(&mut self, directory: &Path) {
        for path in self.known_under(directory) {
            self.observe(path);
        }
    }

    /// Each file under `directory` that is settled or pending.
    fn known_under(&self, directory: &Path) -> HashSet<PathBuf> {
        self.settled
            .keys()
            .chain(self.pending.keys())
            .filter(|path| path.starts_with(directory))
            .cloned()
            .collect()
    }

    /// Turn each pending file whose window ended into a revision when its state did not change.
    async fn settle(&mut self) -> bool {
        let now = Instant::now();
        let due: Vec<(PathBuf, Pending)> = self
            .pending
            .iter()
            .filter(|(_, pending)| pending.due <= now)
            .map(|(path, pending)| (path.clone(), *pending))
            .collect();
        for (path, pending) in due {
            self.pending.remove(&path);
            match self.stat(&path) {
                Some(state) if state == pending.seen => {
                    if !self.record(path, state).await {
                        return false;
                    }
                }
                Some(_) => self.observe(path),
                None => self.removed(&path),
            }
        }
        true
    }

    /// Copy a settled file into the blob root and send its revision. When the file changed or
    /// left the tree since it settled, or changed during the copy, it is observed again.
    async fn record(&mut self, path: PathBuf, state: FileState) -> bool {
        if self.is_settled(&path, state) {
            return true;
        }
        let root = Arc::clone(&self.root);
        let blobs = self.blobs.clone();
        let source = path.clone();
        let copied =
            tokio::task::spawn_blocking(move || copy_settled(root.as_fd(), &blobs, &source, state))
                .await;
        let blob = match copied {
            Ok(Ok(Some(blob))) => blob,
            Ok(Ok(None)) => {
                self.observe(path);
                return true;
            }
            Ok(Err(error)) => {
                // The next event or the next rescan tries again.
                tracing::warn!(%error, "a settled file could not be stored in the blob root");
                return true;
            }
            Err(error) => {
                tracing::error!(%error, "the copy of a settled file stopped");
                return true;
            }
        };
        let settled = Settled {
            state: Some(state),
            digest: blob.digest.clone(),
        };
        let was_here = self.settled.insert(path.clone(), settled).is_some();
        let from = if self.held.forget(&path) || was_here {
            None
        } else {
            self.held.take_renamed(&path, &blob.digest)
        };
        let change = match from {
            Some(from) => TreeChange::Renamed {
                from,
                to: path,
                digest: blob.digest,
                length: blob.length,
            },
            None => TreeChange::Revision {
                path,
                digest: blob.digest,
                length: blob.length,
            },
        };
        self.changes.send(change).await.is_ok()
    }
}

/// Opens a path of a tree without a symbolic link in any component and without leaving the tree.
pub(crate) mod beneath {
    use std::os::fd::{BorrowedFd, OwnedFd};
    use std::path::Path;

    use rustix::fs::{Mode, OFlags};

    /// The flags of each directory that the watcher opens.
    const DIRECTORY: OFlags = OFlags::RDONLY
        .union(OFlags::DIRECTORY)
        .union(OFlags::NOFOLLOW)
        .union(OFlags::CLOEXEC);

    /// Open the root of `tree`: open its parent by path, then open the tree in the parent without
    /// following a link. The parent is the trees root, which the host keeps. The tree belongs to
    /// the user of `ob`, who can put a link in its place.
    pub(crate) fn open_root(tree: &Path) -> std::io::Result<OwnedFd> {
        let (Some(parent), Some(name)) = (tree.parent(), tree.file_name()) else {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "a tree has a parent and a name",
            ));
        };
        let parent = rustix::fs::open(parent, DIRECTORY, Mode::empty())?;
        Ok(rustix::fs::openat(&parent, name, DIRECTORY, Mode::empty())?)
    }

    /// Open `path`, relative to `root`, with `flags`, one component at a time, each with
    /// `O_NOFOLLOW`. The empty path is the root.
    ///
    /// `openat2` with `RESOLVE_BENEATH` would do this in one call, but `RestrictSUIDSGID=yes` of the
    /// service unit answers it with `ENOSYS`: a seccomp filter cannot read its argument structure.
    pub(super) fn open(
        root: BorrowedFd<'_>,
        path: &Path,
        flags: OFlags,
    ) -> std::io::Result<OwnedFd> {
        use std::path::Component;

        let mut directory = rustix::fs::openat(root, ".", DIRECTORY, Mode::empty())?;
        let mut components = path.components().peekable();
        while let Some(component) = components.next() {
            let Component::Normal(name) = component else {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "a path of a tree has only names",
                ));
            };
            let last = components.peek().is_none();
            let flags = if last { flags } else { DIRECTORY };
            directory = rustix::fs::openat(
                &directory,
                name,
                flags | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                Mode::empty(),
            )?;
        }
        Ok(directory)
    }
}

/// The inotify events of a tree, on Linux.
#[cfg(target_os = "linux")]
mod events {
    use std::collections::HashMap;
    use std::path::{Path, PathBuf};

    use futures_util::StreamExt as _;
    use inotify::{EventMask, EventStream, Inotify, WatchDescriptor, WatchMask};

    /// What an event tells the watcher.
    pub(super) enum Notice {
        /// A file may have changed.
        Path(PathBuf),
        /// A directory came into the tree: the watcher reads it.
        Directory(PathBuf),
        /// A directory left the tree.
        DirectoryGone(PathBuf),
        /// The watcher must read the whole tree: events were lost.
        Rescan,
    }

    /// The events that change a file or a directory of the tree.
    const MASK: WatchMask = WatchMask::CREATE
        .union(WatchMask::MODIFY)
        .union(WatchMask::CLOSE_WRITE)
        .union(WatchMask::ATTRIB)
        .union(WatchMask::DELETE)
        .union(WatchMask::MOVED_FROM)
        .union(WatchMask::MOVED_TO)
        .union(WatchMask::DONT_FOLLOW)
        .union(WatchMask::ONLYDIR);

    /// The inotify instance of one tree and the directory of each watch.
    pub(super) struct Events {
        stream: Option<EventStream<Vec<u8>>>,
        directories: HashMap<WatchDescriptor, PathBuf>,
    }

    impl Events {
        /// A new inotify instance. When it cannot be made, the watcher only rescans.
        pub(super) fn open() -> Self {
            let stream = Inotify::init()
                .and_then(|inotify| inotify.into_event_stream(vec![0; 16 * 1024]))
                .inspect_err(|error| {
                    tracing::error!(%error, "inotify is not available; the working tree is only rescanned");
                })
                .ok();
            Self {
                stream,
                directories: HashMap::new(),
            }
        }

        /// Watch one directory of the tree. Watching a directory again changes nothing.
        pub(super) fn watch_directory(&mut self, tree: &Path, directory: &Path) {
            let Some(stream) = &self.stream else {
                return;
            };
            match stream.watches().add(tree.join(directory), MASK) {
                Ok(descriptor) => {
                    self.directories.insert(descriptor, directory.to_owned());
                }
                Err(error) => {
                    tracing::warn!(%error, "a directory of a working tree could not be watched");
                }
            }
        }

        /// What one event tells the watcher, or `None` when it tells nothing.
        fn notice(
            &self,
            mask: EventMask,
            descriptor: &WatchDescriptor,
            name: Option<&std::ffi::OsStr>,
        ) -> Option<Notice> {
            if mask.contains(EventMask::Q_OVERFLOW) {
                return Some(Notice::Rescan);
            }
            let directory = mask.contains(EventMask::ISDIR);
            let (Some(parent), Some(name)) = (self.directories.get(descriptor), name) else {
                // A directory event of a directory that the watcher does not know.
                return directory.then_some(Notice::Rescan);
            };
            let path = parent.join(name);
            if !directory {
                Some(Notice::Path(path))
            } else if mask.intersects(EventMask::CREATE | EventMask::MOVED_TO) {
                Some(Notice::Directory(path))
            } else if mask.intersects(EventMask::DELETE | EventMask::MOVED_FROM) {
                Some(Notice::DirectoryGone(path))
            } else {
                None
            }
        }

        /// The next notice. Cancel safe: an event is taken only when it is returned.
        pub(super) async fn next(&mut self) -> Notice {
            loop {
                let Some(stream) = &mut self.stream else {
                    return std::future::pending().await;
                };
                let event = match stream.next().await {
                    Some(Ok(event)) => event,
                    Some(Err(error)) => {
                        tracing::error!(%error, "inotify failed; the working tree is only rescanned");
                        self.stream = None;
                        continue;
                    }
                    None => {
                        self.stream = None;
                        continue;
                    }
                };
                if event.mask.contains(EventMask::IGNORED) {
                    self.directories.remove(&event.wd);
                    continue;
                }
                if let Some(notice) = self.notice(event.mask, &event.wd, event.name.as_deref()) {
                    return notice;
                }
            }
        }
    }
}

/// No inotify: the watcher only rescans.
#[cfg(not(target_os = "linux"))]
mod events {
    use std::path::{Path, PathBuf};

    /// What an event tells the watcher. No event comes on this platform.
    #[expect(dead_code, reason = "the same type as the Linux implementation")]
    pub(super) enum Notice {
        /// A file may have changed.
        Path(PathBuf),
        /// A directory came into the tree.
        Directory(PathBuf),
        /// A directory left the tree.
        DirectoryGone(PathBuf),
        /// The watcher must read the whole tree.
        Rescan,
    }

    /// No events.
    pub(super) struct Events;

    impl Events {
        /// No events.
        pub(super) fn open() -> Self {
            Self
        }

        /// Nothing to watch.
        #[expect(
            clippy::unused_self,
            reason = "the same signature as the Linux implementation"
        )]
        pub(super) fn watch_directory(&mut self, _tree: &Path, _directory: &Path) {}

        /// Never ready.
        pub(super) async fn next(&mut self) -> Notice {
            std::future::pending().await
        }
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use std::os::fd::AsFd as _;

    use super::{beneath, open_file};

    #[test]
    fn a_file_opens_only_beneath_the_tree_and_without_a_link() {
        let host = tempfile::tempdir().expect("a host directory");
        let tree = host.path().join("tree");
        let outside = host.path().join("outside");
        std::fs::create_dir_all(tree.join("Daily")).expect("a folder of the vault");
        std::fs::create_dir(&outside).expect("a directory outside the tree");
        std::fs::write(tree.join("Daily/note.md"), "# Note\n").expect("a note");
        std::fs::write(outside.join("secret.md"), "outside\n").expect("a file outside");
        std::os::unix::fs::symlink(&outside, tree.join("Linked")).expect("a linked folder");
        std::os::unix::fs::symlink(outside.join("secret.md"), tree.join("link.md"))
            .expect("a linked file");

        let root = beneath::open_root(&tree).expect("the root of the tree");
        let root = root.as_fd();
        assert!(open_file(root, Path::new("Daily/note.md")).is_some());
        assert!(open_file(root, Path::new("Linked/secret.md")).is_none());
        assert!(open_file(root, Path::new("link.md")).is_none());
        assert!(open_file(root, Path::new("../outside/secret.md")).is_none());
        assert!(open_file(root, Path::new("Daily")).is_none(), "a directory");
        let linked_tree = host.path().join("linked-tree");
        std::os::unix::fs::symlink(&tree, &linked_tree).expect("a linked tree");
        assert!(
            beneath::open_root(&linked_tree).is_err(),
            "the root of a tree is not opened through a link"
        );
    }
}
