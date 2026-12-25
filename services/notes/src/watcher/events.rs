//! The inotify events of one working tree.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};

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
    directories: Directories,
}

/// The directory of each watch. The read of a tree adds to it on the blocking pool.
type Directories = Arc<Mutex<HashMap<WatchDescriptor, PathBuf>>>;

/// Adds watches to the inotify instance of one tree.
pub(super) struct Watches {
    tree: PathBuf,
    handle: Option<inotify::Watches>,
    directories: Directories,
}

impl Watches {
    /// Watch one directory of the tree. Watching a directory again changes nothing.
    pub(super) fn add(&self, directory: &Path) {
        let Some(handle) = &self.handle else {
            return;
        };
        match handle.clone().add(self.tree.join(directory), MASK) {
            Ok(descriptor) => {
                self.directories
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .insert(descriptor, directory.to_owned());
            }
            Err(error) => {
                tracing::warn!(%error, "a directory of a working tree could not be watched");
            }
        }
    }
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
            directories: Directories::default(),
        }
    }

    /// The handle that adds the watches of `tree`.
    pub(super) fn watches(&self, tree: &Path) -> Watches {
        Watches {
            tree: tree.to_owned(),
            handle: self.stream.as_ref().map(EventStream::watches),
            directories: Arc::clone(&self.directories),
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
        let directories = self
            .directories
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let (Some(parent), Some(name)) = (directories.get(descriptor), name) else {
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
                self.directories
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .remove(&event.wd);
                continue;
            }
            if let Some(notice) = self.notice(event.mask, &event.wd, event.name.as_deref()) {
                return notice;
            }
        }
    }
}
