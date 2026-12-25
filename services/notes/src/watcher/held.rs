//! The removals that wait for a new path with the same bytes.
//!
//! `ob` 0.0.14 applies a rename as two records of the server: it removes the old path and writes the
//! new one. The client that renamed the file sends every removal before the first new path, one
//! request each, and sends a file that it synced a moment ago only after up to 30 seconds. So the
//! removals of a renamed folder can all come minutes before its last new path.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

use tokio::time::Instant;

/// How long a removal waits after the last sign of a rename: a further removal, or a new path that
/// had the bytes of a removed one. It covers the 30 seconds of `ob`, a transfer and the settle window.
pub const RENAME_WINDOW: Duration = Duration::from_secs(40);

/// The longest time that a removal waits, whatever else happens in the tree.
pub const MAX_HOLD: Duration = Duration::from_mins(10);

/// One removal that is not reported yet.
#[derive(Debug)]
struct Removal {
    digest: String,
    since: Instant,
}

/// The removals that are not reported yet.
#[derive(Debug, Default)]
pub(super) struct Held {
    removals: HashMap<PathBuf, Removal>,
    /// The time of the last sign of a rename.
    last: Option<Instant>,
}

impl Held {
    /// The file at `path`, whose bytes have the SHA-256 `digest`, left the tree.
    pub(super) fn hold(&mut self, path: PathBuf, digest: String) {
        let since = Instant::now();
        self.last = Some(since);
        self.removals.insert(path, Removal { digest, since });
    }

    /// A file is at `path` again. Whether a removal of that path waited.
    pub(super) fn forget(&mut self, path: &Path) -> bool {
        self.removals.remove(path).is_some()
    }

    /// The path that a file with the bytes `digest` had before it came to `to`. Of several removed
    /// files with these bytes, it is the only one with the name of `to`. `None` when no removal or
    /// more than one fits.
    pub(super) fn take_renamed(&mut self, to: &Path, digest: &str) -> Option<PathBuf> {
        let equal: Vec<&PathBuf> = self
            .removals
            .iter()
            .filter(|(_, removal)| removal.digest == digest)
            .map(|(path, _)| path)
            .collect();
        let same_name: Vec<&PathBuf> = equal
            .iter()
            .copied()
            .filter(|path| path.file_name() == to.file_name())
            .collect();
        let from = match (same_name.as_slice(), equal.as_slice()) {
            ([only], _) | ([], [only]) => (*only).clone(),
            _ => return None,
        };
        self.removals.remove(&from);
        self.last = Some(Instant::now());
        Some(from)
    }

    /// When the next removal is reported.
    pub(super) fn next_due(&self) -> Option<Instant> {
        let oldest = self.removals.values().map(|removal| removal.since).min()?;
        Some((self.last? + RENAME_WINDOW).min(oldest + MAX_HOLD))
    }

    /// Take each removal that is due, in the order of the paths.
    pub(super) fn take_due(&mut self) -> Vec<PathBuf> {
        let now = Instant::now();
        let quiet = self.last.is_some_and(|last| last + RENAME_WINDOW <= now);
        let mut due: Vec<PathBuf> = self
            .removals
            .extract_if(|_, removal| quiet || removal.since + MAX_HOLD <= now)
            .map(|(path, _)| path)
            .collect();
        due.sort();
        due
    }
}
