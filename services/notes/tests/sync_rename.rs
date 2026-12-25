//! A rename in the working tree of a `sync` connection keeps the file (`docs/specs/sync-channel.md`,
//! Renames). `ob` 0.0.14 never renames a file: it removes the old path and writes the new one, as
//! two records of the server. The client that renamed a folder sends every removal first.
//!
//! The tests of the watcher run under paused tokio time. They read inotify, so they run on Linux
//! only.

#![allow(
    clippy::expect_used,
    clippy::indexing_slicing,
    reason = "test assertions read the changes they receive"
)]

mod support;

use std::path::{Path, PathBuf};
use std::time::Duration;

use ratatoskr_notes::api::ApiState;
use ratatoskr_notes::blobs::BlobStore;
use ratatoskr_notes::watcher::{self, TreeChange};
use ratatoskr_notes::writes::{Handled, Outcome};
use serde_json::json;
use sha2::{Digest as _, Sha256};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::support::writes::{Writer, command};

/// A watched working tree under paused time.
struct Tree {
    root: tempfile::TempDir,
    _blobs: tempfile::TempDir,
    changes: mpsc::Receiver<TreeChange>,
    _stop: tokio_util::sync::DropGuard,
}

impl Tree {
    /// A tree with `files`, each of which is a revision already.
    async fn with(files: &[(&str, &str)]) -> Self {
        let root = tempfile::tempdir().expect("a working tree");
        for (path, text) in files {
            write(root.path(), path, text);
        }
        let blobs = tempfile::tempdir().expect("a blob root");
        let (sender, changes) = mpsc::channel(256);
        let stop = CancellationToken::new();
        drop(watcher::watch(
            root.path().to_owned(),
            BlobStore::new(blobs.path()),
            sender,
            stop.clone(),
        ));
        let mut tree = Self {
            root,
            _blobs: blobs,
            changes,
            _stop: stop.drop_guard(),
        };
        let first = tree.changes_for(5).await;
        assert_eq!(first.len(), files.len(), "each file settles: {first:?}");
        tree
    }

    /// Every change of the next `seconds`, in words.
    async fn changes_for(&mut self, seconds: u64) -> Vec<String> {
        let end = tokio::time::Instant::now() + Duration::from_secs(seconds);
        let mut seen = Vec::new();
        while let Ok(Some(change)) = tokio::time::timeout_at(end, self.changes.recv()).await {
            seen.push(match change {
                TreeChange::Revision { path, .. } => format!("revision {}", path.display()),
                TreeChange::Removed { path } => format!("removed {}", path.display()),
                TreeChange::Renamed {
                    from, to, digest, ..
                } => {
                    let bytes = std::fs::read(self.root.path().join(&to)).expect("the file");
                    assert_eq!(digest, hex::encode(Sha256::digest(bytes)));
                    format!("renamed {} -> {}", from.display(), to.display())
                }
            });
        }
        seen
    }

    fn write(&self, path: &str, text: &str) {
        write(self.root.path(), path, text);
    }

    fn remove(&self, path: &str) {
        std::fs::remove_file(self.root.path().join(path)).expect("the file is removed");
    }
}

fn write(root: &Path, path: &str, text: &str) {
    let path: PathBuf = root.join(path);
    std::fs::create_dir_all(path.parent().expect("a folder")).expect("the folder");
    std::fs::write(path, text).expect("the file is written");
}

#[tokio::test(start_paused = true)]
#[cfg_attr(not(target_os = "linux"), ignore = "only Linux has inotify")]
async fn a_removal_and_a_new_path_with_the_same_bytes_are_one_rename() {
    let mut tree = Tree::with(&[("Plan.md", "# Plan\n"), ("Other.md", "# Other\n")]).await;
    tree.remove("Plan.md");
    let meanwhile = tree.changes_for(25).await;
    tree.write("Archive/Plan 2.md", "# Plan\n");
    let after = tree.changes_for(120).await;
    assert_eq!(
        (meanwhile, after),
        (
            vec![],
            vec!["renamed Plan.md -> Archive/Plan 2.md".to_owned()]
        )
    );
}

#[tokio::test(start_paused = true)]
#[cfg_attr(not(target_os = "linux"), ignore = "only Linux has inotify")]
async fn a_folder_rename_that_removes_every_file_first_keeps_each_file() {
    let names: Vec<String> = (0..60).map(|n| format!("{n:02}.md")).collect();
    let old: Vec<String> = names.iter().map(|name| format!("Old/{name}")).collect();
    let files: Vec<(&str, &str)> = old
        .iter()
        .zip(&names)
        .map(|(path, name)| (path.as_str(), name.as_str()))
        .collect();
    let mut tree = Tree::with(&files).await;
    let mut seen = Vec::new();
    for path in &old {
        tree.remove(path);
        seen.extend(tree.changes_for(1).await);
    }
    std::fs::remove_dir(tree.root.path().join("Old")).expect("the old folder is empty");
    for name in &names {
        tree.write(&format!("New/{name}"), name);
        seen.extend(tree.changes_for(1).await);
    }
    seen.extend(tree.changes_for(120).await);
    seen.sort();
    let expected: Vec<String> = names
        .iter()
        .map(|name| format!("renamed Old/{name} -> New/{name}"))
        .collect();
    assert_eq!(seen, expected);
}

#[tokio::test(start_paused = true)]
#[cfg_attr(not(target_os = "linux"), ignore = "only Linux has inotify")]
async fn a_moved_folder_keeps_each_file() {
    let mut tree = Tree::with(&[("Old/A.md", "a"), ("Old/Deep/B.md", "b")]).await;
    std::fs::rename(tree.root.path().join("Old"), tree.root.path().join("New")).expect("the move");
    let mut seen = tree.changes_for(120).await;
    seen.sort();
    assert_eq!(
        seen,
        [
            "renamed Old/A.md -> New/A.md",
            "renamed Old/Deep/B.md -> New/Deep/B.md"
        ]
    );
}

#[tokio::test(start_paused = true)]
#[cfg_attr(not(target_os = "linux"), ignore = "only Linux has inotify")]
async fn a_removal_without_a_new_path_is_reported_within_a_minute() {
    let mut tree = Tree::with(&[("Plan.md", "# Plan\n")]).await;
    tree.remove("Plan.md");
    // Another file with other bytes is no rename.
    tree.write("New.md", "# New\n");
    assert_eq!(
        tree.changes_for(60).await,
        ["revision New.md", "removed Plan.md"]
    );
}

#[tokio::test(start_paused = true)]
#[cfg_attr(not(target_os = "linux"), ignore = "only Linux has inotify")]
async fn a_file_that_comes_back_to_its_path_is_not_removed() {
    let mut tree = Tree::with(&[("Plan.md", "# Plan\n")]).await;
    tree.remove("Plan.md");
    let mut seen = tree.changes_for(5).await;
    tree.write("Plan.md", "# Plan\n\nMore.\n");
    seen.extend(tree.changes_for(120).await);
    assert_eq!(seen, ["revision Plan.md"]);
}

#[tokio::test(start_paused = true)]
#[cfg_attr(not(target_os = "linux"), ignore = "only Linux has inotify")]
async fn equal_files_are_paired_by_name_or_not_at_all() {
    let same = "from one template";
    let mut tree = Tree::with(&[("Old/A.md", same), ("Old/B.md", same), ("C.md", same)]).await;
    for path in ["Old/A.md", "Old/B.md", "C.md"] {
        tree.remove(path);
    }
    tree.write("New/B.md", same);
    tree.write("New/X.md", same);
    let mut seen = tree.changes_for(120).await;
    seen.sort();
    assert_eq!(
        seen,
        [
            "removed C.md",
            "removed Old/A.md",
            "renamed Old/B.md -> New/B.md",
            "revision New/X.md"
        ]
    );
}

#[tokio::test(start_paused = true)]
#[cfg_attr(not(target_os = "linux"), ignore = "only Linux has inotify")]
async fn a_copy_is_not_a_rename() {
    let mut tree = Tree::with(&[("Plan.md", "# Plan\n")]).await;
    tree.write("Copy.md", "# Plan\n");
    assert_eq!(tree.changes_for(120).await, ["revision Copy.md"]);
}

/// `ob` runs while the service restarts. The tree has another state than the database then.
#[tokio::test(start_paused = true)]
async fn a_change_while_the_service_was_stopped_is_found_at_the_start() {
    let root = tempfile::tempdir().expect("a working tree");
    write(root.path(), "Archive/Plan.md", "# Plan\n");
    // The recorded path is in NFC, and the name in the tree is in NFD: it is one file.
    write(root.path(), "Cafe\u{301}.md", "# Cafe\n");
    let digest = |text: &str| hex::encode(Sha256::digest(text));
    let known = [
        ("Plan.md", digest("# Plan\n")),
        ("Caf\u{e9}.md", digest("# Cafe\n")),
        ("Gone.md", digest("# Gone\n")),
    ]
    .map(|(path, digest)| (path.to_owned(), digest));
    let blobs = tempfile::tempdir().expect("a blob root");
    let (sender, mut changes) = mpsc::channel(16);
    let stop = CancellationToken::new();
    let watching = watcher::watch_reporting(
        root.path().to_owned(),
        BlobStore::new(blobs.path()),
        known.into(),
        sender,
        stop.clone(),
        None,
    );
    let mut renamed = Vec::new();
    let mut removed = Vec::new();
    while let Ok(Some(change)) = tokio::time::timeout(Duration::from_mins(2), changes.recv()).await
    {
        match change {
            TreeChange::Renamed { from, to, .. } => renamed.push((from, to)),
            TreeChange::Removed { path } => removed.push(path),
            TreeChange::Revision { path, .. } => {
                assert_eq!(path, Path::new("Cafe\u{301}.md"), "the recorder ignores it");
            }
        }
    }
    assert_eq!(
        renamed,
        [(PathBuf::from("Plan.md"), PathBuf::from("Archive/Plan.md"))]
    );
    assert_eq!(removed, [PathBuf::from("Gone.md")]);
    stop.cancel();
    watching.await.expect("the watcher stops");
}

/// The id, the kinds and the paths of the events of each file of `connection`, in order.
async fn events(
    writer: &Writer,
    connection: Uuid,
) -> Vec<(String, String, String, Option<String>)> {
    sqlx::query_as(
        "select payload -> 'payload' ->> 'file_id', payload -> 'payload' ->> 'change_kind',
                payload -> 'payload' ->> 'path', payload -> 'payload' ->> 'previous_path'
         from notes.outbox
         where subject = 'evt.notes.file.changed.v1'
           and payload -> 'payload' ->> 'connection_id' = $1
         order by position",
    )
    .bind(connection.to_string())
    .fetch_all(writer.channel.fixture.pool())
    .await
    .expect("the outbox can be read")
}

#[tokio::test]
async fn a_rename_during_a_restart_keeps_the_file_id() {
    let writer = Writer::new().await;
    let connection = writer.sync_vault(&[("Plan.md", b"# Plan\n")]).await;
    let tree = writer.channel.systemd.tree_dir(connection);
    write(&tree, "Archive/Plan.md", "# Plan\n");

    let state = ApiState::new(
        writer.channel.fixture.database.clone(),
        writer.channel.systemd.clone(),
    )
    .with_blobs(writer.channel.blobs.clone())
    .with_trees_root(writer.channel.systemd.trees_root());
    state.resume_sync_connections().await;
    let end = std::time::Instant::now() + Duration::from_secs(20);
    while events(&writer, connection).await.len() < 2 && std::time::Instant::now() < end {
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    state.shut_down().await;

    let events = events(&writer, connection).await;
    let id = events[0].0.clone();
    assert_eq!(
        events,
        [
            (id.clone(), "created".to_owned(), "Plan.md".to_owned(), None),
            (
                id,
                "renamed".to_owned(),
                "Archive/Plan.md".to_owned(),
                Some("Plan.md".to_owned())
            ),
        ],
        "one rename of the same file, so Knowledge starts no second analysis"
    );
    writer.cleanup().await;
}

/// Both halves of a rename can belong to writes of notes.
#[tokio::test]
async fn a_rename_acknowledges_a_delete_of_its_old_path() {
    let writer = Writer::new().await;
    let connection = writer.sync_vault(&[("Plan.md", b"# Plan\n")]).await;
    let digest = writer.store(b"# Plan\n");
    let delete = command(
        connection,
        &json!({ "delete": { "path": "Plan.md", "base_hash": digest } }),
    );
    assert!(matches!(writer.send(&delete).await, Handled::Queued { .. }));
    writer
        .recorder()
        .record(
            connection,
            &TreeChange::Renamed {
                from: PathBuf::from("Plan.md"),
                to: PathBuf::from("New.md"),
                digest,
                length: 7,
            },
        )
        .await
        .expect("the change is recorded");
    let outcome = writer.outcome(&delete).await;
    assert!(
        matches!(outcome, Some(Outcome::Succeeded { .. })),
        "{outcome:?}"
    );
    let kinds: Vec<(String, String)> = events(&writer, connection)
        .await
        .into_iter()
        .map(|(_, kind, path, _)| (kind, path))
        .collect();
    let expected = [
        ("created", "Plan.md"),
        ("deleted", "Plan.md"),
        ("created", "New.md"),
    ]
    .map(|(kind, path)| (kind.to_owned(), path.to_owned()));
    assert_eq!(kinds, expected);
    writer.cleanup().await;
}

/// The watcher compares the raw names of the tree, so a name that changes only its Unicode form is a
/// rename to it. The recorded path is in NFC and stays the same.
#[tokio::test]
async fn a_rename_between_two_unicode_forms_of_one_path_changes_nothing() {
    let writer = Writer::new().await;
    let connection = writer.sync_vault(&[("Caf\u{e9}.md", b"# Cafe\n")]).await;
    let recorded = writer
        .recorder()
        .record(
            connection,
            &TreeChange::Renamed {
                from: PathBuf::from("Caf\u{e9}.md"),
                to: PathBuf::from("Cafe\u{301}.md"),
                digest: writer.store(b"# Cafe\n"),
                length: 7,
            },
        )
        .await
        .expect("the change is recorded");
    let kinds: Vec<String> = events(&writer, connection)
        .await
        .into_iter()
        .map(|(_, kind, _, _)| kind)
        .collect();
    assert_eq!(kinds, ["created"], "{recorded:?}");
    writer.cleanup().await;
}
