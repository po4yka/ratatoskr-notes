//! The umask of `ratatoskr-notes.service` fits both trees that the service writes: the blob root,
//! whose directories are 2750, and the working trees of the `sync` connections, whose folders are
//! 2770 because `ob` writes in them too.
//!
//! The unit has `RestrictSUIDSGID=yes`, which refuses each `mkdir` and `chmod` that asks for the
//! setgid bit. So a new directory must take the bit from its parent, and its mode must be right
//! without a `chmod`. The kernel shows the difference without the filter of systemd: a `chmod` by a
//! process that is not in the group of the directory and has no `CAP_FSETID` removes the bit. The
//! test gives both roots a group that the process is not in, and writes from a thread without that
//! capability.
//!
//! The umask is the umask of the process, so this file holds one test only. Linux only: the
//! capabilities of one thread can change only there.

#![cfg(target_os = "linux")]
#![allow(
    clippy::expect_used,
    reason = "test assertions read the files they create"
)]

mod support;

use std::os::unix::fs::{MetadataExt as _, PermissionsExt as _};
use std::path::Path;

use ratatoskr_notes::blobs::BlobStore;
use ratatoskr_notes::sync_write::SyncWriter;
use ratatoskr_notes::writes::Handled;
use rustix::fs::Mode;
use rustix::thread::CapabilitySet;

use crate::support::writes::{Writer, blob_ref, command};

/// A group that no user of the test is a member of.
const FOREIGN_GROUP: u32 = 4242;

/// The umask that the shipped unit gives the service.
fn unit_umask() -> Mode {
    let unit =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../deploy/systemd/ratatoskr-notes.service");
    let text = std::fs::read_to_string(unit).expect("the service unit");
    let umask = text
        .lines()
        .find_map(|line| line.strip_prefix("UMask="))
        .expect("the unit sets a umask");
    Mode::from_raw_mode(u32::from_str_radix(umask, 8).expect("an octal umask"))
}

/// Give `directory` the group [`FOREIGN_GROUP`] and `mode`, as root or with `sudo -n`, which the
/// GitHub runner allows.
fn give_away(directory: &Path, mode: &str) {
    let as_root = rustix::process::geteuid().is_root();
    for (tool, value) in [
        ("chgrp", FOREIGN_GROUP.to_string()),
        ("chmod", mode.to_owned()),
    ] {
        let mut command = if as_root {
            std::process::Command::new(tool)
        } else {
            let mut command = std::process::Command::new("sudo");
            command.args(["-n", tool]);
            command
        };
        let status = command.arg(value).arg(directory).status();
        assert!(
            status.is_ok_and(|status| status.success()),
            "{tool} prepares {}",
            directory.display()
        );
    }
}

/// Take `CAP_FSETID` from the calling thread and from each thread that it starts.
fn drop_fsetid() {
    let mut sets = rustix::thread::capabilities(None).expect("the capabilities of the thread");
    sets.effective.remove(CapabilitySet::FSETID);
    rustix::thread::set_capabilities(None, sets).expect("the thread gives the capability up");
}

/// The mode and the group of `path`.
fn mode_and_group(path: &Path) -> (String, u32) {
    let metadata = std::fs::metadata(path).expect("the path exists");
    let mode = metadata.permissions().mode() & 0o7777;
    (format!("{mode:04o}"), metadata.gid())
}

#[tokio::test(flavor = "multi_thread")]
async fn unit_umask_fits_the_blob_root_and_the_working_trees() {
    let writer = Writer::new().await;
    let note: &[u8] = b"# Plan\n\nA new note in a new folder.\n";
    let connection = writer.sync_vault(&[]).await;
    let host = tempfile::tempdir().expect("a host directory");
    let (trees, blobs) = (host.path().join("trees"), host.path().join("blobs"));
    let tree = trees.join(connection.to_string());
    std::fs::create_dir_all(&tree).expect("the working tree");
    std::fs::create_dir(&blobs).expect("the blob root");
    give_away(&tree, "2770");
    give_away(&blobs, "2750");
    writer.keep_for_sync(connection, note).await;
    let write = command(
        connection,
        &serde_json::json!({ "create": {
            "path": "Projects/2026/Plan.md",
            "blob": blob_ref(note, "text/markdown"),
        } }),
    );
    assert!(matches!(writer.send(&write).await, Handled::Queued { .. }));
    let source = host.path().join("Plan.md");
    std::fs::write(&source, note).expect("a note");

    let sync_writer = SyncWriter::new(writer.recorder(), &trees);
    let previous = rustix::process::umask(unit_umask());
    let blob_root = blobs.clone();
    let written = std::thread::spawn(move || {
        drop_fsetid();
        let stored =
            BlobStore::open(&blob_root).and_then(|store| store.store_file(&source).map(|_| ()));
        // The blocking threads of this runtime start from this thread, so they lack the capability.
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("a runtime");
        (stored, runtime.block_on(sync_writer.deliver(connection)))
    });
    let (stored, delivered) = tokio::task::spawn_blocking(move || written.join())
        .await
        .expect("the join ends")
        .expect("the thread of the service ends");
    rustix::process::umask(previous);

    stored.expect("the blob store takes the umask and stores the note");
    assert_eq!(delivered.expect("the delivery runs"), 1);
    for folder in ["Projects", "Projects/2026"] {
        assert_eq!(
            mode_and_group(&tree.join(folder)),
            ("2770".to_owned(), FOREIGN_GROUP),
            "ob, a member of the group, writes in {folder}"
        );
    }
    assert_eq!(
        mode_and_group(&tree.join("Projects/2026/Plan.md")),
        ("0660".to_owned(), FOREIGN_GROUP),
        "ob replaces what notes wrote"
    );
    let mut open = vec![blobs];
    let mut files = 0;
    while let Some(directory) = open.pop() {
        assert_eq!(
            mode_and_group(&directory),
            ("2750".to_owned(), FOREIGN_GROUP),
            "the read group enters {} and does not write it",
            directory.display()
        );
        for entry in std::fs::read_dir(&directory).expect("a blob directory") {
            let path = entry.expect("a directory entry").path();
            if path.is_dir() {
                open.push(path);
            } else {
                files += 1;
                assert_eq!(mode_and_group(&path), ("0640".to_owned(), FOREIGN_GROUP));
            }
        }
    }
    assert_eq!(files, 1, "one blob");

    writer.cleanup().await;
}
