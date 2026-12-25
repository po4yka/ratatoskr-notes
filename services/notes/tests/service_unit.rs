//! The shipped `ratatoskr-notes.service` agrees with the service, with its example configuration and
//! with the template units (`docs/specs/service-unit.md`). `.github/scripts/smoke-unit.sh` runs the
//! same files under a real systemd.

#![allow(clippy::expect_used, reason = "test assertions read the shipped files")]

use std::path::{Path, PathBuf};

use ratatoskr_notes::systemd::{TREES_ROOT, client_dir};
use uuid::Uuid;

/// The largest value of `RATATOSKR__SHUTDOWN__GRACE_SECONDS`.
const MAX_GRACE_SECONDS: u64 = 60;

fn deploy(file: &str) -> String {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../deploy")
        .join(file);
    std::fs::read_to_string(path).expect("a shipped deploy file")
}

/// The words of every line `key=` of `file`, in order.
fn words(file: &str, key: &str) -> Vec<String> {
    deploy(file)
        .lines()
        .filter_map(|line| line.strip_prefix(key)?.strip_prefix('='))
        .flat_map(str::split_whitespace)
        .map(str::to_owned)
        .collect()
}

fn unit(key: &str) -> Vec<String> {
    words("systemd/ratatoskr-notes.service", key)
}

fn example(key: &str) -> String {
    words("systemd/notes.conf.example", key).concat()
}

#[test]
fn the_unit_opens_the_paths_that_the_service_uses() {
    assert_eq!(
        unit("ReadWritePaths"),
        [example("RATATOSKR__BLOBS__ROOT"), TREES_ROOT.to_owned()],
        "the blob root and the trees root, and not the client state with the Sync tokens"
    );
    assert!(!client_dir(Uuid::nil()).starts_with(TREES_ROOT));
    assert_eq!(
        unit("ReadOnlyPaths"),
        [
            example("RATATOSKR__BUS__NKEY_SEED_PATH"),
            example("RATATOSKR__SECRETS__KEY_FILE")
        ]
    );
    assert_eq!(unit("EnvironmentFile"), ["/etc/ratatoskr/notes.conf"]);
}

#[test]
fn the_login_unit_loads_from_the_runtime_directory_of_the_service() {
    let runtime = PathBuf::from("/run").join(unit("RuntimeDirectory").concat());
    let loaded = words("systemd/ratatoskr-notes-login@.service", "LoadCredential");
    assert_ne!(loaded, Vec::<String>::new(), "the login has credentials");
    for credential in loaded {
        let (_, path) = credential.split_once(':').expect("a name and a path");
        assert!(Path::new(path).starts_with(&runtime), "{path}");
    }
    assert_eq!(unit("RuntimeDirectoryMode"), ["0700"]);
}

#[test]
fn the_unit_shares_only_the_trees_with_the_sync_units() {
    assert_eq!(unit("User"), ["ratatoskr-notes"]);
    assert_eq!(
        unit("SupplementaryGroups"),
        ["ratatoskr", "ratatoskr-notes-trees"]
    );
    let sync = words("systemd/ratatoskr-notes-sync-bidi@.service", "User");
    assert_ne!(unit("User"), sync, "ob runs as another user");
    let members: Vec<String> = deploy("sysusers.d/ratatoskr-notes.conf")
        .lines()
        .filter(|line| line.starts_with("m "))
        .flat_map(str::split_whitespace)
        .map(str::to_owned)
        .collect();
    assert_eq!(members, ["m", "ratatoskr-notes", "ratatoskr-notes-trees"]);
}

#[test]
fn a_stop_has_time_for_both_shutdown_windows() {
    let timeout: u64 = unit("TimeoutStopSec")
        .concat()
        .trim_end_matches('s')
        .parse()
        .expect("seconds");
    assert!(timeout > 2 * MAX_GRACE_SECONDS, "{timeout}");
    assert_eq!(
        unit("KillMode"),
        ["mixed"],
        "SIGTERM does not reach the journalctl child before the service"
    );
}

#[test]
fn the_deployment_target_starts_and_stops_the_service_only() {
    assert_eq!(unit("PartOf"), ["ratatoskr.target"]);
    assert_eq!(unit("WantedBy"), ["ratatoskr.target"]);
    for template in ["login", "cleanup", "sync-pull", "sync-bidi"] {
        let file = format!("systemd/ratatoskr-notes-{template}@.service");
        assert!(
            words(&file, "PartOf").is_empty() && words(&file, "WantedBy").is_empty(),
            "{file} is started by the service only"
        );
    }
}

#[test]
fn the_sandbox_leaves_the_system_bus_reachable() {
    assert!(unit("RestrictAddressFamilies").contains(&"AF_UNIX".to_owned()));
    assert!(
        unit("PrivateUsers").is_empty(),
        "polkit must see the user of the service"
    );
}
