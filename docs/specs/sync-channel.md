# Sync channel

How the host runs the Obsidian Headless client `ob` for a `sync` connection, how the service notices an expired
login, and how it turns the working tree into revisions. The operator of the host sees the units, the directories
and the logs.

## Units

The service starts and stops four template units through the systemd D-Bus API. The instance name is the
connection id. No unit is enabled.

| Unit | Type | Does |
|---|---|---|
| `ratatoskr-notes-login@` | oneshot | `ob login`, then `ob sync-setup` |
| `ratatoskr-notes-sync-pull@` | long-running | `ob sync --continuous` in the mode `pull-only`, while the write mode is off |
| `ratatoskr-notes-sync-bidi@` | long-running | the same in the mode `bidirectional`, while the write mode is on |
| `ratatoskr-notes-cleanup@` | oneshot | `ob sync-unlink`, whose failure is ignored, then deletes the working tree and the client state |

- Code can name only these four units for one connection id.
- Each start of a sync unit first runs `ob sync-config` with its mode, `--conflict-strategy conflict`,
  `--configs ""` (the `.obsidian` configuration is never synced) and the device name `ratatoskr-<id>`.
- The mode is a literal argument. No unit reads an `EnvironmentFile=`, so no file that another user writes can set
  the environment of `ob`.
- A sync unit that fails starts again after 30 seconds, without a limit. `MemoryMax=512M` is provisional: nobody
  has measured the client on a large vault.
- The login and cleanup units may run for 120 seconds, and a sync unit has 30 seconds to stop, because Edge ends a
  request after 300 seconds.

Tests: `services/notes/tests/unit_files.rs`, `services/notes/tests/sync_mode.rs`.

## Directories

- The working tree is `/mnt/nvme/ratatoskr/notes/trees/<id>`. The trees root has the owner `ratatoskr-notes-sync`,
  the group `ratatoskr-notes-trees` (members `ratatoskr-notes` and `ratatoskr-notes-sync`) and mode 2770. The login
  and sync units run with `UMask=0007`, so both users can read and write each file and nobody else can.
- The client state is `/mnt/nvme/ratatoskr/notes/clients/<id>`, mode 0700. It holds the Sync token and the
  end-to-end key in plain text.
- A sync unit may write only the tree and the client state of its own connection.

Tests: `services/notes/tests/unit_files.rs`.

## Calls to systemd

- The service connects to the system bus at the first call, so it also starts on a machine without systemd.
- It subscribes to the job signals before it starts or stops a unit, and waits for the `JobRemoved` signal of its
  own job. It ignores the signals of other jobs.
- One connection to the bus serves every call. systemd refuses its second subscription (`AlreadySubscribed`), which
  is not a failure.
- A stop of a unit that systemd does not know (`NoSuchUnit`) counts as done.
- It reads `ExecMainCode` and `ExecMainStatus` without a cache.

Tests: `services/notes/src/systemd/protocol_tests.rs`.

## The supervisor

- It starts the sync unit after the first login succeeded and before it records that login. At each start of the
  service it starts the unit of every `sync` connection that is `connecting` or `active` and whose login finished,
  before the listeners accept.
- The write mode chooses the unit. When the mode cannot be read, the unit starts `pull-only`.
- Before it starts one sync unit it stops the other. When the other does not stop, it starts none. One lock per
  connection covers every start, stop and mode change.
- A stop of the service leaves the sync units running.

Tests: `services/notes/tests/sync_supervisor.rs`, `services/notes/tests/sync_mode.rs`.

## Expired login

- `ob` does not stop when the Sync server refuses its token. It logs a line that starts with
  `Failed to authenticate:`, also after `Error: `, and tries again.
- The sync units log to the journal namespace `ratatoskr-notes-sync`. The service follows it with one
  `journalctl` process for all units, matches a line to its connection by the trusted field `_SYSTEMD_UNIT`, and
  counts only that line, for units that this process started.
- When the line repeats for 5 minutes by the time stamps of the journal, the connection becomes `login_expired`,
  the service logs `notes.sync.login_expired` and stops the unit. A pause of more than 10 minutes starts a new
  count. The service never starts a new login.
- When the expiry cannot be recorded, nothing changes, and the next failure line tries again.
- At start the service checks that it can read the namespace. When it cannot, it logs
  `notes.sync.journal_unreadable` with the reason of `journalctl` and continues; an expired login is then not
  found. A namespace without a file, as before the first sync unit, is not a failure.
- A follower that ends starts again after 1 second. The wait doubles up to 1 minute, and begins at 1 second again
  after a follower that ran for 1 minute. The count of a unit survives a new follower.

The line and the 5 minutes come from the code of `obsidian-headless` 0.0.14, not from a real expired token.

Tests: `services/notes/tests/sync_supervisor.rs`, `services/notes/tests/terminal_reports.rs`.

## The watcher

- The service takes file changes only from the working tree, never from the output of `ob`. It uses inotify, and
  reads the whole tree at its start, every 15 minutes and after a full event queue. On a platform without inotify
  it only rescans.
- It watches each folder before it reads it, so a file that comes into a new folder at that moment is not missed.
- A file is settled when its size and modification time have not changed for 2 seconds. Each new settled state
  becomes one revision. The bytes are hashed while they are copied to the blob store; a file that changes during
  the copy waits for a new window.
- A file that became a revision and leaves the tree is reported as removed, or as renamed ([Renames](#renames)).
- The watcher reads regular files only, never through a symbolic link and never outside the tree. It opens the
  root of the tree once, without following a link, and opens everything beneath that descriptor, one
  component at a time with `O_NOFOLLOW`. It does not use `openat2`, which `RestrictSUIDSGID=yes` of the service unit
  refuses. When the tree itself is a link, the watcher stops with an error.
- It skips the temporary files `.ratatoskr-write-<id>.part` of the service's own writes.
- It never logs a path, because a file name is content of the owner.

Tests: `services/notes/tests/sync_watcher.rs`.

## Renames

`ob` 0.0.14 never renames a file. It removes the old path and writes the new one, as two records of the server. The
client that renamed a folder sends every removal first, and then the new files one by one.

- The removal of a file waits. When a new path with the same bytes settles meanwhile, the two are one `renamed`
  change: the file keeps its `file_id`, so Knowledge starts no second analysis.
- The wait ends 40 seconds after the last removal or the last rename found, and after 10 minutes at the latest. So a
  file that is only deleted is published as `deleted` about 40 seconds later.
- When several removed files have the same bytes, the one with the same file name is the old path. When that does
  not decide, there is no rename, but a `deleted` and a `created`.
- A path that comes back, also in another Unicode form, is an ordinary change of its file. A new
  path whose old path still exists is a copy.
- A file whose bytes also changed is no rename. Nor is one whose old path leaves after the new path settled.
- `ob` runs while the service is stopped. At its start the service compares the recorded files with the first complete
  read of the tree: a missing file is renamed or removed by the same rules.
- A write of the service is acknowledged by the sync writer, which does not wait for this.

Tests: `services/notes/tests/sync_rename.rs`. The behaviour of `ob` comes from reading its code, not from a real
account.
