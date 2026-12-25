# The service unit and the release artifact

How `deploy/systemd/ratatoskr-notes.service` runs the service on the host, and what a commit publishes.
[`sync-channel`](sync-channel.md) describes the four template units that the service starts.

## Start and stop

- `ratatoskr.target` starts and stops the service. The template units are not part of the target: a sync unit
  continues while the service is stopped.
- `check-config` runs before each start. A process that ends starts again after 10 seconds, without a limit.
- A stop sends SIGTERM to the service only, not to its `journalctl` child. The service may use the window of
  `RATATOSKR__SHUTDOWN__GRACE_SECONDS` (1 to 60) twice, once for the requests and logins and once for the bus tasks
  and the sync writer. `TimeoutStopSec=130s` covers two windows of 60 seconds and the close of the database.
- A clean stop exits 0 and leaves no `/run/ratatoskr-notes`.
- The log goes to `/mnt/nvme/ratatoskr/logs/notes.log`.

## What must exist before the first start

| What | Owner and mode |
|---|---|
| Users `ratatoskr-notes` and `ratatoskr-notes-sync`; groups `ratatoskr`, `ratatoskr-notes-trees`, `ratatoskr-notes-blobs` | |
| `/etc/ratatoskr/notes.conf` | readable by `ratatoskr-notes` only |
| `/etc/ratatoskr/notes.nkey` | `ratatoskr-notes`, 0400 |
| `/etc/ratatoskr/notes-secrets.key`, 32 random bytes | `ratatoskr-notes`, 0400 |
| `/mnt/nvme/ratatoskr/blobs/ratatoskr-notes` | `ratatoskr-notes:ratatoskr-notes-blobs`, 2750 |
| `/mnt/nvme/ratatoskr/notes/trees` | `ratatoskr-notes-sync:ratatoskr-notes-trees`, 2770 |
| `/mnt/nvme/ratatoskr/logs` | group `ratatoskr`, 0770 |

systemd refuses to start the unit when the seed, the key or a writable root is missing.

## The sandbox

- The service writes only the blob root, the trees root, its log and `/run/ratatoskr-notes`. That directory has mode
  0700 and holds the files of a login while the login unit runs.
- `UMask=0007` serves both roots. A new folder of a tree is 2770, so `ob` can write in it, and the blob store sets
  0640 and 0750 itself. With 0027 a new folder would be 2750.
- `RestrictSUIDSGID=yes` refuses a `mkdir` or a `chmod` with the setgid bit, and every `openat2`. The service uses
  none of them: a new folder takes the bit from its parent.
- `AF_UNIX` stays allowed for the system bus. `PrivateUsers=` is not set, because polkit must see the user of the
  service.
- The service reads the journal namespace `ratatoskr-notes-sync` through the ACL of its group.

## Memory

`MemoryHigh=768M` and `MemoryMax=1G`. Measured on x86_64 under the unit, as the peak of the control group:

| Work | Peak |
|---|---|
| Start, no vault | 5 MiB |
| A vault of 3000 small notes | 27 MiB |
| A Markdown file of 60 MB, of which only the frontmatter is indexed | 86 MiB, mostly page cache |
| Three notes of 1 MiB with only headings, embeds or links | 313 and 437 MiB in two runs |

The index of dense markup needs up to about 400 times the size of the note. So of a note over 1 MiB only the frontmatter is indexed
([`file-recording`](file-recording.md)), and one note is indexed at a time. The values are not measured on the
Raspberry Pi.

## The release artifact

- The stage `export` of the `Dockerfile` holds exactly one file, `ratatoskr-notes`, built in Debian 12 for its glibc
  2.36. The job `artifact` checks that on arm64, starts and stops the binary, and runs all five units under systemd
  252 with a stub `ob`.
- The job `release-artifact` publishes `ghcr.io/po4yka/ratatoskr-notes:sha-<commit>` for each push to `main`, after
  `gate` and `artifact` passed. `release-artifacts` in `ratatoskr-workspace` describes the format.

Tests: `services/notes/tests/service_unit.rs`, `services/notes/tests/service_umask.rs`,
`.github/scripts/smoke-unit.sh`, `.github/scripts/smoke-artifact.sh`.
