# Notes requirements

The requirements that more than one repository can see are in `docs/specs/<name>.md` of
`ratatoskr-workspace`. This file lists them and does not restate them.

| Vault connections: spec | What it requires of Notes |
|---|---|
| `notes-vault-connections` | One channel per connection; uniqueness of `(owner, vault key)`; the connect operation; secret custody; the login and cleanup units; the pull-only Sync device; the connection events. |
| `notes-device-channels` | The owner and channel checks; one device per device connection; bounded, ordered and idempotent change batches; blob uploads; manifest reconciliation. |
| `notes-file-changes` | `evt.notes.file.changed.v1`: NFC paths, path keys, revisions, exclusions and the gapless connection sequence. |
| `notes-file-index` | The index of a Markdown file, Obsidian's link resolution, and the read API. |
| `postgres-provisioning` | The role `ratatoskr_notes` and the database URL of the deploy example. |
| `fleet-bus-topology` | The `NOTES` identity, its inbox prefix, the notes upstream 8099 and the operator listener 9471. |

| Write path: spec | What it requires of Notes |
|---|---|
| `notes-write-command` | The write command: one queue per file, the base check at its head, idempotency, conflicts with a merge proposal, resolutions, ownership and the write mode. |
| `notes-write-delivery` | Delivery only through the channel of the connection, the atomic write of a working tree, the device queue, and the echo as the acknowledgement. |
| `notes-link-rewrite` | The rewrite of the links that a rename changes, as one write group, with recorded Obsidian fixtures as the oracle. |
| `notes-device-channels` | A primary session uploads write content and nothing else. |
| `fleet-bus-topology` | Notes consumes the write command and publishes the conflict events. |

Requirements that only this repository can see are in [`docs/specs/`](specs/):

| Spec | What it covers |
|---|---|
| [`connection-lifecycle`](specs/connection-lifecycle.md) | The connect, the first login, the secrets, the states and the disconnect. |
| [`sync-channel`](specs/sync-channel.md) | The systemd units, the supervisor, the expired login and the watcher of a `sync` connection. |
| [`service-unit`](specs/service-unit.md) | The unit of the service, its sandbox and memory limits, and the release artifact. |
| [`blob-store`](specs/blob-store.md) | The blob root, its read group and the upload sessions. |
| [`file-recording`](specs/file-recording.md) | Path collisions, excluded folders and the notes without an index. |
| [`bus`](specs/bus.md) | The outbox and its relay, the consumer of the write commands, readiness and the stop. |
| [`site-owner-uploads`](specs/site-owner-uploads.md) | The session kinds and the routes of a site owner session. |
