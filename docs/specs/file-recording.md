# File recording and the outbox

What `docs/specs/notes-file-changes.md` of `ratatoskr-workspace` leaves to this service: what happens to a colliding
path when its key becomes free, and how the outbox reaches the bus.

## Collisions and excluded folders

- A path whose key another present file holds is kept in `notes.path_collisions` with its hash, media type and
  length. `GET /v1/notes/connections` shows it as the condition `notes.file.path_collision`.
- When a removal or a rename frees the key, the collision that waits longest becomes a revision of the file. So
  after a rename from `Note.md` to `note.md`, seen as a new file and a removal, the events are `created` `Note.md`,
  `deleted` `Note.md` and `created` `note.md`, and no collision is left.
- Changes are recorded only for a connection that is `connecting` or `active`.
- `.obsidian` and `.trash` match by path key, as the excluded folders of the owner do: `.Obsidian/` and `.TRASH/`
  are excluded too.

Tests: `services/notes/tests/file_events.rs`, `crates/notes-index/tests/paths.rs`.

## The outbox relay

- An event is written to `notes.outbox` in the transaction of its cause.
- The relay runs only when `RATATOSKR__BUS__URL` is set. It publishes each stored envelope unchanged, in the order
  of the outbox, on `evt.<event type>` with the event id as `Nats-Msg-Id`. It marks a row published after the
  `PubAck`, so a stop can send a row twice, and JetStream drops the copy.
- It reads the outbox every second. After a failure the wait doubles up to 30 seconds, and the relay connects again
  and reads the nkey seed again.
- Its inbox prefix is `_INBOX_notes`, the only inbox that the `NOTES` identity may subscribe to.

Tests: `services/notes/tests/file_events.rs`.
