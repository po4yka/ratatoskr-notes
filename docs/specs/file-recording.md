# File recording

What `docs/specs/notes-file-changes.md` of `ratatoskr-workspace` leaves to this service: what happens to a colliding
path when its key becomes free. [`bus`](bus.md) says how an event reaches the bus.

## Collisions and excluded folders

- A path whose key another present file holds is kept in `notes.path_collisions` with its hash, media type and
  length. `GET /v1/notes/connections` shows it as the condition `notes.file.path_collision`.
- When a removal or a rename frees the key, the collision that waits longest becomes a revision of the file. So
  after a rename from `Note.md` to `note.md` that comes as a new file and a later removal, the events are `created` `Note.md`,
  `deleted` `Note.md` and `created` `note.md`, and no collision is left.
- Changes are recorded only for a connection that is `connecting` or `active`.
- `.obsidian` and `.trash` match by path key, as the excluded folders of the owner do: `.Obsidian/` and `.TRASH/`
  are excluded too.

## Large notes

- The index of a Markdown note over 1 MiB has only the frontmatter, with its tags, aliases and links. Headings,
  blocks, tags, links and embeds of the body are missing, and the body makes no backlinks. So `publish: false` still
  keeps the note out of a site. The block must end in the first 1 MiB.
- A rename does not rewrite the links in such a note, because the rewrite needs the same parse.

Tests: `services/notes/tests/file_events.rs`, `services/notes/tests/link_rewrite_atomic.rs`, `crates/notes-index/tests/paths.rs`.
