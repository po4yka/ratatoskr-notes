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
  keeps the note out of a site. A block that does not end in the first 1 MiB is unreadable.
- A rename does not rewrite the links in such a note, because the rewrite needs the same parse.

## Unreadable frontmatter

- A frontmatter is unreadable when it is not one YAML mapping, for example after a syntax error or with a repeated
  key, when it has more than 64 lists and mappings inside each other, or when its anchors and aliases copy more than
  64 KiB. Without these limits one note could overflow the stack or fill the memory, and stop the service again after
  each restart.
- So is a block that Notes does not take for a frontmatter but `ratatoskr-sites` cuts off the page: after a byte order
  mark, with white space after a `---`, or with `...` as its end.
- The note is recorded, and its body is indexed. The index has no properties, frontmatter tags, aliases or
  frontmatter links, and it has `frontmatter_invalid: true`.
- Such a note is never public, because it could say `publish: false`. The internal index route gives its frontmatter as
  `{"publish": false}`, which excludes it in every mode, also when a tag of the body is included. A Markdown file
  without an index, for example one that is not UTF-8, gets the same answer.
- An empty block, and a first line `---` without an end in a note of up to 1 MiB, are no frontmatter.

Tests: `crates/notes-index/tests/frontmatter.rs`, `services/notes/tests/internal_index.rs`, `services/notes/tests/file_events.rs`, `services/notes/tests/link_rewrite_atomic.rs`, `crates/notes-index/tests/paths.rs`.
