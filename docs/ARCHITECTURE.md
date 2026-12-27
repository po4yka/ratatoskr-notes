# Notes architecture

> Status: target architecture, partly implemented. README.md under Project status lists what
> exists. The cross-repository design is `ratatoskr-workspace` ADR-0010, `docs/NOTES_AND_SITES.md`
> and the `notes-*.md` files of its `docs/specs/`. This file does not repeat it; it shows where each
> part lives in this repository. A code comment that cites a "workspace design D<n>" means the
> historical design of [the vault connections](https://github.com/po4yka/ratatoskr-workspace/blob/238d0f1/openspec/changes/add-notes-vault-connections/design.md)
> or of [the write path](https://github.com/po4yka/ratatoskr-workspace/blob/238d0f1/openspec/changes/add-notes-write-back/design.md).

## 1. Components

```
 ratatoskr-sites ──loopback 8099, /internal/ only──┐
 Edge ──loopback 8099──► ratatoskr-notes ──► PostgreSQL schema `notes`
                              │   │
                              │   └──► outbox ──► NATS (evt.notes.*)
                              │
                              └──D-Bus──► systemd: ratatoskr-notes-sync-pull@<id>
                                                   ratatoskr-notes-sync-bidi@<id>
                                                   ratatoskr-notes-login@<id>
                                                   ratatoskr-notes-cleanup@<id>
```

- One process, `ratatoskr-notes`, with two listeners: the domain API on 8099 and the operator plane
  on 9471.
- The domain listener serves two kinds of route. Edge reverse-proxies `/v1/notes/...` with the
  claims of a user. `GET /internal/connections/{connection_id}/files?owner=<uuid>` (workspace change
  `add-site-publications`, design D3) gives the index of every present file of a connection:
  `{"files": [...]}`, each with `path`, `revision` (the notes-owned `BlobRef`), `frontmatter`,
  `tags`, `headings`, `blocks`, `links` and `embeds`, each link with `link`, `display_text`, `form`
  and `target` (the resolved vault path, or `null`). Its only caller is `ratatoskr-sites`, which
  builds site releases with the resolution of notes instead of its own. The route reads no claim.
  The query parameter `owner` names the user for whom Sites reads: a connection of another owner
  answers `404` `notes.connection.not_found`, exactly as a missing one. A request without `owner`, a
  value that is not a UUID, a repeated `owner` and an unknown parameter answer `400`
  `notes.request.invalid`.
  Its guard is the peer address: a loopback peer reads it, and any other peer, or a request whose
  peer is not known, gets the empty `404` of an unknown route. Edge's `/v1/notes` row never maps a
  path to `/internal/` (Platform's `gateway.rs::no_public_path_reaches_notes_internal`).
  `POST /internal/library/restatements` has the same guard. Its only caller is Edge
  (`ratatoskr-platform`), which names the owner in the body, after it called
  `POST /internal/library/returns` of Knowledge. Knowledge only consumes the event with the present
  revision of the file
  ([`file-recording`](specs/file-recording.md#restatement)).
- One schema, `notes`, in the shared database `ratatoskr`. `schema.sql` is the whole schema.
- For each `sync` connection, systemd runs Obsidian Headless (`ob`) as the user
  `ratatoskr-notes-sync`. Notes starts and stops the units through the systemd D-Bus API and one
  polkit rule.

## 2. Packages

| Package | Path | Holds |
|---|---|---|
| `ratatoskr-notes-persistence` | `crates/persistence` | The pool, the embedded schema, the queries, the disposable test database. |
| `ratatoskr-notes-index` | `crates/notes-index` | The Markdown index, Obsidian's link resolution, the path keys and the link rewrite. |
| `ratatoskr-notes` | `services/notes` | Configuration, the process lifecycle, the operator plane, the domain routes, the channels, the writes and the systemd supervisor. |

## 3. Storage

| What | Where |
|---|---|
| Database | schema `notes`, role `ratatoskr_notes`, database `ratatoskr` |
| Note file bytes | `/mnt/nvme/ratatoskr/blobs/ratatoskr-notes/sha256/<2 hex>/<rest>` |
| Sync working tree | `/mnt/nvme/ratatoskr/notes/trees/<id>`, mode 2770, owner `ratatoskr-notes-sync`, group `ratatoskr-notes-trees` |
| Headless client state | `/mnt/nvme/ratatoskr/notes/clients/<id>`, mode 0700, owner `ratatoskr-notes-sync` |
| Obsidian secrets key | `/etc/ratatoskr/notes-secrets.key` |
