# Site owner uploads

What a site owner session may do in this service, and which session kinds the service accepts at all. Edge mints
the claims; notes checks them again and does not rely only on the route table of Edge.

## Session kinds

- When `x-ratatoskr-session-kind` is present, its value must be `browser`, `device`, `telegram_mini_app`, `service`,
  `api_token` or `site_owner`. Any other value, also another spelling such as `Site_Owner`, answers `401`
  `notes.request.unauthenticated` on every route.

## Routes of a `site_owner` claim

| Route | Answer |
|---|---|
| `POST /v1/notes/connections/{id}/blobs` | served |
| `PUT /v1/notes/connections/{id}/blobs/{token}/chunks/{index}` | served |
| `POST /v1/notes/connections/{id}/blobs/{token}/finalize` | served |
| `DELETE /v1/notes/connections/{id}/blobs/{token}` | served |
| `GET /v1/notes/conflicts/{id}` | served |
| `POST /v1/notes/connections/{id}/changes` and `.../manifest` | `409` `notes.channel_mismatch` |
| every other route, also the `status` of an upload | `401` `notes.request.unauthenticated` |

A refused request changes nothing.

Tests: `services/notes/tests/site_owner_routes.rs`, `services/notes/tests/device_channel.rs`.

## Uploads

- The claim must name the owner of the connection. Another owner gets `404` `notes.connection.not_found`.
- On the blob routes the claim must name its site in `x-ratatoskr-origin`, as `site:<site id>` in the form of the
  contract type `WriteOrigin`. Without it, or with a value such as `platform`, `site:` or `site:Site_A`, the answer
  is `401` `notes.request.unauthenticated`, and no blob is registered. The close of a session needs it too.
- An upload only registers the bytes for the connection. It makes no revision and no `notes.file.changed.v1`.
- The sessions, their limits and the close are in [blob-store.md](blob-store.md).

Tests: `services/notes/tests/device_channel.rs`, `services/notes/tests/device_uploads.rs`.
