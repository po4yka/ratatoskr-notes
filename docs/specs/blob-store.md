# Blob store and upload sessions

Where the service keeps the bytes of the notes, who can read them, and how a client uploads bytes. Knowledge and
Sites read the blob root; devices and owner sessions use the upload routes through Edge.

## The blob root

- `RATATOSKR__BLOBS__ROOT` names the root, by default `/mnt/nvme/ratatoskr/blobs/ratatoskr-notes`. A blob is at
  `sha256/<first two hex digits>/<other 62 hex digits>` of its SHA-256.
- Bytes are staged in `staging/`, hashed, and then linked to their content name, so a reader never sees a part of a
  blob. The new name is written to disk. An existing blob is not written again.
- Each blob has mode 0640 and each directory mode 2750. The setgid bit gives them the group of the root,
  `ratatoskr-notes-blobs`; no other user can read a blob.
- The service is not in that group, and a `chmod` by it would remove the setgid bit. So opening the store, the
  first step of the start, refuses a umask stricter than 0027, and the process exits 1. The service unit sets 0007. The check runs on Linux
  only.
- Opening the store also deletes the staged copies (`.part`) that an earlier process left.

Tests: `services/notes/tests/blob_root.rs`, `services/notes/tests/blob_setgid.rs`,
`services/notes/tests/start_umask.rs`.

## Upload sessions

- The routes under `/v1/notes/connections/{id}/blobs` follow the shared transfer contract
  `ratatoskr-blob-transfer-contracts`: open (`201`), chunk, `status`, `finalize`, and close with `DELETE` (`204`).
- At most 4 sessions of one connection and 64 of the service are open. One more open answers `503`
  `notes.service.unavailable`. The count and the insert are one step, so a burst cannot pass the limit.
- A session lives for one hour. A step on an expired one answers `404` with `blob_transfer.session_expired`, or with
  `blob_transfer.session_unknown` after the service forgot it. A restart forgets every session, and the client
  opens a new one.
- A declaration of 0 bytes, or one over `RATATOSKR__FILES__MAX_FILE_BYTES` (64 MiB by default), answers `400`
  `notes.request.invalid`.
- `finalize` answers `200` with `stored` or `digest_mismatch`. A mismatch deletes the bytes and registers no blob.
  Both end the session. A step that waited while another step ended the session answers `404`
  `blob_transfer.session_unknown`, for example a second `finalize`.
- `DELETE .../blobs/{token}` accepts the claims of the other blob routes. It deletes the received chunks, ends the
  session and frees its slot; a later chunk for the token answers `404`. An unknown token, or a token of another
  connection, answers `404` `blob_transfer.session_unknown` and leaves every session as it is.

Tests: `services/notes/tests/device_uploads.rs`, `services/notes/tests/device_channel.rs`.

## Which bytes a connection may name

- A stored upload is recorded for its connection in `notes.connection_blobs`.
- A change batch or a manifest may name only bytes that its own connection uploaded, a revision of one of its own
  files, or the blob of no bytes, which the service stores itself. Any other hash is missing, also when another
  connection holds the bytes: knowing a hash gives no right to read.
- A change batch or a manifest for a connection of another owner answers `404` before any blob is read.
- Removing a connection deletes its rows. The bytes stay in the blob root.

Tests: `services/notes/tests/device_channel.rs`, `services/notes/tests/device_uploads.rs`.
