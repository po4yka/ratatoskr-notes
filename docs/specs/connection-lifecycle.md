# Connection lifecycle

How this service creates, completes, fails and removes a vault connection, and how it keeps the Obsidian
secrets. Edge calls the routes; the owner sees their answers and the reports of the connect operation. The rules
that other repositories rely on are in `docs/specs/notes-vault-connections.md` of `ratatoskr-workspace`.

## Create a connection

- `POST /v1/notes/connections` takes `channel`, `vault_key`, `vault_display_name` and, for `sync` only,
  `sync_login`. It refuses an unknown field.
- The owner is the claim `x-ratatoskr-user-id`, a UUID. Without a valid one the answer is `401`
  `notes.request.unauthenticated`.
- `x-ratatoskr-operation-id` must be a UUID. Without it the answer is `400` `notes.request.invalid`, and no
  connection exists.
- The vault key and the display name are 1 to 255 characters without a control character. The vault key of a
  `sync` connection is the remote vault id: ASCII letters, digits, `-` and `_`, with no leading `-`.
- The answer is `202` at once, also while the login runs: `connection_id`, `channel`, the state `connecting`, and
  `operation` with its id, the kind `notes.connection.connect` and the lane `ratatoskr-notes`.
- An owner has at most one connection for a vault key that is not `failed` or `removed`. A second one, on any
  channel, answers `409` `notes.connection.vault_already_connected` with `connection_id` and `channel` of the
  existing connection. A unique index decides, so two concurrent requests cannot both succeed. Another owner may
  use the same vault key.
- A `plugin` or `cli` connect needs `x-ratatoskr-device-id` and `x-ratatoskr-device-kind`; a missing or malformed
  claim answers `401`. The kind is `obsidian_plugin` for `plugin` and `export_agent` for `cli`; another kind
  answers `409` `notes.channel_mismatch`. The connection records the device. A second device of the same channel
  with the same vault key also gets `409` `notes.channel_mismatch`, with the hint to Obsidian Sync.

Tests: `services/notes/tests/connections.rs`, `services/notes/tests/device_claims.rs`,
`services/notes/tests/connect_operation.rs`.

## States

| State | Meaning | Holds the vault key |
|---|---|---|
| `connecting` | created; the first full scan or manifest is not indexed yet | yes |
| `active` | the first scan or manifest is indexed | yes |
| `login_expired` | the Sync login stopped working | yes |
| `failed` | the connect failed before the connection became active | no |
| `removed` | the owner disconnected it | no |

A connection id is never reused, so the row of a `failed` or `removed` connection stays. To reconnect after
`login_expired`, the owner removes the connection first.

## The connect operation

- The reports go to the outbox as `platform.operation.reported.v1`, with the producer `ratatoskr-notes`, the tenant
  `user:<owner>` and the correlation id `operation:<operation id>`.
- A `sync` connect reports `running` with the stages `login`, `setup`, `first_sync` and `indexing`. A `plugin` or
  `cli` connect starts at `first_sync`.
- One transaction makes the connection `active` and writes `notes.vault.connected.v1` and the last report. For
  `sync` it follows the first full scan of the working tree, for a device channel it is the transaction of the
  first applied manifest. When the service cannot read the journal of the sync units, the last report of a `sync`
  connect is `partially_succeeded` with the warning `notes.sync.journal_unreadable`, otherwise it is `succeeded`.
- The transaction that marks a connection `failed`, `removed` or `login_expired` also writes the `failed` report of
  a connect that did not end, so no stop of the process can separate them.
- An operation has at most one terminal report. A second one is skipped and logged. A repeated event id is an
  error.
- A device connect without an applied manifest within 30 minutes becomes `failed` with
  `notes.channel.manifest_missing`. The bound counts from the connect and goes on after a restart. It cannot fail a
  connection whose manifest committed.

Tests: `services/notes/tests/connect_operation.rs`, `services/notes/tests/terminal_reports.rs`,
`services/notes/tests/device_channel.rs`.

## The first login of a `sync` connection

- `sync_login` holds `email`, `password`, and the optional `mfa_code` and `e2e_password`. The email has 3 to 254
  characters, a password 1 to 1024, the MFA code 1 to 64 ASCII letters, digits and `-`. The email, the vault id and
  the MFA code must not start with `-`, because `ob` could read them as an option.
- The service starts `ratatoskr-notes-login@<id>.service` and waits for it. The exit status names the failure:

| Exit status | Code of the `failed` report |
|---|---|
| 11: `ob login` ended without a token | `notes.sync.mfa_required` |
| 12: `ob sync-setup` exited 2 | `notes.sync.e2e_password_wrong` |
| 13: `ob sync-setup` exited 3 | `notes.sync.vault_not_found` |
| 10, any other status or none | `notes.sync.login_failed` |

- After a failed login the service runs the cleanup below, marks the connection `failed` and deletes its
  ciphertext. When the cleanup fails, the connection stays `connecting` with its ciphertext and the operation
  fails with `notes.connection.cleanup_failed`; a disconnect or the next start of the service ends it.
- A login unit that cannot run, or a sync unit that does not start, fails the connect in the same way with
  `notes.service.unavailable`.
- At most `RATATOSKR__CONNECTIONS__MAX_LOGINS` logins run at the same time (default 2, 1 to 16). A connect over
  the limit answers `503` `notes.service.unavailable` at once and creates nothing.
- The login does not depend on the request: a client that goes away does not stop it.
- A stop of the service fails each running login within `RATATOSKR__SHUTDOWN__GRACE_SECONDS`, and its operation
  with `notes.service.unavailable`. The next start does the same, before the listeners accept, for each `sync`
  connection whose login did not finish. It leaves a finished login and a device connection alone.
- When the owner removes the connection before its login starts, no login runs. When the owner removes it before
  or during the login, the operation fails with `notes.connection.not_found`. When the login ended before the
  disconnect stopped it, the cleanup runs again.

Tests: `services/notes/tests/connections.rs`, `services/notes/tests/secret_custody.rs`.

## Secrets

- The account password and the end-to-end password are sealed with XChaCha20-Poly1305 under a fresh random 24-byte
  nonce. The associated data is `ratatoskr-notes:<connection id>:<kind>`, with the kind `account_password` or
  `e2e_password`, so a ciphertext opens only in its own row of `notes.connection_secrets`. The MFA code is never
  stored.
- The ciphertext is inserted in the transaction that creates the connection.
- The key is the file `RATATOSKR__SECRETS__KEY_FILE` (default `/etc/ratatoskr/notes-secrets.key`), read at each
  `sync` connect. The service refuses it unless it is a regular file of exactly 32 bytes that its own user owns
  and that the group and other users cannot access. It never follows a symbolic link. A refused key answers `503`
  `notes.service.unavailable`.
- The service writes the files `email`, `password`, `mfa`, `vault` and `e2e` to
  `/run/ratatoskr-notes/credentials/<id>/` (directory 0700, files 0600). `mfa` and `e2e` are empty without a value,
  because systemd refuses to start a unit whose credential file is missing. It deletes them when the login ends,
  whatever the result, and removes the whole credentials directory at start.
- The login unit loads the files with `LoadCredential=` and gives each password to `ob` on standard input. Only the
  email, the vault id and the MFA code are in the arguments of `ob`.
- No secret is in a log line, an event, an error or a `Debug` output. A refused request body is not logged.

Tests: `services/notes/tests/secret_custody.rs`.

## Remove a connection

- `DELETE /v1/notes/connections/{id}` answers `404` `notes.connection.not_found` for an unknown id, for a connection
  of another owner, and for one that is `removed` or `failed`.
- For a `sync` connection the service stops `ratatoskr-notes-sync-pull@<id>.service`,
  `ratatoskr-notes-sync-bidi@<id>.service` and `ratatoskr-notes-login@<id>.service`, then starts
  `ratatoskr-notes-cleanup@<id>.service` and waits for it. That unit deletes the working tree and the client state.
  A device connection has none of them.
- Then one transaction marks the connection `removed`, deletes its ciphertext and its rows of
  `notes.connection_blobs`, and writes one `notes.vault.disconnected.v1` with the aggregate
  `notes_connection:<id>` and the correlation id `event:<event id>`. The answer is `204`.
- When a unit fails, nothing is committed and the answer is `503` with the retryable
  `notes.connection.cleanup_failed`. The owner can repeat the request; the cleanup can run twice.
- Two concurrent requests write one event.

Tests: `services/notes/tests/connections.rs`, `services/notes/tests/device_uploads.rs`,
`services/notes/tests/terminal_reports.rs`.
