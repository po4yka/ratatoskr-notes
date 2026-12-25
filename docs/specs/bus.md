# Bus tasks

How the service moves messages between its database and NATS, when it is ready, and how it stops. The outbox, the
relay, the supervisor and the consumer are the crate `ratatoskr-service-runtime`; `docs/specs/service-runtime.md` of
`ratatoskr-contracts` describes them. The streams, the subjects and the durables are in
`docs/specs/fleet-bus-topology.md` of `ratatoskr-workspace`.

## Start

- Without `RATATOSKR__BUS__URL`, no relay and no consumer runs, and the events stay in the outbox.
- With it, the service serves its routes and tries to connect, after 1 second and up to 30 seconds between two
  attempts. Each attempt reads the nkey seed again. The relay and the consumer of the write commands start after the
  first connection and share it.
- Later the client connects again by itself, with the seed of the first connection. A new seed needs a restart of the
  service.
- The inbox prefix is `_INBOX_notes`, the only inbox that the `NOTES` identity may subscribe to.

## Outbox

- An event is written to `notes.outbox` in the transaction of its cause. The outbox takes six subjects; the constraint
  `outbox_subject_is_known` of `schema.sql` names them.
- The relay publishes each stored envelope unchanged, on `evt.<event type>` with the event id as `Nats-Msg-Id`. It
  marks a row published after the `PubAck`, so a stop can send a row twice, and JetStream drops the copy.
- The order is strict: a message that fails holds back the later ones. It is tried again after 2 seconds, then after
  twice as long each time, up to 30 seconds, and never given up. A message that NATS denies is one that fails.
- A message above the size limit of the server is `undeliverable_at` at once and holds nothing back. Its consumers see
  a gap in the connection sequence. `/metrics` gives the number of these messages as the gauge
  `ratatoskr_notes_outbox_undeliverable`, counted in the database at each request. When the database does not answer,
  the line is absent.
- The relay deletes a message 7 days after it was published. Waiting and undeliverable messages stay.
- An operation ends once. `notes.ended_operations` keeps the id of each operation whose end was written, also after
  the relay deleted the report, and a second end is skipped.

Tests: `services/notes/tests/file_events.rs`, `services/notes/tests/terminal_reports.rs`,
`services/notes/tests/messaging_tables.rs`.

## Write commands

- Edge creates the durable `ratatoskr_notes_write_requests`. Notes looks it up at each start of the consumer and
  compares its filter, its explicit acknowledgement, its ack wait of 30 s and its delivery limit, which is none. The
  consumer does not run with another value or without the durable. The durable is not compared again while the consumer
  runs, but a durable that is deleted or replaced stops the consumer, and its next start compares.
- The consumer takes one command at a time and answers it after the write path committed what it did. A command that
  the write path could not take is delivered again after 5 seconds, without a limit. A message that is no command
  envelope is ended at its first delivery.
- Each command runs in a task of its own, and a panic ends only that command. When the write was committed before the
  panic, it goes on and the message is acknowledged. Otherwise the operation fails with `notes.write.internal` and the
  message is ended. When that failure cannot be recorded, the message is delivered again.
- There is no inbox table: the idempotency key of a write makes a repeated command a repeat.

Tests: `services/notes/tests/bus_durables.rs`.

## Readiness

- `GET /health/live` is 200 while the process answers. It asks neither the database nor the bus.
- `GET /health/ready` is 200 only after the start, before the stop signal, while the database answers and while every
  component is ready. The components are `sync_writer` and, with a bus, `bus` (the first connection), `outbox` and
  `ratatoskr_notes_write_requests`. The last two exist after the first connection.
- The body of a 503 has one line `<component>: <reason>` for each component that is down. A reason is a fixed word,
  such as `starting`, `disconnected`, `restarting` or `publish_failed`. Other causes of a 503 are not named.
- A task that fails or panics starts again after 1 second, then after twice as long each time, up to 30 seconds.

Tests: `services/notes/tests/bus_readiness.rs`, `services/notes/tests/bus_durables.rs`.

## Stop

- After SIGTERM or SIGINT the listeners finish their requests and the running logins fail within
  `RATATOSKR__SHUTDOWN__GRACE_SECONDS`. Then the relay, the consumer and the sync writer finish the message or the write
  that is in process, within the same time again.
- A task that does not finish is aborted, and the process exits with code 1. Its work runs again after the next start.
