//! The consumer of the write commands (workspace spec `fleet-bus-topology`).
//!
//! Edge creates the durable [`WRITE_DURABLE`] on [`COMMAND_STREAM`]; notes never creates a stream
//! or a consumer. The consumer of `ratatoskr-service-runtime` looks the durable up by its name,
//! compares it with [`write_consumer`], and starts again when it stops. The service is ready only
//! while it runs.
//!
//! [`WriteCommands`] hands each command to [`Writes::handle`], and the bus gets its answer after the
//! write path committed what it did with it. So a stop between the two delivers the command again,
//! and the idempotency key of the write makes the repeat a repeat. Each command runs in a task of
//! its own, and a panic of the write path ends only that command: when the command committed its
//! write before the panic, the write goes on and the message is done; otherwise its operation
//! fails with `notes.write.internal` and the message is rejected; when that failure cannot be
//! recorded, the message is delivered again.

use std::time::Duration;

use ratatoskr_event_envelope::CommandEnvelope;
use ratatoskr_service_runtime::{Backoff, ConsumerSpec, Disposition, Incoming, Processor};
use tokio_util::task::AbortOnDropHandle;

use crate::writes::{Defect, Writes};

/// The command stream that Edge owns.
pub const COMMAND_STREAM: &str = "ratatoskr_commands";

/// The durable of the write commands. Edge creates it; notes only looks it up.
pub const WRITE_DURABLE: &str = "ratatoskr_notes_write_requests";

/// The one subject that the durable delivers.
pub const WRITE_FILTER: &str = "cmd.notes.file.write_requested.v1";

/// The ack wait that Edge gives the durable: the `standard` row of `DOMAIN_CONSUMERS`.
const WRITE_ACK_WAIT: Duration = Duration::from_secs(30);

/// How long the server waits before it delivers again a command that the write path failed.
const RETRY_DELAY: Duration = Duration::from_secs(5);

/// The durable of the write commands as Edge provisions it. Edge sets no delivery limit.
#[must_use]
pub fn write_consumer() -> ConsumerSpec {
    ConsumerSpec::new(
        COMMAND_STREAM,
        WRITE_DURABLE,
        [WRITE_FILTER],
        WRITE_ACK_WAIT,
    )
    .redelivery(Backoff::fixed(RETRY_DELAY))
}

/// Hands each write command of the durable to the write path.
#[derive(Debug, Clone)]
pub struct WriteCommands {
    writes: Writes,
}

impl WriteCommands {
    /// The commands go to `writes`.
    #[must_use]
    pub const fn new(writes: Writes) -> Self {
        Self { writes }
    }
}

impl Processor for WriteCommands {
    async fn process(&self, message: &Incoming) -> Disposition {
        let Ok(command) = CommandEnvelope::from_json(&message.payload) else {
            return Disposition::Reject("not_a_command");
        };
        let writes = self.writes.clone();
        let taken = command.clone();
        // At the end of the drain the runtime crate drops this future, and the task ends with it.
        let handled =
            AbortOnDropHandle::new(tokio::spawn(async move { writes.handle(&taken).await })).await;
        match handled {
            Ok(Ok(_)) => Disposition::Done,
            Ok(Err(error)) => {
                tracing::warn!(%error, "a write command is delivered again later");
                Disposition::Retry
            }
            Err(defect) => {
                tracing::error!(%defect, "a write command stopped the write path");
                match self.writes.fail_defect(&command).await {
                    Defect::Committed => Disposition::Done,
                    Defect::Failed => Disposition::Reject("write_path_defect"),
                    Defect::Unreported => Disposition::Retry,
                }
            }
        }
    }
}
