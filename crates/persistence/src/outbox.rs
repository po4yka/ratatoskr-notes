//! The outbox of `ratatoskr-service-runtime` in the schema `notes`, and the one end of an operation.

use ratatoskr_service_runtime::{Outbox, OutboxMessage, SchemaName};
use uuid::Uuid;

use crate::{Database, PersistenceError};

/// The schema that holds the outbox.
const SCHEMA: &str = "notes";

/// The type of a report of an operation.
const REPORTED: &str = "platform.operation.reported.v1";

/// One event for the outbox.
#[derive(Debug, Clone, Copy)]
pub struct OutboxEvent<'a> {
    /// The envelope's event id.
    pub event_id: Uuid,
    /// The envelope's event type, for example `notes.vault.disconnected.v1`. Its subject is
    /// `evt.<event type>`.
    pub event_type: &'a str,
    /// The whole envelope.
    pub envelope: &'a serde_json::Value,
}

/// The outbox of the schema `notes`, for its writers and its relay.
///
/// # Errors
///
/// [`PersistenceError::Query`] when the crate refuses the schema name, which the tests rule out.
pub fn outbox() -> Result<Outbox, PersistenceError> {
    SchemaName::parse(SCHEMA)
        .map(Outbox::new)
        .map_err(|error| PersistenceError::Query(sqlx::Error::Configuration(error.into())))
}

/// Write `event` to the outbox in `transaction`. A second terminal report of one operation is not
/// written: `notes.ended_operations` keeps the first end, also after the relay deleted its message,
/// and the skip is logged with the operation id. An event id that is in the outbox is an error.
pub(crate) async fn insert_outbox(
    transaction: &mut sqlx::Transaction<'static, sqlx::Postgres>,
    event: &OutboxEvent<'_>,
) -> Result<(), PersistenceError> {
    if let Some(operation_id) = ended_operation(event) {
        let first = sqlx::query(
            "insert into notes.ended_operations (operation_id, ended_at)
             values ($1::uuid, now()) on conflict do nothing",
        )
        .bind(operation_id)
        .execute(&mut **transaction)
        .await
        .map_err(PersistenceError::Query)?;
        if first.rows_affected() == 0 {
            tracing::info!(
                operation_id,
                "a second end of an operation is not written; its first end stays"
            );
            return Ok(());
        }
    }
    let message = OutboxMessage::new(
        event.event_id,
        format!("evt.{}", event.event_type),
        event.envelope.clone(),
    );
    let queued = outbox()?
        .enqueue(transaction, &message)
        .await
        .map_err(PersistenceError::Query)?;
    if queued {
        Ok(())
    } else {
        Err(PersistenceError::RepeatedEvent)
    }
}

/// The id of the operation that `event` ends, or `None` for every other event.
fn ended_operation<'a>(event: &OutboxEvent<'a>) -> Option<&'a str> {
    let text = |pointer| event.envelope.pointer(pointer).and_then(|v| v.as_str());
    let ends = event.event_type == REPORTED
        && matches!(
            text("/payload/status"),
            Some("succeeded" | "partially_succeeded" | "failed")
        );
    text("/payload/operation_id").filter(|_| ends)
}

impl Database {
    /// How many messages of the outbox will never be published, because the bus cannot take them.
    ///
    /// # Errors
    ///
    /// [`PersistenceError::Query`] when the statement fails.
    pub async fn undeliverable_events(&self) -> Result<i64, PersistenceError> {
        let mut connection = self.pool.acquire().await.map_err(PersistenceError::Query)?;
        let stats = outbox()?
            .stats(&mut connection)
            .await
            .map_err(PersistenceError::Query)?;
        Ok(stats.undeliverable)
    }
}
