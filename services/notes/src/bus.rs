//! The connection of the `NOTES` identity to NATS, and the relay of the outbox on it.
//!
//! The outbox, the relay and the supervised consumer are the crate `ratatoskr-service-runtime`. The
//! connection uses the inbox prefix `_INBOX_notes`: the deployed ACL lets the `NOTES` identity
//! subscribe to `_INBOX_notes.>` only, and the answers of `JetStream` arrive there.

use std::path::PathBuf;
use std::time::Duration;

use ratatoskr_notes_persistence::{Database, PersistenceError, outbox};
use ratatoskr_service_runtime::{NatsPublisher, Relay, RelaySettings};

/// The inbox prefix of the NATS connection of this service.
const INBOX_PREFIX: &str = "_INBOX_notes";

/// How long one connect may take.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(3);

/// Where the service reaches NATS.
#[derive(Debug, Clone)]
pub struct BusSettings {
    /// The NATS URL.
    pub url: String,
    /// The file that holds the nkey seed of the `NOTES` identity, or `None` for a server without
    /// authentication (a test).
    pub nkey_seed_path: Option<PathBuf>,
}

/// The connection cannot be opened. The message holds no part of the seed.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ConnectError {
    /// The seed file cannot be read.
    #[error("the nkey seed cannot be read")]
    Seed(#[source] std::io::Error),
    /// The server cannot be reached or refuses the identity.
    #[error("the bus cannot be reached")]
    Server(#[from] async_nats::ConnectError),
}

/// A connection to the server of `settings` under the `NOTES` identity. It reads the seed file.
///
/// # Errors
///
/// [`ConnectError`] when the seed cannot be read or the server cannot be reached.
pub async fn connect(settings: &BusSettings) -> Result<async_nats::Client, ConnectError> {
    let options = match &settings.nkey_seed_path {
        Some(path) => {
            let seed = tokio::fs::read_to_string(path)
                .await
                .map_err(ConnectError::Seed)?;
            async_nats::ConnectOptions::with_nkey(seed.trim().to_owned())
        }
        None => async_nats::ConnectOptions::new(),
    };
    Ok(options
        .custom_inbox_prefix(INBOX_PREFIX)
        .connection_timeout(CONNECT_TIMEOUT)
        .connect(settings.url.as_str())
        .await?)
}

/// The relay of the outbox of `database` over `client`. It publishes in strict order: the events of
/// one connection reach the bus in the order of their connection sequence, so a message that fails
/// holds the later ones back.
///
/// # Errors
///
/// [`PersistenceError`] when the outbox cannot be named, which the tests rule out.
pub fn relay(
    database: &Database,
    client: async_nats::Client,
) -> Result<Relay<NatsPublisher>, PersistenceError> {
    Ok(Relay::new(
        database.pool().clone(),
        outbox()?,
        NatsPublisher::new(client),
        RelaySettings::strict(),
    ))
}
