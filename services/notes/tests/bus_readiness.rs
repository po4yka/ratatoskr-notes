//! The readiness and the bus tasks of the real service: what `/health/ready` and `/health/live` say
//! while the bus and the database come and go, and what the outbox does with a message that the
//! bus cannot take (`docs/specs/bus.md`).

#![allow(
    clippy::expect_used,
    reason = "test assertions read the answers of the broker and the service that they set up"
)]

mod support;

use std::net::SocketAddr;
use std::time::Duration;

use async_nats::jetstream::consumer::{AckPolicy, pull};
use async_nats::jetstream::{self, stream};
use axum::http::StatusCode;
use ratatoskr_notes::config::NotesConfig;
use ratatoskr_notes::writes::{COMMAND_STREAM, WRITE_DURABLE, WRITE_FILTER};
use ratatoskr_notes_persistence::OutboxEvent;
use ratatoskr_notes_persistence::test_support::{TestDatabase, admin_url};
use sqlx::Connection as _;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::{JoinHandle, JoinSet};
use uuid::Uuid;

use crate::support::systemd::FakeSystemd;
use crate::support::{free_address, run_configured, service_config};

/// How long a test waits for a state of the service.
const PATIENCE: Duration = Duration::from_secs(40);

/// Where the test reaches a NATS server with `JetStream`.
#[expect(
    clippy::disallowed_methods,
    reason = "a test-only location of a scratch NATS server, not a setting of the service"
)]
fn nats_url() -> String {
    std::env::var("NOTES_TEST_NATS_URL").unwrap_or_else(|_| "nats://127.0.0.1:4222".to_owned())
}

/// The tests of this file share the one durable of the broker.
static BUS: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// The streams that the service publishes to and reads, with the durable that Edge provisions.
async fn provision() -> stream::Stream {
    let client = async_nats::connect(nats_url())
        .await
        .expect("the test NATS server can be reached");
    let context = jetstream::new(client);
    let events = stream::Config {
        name: "notes_test_events".to_owned(),
        subjects: vec![
            "evt.notes.>".to_owned(),
            "evt.platform.operation.reported.v1".to_owned(),
        ],
        ..Default::default()
    };
    context
        .get_or_create_stream(events)
        .await
        .expect("the event stream exists");
    let commands = context
        .get_or_create_stream(stream::Config {
            name: COMMAND_STREAM.to_owned(),
            subjects: vec!["cmd.>".to_owned()],
            ..Default::default()
        })
        .await
        .expect("the command stream exists");
    commands
        .purge()
        .await
        .expect("the command stream is emptied");
    let _ = commands.delete_consumer(WRITE_DURABLE).await;
    commands
        .create_consumer(pull::Config {
            durable_name: Some(WRITE_DURABLE.to_owned()),
            filter_subject: WRITE_FILTER.to_owned(),
            ack_policy: AckPolicy::Explicit,
            ack_wait: Duration::from_secs(30),
            ..Default::default()
        })
        .await
        .expect("the durable is created");
    commands
}

/// A broker at `address`: a listener that forwards to the real one. Aborting the task takes the
/// broker and every connection away.
async fn broker(address: SocketAddr) -> JoinHandle<()> {
    let listener = TcpListener::bind(address).await.expect("the broker port");
    tokio::spawn(async move {
        let mut connections = JoinSet::new();
        while let Ok((mut inbound, _)) = listener.accept().await {
            connections.spawn(async move {
                let server = nats_url().replace("nats://", "");
                if let Ok(mut outbound) = TcpStream::connect(server).await {
                    let _ = tokio::io::copy_bidirectional(&mut inbound, &mut outbound).await;
                }
            });
        }
    })
}

/// `GET path` on the operator listener, or `None` while nothing listens.
async fn get(address: SocketAddr, path: &str) -> Option<(StatusCode, String)> {
    let mut stream = TcpStream::connect(address).await.ok()?;
    let request = format!("GET {path} HTTP/1.1\r\nhost: {address}\r\nconnection: close\r\n\r\n");
    stream.write_all(request.as_bytes()).await.ok()?;
    let mut answer = String::new();
    stream.read_to_string(&mut answer).await.ok()?;
    let (head, body) = answer.split_once("\r\n\r\n")?;
    let code = head.split_whitespace().nth(1)?.parse::<u16>().ok()?;
    Some((StatusCode::from_u16(code).ok()?, body.to_owned()))
}

/// Wait until `/health/ready` answers `status` with a body that holds `text`, and check at each
/// look that `/health/live` answers 200. Returns the last answer when that does not happen.
async fn ready_is(admin: SocketAddr, status: StatusCode, text: &str) -> Result<(), String> {
    let mut last = None;
    let looked = tokio::time::timeout(PATIENCE, async {
        loop {
            if let Some((live, _)) = get(admin, "/health/live").await
                && live != StatusCode::OK
            {
                return Err(format!("/health/live answered {live}"));
            }
            last = get(admin, "/health/ready").await;
            if last
                .as_ref()
                .is_some_and(|(code, body)| *code == status && body.contains(text))
            {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await;
    looked.unwrap_or_else(|_| {
        Err(format!(
            "wanted {status} with {text:?}, last answer {last:?}"
        ))
    })
}

/// The service on `fixture` with the bus at `bus`.
fn config(
    fixture: &TestDatabase,
    systemd: &FakeSystemd,
    admin: SocketAddr,
    bus: String,
) -> NotesConfig {
    let mut config = service_config(fixture, systemd, admin, free_address());
    config.bus.url = Some(bus);
    config.database.acquire_timeout_seconds = 1;
    config
}

/// Let the server accept connections to the database `name`, or refuse them and end the open ones.
async fn database_answers(name: &str, answers: bool) {
    let mut server = sqlx::PgConnection::connect(&admin_url())
        .await
        .expect("the database server can be reached");
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "alter database \"{name}\" with allow_connections {answers}"
    )))
    .execute(&mut server)
    .await
    .expect("the database is altered");
    if !answers {
        sqlx::query("select pg_terminate_backend(pid) from pg_stat_activity where datname = $1")
            .bind(name)
            .execute(&mut server)
            .await
            .expect("the open connections are ended");
    }
}

#[tokio::test]
async fn readiness_follows_the_bus_and_the_database_and_liveness_does_not() {
    let _bus = BUS.lock().await;
    let commands = provision().await;
    let fixture = TestDatabase::create().await.expect("a test database");
    let systemd = FakeSystemd::new();
    let (admin, bus) = (free_address(), free_address());
    let config = config(&fixture, &systemd, admin, format!("nats://{bus}"));
    let url = fixture.url();
    let name = url.rsplit('/').next().expect("a database name");

    let steps = async {
        // No broker yet: the service runs, says why it is not ready, and tries again.
        ready_is(admin, StatusCode::SERVICE_UNAVAILABLE, "bus: disconnected").await?;
        let first = broker(bus).await;
        ready_is(admin, StatusCode::OK, "").await?;
        // The broker goes away and comes back.
        first.abort();
        let _ = first.await;
        ready_is(admin, StatusCode::SERVICE_UNAVAILABLE, WRITE_DURABLE).await?;
        let second = broker(bus).await;
        ready_is(admin, StatusCode::OK, "").await?;
        // So does the database.
        database_answers(name, false).await;
        ready_is(admin, StatusCode::SERVICE_UNAVAILABLE, "").await?;
        database_answers(name, true).await;
        ready_is(admin, StatusCode::OK, "").await?;
        // A durable that is gone.
        let _ = commands.delete_consumer(WRITE_DURABLE).await;
        ready_is(admin, StatusCode::SERVICE_UNAVAILABLE, WRITE_DURABLE).await?;
        second.abort();
        Ok::<(), String>(())
    };
    let (seen, stopped) = run_configured(&config, &systemd, steps).await;

    assert_eq!(seen, Ok(()));
    assert!(stopped, "the service stops cleanly");
    fixture
        .cleanup()
        .await
        .expect("the test database is dropped");
}

#[tokio::test]
async fn a_message_that_the_bus_cannot_take_does_not_hold_the_later_ones() {
    let _bus = BUS.lock().await;
    provision().await;
    let fixture = TestDatabase::create().await.expect("a test database");
    let systemd = FakeSystemd::new();
    let admin = free_address();
    let config = config(&fixture, &systemd, admin, nats_url());
    let (large, small) = (Uuid::now_v7(), Uuid::now_v7());
    // The server takes at most 1 MiB.
    let text = "x".repeat(1_100_000);
    for (event_id, envelope) in [
        (
            large,
            serde_json::json!({ "event_id": large, "text": text }),
        ),
        (small, serde_json::json!({ "event_id": small })),
    ] {
        fixture
            .database
            .insert_event(&OutboxEvent {
                event_id,
                event_type: "notes.file.changed.v1",
                envelope: &envelope,
            })
            .await
            .expect("the message is queued");
    }

    let steps = async {
        let mut metrics = String::new();
        let mut published = 0_i64;
        for _ in 0..200 {
            published = sqlx::query_scalar(
                "select count(*) from notes.outbox where published_at is not null",
            )
            .fetch_one(fixture.pool())
            .await
            .expect("the outbox can be counted");
            if published > 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        if let Some((_, text)) = get(admin, "/metrics").await {
            metrics = text;
        }
        (published, metrics)
    };
    let ((published, metrics), _) = run_configured(&config, &systemd, steps).await;

    assert_eq!(published, 1, "the later message is published");
    assert!(
        metrics.contains(
            "# TYPE ratatoskr_notes_outbox_undeliverable gauge\n\
             ratatoskr_notes_outbox_undeliverable 1\n"
        ),
        "the operator sees the lost message: {metrics}"
    );
    fixture
        .cleanup()
        .await
        .expect("the test database is dropped");
}
