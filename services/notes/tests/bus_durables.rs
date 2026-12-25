//! The durable of the write consumer (workspace change `add-notes-write-back`, task 4.1).
//!
//! Edge creates `ratatoskr_notes_write_requests` on the command stream; notes never creates it.
//! The consumer looks the durable up by its name and verifies its filter, its ack wait and its
//! delivery limit. Any other value, or no durable at all, keeps the service not ready. The consumer hands each command
//! of the durable to the write path and acknowledges it after the write path took it.

#![allow(
    clippy::expect_used,
    reason = "test assertions read the answers of the broker that they set up"
)]

mod support;

use std::sync::Arc;
use std::time::Duration;

use async_nats::jetstream::consumer::{AckPolicy, DeliverPolicy, ReplayPolicy, pull};
use async_nats::jetstream::{self, stream};
use axum::body::Body;
use axum::http::{Request, StatusCode};
use metrics_exporter_prometheus::PrometheusBuilder;
use ratatoskr_notes::admin::{RuntimeState, admin_router};
use ratatoskr_notes::blobs::BlobStore;
use ratatoskr_notes::bus::{self, BusSettings};
use ratatoskr_notes::files::FileRecorder;
use ratatoskr_notes::writes::Outcome;
use ratatoskr_notes::writes::{
    COMMAND_STREAM, Handled, WRITE_DURABLE, WRITE_FILTER, WriteCommands, Writes, write_consumer,
};
use ratatoskr_notes_persistence::Database;
use ratatoskr_notes_persistence::test_support::TestDatabase;
use ratatoskr_service_runtime::{Backoff, Readiness, Supervisor};
use tokio_util::sync::CancellationToken;
use tower::ServiceExt as _;

use crate::support::channel::sha256;
use crate::support::writes::{Writer, command, update};

/// Where the test reaches a NATS server with `JetStream`. `NOTES_TEST_NATS_URL` overrides it; CI
/// starts a server there.
#[expect(
    clippy::disallowed_methods,
    reason = "a test-only location of a scratch NATS server, not a setting of the service"
)]
fn nats_url() -> String {
    std::env::var("NOTES_TEST_NATS_URL").unwrap_or_else(|_| "nats://127.0.0.1:4222".to_owned())
}

/// The durable as Edge provisions it: the `standard` row of Platform's `DOMAIN_CONSUMERS`.
fn durable(filter: &str, ack_wait: Duration) -> pull::Config {
    pull::Config {
        durable_name: Some(WRITE_DURABLE.to_owned()),
        filter_subject: filter.to_owned(),
        ack_policy: AckPolicy::Explicit,
        deliver_policy: DeliverPolicy::All,
        ack_wait,
        max_deliver: -1,
        replay_policy: ReplayPolicy::Instant,
        ..pull::Config::default()
    }
}

/// Replace the durable with `config`, or remove it when `config` is `None`.
async fn provision(stream: &stream::Stream, config: Option<pull::Config>) {
    let _ = stream.delete_consumer(WRITE_DURABLE).await;
    if let Some(config) = config {
        stream
            .create_consumer(config)
            .await
            .expect("the test durable is created");
    }
}

/// The tests of this file change the one durable of the broker, one at a time.
static BUS: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// The settings of the scratch broker.
fn settings() -> BusSettings {
    BusSettings {
        url: nats_url(),
        nkey_seed_path: None,
    }
}

/// The write path of `fixture`, with a blob store that no test reads.
fn writes_of(fixture: &TestDatabase) -> Writes {
    let root = std::env::temp_dir().join(format!("notes-bus-{}", uuid::Uuid::now_v7().simple()));
    Writes::new(FileRecorder::new(
        fixture.database.clone(),
        BlobStore::new(root),
    ))
}

/// The status of `/health/ready` of `runtime`.
async fn readiness(runtime: &Arc<RuntimeState>) -> StatusCode {
    let metrics = PrometheusBuilder::new().build_recorder().handle();
    admin_router(Arc::clone(runtime), metrics)
        .oneshot(
            Request::get("/health/ready")
                .body(Body::empty())
                .expect("a request"),
        )
        .await
        .expect("the admin router answers")
        .status()
}

/// The consumer of the write commands with `writes`, as the service supervises it, and what its
/// readiness makes of it. A failed attempt starts again soon.
async fn consume(database: &Database, writes: Writes) -> (Supervisor, Arc<RuntimeState>) {
    let states = Readiness::new();
    let runtime = Arc::new(RuntimeState::new(database.clone(), states.clone()));
    runtime.mark_started();
    let client = bus::connect(&settings())
        .await
        .expect("the test NATS server can be reached");
    let mut tasks = Supervisor::new(states, CancellationToken::new())
        .with_restart(Backoff::fixed(Duration::from_millis(100)));
    tasks.spawn_consumer(client, write_consumer(), WriteCommands::new(writes));
    (tasks, runtime)
}

/// Stop the consumer as a stop of the service does.
async fn stop(tasks: Supervisor) {
    tasks
        .drain(Duration::from_secs(10))
        .await
        .expect("the consumer finishes its command");
}

/// Whether `/health/ready` of `runtime` answers `status` within 10 s, and still does after some
/// more attempts of the consumer.
async fn settles_at(runtime: &Arc<RuntimeState>, status: StatusCode) -> bool {
    for _ in 0..100 {
        if readiness(runtime).await == status {
            tokio::time::sleep(Duration::from_millis(500)).await;
            return readiness(runtime).await == status;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    false
}

#[tokio::test]
async fn verifies_write_request_durable() {
    let fixture = TestDatabase::create().await.expect("a test database");
    let client = async_nats::connect(nats_url())
        .await
        .expect("the test NATS server can be reached");
    let context = jetstream::new(client);
    let stream = context
        .get_or_create_stream(stream::Config {
            name: COMMAND_STREAM.to_owned(),
            subjects: vec!["cmd.>".to_owned()],
            ..Default::default()
        })
        .await
        .expect("the command stream exists");
    let _bus = BUS.lock().await;
    let standard = Duration::from_secs(30);
    let down = StatusCode::SERVICE_UNAVAILABLE;

    provision(&stream, None).await;
    let (tasks, runtime) = consume(&fixture.database, writes_of(&fixture)).await;
    let missing = settles_at(&runtime, down).await;

    let other = durable("cmd.notes.file.other_requested.v1", standard);
    provision(&stream, Some(other)).await;
    let other_filter = settles_at(&runtime, down).await;

    provision(&stream, Some(durable(WRITE_FILTER, Duration::from_mins(1)))).await;
    let other_wait = settles_at(&runtime, down).await;

    let limited = pull::Config {
        max_deliver: 5,
        ..durable(WRITE_FILTER, standard)
    };
    provision(&stream, Some(limited)).await;
    let other_limit = settles_at(&runtime, down).await;

    provision(&stream, Some(durable(WRITE_FILTER, standard))).await;
    let provisioned = settles_at(&runtime, StatusCode::OK).await;

    provision(&stream, Some(durable(WRITE_FILTER, Duration::from_secs(5)))).await;
    let changed = settles_at(&runtime, down).await;
    stop(tasks).await;

    assert_eq!(WRITE_DURABLE, "ratatoskr_notes_write_requests");
    assert_eq!(WRITE_FILTER, "cmd.notes.file.write_requested.v1");
    assert!(missing, "a missing durable is refused");
    assert!(other_filter, "another filter is refused");
    assert!(other_wait, "another ack wait is refused");
    assert!(other_limit, "a delivery limit is refused");
    assert!(provisioned, "the durable of Edge is accepted");
    assert!(changed, "a durable that was replaced later is refused");

    provision(&stream, None).await;
    fixture
        .cleanup()
        .await
        .expect("the test database is dropped");
}

#[tokio::test]
async fn delivers_each_command_to_the_write_path() {
    let writer = Writer::new().await;
    let base = b"# Plan\n\nIn the vault.\n";
    let mine = b"# Plan\n\nSent through the bus.\n";
    let connection = writer.vault(&[("Plan.md", base)]).await;
    let blob = writer.stage(connection, mine).await;
    let write = command(connection, &update("Plan.md", &sha256(base), &blob));
    let client = async_nats::connect(nats_url())
        .await
        .expect("the test NATS server can be reached");
    let context = jetstream::new(client);
    let stream = context
        .get_or_create_stream(stream::Config {
            name: COMMAND_STREAM.to_owned(),
            subjects: vec!["cmd.>".to_owned()],
            ..Default::default()
        })
        .await
        .expect("the command stream exists");
    let _bus = BUS.lock().await;
    stream.purge().await.expect("the command stream is emptied");
    provision(
        &stream,
        Some(durable(WRITE_FILTER, Duration::from_secs(30))),
    )
    .await;
    context
        .publish(
            WRITE_FILTER,
            serde_json::to_vec(&write.envelope)
                .expect("the command is JSON")
                .into(),
        )
        .await
        .expect("the command is published")
        .await
        .expect("the command is stored");
    let database = &writer.channel.fixture.database;
    let (tasks, _) = consume(database, writer.writes.clone()).await;

    let mut outcome = None;
    for _ in 0..100 {
        outcome = writer.outcome(&write).await;
        if outcome.is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let mut info = stream
        .get_consumer::<pull::Config>(WRITE_DURABLE)
        .await
        .expect("the durable exists");
    let mut acknowledged = false;
    for _ in 0..50 {
        let state = info.info().await.expect("the durable can be read");
        if state.num_ack_pending == 0 && state.num_pending == 0 {
            acknowledged = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    stop(tasks).await;
    let delivered = writer.deliveries(connection).await;

    assert_eq!(outcome, Some(Outcome::Pending), "the command is queued");
    assert_eq!(
        delivered.iter().map(|d| d.operation_id).collect::<Vec<_>>(),
        vec![write.operation_id]
    );
    assert!(
        acknowledged,
        "the message is acknowledged after the write is queued"
    );
    assert!(matches!(
        writer.writes.handle(&write.envelope).await,
        Ok(Handled::Repeated { .. })
    ));

    provision(&stream, None).await;
    writer.cleanup().await;
}

/// How many times the durable delivered a message, or `None` when it cannot be read.
async fn deliveries_of(durable: &mut jetstream::consumer::Consumer<pull::Config>) -> Option<u64> {
    durable
        .info()
        .await
        .ok()
        .map(|info| info.delivered.consumer_sequence)
}

#[tokio::test]
async fn a_failed_write_is_delivered_again() {
    let writer = Writer::new().await;
    let base = b"# Plan\n\nIn the vault.\n";
    let mine = b"# Plan\n\nSent while the database fails.\n";
    let connection = writer.vault(&[("Plan.md", base)]).await;
    let blob = writer.stage(connection, mine).await;
    let write = command(connection, &update("Plan.md", &sha256(base), &blob));
    let client = async_nats::connect(nats_url())
        .await
        .expect("the test NATS server can be reached");
    let context = jetstream::new(client);
    let stream = context
        .get_or_create_stream(stream::Config {
            name: COMMAND_STREAM.to_owned(),
            subjects: vec!["cmd.>".to_owned()],
            ..Default::default()
        })
        .await
        .expect("the command stream exists");
    let _bus = BUS.lock().await;
    stream.purge().await.expect("the command stream is emptied");
    provision(
        &stream,
        Some(durable(WRITE_FILTER, Duration::from_secs(30))),
    )
    .await;
    let mut durable = stream
        .get_consumer::<pull::Config>(WRITE_DURABLE)
        .await
        .expect("the durable exists");
    context
        .publish(
            WRITE_FILTER,
            serde_json::to_vec(&write.envelope)
                .expect("the command is JSON")
                .into(),
        )
        .await
        .expect("the command is published")
        .await
        .expect("the command is stored");

    // The write path fails while its table is away. Nothing between the rename and the restore
    // can panic, so the table always comes back before an assertion runs.
    let pool = writer.channel.fixture.pool();
    sqlx::query("alter table notes.writes rename to writes_away")
        .execute(pool)
        .await
        .expect("the table is renamed");
    let database = &writer.channel.fixture.database;
    let (tasks, _) = consume(database, writer.writes.clone()).await;
    // A second delivery proves that the first one failed and was answered with a nak.
    let mut redelivered = false;
    for _ in 0..150 {
        if deliveries_of(&mut durable)
            .await
            .is_some_and(|count| count >= 2)
        {
            redelivered = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let restored = sqlx::query("alter table notes.writes_away rename to writes")
        .execute(pool)
        .await;

    let mut outcome = None;
    for _ in 0..150 {
        outcome = writer.outcome(&write).await;
        if outcome.is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    stop(tasks).await;

    assert!(restored.is_ok(), "the table is back: {restored:?}");
    assert!(
        redelivered,
        "the failed command is delivered again within 15 s, by its nak and not the ack wait"
    );
    assert_eq!(
        outcome,
        Some(Outcome::Pending),
        "a later delivery queues the write"
    );

    provision(&stream, None).await;
    writer.cleanup().await;
}

#[tokio::test]
async fn a_panic_in_one_write_does_not_stop_the_consumer() {
    let writer = Writer::new().await;
    let a = b"# A\n";
    let base = b"# Plan\n\nIn the vault.\n";
    let mine = b"# Plan\n\nSent through the bus after a defect.\n";
    let broken = writer.vault(&[("A.md", a), ("Index.md", b"[[A]]\n")]).await;
    let other = writer.vault(&[("Plan.md", base)]).await;
    let blob = writer.stage(other, mine).await;
    let rename = command(
        broken,
        &serde_json::json!({ "rename": { "path": "A.md", "base_hash": sha256(a), "target_path": "B.md" } }),
    );
    let write = command(other, &update("Plan.md", &sha256(base), &blob));
    let client = async_nats::connect(nats_url())
        .await
        .expect("the test NATS server can be reached");
    let context = jetstream::new(client);
    let stream = context
        .get_or_create_stream(stream::Config {
            name: COMMAND_STREAM.to_owned(),
            subjects: vec!["cmd.>".to_owned()],
            ..Default::default()
        })
        .await
        .expect("the command stream exists");
    let _bus = BUS.lock().await;
    stream.purge().await.expect("the command stream is emptied");
    provision(
        &stream,
        Some(durable(WRITE_FILTER, Duration::from_secs(30))),
    )
    .await;
    for command in [&rename, &write] {
        context
            .publish(
                WRITE_FILTER,
                serde_json::to_vec(&command.envelope)
                    .expect("the command is JSON")
                    .into(),
            )
            .await
            .expect("the command is published")
            .await
            .expect("the command is stored");
    }
    let defective = writer.writes.clone().with_panic_in_plan("A.md");
    let database = &writer.channel.fixture.database;
    let (tasks, runtime) = consume(database, defective).await;

    let mut outcome = None;
    for _ in 0..100 {
        outcome = writer.outcome(&write).await;
        if outcome.is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let ready_while_running = readiness(&runtime).await;
    let reports = writer.reports(rename.operation_id).await;
    // Past the delay of a nak: a terminated message is not delivered again.
    tokio::time::sleep(Duration::from_secs(6)).await;
    let mut info = stream
        .get_consumer::<pull::Config>(WRITE_DURABLE)
        .await
        .expect("the durable exists");
    let delivered = deliveries_of(&mut info).await;
    stop(tasks).await;

    assert_eq!(
        outcome,
        Some(Outcome::Pending),
        "the write of another connection lands after a write that panicked"
    );
    assert_eq!(
        ready_while_running,
        StatusCode::OK,
        "the consumer still runs"
    );
    assert_eq!(
        delivered,
        Some(2),
        "each message is delivered once: the one that panicked is terminated"
    );
    assert_eq!(
        reports
            .last()
            .map(|report| (report["status"].clone(), report["error"]["code"].clone())),
        Some((
            serde_json::json!("failed"),
            serde_json::json!("notes.write.internal")
        )),
        "the write that panicked fails its operation: {reports:?}"
    );
    assert_eq!(
        readiness(&runtime).await,
        StatusCode::SERVICE_UNAVAILABLE,
        "the service is not ready once the consumer ended"
    );

    provision(&stream, None).await;
    writer.cleanup().await;
}

#[tokio::test]
async fn a_panic_after_the_commit_gives_no_second_end() {
    let writer = Writer::new().await;
    let base = b"# Plan\n\nIn the vault.\n";
    let mine = b"# Plan\n\nCommitted, then the write path panicked.\n";
    let connection = writer.vault(&[("Plan.md", base)]).await;
    let blob = writer.stage(connection, mine).await;
    let write = command(connection, &update("Plan.md", &sha256(base), &blob));
    let client = async_nats::connect(nats_url())
        .await
        .expect("the test NATS server can be reached");
    let context = jetstream::new(client);
    let stream = context
        .get_or_create_stream(stream::Config {
            name: COMMAND_STREAM.to_owned(),
            subjects: vec!["cmd.>".to_owned()],
            ..Default::default()
        })
        .await
        .expect("the command stream exists");
    let _bus = BUS.lock().await;
    stream.purge().await.expect("the command stream is emptied");
    provision(
        &stream,
        Some(durable(WRITE_FILTER, Duration::from_secs(30))),
    )
    .await;
    context
        .publish(
            WRITE_FILTER,
            serde_json::to_vec(&write.envelope)
                .expect("the command is JSON")
                .into(),
        )
        .await
        .expect("the command is published")
        .await
        .expect("the command is stored");
    let defective = writer.writes.clone().with_panic_after_commit("Plan.md");
    let database = &writer.channel.fixture.database;
    let (tasks, runtime) = consume(database, defective).await;

    let mut settled = false;
    let mut info = stream
        .get_consumer::<pull::Config>(WRITE_DURABLE)
        .await
        .expect("the durable exists");
    for _ in 0..100 {
        let state = info.info().await.expect("the durable can be read");
        if state.delivered.consumer_sequence >= 1 && state.num_ack_pending == 0 {
            settled = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let ended: Vec<serde_json::Value> = writer
        .reports(write.operation_id)
        .await
        .into_iter()
        .filter(|report| matches!(report["status"].as_str(), Some("failed" | "succeeded")))
        .collect();
    let delivered = writer.deliveries(connection).await;
    stop(tasks).await;

    assert!(settled, "the message is settled");
    assert_eq!(
        ended,
        Vec::<serde_json::Value>::new(),
        "the write was committed, so its operation gets no failure"
    );
    assert_eq!(
        delivered.iter().map(|d| d.operation_id).collect::<Vec<_>>(),
        vec![write.operation_id],
        "the committed write goes on to its channel"
    );
    assert_eq!(
        readiness(&runtime).await,
        StatusCode::SERVICE_UNAVAILABLE,
        "the service is not ready once the consumer ended"
    );

    provision(&stream, None).await;
    writer.cleanup().await;
}
