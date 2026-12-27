//! `POST /internal/library/restatements`: an unchanged file is published again, for an item that its
//! owner brought back to the library.

#![allow(
    clippy::expect_used,
    clippy::indexing_slicing,
    reason = "test assertions read the events and the answers they wait for"
)]

mod support;

use axum::Router;
use axum::body::Body;
use axum::extract::ConnectInfo;
use axum::http::{Method, Request, StatusCode};
use http_body_util::BodyExt as _;
use ratatoskr_event_envelope::EventEnvelope;
use ratatoskr_notes_contracts::{FileChangeKind, FileChanged};
use serde_json::{Value, json};
use tower::ServiceExt as _;
use uuid::Uuid;

use crate::support::channel::{Channel, OTHER_OWNER, OWNER, sha256};
use crate::support::writes::Writer;
use crate::support::{free_address, run_service, send, send_tcp};

const ROUTE: &str = "/internal/library/restatements";

/// A loopback peer, as Edge is.
const EDGE: &str = "127.0.0.1:50000";

const NOTE: &[u8] = b"# Garden\n\nWater the plants.\n";

fn request_for(owner: Uuid, file_id: Uuid) -> Value {
    json!({ "owner": owner, "family": "note", "source_id": file_id })
}

/// The status and the body of `POST` [`ROUTE`] from `peer`, or from a peer that is not known.
async fn post(router: &Router, peer: Option<&str>, body: &Value) -> (StatusCode, Vec<u8>) {
    let mut request = Request::post(ROUTE)
        .header("content-type", "application/json")
        .body(Body::from(body.to_string()))
        .expect("a request");
    if let Some(peer) = peer {
        let address: std::net::SocketAddr = peer.parse().expect("a peer address");
        request.extensions_mut().insert(ConnectInfo(address));
    }
    let response = router
        .clone()
        .oneshot(request)
        .await
        .expect("the router answers");
    let status = response.status();
    let body = response.into_body().collect().await.expect("a body");
    (status, body.to_bytes().to_vec())
}

async fn restate(router: &Router, owner: Uuid, file_id: Uuid) -> (StatusCode, Value) {
    let (status, body) = post(router, Some(EDGE), &request_for(owner, file_id)).await;
    (status, serde_json::from_slice(&body).expect("JSON"))
}

fn stated() -> (StatusCode, Value) {
    (StatusCode::OK, json!({ "state": "stated" }))
}

fn unavailable() -> (StatusCode, Value) {
    (StatusCode::OK, json!({ "state": "unavailable" }))
}

/// A vault that holds [`NOTE`] at `Garden/Plan.md`, with the ids of the connection and the file.
async fn vault() -> (Writer, Uuid, Uuid) {
    let writer = Writer::new().await;
    let connection = writer.vault(&[("Garden/Plan.md", NOTE)]).await;
    let file_id = sqlx::query_scalar("select file_id from notes.files where connection_id = $1")
        .bind(connection)
        .fetch_one(writer.channel.fixture.pool())
        .await
        .expect("the file");
    (writer, connection, file_id)
}

/// Every file event of the outbox in order, each with its payload.
async fn events(channel: &Channel) -> Vec<(EventEnvelope, FileChanged)> {
    let rows: Vec<Value> = sqlx::query_scalar(
        "select payload from notes.outbox where subject = 'evt.notes.file.changed.v1'
         order by position",
    )
    .fetch_all(channel.fixture.pool())
    .await
    .expect("the outbox can be read");
    rows.into_iter()
        .map(|row| {
            let envelope =
                EventEnvelope::from_json(row.to_string().as_bytes()).expect("an envelope");
            let payload = envelope.payload_as().expect("a file change");
            (envelope, payload)
        })
        .collect()
}

async fn set_state(channel: &Channel, connection_id: Uuid, state: &str) {
    sqlx::query("update notes.connections set state = $2 where connection_id = $1")
        .bind(connection_id)
        .bind(state)
        .execute(channel.fixture.pool())
        .await
        .expect("the state is set");
}

#[tokio::test]
async fn unchanged_file_is_published_again_each_time() {
    let (writer, connection, file_id) = vault().await;
    let channel = &writer.channel;
    let (first_envelope, first) = events(channel).await.remove(0);

    for expected in [2, 3] {
        let before = Uuid::now_v7();
        assert_eq!(restate(&channel.router, OWNER, file_id).await, stated());

        let mut published = events(channel).await;
        assert_eq!(published.len(), expected);
        let (envelope, change) = published.pop().expect("an event");
        assert_eq!(change.change_kind, FileChangeKind::Updated);
        assert_eq!(change.connection_sequence, expected as u64);
        let as_first = FileChanged {
            change_kind: first.change_kind,
            connection_sequence: first.connection_sequence,
            ..change
        };
        assert_eq!(as_first, first, "the facts of the present revision");
        assert_eq!(envelope.event_type, first_envelope.event_type);
        assert_eq!(envelope.aggregate_id, first_envelope.aggregate_id);
        assert_eq!(envelope.tenant_id, first_envelope.tenant_id);
        assert_eq!(envelope.event_id.0.get_version_num(), 7);
        assert!(envelope.event_id.0 > before, "the event id is made now");
    }
    assert_eq!(channel.revisions(connection).await, 1, "no new revision");
    writer.cleanup().await;
}

#[tokio::test]
async fn restated_file_gets_the_next_number_of_its_connection() {
    let (writer, connection, file_id) = vault().await;
    let channel = &writer.channel;
    for (path, bytes) in [("Garden/Seeds.md", b"Seeds"), ("Garden/Tools.md", b"Tools")] {
        writer.vault_change(connection, path, bytes).await;
    }
    let before = events(channel).await;
    let highest = before.iter().map(|(_, change)| change.connection_sequence);
    let highest = highest.max().expect("the events of the files");
    assert!(before[0].1.connection_sequence < highest, "others changed");

    assert_eq!(restate(&channel.router, OWNER, file_id).await, stated());

    let (_, change) = events(channel).await.pop().expect("an event");
    assert_eq!(change.file_id, before[0].1.file_id);
    assert_eq!(change.connection_sequence, highest + 1);
    writer.cleanup().await;
}

#[tokio::test]
async fn unknown_foreign_and_deleted_files_look_the_same() {
    let (writer, connection, file_id) = vault().await;
    let channel = &writer.channel;

    let unknown = restate(&channel.router, OWNER, Uuid::now_v7()).await;
    assert_eq!(unknown.0, StatusCode::NOT_FOUND);
    assert_eq!(unknown.1["code"], "notes.library.source_not_found");
    assert_eq!(
        restate(&channel.router, OTHER_OWNER, file_id).await,
        unknown
    );

    for state in ["removed", "failed"] {
        set_state(channel, connection, state).await;
        assert_eq!(
            restate(&channel.router, OWNER, file_id).await,
            unknown,
            "{state}"
        );
    }
    set_state(channel, connection, "active").await;
    let deleted = channel
        .batch(
            OWNER,
            connection,
            vec![json!({ "sequence": 1, "kind": "deleted", "path": "Garden/Plan.md" })],
        )
        .await;
    assert_eq!(deleted.status, StatusCode::OK, "{:?}", deleted.body);
    assert_eq!(restate(&channel.router, OWNER, file_id).await, unknown);

    assert_eq!(events(channel).await.len(), 2, "created and deleted only");
    writer.cleanup().await;
}

#[tokio::test]
async fn excluded_file_is_not_published() {
    let (writer, connection, file_id) = vault().await;
    let channel = &writer.channel;
    let answer = send(
        &channel.router,
        Method::PUT,
        &format!("/v1/notes/connections/{connection}/excluded-folders"),
        OWNER,
        Some(json!({ "excluded_folders": ["garden"] })),
    )
    .await;
    assert_eq!(answer.status, StatusCode::OK, "{:?}", answer.body);
    let before = events(channel).await.len();

    assert_eq!(
        restate(&channel.router, OWNER, file_id).await,
        unavailable()
    );

    assert_eq!(events(channel).await.len(), before);
    writer.cleanup().await;
}

#[tokio::test]
async fn file_that_the_recorder_would_not_publish_is_unavailable() {
    let (writer, connection, file_id) = vault().await;
    let channel = &writer.channel;

    set_state(channel, connection, "login_expired").await;
    assert_eq!(
        restate(&channel.router, OWNER, file_id).await,
        unavailable()
    );
    set_state(channel, connection, "active").await;

    let router = ratatoskr_notes::api::domain_router(channel.state().with_max_file_bytes(1));
    assert_eq!(
        restate(&router, OWNER, file_id).await,
        unavailable(),
        "a file over the size limit"
    );

    let blob = channel.blobs.path_of(&sha256(NOTE)).expect("a blob path");
    std::fs::remove_file(blob).expect("the blob is removed");
    assert_eq!(
        restate(&channel.router, OWNER, file_id).await,
        unavailable(),
        "an event never names bytes that are not on disk"
    );
    assert_eq!(events(channel).await.len(), 1);
    writer.cleanup().await;
}

#[tokio::test]
async fn wrong_body_is_refused() {
    let channel = Channel::new().await;
    let id = Uuid::now_v7();
    for body in [
        json!({ "owner": OWNER, "family": "repository", "source_id": id }),
        json!({ "owner": OWNER, "family": "note", "source_id": "Garden/Plan.md" }),
        json!({ "owner": OWNER, "family": "note" }),
        json!({ "owner": OWNER, "family": "note", "source_id": id, "more": 1 }),
    ] {
        let (status, answer) = post(&channel.router, Some(EDGE), &body).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
        let answer: Value = serde_json::from_slice(&answer).expect("an error envelope");
        assert_eq!(answer["code"], "notes.library.invalid_request");
    }
    channel.cleanup().await;
}

#[tokio::test]
async fn another_peer_gets_an_unknown_route() {
    let (writer, _, file_id) = vault().await;
    let body = request_for(OWNER, file_id);
    for peer in [Some("192.0.2.10:50000"), Some("[2001:db8::1]:50000"), None] {
        assert_eq!(
            post(&writer.channel.router, peer, &body).await,
            (StatusCode::NOT_FOUND, Vec::new()),
            "{peer:?}"
        );
    }
    assert_eq!(events(&writer.channel).await.len(), 1);
    writer.cleanup().await;
}

#[tokio::test]
async fn the_service_answers_a_caller_on_its_host() {
    let (writer, _, file_id) = vault().await;
    let api = free_address();
    let body = Some(request_for(OWNER, file_id));
    let request = send_tcp(api, Method::POST, ROUTE, OWNER, body);
    let (answer, stopped) = run_service(
        &writer.channel.fixture,
        &writer.channel.systemd,
        request,
        api,
    )
    .await;
    assert!(stopped, "serve stops without a failure");
    assert_eq!((answer.status, answer.body), stated());
    writer.cleanup().await;
}

#[tokio::test]
async fn failed_database_can_be_tried_again() {
    let (writer, _, file_id) = vault().await;
    writer.channel.fixture.database.close().await;

    let (status, answer) = restate(&writer.channel.router, OWNER, file_id).await;

    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(answer["retryable"], true);
    writer.cleanup().await;
}
