//! The write path helpers: an active `plugin` connection with write mode on, the commands that
//! Edge would publish, and a fake channel that sees the deliveries and acknowledges them.

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use http_body_util::BodyExt as _;
use ratatoskr_event_envelope::{
    CommandEnvelope, CommandPayload as _, EnvelopeSchemaVersion, ProducerName,
};
use ratatoskr_identifiers::{CommandId, EntityRef, Extensions, TenantRef, WireTimestamp};
use ratatoskr_notes::files::FileRecorder;
use ratatoskr_notes::writes::{Delivery, Handled, Outcome, Refusal, Writes};
use ratatoskr_notes_contracts::FileWriteRequested;
use serde_json::{Value, json};
use tower::ServiceExt as _;
use uuid::Uuid;

use crate::support::channel::{Channel, OWNER, change, entry, sha256};
use crate::support::{Answer, USER_HEADER, send_with};

/// A domain router, its blob store and the pending writes of one test database.
pub(crate) struct Writer {
    pub(crate) channel: Channel,
    pub(crate) writes: Writes,
}

/// One write command and the operation that Edge minted for it.
pub(crate) struct Command {
    pub(crate) operation_id: Uuid,
    pub(crate) envelope: CommandEnvelope,
}

impl Writer {
    pub(crate) async fn new() -> Self {
        let channel = Channel::new().await;
        let writes = Writes::new(FileRecorder::new(
            channel.fixture.database.clone(),
            channel.blobs.clone(),
        ));
        Self { channel, writes }
    }

    /// An active `plugin` connection of `owner` whose vault holds `files`, with write mode on.
    pub(crate) async fn vault_of(&self, owner: Uuid, files: &[(&str, &[u8])]) -> Uuid {
        let connection = self
            .channel
            .plugin_connection(owner, &format!("vault-{}", Uuid::now_v7().simple()))
            .await;
        for (_, bytes) in files {
            if !bytes.is_empty() {
                self.keep(owner, connection, bytes).await;
            }
        }
        let entries: Vec<Value> = files
            .iter()
            .map(|(path, bytes)| entry(path, bytes))
            .collect();
        let applied = self
            .channel
            .device_call_as(owner, connection, "manifest", json!({ "entries": entries }))
            .await;
        assert_eq!(
            applied.body["needed_sha256"],
            json!([]),
            "{:?}",
            applied.body
        );
        self.set_write_mode(connection, "on").await;
        connection
    }

    /// Let `connection_id` of `owner` name `bytes`: an upload of the device for up to one chunk of
    /// 64 KiB, and for larger bytes the blob store and the row that a finished upload writes.
    pub(crate) async fn keep(&self, owner: Uuid, connection_id: Uuid, bytes: &[u8]) {
        if bytes.len() <= 65_536 {
            self.channel.hold(owner, connection_id, bytes).await;
            return;
        }
        let scratch = tempfile::NamedTempFile::new().expect("a scratch file");
        std::fs::write(scratch.path(), bytes).expect("the scratch file is written");
        let stored = self
            .channel
            .blobs
            .store_file(scratch.path())
            .expect("the blob is stored");
        self.channel
            .fixture
            .database
            .record_connection_blob(connection_id, &stored.digest, stored.length)
            .await
            .expect("the blob is registered");
    }

    /// [`Self::vault_of`] for [`OWNER`].
    pub(crate) async fn vault(&self, files: &[(&str, &[u8])]) -> Uuid {
        self.vault_of(OWNER, files).await
    }

    /// Set the write mode of a connection directly in its row.
    pub(crate) async fn set_write_mode(&self, connection_id: Uuid, mode: &str) {
        sqlx::query("update notes.connections set write_mode = $2 where connection_id = $1")
            .bind(connection_id)
            .bind(mode)
            .execute(self.channel.fixture.pool())
            .await
            .expect("the write mode is set");
    }

    /// The device of [`OWNER`] reports that `path` of `connection_id` has `bytes` now.
    pub(crate) async fn vault_change(&self, connection_id: Uuid, path: &str, bytes: &[u8]) {
        self.keep(OWNER, connection_id, bytes).await;
        let committed: i64 = sqlx::query_scalar(
            "select device_sequence from notes.connections where connection_id = $1",
        )
        .bind(connection_id)
        .fetch_one(self.channel.fixture.pool())
        .await
        .expect("the connection exists");
        let next = u64::try_from(committed).expect("a sequence") + 1;
        let answer = self
            .channel
            .batch(
                OWNER,
                connection_id,
                vec![change(next, "updated", path, bytes)],
            )
            .await;
        assert_eq!(answer.status, StatusCode::OK, "{:?}", answer.body);
    }

    /// Upload `bytes` for `connection_id` of [`OWNER`] and return their notes-owned `BlobRef`.
    pub(crate) async fn stage(&self, connection_id: Uuid, bytes: &[u8]) -> Value {
        self.stage_for(OWNER, connection_id, bytes, "text/markdown")
            .await
    }

    /// Upload `bytes` of `media_type` for `connection_id` of `owner`.
    pub(crate) async fn stage_for(
        &self,
        owner: Uuid,
        connection_id: Uuid,
        bytes: &[u8],
        media_type: &str,
    ) -> Value {
        self.keep(owner, connection_id, bytes).await;
        blob_ref(bytes, media_type)
    }

    /// Hand `command` to the write path.
    pub(crate) async fn send(&self, command: &Command) -> Handled {
        self.writes
            .handle(&command.envelope)
            .await
            .expect("the command is handled")
    }

    /// The writes that the channel of `connection_id` delivers now.
    pub(crate) async fn deliveries(&self, connection_id: Uuid) -> Vec<Delivery> {
        self.writes
            .deliveries(connection_id)
            .await
            .expect("the deliveries can be read")
    }

    /// The channel acknowledges `delivery` with the hash of its content.
    pub(crate) async fn acknowledge(&self, connection_id: Uuid, delivery: &Delivery) {
        let revision = delivery.content_hash.clone().or(delivery.base_hash.clone());
        let acknowledged = self
            .writes
            .acknowledge(connection_id, delivery.write_id, revision.as_deref())
            .await
            .expect("the acknowledgement is recorded");
        assert!(acknowledged, "a delivered write is acknowledged");
    }

    /// The channel refuses `delivery`.
    pub(crate) async fn refuse(&self, connection_id: Uuid, delivery: &Delivery, refusal: Refusal) {
        let refused = self
            .writes
            .refuse(connection_id, delivery.write_id, refusal)
            .await
            .expect("the refusal is recorded");
        assert!(refused, "a delivered write is refused");
    }

    /// The outcome of the write of `command`.
    pub(crate) async fn outcome(&self, command: &Command) -> Option<Outcome> {
        self.writes
            .outcome(command.operation_id)
            .await
            .expect("the outcome can be read")
    }

    /// The current revision of the present file at `path` of `connection_id`.
    pub(crate) async fn current(&self, connection_id: Uuid, path: &str) -> Option<String> {
        sqlx::query_scalar(
            "select revision from notes.files
             where connection_id = $1 and path = $2 and state = 'present'",
        )
        .bind(connection_id)
        .bind(path)
        .fetch_optional(self.channel.fixture.pool())
        .await
        .expect("the files can be read")
    }

    /// The revisions that the `notes.file.changed.v1` events of `connection_id` name, in order.
    pub(crate) async fn changed(&self, connection_id: Uuid) -> Vec<String> {
        self.channel
            .changes(connection_id)
            .await
            .iter()
            .map(|change| change["revision"].as_str().unwrap_or_default().to_owned())
            .collect()
    }

    pub(crate) async fn cleanup(self) {
        self.channel.cleanup().await;
    }
}

/// The notes-owned `BlobRef` of `bytes`.
pub(crate) fn blob_ref(bytes: &[u8], media_type: &str) -> Value {
    json!({
        "owner_service": "ratatoskr-notes",
        "digest": { "algorithm": "sha256", "hex": sha256(bytes) },
        "media_type": media_type,
        "length_bytes": bytes.len(),
    })
}

/// The command of `operation` for `connection_id` of `owner`, from `origin`, with the
/// idempotency key `key`.
pub(crate) fn command_with(
    owner: Uuid,
    connection_id: Uuid,
    origin: &str,
    key: &str,
    operation: &Value,
) -> Command {
    let operation_id = Uuid::now_v7();
    let reference = format!("operation:{operation_id}");
    let payload = json!({
        "operation_id": operation_id,
        "idempotency_key": { "algorithm": "sha256", "hex": sha256(key.as_bytes()) },
        "connection_id": connection_id,
        "origin": origin,
        "operation": operation,
    });
    let payload = payload
        .as_object()
        .cloned()
        .expect("the payload is a JSON object");
    let envelope = CommandEnvelope {
        command_id: CommandId(Uuid::now_v7()),
        command_type: FileWriteRequested::command_type(),
        // A fixed instant: notes reads no time from a write command.
        issued_at: WireTimestamp::parse("2026-10-15T00:00:00Z").expect("a timestamp"),
        producer: ProducerName::parse("ratatoskr-platform").expect("a producer"),
        aggregate_id: EntityRef::parse(&reference).expect("an aggregate"),
        correlation_id: EntityRef::parse(&reference).expect("a correlation"),
        causation_id: None,
        tenant_id: Some(TenantRef::parse(&format!("user:{owner}")).expect("a tenant")),
        schema_version: EnvelopeSchemaVersion::CURRENT,
        payload,
        extensions: Extensions::new(),
    };
    Command {
        operation_id,
        envelope,
    }
}

/// The command of `operation` for `connection_id` of [`OWNER`] from `platform`, with a key of its
/// own.
pub(crate) fn command(connection_id: Uuid, operation: &Value) -> Command {
    command_with(
        OWNER,
        connection_id,
        "platform",
        &Uuid::now_v7().to_string(),
        operation,
    )
}

/// `update` of `path` on `base` with the content `blob`.
pub(crate) fn update(path: &str, base: &str, blob: &Value) -> Value {
    json!({ "update": { "path": path, "base_hash": base, "blob": blob } })
}

/// `create` of `path` with the content `blob`.
pub(crate) fn create(path: &str, blob: &Value) -> Value {
    json!({ "create": { "path": path, "blob": blob } })
}

/// The claim that Edge mints for the kind of the session of a request without a device.
pub(crate) const SESSION_KIND_HEADER: &str = "x-ratatoskr-session-kind";

/// The claim that Edge mints for a site owner session: the site that asked, `site:<site id>`.
pub(crate) const ORIGIN_HEADER: &str = "x-ratatoskr-origin";

/// The claims of a browser session of the owner.
fn browser() -> [(&'static str, String); 1] {
    [(SESSION_KIND_HEADER, "browser".to_owned())]
}

impl Writer {
    /// A JSON request from a browser session of `owner` to a route of `connection_id`.
    pub(crate) async fn session_call(
        &self,
        owner: Uuid,
        connection_id: Uuid,
        route: &str,
        body: Value,
    ) -> Answer {
        self.claims_call(owner, connection_id, route, &browser(), body)
            .await
    }

    /// A JSON request with the session `claims` of `owner` to a route of `connection_id`.
    pub(crate) async fn claims_call(
        &self,
        owner: Uuid,
        connection_id: Uuid,
        route: &str,
        claims: &[(&str, String)],
        body: Value,
    ) -> Answer {
        send_with(
            &self.channel.router,
            Method::POST,
            &format!("/v1/notes/connections/{connection_id}/{route}"),
            owner,
            claims,
            Some(body),
        )
        .await
    }

    /// Upload `bytes` from a browser session of `owner` to `connection_id` in one chunk. Returns
    /// the answers of the open, the chunk and the finalize.
    pub(crate) async fn session_upload(
        &self,
        owner: Uuid,
        connection_id: Uuid,
        bytes: &[u8],
    ) -> [Answer; 3] {
        self.claims_upload(owner, connection_id, &browser(), 65_536, bytes)
            .await
    }

    /// Upload `bytes` with the session `claims` of `owner` to `connection_id` in one chunk of a
    /// declared `chunk_size`. Returns the answers of the open, the chunk and the finalize.
    pub(crate) async fn claims_upload(
        &self,
        owner: Uuid,
        connection_id: Uuid,
        claims: &[(&str, String)],
        chunk_size: u32,
        bytes: &[u8],
    ) -> [Answer; 3] {
        let opened = self
            .claims_call(
                owner,
                connection_id,
                "blobs",
                claims,
                json!({
                    "declared_size_bytes": bytes.len(),
                    "media_type": "text/markdown",
                    "digest": { "algorithm": "sha256", "hex": sha256(bytes) },
                    "chunk_size_bytes": chunk_size,
                }),
            )
            .await;
        let token = opened.body["resumption_token"]
            .as_str()
            .unwrap_or("rst_00000000000000000000000000")
            .to_owned();
        let mut request = Request::builder()
            .method(Method::PUT)
            .uri(format!(
                "/v1/notes/connections/{connection_id}/blobs/{token}/chunks/0"
            ))
            .header(USER_HEADER, owner.to_string())
            .header("content-type", "application/octet-stream");
        for (name, value) in claims {
            request = request.header(*name, value);
        }
        let response = self
            .channel
            .router
            .clone()
            .oneshot(request.body(Body::from(bytes.to_vec())).expect("a request"))
            .await
            .expect("the router answers");
        let status = response.status();
        let body = response
            .into_body()
            .collect()
            .await
            .expect("a body")
            .to_bytes();
        let chunk = Answer {
            status,
            body: serde_json::from_slice(&body).unwrap_or(Value::Null),
        };
        let finalized = self
            .claims_call(
                owner,
                connection_id,
                &format!("blobs/{token}/finalize"),
                claims,
                json!({ "resumption_token": token }),
            )
            .await;
        [opened, chunk, finalized]
    }

    /// Whether `connection_id` may name the bytes with the SHA-256 `digest` in a write.
    pub(crate) async fn registered(&self, connection_id: Uuid, digest: &str) -> bool {
        sqlx::query_scalar(
            "select exists (select 1 from notes.connection_blobs
                            where connection_id = $1 and revision = $2)",
        )
        .bind(connection_id)
        .bind(digest)
        .fetch_one(self.channel.fixture.pool())
        .await
        .expect("the blobs can be read")
    }
}

impl Writer {
    /// The payloads of the reports of the operation `operation_id`, in order.
    pub(crate) async fn reports(&self, operation_id: Uuid) -> Vec<Value> {
        sqlx::query_scalar(
            "select payload -> 'payload' from notes.outbox
             where subject = 'evt.platform.operation.reported.v1'
               and payload -> 'payload' ->> 'operation_id' = $1
             order by position",
        )
        .bind(operation_id.to_string())
        .fetch_all(self.channel.fixture.pool())
        .await
        .expect("the outbox can be read")
    }

    /// `GET /v1/notes/conflicts/{conflict_id}` for `owner`.
    pub(crate) async fn conflict(&self, owner: Uuid, conflict_id: &str) -> Answer {
        crate::support::send(
            &self.channel.router,
            Method::GET,
            &format!("/v1/notes/conflicts/{conflict_id}"),
            owner,
            None,
        )
        .await
    }
}

impl Writer {
    /// The payloads of the events `event_type` of `connection_id`, in order.
    pub(crate) async fn events_of(&self, connection_id: Uuid, event_type: &str) -> Vec<Value> {
        sqlx::query_scalar(
            "select payload -> 'payload' from notes.outbox
             where subject = 'evt.' || $2
               and payload -> 'payload' ->> 'connection_id' = $1
             order by position",
        )
        .bind(connection_id.to_string())
        .bind(event_type)
        .fetch_all(self.channel.fixture.pool())
        .await
        .expect("the outbox can be read")
    }

    /// The whole outbox rows of the events `event_type`, as text.
    pub(crate) async fn outbox_text(&self, event_type: &str) -> Vec<String> {
        sqlx::query_scalar(
            "select payload::text from notes.outbox where subject = 'evt.' || $1 order by position",
        )
        .bind(event_type)
        .fetch_all(self.channel.fixture.pool())
        .await
        .expect("the outbox can be read")
    }
}

/// `resolve_conflict` of `conflict_id` with `choice`.
pub(crate) fn resolve(conflict_id: &str, choice: &str) -> Value {
    json!({ "resolve_conflict": { "conflict_id": conflict_id, "choice": choice } })
}

impl Writer {
    /// `PUT /v1/notes/connections/{id}/write-mode` from a browser session of `owner`, with the
    /// body `{"write_mode": mode}` and an operation that Edge minted. Returns the operation and the
    /// answer.
    pub(crate) async fn put_write_mode(
        &self,
        owner: Uuid,
        connection_id: Uuid,
        mode: &str,
    ) -> (Uuid, Answer) {
        let operation_id = Uuid::now_v7();
        let request = Request::builder()
            .method(Method::PUT)
            .uri(format!("/v1/notes/connections/{connection_id}/write-mode"))
            .header(USER_HEADER, owner.to_string())
            .header(SESSION_KIND_HEADER, "browser")
            .header(crate::support::OPERATION_HEADER, operation_id.to_string())
            .header("content-type", "application/json")
            .body(Body::from(json!({ "write_mode": mode }).to_string()))
            .expect("a request");
        let response = self
            .channel
            .router
            .clone()
            .oneshot(request)
            .await
            .expect("the router answers");
        let status = response.status();
        let body = response
            .into_body()
            .collect()
            .await
            .expect("a body")
            .to_bytes();
        let answer = Answer {
            status,
            body: serde_json::from_slice(&body).unwrap_or(Value::Null),
        };
        (operation_id, answer)
    }

    /// The terminal report of the operation `operation_id` once there is one, or `Value::Null`
    /// after 10 seconds.
    pub(crate) async fn terminal(&self, operation_id: Uuid) -> Value {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        loop {
            let ended = self.reports(operation_id).await.into_iter().find(|report| {
                matches!(
                    report["status"].as_str(),
                    Some("succeeded" | "partially_succeeded" | "failed")
                )
            });
            if let Some(ended) = ended {
                return ended;
            }
            if std::time::Instant::now() >= deadline {
                return Value::Null;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    }

    /// The write mode of a connection, as its row holds it.
    pub(crate) async fn write_mode(&self, connection_id: Uuid) -> String {
        sqlx::query_scalar("select write_mode from notes.connections where connection_id = $1")
            .bind(connection_id)
            .fetch_one(self.channel.fixture.pool())
            .await
            .expect("the connection exists")
    }
}
