//! `GET /internal/connections/{connection_id}/files`: the index of every present file of a
//! connection, for `ratatoskr-sites`, its only caller (workspace change `add-site-publications`,
//! design D3).
//!
//! The route is under `/internal/`, as Knowledge serves `/internal/search`. It is on the domain
//! listener, which binds loopback, and it is not reached through Edge: Edge proxies only
//! `/v1/notes`. It reads no claim of Edge, because no user calls it. It also answers only a
//! loopback peer: any other peer, and a request whose peer is not known, gets exactly the answer of
//! an unknown route, so the route is not disclosed when the listener is bound wider by mistake.
//!
//! The query parameter `owner=<uuid>` names the user for whom the caller reads. A connection of
//! another owner answers exactly as one that does not exist, and neither is logged. A request
//! without `owner`, a value that is not a UUID, a repeated `owner` and an unknown parameter answer
//! `400` `notes.request.invalid`.
//!
//! The answer is `{"files": [...]}`, in the order of the paths. Each file has `path`, `revision`
//! (the notes-owned `BlobRef` of its current revision), `frontmatter` (an object, or `null`; of a
//! note whose frontmatter cannot be read it is `{"publish": false}`, so that no site shows it),
//! `tags`, `headings` (`level`, `heading`), `blocks`, `links` and `embeds`. Each link and embed has
//! `link`, `display_text`, `form` (`wiki` or `markdown`) and `target`: the vault path that the notes
//! resolver finds for it, or `null` when it is unresolved. The resolution is the one of the read
//! routes (workspace change `add-notes-vault-connections`).

use std::net::SocketAddr;

use axum::Json;
use axum::extract::rejection::{PathRejection, QueryRejection};
use axum::extract::{ConnectInfo, Path, Query, Request, State};
use axum::http::StatusCode;
use axum::middleware::Next;
use axum::response::{IntoResponse as _, Response};
use ratatoskr_notes_index::{Link, NoteIndex, Vault};
use ratatoskr_notes_persistence::IndexedRow;
use serde_json::{Value, json};
use uuid::Uuid;

use super::{ApiFault, ApiState};
use crate::systemd::SystemdBus;

/// Pass a request from a loopback peer to the route, and answer any other as an unknown route:
/// `404` with an empty body.
pub(super) async fn loopback_only(request: Request, next: Next) -> Response {
    let loopback = request
        .extensions()
        .get::<ConnectInfo<SocketAddr>>()
        .is_some_and(|ConnectInfo(peer)| peer.ip().to_canonical().is_loopback());
    if loopback {
        next.run(request).await
    } else {
        StatusCode::NOT_FOUND.into_response()
    }
}

/// The query of the index route.
#[derive(Debug, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct IndexQuery {
    /// The user for whom the caller reads.
    owner: Uuid,
}

/// `GET /internal/connections/{connection_id}/files?owner=<uuid>`. A connection that does not
/// exist, that failed or was removed, or that is not of the named owner, answers `404`
/// `notes.connection.not_found`.
pub(super) async fn list_indexed_files<B: SystemdBus>(
    State(state): State<ApiState<B>>,
    connection_id: Result<Path<Uuid>, PathRejection>,
    query: Result<Query<IndexQuery>, QueryRejection>,
) -> Result<Json<Value>, ApiFault> {
    let Path(connection_id) = connection_id.map_err(|_| ApiFault::NotFound)?;
    let Query(query) = query.map_err(|_| ApiFault::InvalidRequest)?;
    let rows = state
        .database
        .indexed_files(query.owner, connection_id)
        .await
        .map_err(|error| {
            tracing::error!(%error, %connection_id, "the index of a connection could not be read");
            ApiFault::Unavailable
        })?
        .ok_or(ApiFault::NotFound)?;
    let vault = Vault::new(rows.iter().map(|row| row.path.clone()));
    let files: Vec<Value> = rows.iter().map(|row| file_view(&vault, row)).collect();
    Ok(Json(json!({ "files": files })))
}

/// One file of the answer.
fn file_view(vault: &Vault, row: &IndexedRow) -> Value {
    // A Markdown note without an index is not UTF-8, or its index failed: its frontmatter is not
    // read either.
    let mut index: NoteIndex = row
        .note_index
        .clone()
        .and_then(|value| serde_json::from_value(value).ok())
        .unwrap_or_else(|| NoteIndex {
            frontmatter_invalid: row.media_type == "text/markdown",
            ..NoteIndex::default()
        });
    if index.frontmatter_invalid {
        // The note may say `publish: false`, so it must not become public.
        index.frontmatter = json!({ "publish": false }).as_object().cloned();
    }
    let links = |links: &[Link]| -> Vec<Value> {
        links
            .iter()
            .map(|link| {
                json!({
                    "link": link.link,
                    "display_text": link.display_text,
                    "form": link.form,
                    "target": vault.resolve(&row.path, link.linkpath(), link.form),
                })
            })
            .collect()
    };
    json!({
        "path": row.path,
        "revision": {
            "owner_service": "ratatoskr-notes",
            "digest": { "algorithm": "sha256", "hex": row.revision },
            "media_type": row.media_type,
            "length_bytes": row.length_bytes,
        },
        "frontmatter": index.frontmatter,
        "tags": index.tags,
        "headings": index.headings,
        "blocks": index.blocks,
        "links": links(&index.links),
        "embeds": links(&index.embeds),
    })
}
