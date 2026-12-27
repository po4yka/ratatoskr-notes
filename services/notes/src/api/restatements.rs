//! `POST /internal/library/restatements`: publishes one unchanged file again, after its owner
//! brought the deleted item back to the library. Edge is its only caller,
//! after it told Knowledge that the item returns. Knowledge only consumes the event.
//!
//! The route is on the domain listener behind [`super::internal::loopback_only`], as the index route
//! of [`super::internal`] is, and Edge does not proxy it. It reads no claim: the body names the
//! owner.

use axum::Json;
use axum::extract::State;
use axum::extract::rejection::JsonRejection;
use serde_json::{Value, json};
use uuid::Uuid;

use super::{ApiFault, ApiState};
use crate::restatement::Restatement;
use crate::systemd::SystemdBus;

/// The families of sources that this service owns.
#[derive(Debug, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
enum Family {
    /// A file of a vault.
    Note,
}

/// The body of the route.
#[derive(Debug, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct RestatementRequest {
    owner: Uuid,
    #[serde(rename = "family")]
    _family: Family,
    /// The file.
    source_id: Uuid,
}

/// `POST /internal/library/restatements`. A file that does not exist, that left the vault or that
/// is not of the named owner answers `404` `notes.library.source_not_found`.
pub(super) async fn restate<B: SystemdBus>(
    State(state): State<ApiState<B>>,
    body: Result<Json<RestatementRequest>, JsonRejection>,
) -> Result<Json<Value>, ApiFault> {
    let Json(request) = body.map_err(|_| ApiFault::InvalidRestatement)?;
    let restatement = state
        .recorder()
        .restate(request.owner, request.source_id)
        .await
        .map_err(|error| {
            tracing::error!(%error, file_id = %request.source_id, "a file could not be published again");
            ApiFault::Unavailable
        })?;
    let state = match restatement {
        Restatement::Stated => "stated",
        Restatement::Unavailable => "unavailable",
        Restatement::NotFound => return Err(ApiFault::SourceNotFound),
    };
    Ok(Json(json!({ "state": state })))
}
