//! The operator plane: liveness, readiness, metrics and version, on the operator listener only.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use axum::Router;
use axum::extract::State;
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::get;
use metrics_exporter_prometheus::PrometheusHandle;
use ratatoskr_notes_persistence::Database;
use ratatoskr_service_runtime::{ComponentState, Readiness};

/// The facts that readiness is computed from.
#[derive(Debug)]
pub struct RuntimeState {
    database: Database,
    /// The supervised tasks and the first connection to the bus.
    tasks: Readiness,
    started: AtomicBool,
    stopping: AtomicBool,
}

impl RuntimeState {
    /// A state that is not ready until [`RuntimeState::mark_started`], and then only while every
    /// component of `tasks` is ready.
    #[must_use]
    pub const fn new(database: Database, tasks: Readiness) -> Self {
        Self {
            database,
            tasks,
            started: AtomicBool::new(false),
            stopping: AtomicBool::new(false),
        }
    }

    /// Both listeners are bound; readiness may answer 200.
    pub fn mark_started(&self) {
        self.started.store(true, Ordering::SeqCst);
    }

    /// A stop signal arrived; readiness answers 503 from now on.
    pub fn mark_stopping(&self) {
        self.stopping.store(true, Ordering::SeqCst);
    }
}

#[derive(Clone)]
struct AdminState {
    runtime: Arc<RuntimeState>,
    metrics: PrometheusHandle,
}

/// The admin router. It is served only on the operator listener, never on the domain listener.
pub fn admin_router(runtime: Arc<RuntimeState>, metrics: PrometheusHandle) -> Router {
    Router::new()
        .route("/health/live", get(live))
        .route("/health/ready", get(ready))
        .route("/metrics", get(render_metrics))
        .route("/version", get(version))
        .with_state(AdminState { runtime, metrics })
}

async fn live() -> StatusCode {
    StatusCode::OK
}

/// 200 only after startup completed, before the stop signal, while every supervised task is ready and
/// while the database answers. The body of a 503 names each component that is down, with its fixed
/// reason, one on each line.
async fn ready(State(state): State<AdminState>) -> (StatusCode, String) {
    let runtime = &state.runtime;
    if runtime.started.load(Ordering::SeqCst)
        && !runtime.stopping.load(Ordering::SeqCst)
        && runtime.tasks.is_ready()
        && runtime.database.ping().await.is_ok()
    {
        return (StatusCode::OK, String::new());
    }
    let mut down = String::new();
    for (name, component) in runtime.tasks.components() {
        if let ComponentState::Down(reason) = component {
            down.push_str(&name);
            down.push_str(": ");
            down.push_str(reason);
            down.push('\n');
        }
    }
    (StatusCode::SERVICE_UNAVAILABLE, down)
}

/// The recorded metrics, and the outbox messages that will never be published.
async fn render_metrics(State(state): State<AdminState>) -> impl IntoResponse {
    let mut output = state.metrics.render();
    match state.runtime.database.undeliverable_events().await {
        Ok(count) => {
            output.push_str("# TYPE ratatoskr_notes_outbox_undeliverable gauge\n");
            output.push_str("ratatoskr_notes_outbox_undeliverable ");
            output.push_str(&count.to_string());
            output.push('\n');
        }
        // No line is better than a wrong number.
        Err(error) => tracing::warn!(%error, "the outbox could not be counted"),
    }
    output
}

async fn version() -> &'static str {
    env!("CARGO_PKG_VERSION")
}
