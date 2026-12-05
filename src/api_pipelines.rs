//! HTTP surface of the pipeline engine.
//!
//! Task 4 owns the write trigger (`POST /pipelines/{slug}/run`); Task 5 will add the read-only
//! handlers to this same router (`GET /pipelines`, `/pipelines/{slug}`, `/pipelines/{slug}/runs`,
//! `/pipeline-runs/{id}`), so the route tree lives here rather than in `api.rs`.
//!
//! A manual request goes through `PipelineWorker::request` unchanged: trigger `manual` with no
//! caller-supplied key means a fresh `manual:<uuid>` id, and replaying a request never reuses a
//! run. Nothing is executed inline in the handler.

use axum::body::Bytes;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::post;
use axum::{Json, Router};
use serde_json::{json, Value};
use tracing::error;

use crate::api::{self, AppState};
use crate::db;

/// All pipeline routes. GET handlers can be merged here without touching `api.rs`.
pub fn router() -> Router<AppState> {
    Router::new().route("/pipelines/{slug}/run", post(run))
}

fn bad_request(code: &str) -> (StatusCode, Json<Value>) {
    api::json_status(StatusCode::BAD_REQUEST, &json!({ "error": code }))
}

fn not_found(code: &str) -> (StatusCode, Json<Value>) {
    api::json_status(StatusCode::NOT_FOUND, &json!({ "error": code }))
}

fn internal(error: &dyn std::fmt::Display) -> (StatusCode, Json<Value>) {
    error!("pipeline api: {error}");
    api::json_status(
        StatusCode::INTERNAL_SERVER_ERROR,
        &json!({ "error": error.to_string() }),
    )
}

/// Empty body means no input (`NULL` in `pipeline_runs.input`); any JSON other than an object is a
/// client error — the stage expects a JSON event in `EVENT_HUB_EVENT`, not a bare scalar.
fn parse_input(body: &Bytes) -> Result<Value, (StatusCode, Json<Value>)> {
    if body.is_empty() {
        return Ok(Value::Null);
    }
    match serde_json::from_slice::<Value>(body) {
        Ok(Value::Object(map)) => Ok(Value::Object(map)),
        Ok(_) => Err(bad_request("invalid_input")),
        Err(err) => {
            error!("pipeline api: invalid input JSON: {err}");
            Err(bad_request("invalid_input"))
        }
    }
}

/// `POST /pipelines/{slug}/run` → 202 `{"run_id": N}`; 404 for an absent or disabled pipeline.
async fn run(
    State(state): State<AppState>,
    Path(slug): Path<String>,
    body: Bytes,
) -> impl IntoResponse {
    let enabled = match db::pipelines::pipeline_enabled(&state.pool, &slug).await {
        Ok(enabled) => enabled,
        Err(err) => return internal(&err),
    };
    if !enabled {
        return not_found("pipeline_not_found");
    }

    let input = match parse_input(&body) {
        Ok(input) => input,
        Err(response) => return response,
    };

    let Some(worker) = state.pipeline_worker.as_deref() else {
        return api::json_status(
            StatusCode::SERVICE_UNAVAILABLE,
            &json!({ "error": "pipeline_worker_unavailable" }),
        );
    };

    match worker.request(&slug, "manual", input).await {
        Ok(run_id) => api::json_status(StatusCode::ACCEPTED, &json!({ "run_id": run_id })),
        Err(err) => internal(&err),
    }
}
