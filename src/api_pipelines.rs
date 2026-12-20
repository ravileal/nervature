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
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, Method};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::Deserialize;
use serde_json::{json, Value};
use tracing::error;

use crate::api::{self, AppState};
use crate::db;
use crate::pipelines::public_input;

/// All pipeline read/approval routes. The write trigger lives in [`run_router`] so `api.rs` can
/// attach the fail-closed token layer to that route alone.
pub fn router() -> Router<AppState> {
    Router::new()
        .route("/pipelines", get(list))
        .route("/pipelines/{slug}", get(show))
        .route("/pipelines/{slug}/runs", get(list_runs))
        .route("/pipeline-runs/{id}", get(run_detail))
        .route("/pipeline-queue", get(pipeline_queue))
        .route("/pipeline-runs/{id}/approve", post(approve))
        .route("/pipeline-runs/{id}/reject", post(reject))
}

/// Write trigger isolated in its own router: `POST /pipelines/{slug}/run` requires the configured
/// `x-mesh-token` (fail closed). Keeping it apart avoids an auth layer over the read routes.
pub fn run_router() -> Router<AppState> {
    Router::new()
        .route("/pipelines/{slug}/run", post(run))
        .route("/pipeline-runs/{id}/cancel", post(cancel_run))
}

async fn approve(
    State(state): State<AppState>,
    Path(id): Path<i64>,
    headers: HeaderMap,
    uri: axum::http::Uri,
) -> (StatusCode, Json<Value>) {
    let path_q = uri.path_and_query().map(|p| p.as_str().to_string()).unwrap_or_else(|| format!("/pipeline-runs/{id}/approve"));
    if let Some(resp) = crate::api::ensure_local_or_proxy_to_leader(&state, &headers, Method::POST, &path_q, &axum::body::Bytes::new()).await {
        return resp;
    }
    match db::pipelines::approve_waiting_step(&state.pool, id).await {
        Ok(true) => {
            if let Some(worker) = &state.pipeline_worker {
                worker.notify();
            }
            (StatusCode::OK, Json(json!({"ok": true, "run_id": id, "action": "approved"})))
        }
        Ok(false) => not_found("no_waiting_step"),
        Err(err) => internal(&err),
    }
}

async fn reject(
    State(state): State<AppState>,
    Path(id): Path<i64>,
    headers: HeaderMap,
    uri: axum::http::Uri,
) -> (StatusCode, Json<Value>) {
    let path_q = uri.path_and_query().map(|p| p.as_str().to_string()).unwrap_or_else(|| format!("/pipeline-runs/{id}/reject"));
    if let Some(resp) = crate::api::ensure_local_or_proxy_to_leader(&state, &headers, Method::POST, &path_q, &axum::body::Bytes::new()).await {
        return resp;
    }
    match db::pipelines::reject_waiting_step(&state.pool, id, "rejected").await {
        Ok(true) => {
            if let Some(worker) = &state.pipeline_worker {
                worker.notify();
            }
            (StatusCode::OK, Json(json!({"ok": true, "run_id": id, "action": "rejected"})))
        }
        Ok(false) => not_found("no_waiting_step"),
        Err(err) => internal(&err),
    }
}

async fn cancel_run(
    State(state): State<AppState>,
    Path(id): Path<i64>,
    headers: HeaderMap,
    uri: axum::http::Uri,
) -> (StatusCode, Json<Value>) {
    let path_q = uri
        .path_and_query()
        .map(|p| p.as_str().to_string())
        .unwrap_or_else(|| format!("/pipeline-runs/{id}/cancel"));
    if let Some(resp) = crate::api::ensure_local_or_proxy_to_leader(
        &state,
        &headers,
        Method::POST,
        &path_q,
        &axum::body::Bytes::new(),
    )
    .await
    {
        return resp;
    }

    match db::pipeline_queue::request_cancel(&state.pool, id).await {
        Ok((db::pipeline_queue::CancelOutcome::NotFound, _)) => {
            not_found("pipeline_run_not_found")
        }
        Ok((db::pipeline_queue::CancelOutcome::AlreadyCancelled, _)) => api::json_status(
            StatusCode::OK,
            &json!({"run_id": id, "status": "cancelled", "cancel_requested": true}),
        ),
        Ok((db::pipeline_queue::CancelOutcome::CancelledImmediate, ev)) => {
            if let Some(ev) = ev { state.pipeline_events.publish(ev); }
            if let Some(worker) = &state.pipeline_worker {
                worker.signal_cancel(id);
            }
            api::json_status(
                StatusCode::ACCEPTED,
                &json!({"run_id": id, "status": "cancelled", "cancel_requested": true}),
            )
        }
        Ok((db::pipeline_queue::CancelOutcome::Requested, _)) => {
            if let Some(worker) = &state.pipeline_worker {
                worker.signal_cancel(id);
            }
            let status = db::pipelines::get_run(&state.pool, id)
                .await
                .ok()
                .flatten()
                .map(|r| r.status)
                .unwrap_or_else(|| "running".to_string());
            api::json_status(
                StatusCode::ACCEPTED,
                &json!({"run_id": id, "status": status, "cancel_requested": true}),
            )
        }
        Ok((db::pipeline_queue::CancelOutcome::Conflict(status), _)) if status == "cancelled" => {
            api::json_status(
                StatusCode::OK,
                &json!({"run_id": id, "status": "cancelled", "cancel_requested": true}),
            )
        }
        Ok((db::pipeline_queue::CancelOutcome::Conflict(status), _)) => api::json_status(
            StatusCode::CONFLICT,
            &json!({
                "error": "run_not_cancellable",
                "run_id": id,
                "status": status,
                "cancel_requested": false
            }),
        ),
        Err(err) => internal(&err),
    }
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

/// Read handlers never leak a SQL message: callers get a stable code, the log keeps the detail.
fn read_internal(code: &str, error: &dyn std::fmt::Display) -> (StatusCode, Json<Value>) {
    error!("pipeline api: {code}: {error}");
    api::json_status(StatusCode::INTERNAL_SERVER_ERROR, &json!({ "error": code }))
}

// ---------------------------------------------------------------------------------------------
// Read-only views. `StageConfig`/`OutputSink` already derive `Serialize`, so stages are rendered
// from the normalized config the worker reads, not from a second shape defined here.
// ---------------------------------------------------------------------------------------------

fn json_value(text: &str) -> Value {
    serde_json::from_str(text).unwrap_or_else(|_| Value::String(text.to_string()))
}

fn stored_json(text: Option<&str>) -> Value {
    text.map(json_value).unwrap_or(Value::Null)
}

fn pipeline_json(pipeline: &db::pipelines::Pipeline) -> Value {
    json!({
        "slug": pipeline.slug,
        "name": pipeline.name,
        "description": pipeline.description,
        "stages": pipeline.stages,
        "enabled": pipeline.enabled != 0,
    })
}

/// A run summary always omits `steps` and the internal `pipeline_id`: M2b reads the summary from
/// `/runs` and the full tree only from `/pipeline-runs/{id}`.
fn run_json(run: &db::pipelines::Run) -> Value {
    json!({
        "id": run.id,
        "pipeline_slug": run.pipeline_slug,
        "trigger": run.trigger,
        "trigger_key": run.trigger_key,
        "status": run.status,
        // The persisted body carries `__nrv_inputs` for the worker; the read API never exposes it.
        "input": public_input(&stored_json(run.input.as_deref())),
        "error": run.error,
        "created_at": run.created_at,
        "started_at": run.started_at,
        "finished_at": run.finished_at,
        "commit": run.commit,
        "environment": run.environment,
        "waiting_reason": run.waiting_reason,
        "blocked_on": stored_json(run.blocked_on.as_deref()),
        "cancel_requested": run.cancel_requested,
    })
}

fn attempt_json(attempt: &db::pipelines::StepAttempt) -> Value {
    json!({
        "id": attempt.id,
        "step_id": attempt.step_id,
        "attempt": attempt.attempt,
        "exit_code": attempt.exit_code,
        "output": stored_json(attempt.output.as_deref()),
        "error": attempt.error,
        "ms": attempt.ms,
        "telemetry": stored_json(attempt.telemetry.as_deref()),
        "created_at": attempt.created_at,
    })
}

fn step_json(step: &db::pipelines::Step) -> Value {
    json!({
        "id": step.id,
        "idx": step.idx,
        "name": step.name,
        "command": step.command,
        "status": step.status,
        "attempt_count": step.attempts,
        "exit_code": step.exit_code,
        "output": stored_json(step.output.as_deref()),
        "error": step.error,
        "telemetry": stored_json(step.telemetry.as_deref()),
        "progress": stored_json(step.progress.as_deref()),
        "created_at": step.created_at,
        "started_at": step.started_at,
        "finished_at": step.finished_at,
        "timeout_ms": step.timeout_ms,
        "docker": step.docker,
        "env": step.env,
        "outputs": step.outputs,
        "max_attempts": step.max_attempts,
        "backoff_ms": step.backoff_ms,
        "attempts": step.attempts_rows.iter().map(attempt_json).collect::<Vec<_>>(),
    })
}

// ---------------------------------------------------------------------------------------------
// GET handlers.
// ---------------------------------------------------------------------------------------------

/// `GET /pipelines` → all rows in reconcile order, including disabled ones.
async fn list(State(state): State<AppState>) -> impl IntoResponse {
    match db::pipelines::list_pipelines(&state.pool).await {
        Ok(pipelines) => api::json_status(
            StatusCode::OK,
            &pipelines.iter().map(pipeline_json).collect::<Vec<_>>(),
        ),
        Err(err) => read_internal("pipeline_db_error", &err),
    }
}

/// `GET /pipelines/{slug}` → one pipeline or 404. Disabled is readable (it is still in the list).
async fn show(State(state): State<AppState>, Path(slug): Path<String>) -> impl IntoResponse {
    match db::pipelines::get_pipeline(&state.pool, &slug).await {
        Ok(Some(pipeline)) => api::json_status(StatusCode::OK, &pipeline_json(&pipeline)),
        Ok(None) => not_found("pipeline_not_found"),
        Err(err) => read_internal("pipeline_db_error", &err),
    }
}

#[derive(Debug, Deserialize)]
struct RunsQuery {
    /// Kept as text so junk can be rejected with the repo's `{"error":"snake_code"}` shape
    /// instead of axum's plain-text query rejection.
    limite: Option<String>,
}

fn parse_limit(raw: Option<String>) -> Result<i64, (StatusCode, Json<Value>)> {
    match raw {
        None => Ok(50),
        Some(text) => text
            .parse::<i64>()
            .map(|limit| limit.clamp(1, 1000))
            .map_err(|_| bad_request("invalid_limit")),
    }
}

/// `GET /pipelines/{slug}/runs?limite=50` → summaries, newest first. An unknown slug is 404;
/// a known pipeline with no runs returns `[]`.
async fn list_runs(
    State(state): State<AppState>,
    Path(slug): Path<String>,
    Query(query): Query<RunsQuery>,
) -> impl IntoResponse {
    let limit = match parse_limit(query.limite) {
        Ok(limit) => limit,
        Err(response) => return response,
    };
    match db::pipelines::get_pipeline(&state.pool, &slug).await {
        Ok(None) => return not_found("pipeline_not_found"),
        Ok(Some(_)) => {}
        Err(err) => return read_internal("pipeline_db_error", &err),
    }
    match db::pipelines::list_runs(&state.pool, &slug, limit).await {
        Ok(runs) => api::json_status(
            StatusCode::OK,
            &runs.iter().map(run_json).collect::<Vec<_>>(),
        ),
        Err(err) => read_internal("pipeline_db_error", &err),
    }
}

/// `GET /pipeline-runs/{id}` → run + steps ordered by `idx` + their attempts ordered by number.
async fn run_detail(State(state): State<AppState>, Path(id): Path<String>) -> impl IntoResponse {
    let id = match id.parse::<i64>() {
        Ok(id) => id,
        Err(_) => return bad_request("invalid_run_id"),
    };
    match db::pipelines::get_run_detail(&state.pool, id).await {
        Ok(Some(detail)) => api::json_status(
            StatusCode::OK,
            &json!({
                "run": run_json(&detail.run),
                "steps": detail.steps.iter().map(step_json).collect::<Vec<_>>(),
            }),
        ),
        Ok(None) => not_found("pipeline_run_not_found"),
        Err(err) => read_internal("pipeline_db_error", &err),
    }
}

// ---------------------------------------------------------------------------------------------
// GET /pipeline-queue (spec 53): thin read-only aggregation for the queue view.
// ---------------------------------------------------------------------------------------------

/// One declared pipeline with its persisted queue config: `service`/`stack`/`locks`/`depends_on`
/// come from `Pipeline.queue`, the canonical copy written by boot reconcile. Locks pass through
/// `pipeline_queue::normalize_locks` (the single normalization owner) so even a manually edited
/// row reports the same normalized names the scheduler uses.
fn queue_pipeline_json(pipeline: &db::pipelines::Pipeline) -> Value {
    json!({
        "slug": pipeline.slug,
        "service": pipeline.queue.service,
        "stack": pipeline.queue.stack,
        "locks": crate::pipeline_queue::normalize_locks(&pipeline.queue.locks),
        "depends_on": pipeline.queue.depends_on,
    })
}

/// Queue-view run summary: the contract keys `nrv pipeline queue` / MCP `pipelines.queue` read.
/// `blocked_on` keeps the run-detail convention (parsed JSON, raw-string fallback, null when
/// absent) and the persisted `input` never leaks into the view.
fn queue_run_json(run: &db::pipelines::Run) -> Value {
    json!({
        "id": run.id,
        "pipeline": run.pipeline_slug,
        "status": run.status,
        "commit": run.commit,
        "environment": run.environment,
        "waiting_reason": run.waiting_reason,
        "blocked_on": stored_json(run.blocked_on.as_deref()),
    })
}

fn queue_lock_json(lock: &db::pipeline_queue::LockRow) -> Value {
    json!({
        "resource": lock.resource,
        "run_id": lock.run_id,
        "pipeline": lock.pipeline,
        "expires_at": lock.expires_at,
        "renewed_at": lock.renewed_at,
    })
}

/// `GET /pipeline-queue` → `{pipelines, runs, locks}`: every declared pipeline (id order) with
/// its queue config, every non-terminal run (`queued|waiting_dependencies|waiting_lock|running|
/// waiting`, id order) and the current locks (resource order). Read-only: no token (writes are
/// the fail-closed routes), no state change, no secret in the payload.
async fn pipeline_queue(State(state): State<AppState>) -> impl IntoResponse {
    let pipelines = match db::pipelines::list_pipelines(&state.pool).await {
        Ok(pipelines) => pipelines,
        Err(err) => return read_internal("pipeline_db_error", &err),
    };
    let runs = match db::pipelines::list_active_runs(&state.pool).await {
        Ok(runs) => runs,
        Err(err) => return read_internal("pipeline_db_error", &err),
    };
    let locks = match db::pipeline_queue::list_locks(&state.pool).await {
        Ok(locks) => locks,
        Err(err) => return read_internal("pipeline_db_error", &err),
    };
    api::json_status(
        StatusCode::OK,
        &json!({
            "pipelines": pipelines.iter().map(queue_pipeline_json).collect::<Vec<_>>(),
            "runs": runs.iter().map(queue_run_json).collect::<Vec<_>>(),
            "locks": locks.iter().map(queue_lock_json).collect::<Vec<_>>(),
        }),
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

fn expand_matrix(input: &Value) -> Option<Vec<Value>> {
    let matrix = input.get("matrix")?.as_object()?;
    if matrix.is_empty() {
        return None;
    }
    let mut keys: Vec<String> = matrix.keys().cloned().collect();
    keys.sort();
    let mut combos: Vec<serde_json::Map<String, Value>> = vec![serde_json::Map::new()];
    for key in &keys {
        let values = matrix.get(key).and_then(|v| v.as_array())?;
        if values.is_empty() {
            return Some(Vec::new());
        }
        let mut next = Vec::new();
        for combo in &combos {
            for value in values {
                let mut c = combo.clone();
                c.insert(key.clone(), value.clone());
                next.push(c);
            }
        }
        combos = next;
    }
    let base = input.as_object().cloned().unwrap_or_default();
    Some(
        combos
            .into_iter()
            .enumerate()
            .map(|(i, params)| {
                let mut obj = base.clone();
                obj.insert("params".to_string(), Value::Object(params));
                obj.insert("matrix_index".to_string(), json!(i));
                Value::Object(obj)
            })
            .collect(),
    )
}

/// `POST /pipelines/{slug}/run` → 202 `{"run_id": N}`; 404 for an absent or disabled pipeline.
/// When `input.matrix` is an object of key -> array, enqueues one run per cartesian combination.
///
/// Boundary: this route is not `/nerv/run`, so it does not revalidate `input.inputs` against the
/// manifest. Only `/nerv/run`, after validating the manifest, may write the reserved
/// `__nrv_inputs` key that authorizes `EVENT_HUB_INPUT_*`; the direct route strips it, so a caller
/// that forges the metadata still gets its input in `EVENT_HUB_EVENT` only. The route requires the
/// fail-closed `x-mesh-token`, but the token alone must not grant the injection contract.
async fn run(
    State(state): State<AppState>,
    headers: HeaderMap,
    uri: axum::http::Uri,
    Path(slug): Path<String>,
    body: Bytes,
) -> impl IntoResponse {
    if let Some(proxied) = crate::api::ensure_local_or_proxy_to_leader(
        &state,
        &headers,
        Method::POST,
        uri.path_and_query().map(|pq| pq.as_str()).unwrap_or(uri.path()),
        &body,
    )
    .await
    {
        return proxied;
    }
    let enabled = match db::pipelines::pipeline_enabled(&state.pool, &slug).await {
        Ok(enabled) => enabled,
        Err(err) => return internal(&err),
    };
    if !enabled {
        return not_found("pipeline_not_found");
    }

    // Queue dependency graph validation (spec 45): reject missing/disabled/cycle with a named 400.
    match db::pipelines::queue_entries(&state.pool).await {
        Ok(entries) => {
            if let Err(err) = crate::pipeline_queue::validate_dependency_graph(&entries) {
                return bad_request(&err.to_string());
            }
        }
        Err(err) => return internal(&err),
    }

    let input = match parse_input(&body) {
        Ok(input) => input,
        Err(response) => return response,
    };
    // Only `/nerv/run`, after revalidating the manifest, may record the declaration metadata that
    // authorizes `EVENT_HUB_INPUT_*`. Rejecting the whole body would break arbitrary input on this
    // route, so the reserved key is stripped here and the input stays in `EVENT_HUB_EVENT`.
    let input = public_input(&input);

    let Some(worker) = state.pipeline_worker.as_deref() else {
        return api::json_status(
            StatusCode::SERVICE_UNAVAILABLE,
            &json!({ "error": "pipeline_worker_unavailable" }),
        );
    };

    // Resolve pinned commit once at request time (spec 47). Single owner: pipeline_queue.
    // Invalid explicit commit => 400 named. URL+ref intended but resolution fails => 502 named.
    // No resolvable URL/ref => NULL (worker resolves once at claim).
    let executor_source = match db::pipelines::executor_source_for_pipeline(
        &state.pool,
        match db::pipelines::get_pipeline(&state.pool, &slug).await {
            Ok(Some(p)) => p.id,
            Ok(None) => return not_found("pipeline_not_found"),
            Err(err) => return internal(&err),
        },
    )
    .await
    {
        Ok(src) => src,
        Err(err) => return internal(&err),
    };
    let input_for_resolve = input.clone();
    let source_for_resolve = executor_source.clone();
    let pinned_commit = match tokio::task::spawn_blocking(move || {
        crate::pipeline_queue::resolve_commit_for_request(
            &input_for_resolve,
            source_for_resolve.as_ref(),
        )
    })
    .await
    {
        Ok(Ok(commit)) => commit,
        Ok(Err(err)) if err.starts_with(crate::pipeline_queue::ERR_INVALID_COMMIT) => {
            return bad_request(&err);
        }
        Ok(Err(err)) if err.starts_with(crate::pipeline_queue::ERR_COMMIT_RESOLUTION_FAILED) => {
            return api::json_status(StatusCode::BAD_GATEWAY, &json!({"error": err}));
        }
        Ok(Err(err)) => return internal(&err),
        Err(err) => return internal(&err),
    };

    if let Some(expanded) = expand_matrix(&input) {
        let mut run_ids = Vec::new();
        for item in expanded {
            match worker.request_with_commit(&slug, "manual", item, Default::default(), pinned_commit.clone()).await {
                Ok(run_id) => run_ids.push(run_id),
                Err(err) => return internal(&err),
            }
        }
        return api::json_status(StatusCode::ACCEPTED, &json!({"run_ids": run_ids, "count": run_ids.len()}));
    }

    match worker.request_with_commit(&slug, "manual", input, Default::default(), pinned_commit).await {
        Ok(run_id) => api::json_status(StatusCode::ACCEPTED, &json!({ "run_id": run_id })),
        Err(err) => internal(&err),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn expand_matrix_cartesian_product() {
        let input = json!({"matrix": {"os": ["linux","mac"], "arch": ["amd64","arm64"]}, "environment":"prod"});
        let out = expand_matrix(&input).expect("some");
        assert_eq!(out.len(), 4);
        assert_eq!(out[0]["params"]["os"], "linux");
        assert_eq!(out[0]["params"]["arch"], "amd64");
        assert_eq!(out[0]["environment"], "prod");
        assert_eq!(out[0]["matrix_index"], 0);
        assert_eq!(out[3]["params"]["os"], "mac");
        assert_eq!(out[3]["params"]["arch"], "arm64");
    }

    #[test]
    fn expand_matrix_none_when_absent() {
        assert!(expand_matrix(&json!({"foo":1})).is_none());
    }
}
