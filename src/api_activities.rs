//! CRUD API for scheduled activities (`/activities…`).
//!
//! The public JSON is the one frozen in §2.3 of `docs/plans/activities-scheduler.md`; the routes
//! are §2.5. This layer owns three things and delegates everything else:
//!
//! 1. **Validation** — `schedule::validate_activity` decides the time rules (`invalid_at_time`,
//!    `invalid_window`, `invalid_pause`, …), and the handler decides the rest (`invalid_slug`,
//!    `unsupported_action`, `invalid_headers`, missing required fields).
//! 2. **`next_run_at`** — recomputed with `schedule::next_run` after every write that can change
//!    when the activity fires (create, PATCH, resume, manual run). The scheduler only reads the
//!    column; nobody else is allowed to guess it.
//! 3. **HTTP shape** — every error is `{"error": "<code>"}`, every success is the complete
//!    activity object.
//!
//! Storage, slug de-duplication and tag normalization are `db::activities` (single
//! implementation there, not duplicated here).

use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, Method};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use chrono::Utc;
use serde_json::{json, Value};
use sqlx::SqlitePool;
use tracing::{error, warn};

use crate::api::AppState;
use crate::cache::SubscriberCache;
use crate::db;
use crate::models::{merge_clearable, Activity, ActivityFilter, ActivityRun, NewActivityRequest};
use crate::schedule;
use crate::service::{self, ErrorIngestao};

/// Longest slug the contract allows (`^[a-z0-9][a-z0-9-]{0,63}$`).
#[cfg(test)]
const SLUG_MAX: usize = 64;

/// Page size defaults/bounds of the two listings (§2.5).
const DEFAULT_LIMIT: i64 = 50;
const MAX_LIMIT: i64 = 200;

const ACTION_PUBLISH_EVENT: &str = "publish_event";
const ACTION_RUN_PIPELINE: &str = "run_pipeline";

/// Statuses the contract knows about.
const STATUSES: [&str; 3] = ["active", "paused", "finished"];

/// Every route of §2.5. Merged into the main router by `src/api.rs` (T8).
pub fn router() -> Router<AppState> {
    Router::new()
        .route("/activities", get(list).post(create))
        .route(
            "/activities/{id_or_slug}",
            get(get_one).patch(patch_one).delete(delete_one),
        )
        .route("/activities/{id_or_slug}/runs", get(list_runs))
        .route("/activities/{id_or_slug}/run", post(run_now))
        .route("/activities/{id_or_slug}/pause", post(pause))
        .route("/activities/{id_or_slug}/resume", post(resume))
}

// ---------------------------------------------------------------------------------------------
// Responses.
// ---------------------------------------------------------------------------------------------

/// Every handler returns the same concrete type, so a handler that answers `204` and one that
/// answers `400` look alike.
type ApiResponse = Response;

fn api_json(status: StatusCode, value: Value) -> ApiResponse {
    (status, Json(value)).into_response()
}

/// `{"error": "<code>"}` — the only error shape the contract allows.
fn api_error(status: StatusCode, code: &str) -> ApiResponse {
    api_json(status, json!({ "error": code }))
}

/// 500 carries the internal message, like `api::error_internal` already does.
fn api_internal(error: &dyn std::fmt::Display) -> ApiResponse {
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        Json(json!({ "error": error.to_string() })),
    )
        .into_response()
}

/// The complete activity object (§2.3).
fn api_activity(status: StatusCode, activity: &Activity) -> ApiResponse {
    match serde_json::to_value(activity) {
        Ok(value) => api_json(status, value),
        Err(e) => {
            error!("activity api: falha ao serializar activity: {e}");
            api_internal(&e)
        }
    }
}

// ---------------------------------------------------------------------------------------------
// Validation.
// ---------------------------------------------------------------------------------------------

/// What stopped a write: a client error (stable code) or an internal failure.
enum Failure {
    Code(StatusCode, &'static str),
    Internal(anyhow::Error),
}

impl Failure {
    fn response(self) -> ApiResponse {
        match self {
            Failure::Code(status, code) => api_error(status, code),
            Failure::Internal(e) => {
                error!("activity api: {e}");
                api_internal(&e)
            }
        }
    }
}

impl From<anyhow::Error> for Failure {
    fn from(error: anyhow::Error) -> Self {
        Failure::Internal(error)
    }
}

/// `^[a-z0-9][a-z0-9-]{0,63}$`, checked on the explicit slug only (a derived one is built by
/// `db::slugify`, which can only produce valid characters).
fn valid_slug(slug: &str) -> bool {
    crate::routes::slug_valido(slug)
}

/// `headers` accepts `null` or an object whose values are strings (§2.3).
fn valid_headers(value: &Value) -> bool {
    match value {
        Value::Null => true,
        Value::Object(map) => map.values().all(Value::is_string),
        _ => false,
    }
}

/// The activity as it *would* be after this request, used only for validation: the window, the
/// run cap and the pauses are checked by `schedule::validate_activity`, which takes an
/// `Activity`. PATCH merges with the stored row exactly the way `db::update_activity` does, so
/// validation and persistence never disagree.
fn scratch_activity(req: &NewActivityRequest, current: Option<&Activity>) -> Activity {
    let now = db::now();
    match current {
        Some(current) => Activity {
            name: req.name.clone().unwrap_or_else(|| current.name.clone()),
            description: merge_clearable(&req.description, current.description.clone()),
            action: req.action.clone().unwrap_or_else(|| current.action.clone()),
            topic: req.topic.clone().unwrap_or_else(|| current.topic.clone()),
            pipeline: req
                .pipeline
                .clone()
                .or_else(|| current.pipeline.clone()),
            payload: match req.payload.as_ref() {
                None => current.payload.clone(),
                // A cleared payload is the empty object (`payload` is `NOT NULL DEFAULT '{}'`).
                Some(None) => json!({}),
                Some(Some(value)) => value.clone(),
            },
            headers: match req.headers.as_ref() {
                None => current.headers.clone(),
                Some(None) => None,
                Some(Some(value)) => Some(value.clone()),
            },
            schedule: req
                .schedule
                .clone()
                .unwrap_or_else(|| current.schedule.clone()),
            tags: req.tags.clone().unwrap_or_else(|| current.tags.clone()),
            pauses: req.pauses.clone().unwrap_or_else(|| current.pauses.clone()),
            starts_at: merge_clearable(&req.starts_at, current.starts_at.clone()),
            ends_at: merge_clearable(&req.ends_at, current.ends_at.clone()),
            max_runs: merge_clearable(&req.max_runs, current.max_runs),
            ..current.clone()
        },
        None => Activity {
            id: 0,
            slug: req.slug.clone().unwrap_or_default(),
            name: req.name.clone().unwrap_or_default(),
            description: req.description.clone().flatten(),
            action: req
                .action
                .clone()
                .unwrap_or_else(|| ACTION_PUBLISH_EVENT.to_string()),
            topic: req.topic.clone().unwrap_or_default(),
            pipeline: req.pipeline.clone(),
            payload: req
                .payload
                .clone()
                .flatten()
                .unwrap_or_else(|| json!({})),
            headers: req.headers.clone().flatten(),
            schedule: req.schedule.clone().unwrap_or_default(),
            tags: req.tags.clone().unwrap_or_default(),
            pauses: req.pauses.clone().unwrap_or_default(),
            starts_at: req.starts_at.clone().flatten(),
            ends_at: req.ends_at.clone().flatten(),
            max_runs: req.max_runs.flatten(),
            runs_count: 0,
            status: "active".to_string(),
            next_run_at: None,
            last_run_at: None,
            created_at: now.clone(),
            updated_at: now,
        },
    }
}

/// Validates a create/PATCH body: the fields this layer owns, the schedule rules, and the topic
/// the activity points at (an activity whose topic does not exist can only ever fail).
async fn validate_write(
    state: &AppState,
    req: &NewActivityRequest,
    current: Option<&Activity>,
) -> Result<(), Failure> {
    if let Some(action) = req.action.as_deref() {
        if action != ACTION_PUBLISH_EVENT && action != ACTION_RUN_PIPELINE {
            return Err(Failure::Code(StatusCode::BAD_REQUEST, "unsupported_action"));
        }
    }

    if let Some(slug) = req.slug.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        if !valid_slug(slug) {
            return Err(Failure::Code(StatusCode::BAD_REQUEST, "invalid_slug"));
        }
    }

    if let Some(Some(headers)) = req.headers.as_ref() {
        if !valid_headers(headers) {
            return Err(Failure::Code(StatusCode::BAD_REQUEST, "invalid_headers"));
        }
    }

    let candidate = scratch_activity(req, current);
    if let Err(e) = schedule::validate_activity(&candidate) {
        return Err(Failure::Code(StatusCode::BAD_REQUEST, e.code()));
    }

    // `topic` is mandatory only for `publish_event`; `run_pipeline` needs an enabled pipeline
    // instead. Both are checked on the POST-PATCH view so a PATCH that switches action cannot
    // leave a half-configured row behind.
    if candidate.action == ACTION_RUN_PIPELINE {
        let pipeline = candidate
            .pipeline
            .as_deref()
            .map(str::trim)
            .filter(|slug| !slug.is_empty())
            .ok_or(Failure::Code(StatusCode::BAD_REQUEST, "missing_field_pipeline"))?;
        if !db::pipelines::pipeline_enabled(&state.pool, pipeline).await? {
            return Err(Failure::Code(StatusCode::NOT_FOUND, "pipeline_not_found"));
        }
    } else {
        if candidate.topic.trim().is_empty() {
            return Err(Failure::Code(StatusCode::BAD_REQUEST, "missing_field_topic"));
        }
        let topic = candidate.topic.trim();
        if !db::topic_exists(&state.pool, topic).await? {
            return Err(Failure::Code(StatusCode::NOT_FOUND, "topic_not_found"));
        }
    }

    Ok(())
}

// ---------------------------------------------------------------------------------------------
// next_run_at.
// ---------------------------------------------------------------------------------------------

/// Recomputes `next_run_at` from the stored row and writes it back.
///
/// An `active` activity with no reachable slot (`max_runs` used up, window closed) becomes
/// `finished` — the same rule the scheduler applies after a tick (§2.6), so a PATCH cannot leave
/// an activity that can never fire sitting in `active` forever.
async fn reschedule(pool: &SqlitePool, id: i64) -> anyhow::Result<Option<String>> {
    let activity = db::get_activity(pool, &id.to_string())
        .await?
        .ok_or_else(|| anyhow::anyhow!("activity_not_found"))?;

    let next = schedule::next_run(&activity, Utc::now());
    let status = if activity.status == "active" && next.is_none() {
        "finished"
    } else {
        activity.status.as_str()
    };
    let next_text = next.map(db::formatar);

    db::set_next_run(pool, id, next_text.as_deref(), status).await?;
    Ok(next_text)
}

/// Loads an activity or answers `404 activity_not_found`.
// axum's Response is 128 bytes; boxing it would churn every call site.
#[allow(clippy::result_large_err)]
async fn load_or_404(state: &AppState, id_or_slug: &str) -> Result<Activity, ApiResponse> {
    match db::get_activity(&state.pool, id_or_slug).await {
        Ok(Some(activity)) => Ok(activity),
        Ok(None) => Err(api_error(StatusCode::NOT_FOUND, "activity_not_found")),
        Err(e) => {
            error!("activity api: {e}");
            Err(api_internal(&e))
        }
    }
}

/// Reloads by id, so the response always reflects what the database holds now (including the
/// `next_run_at` written a moment ago).
// axum's Response is 128 bytes; boxing it would churn every call site.
#[allow(clippy::result_large_err)]
async fn reload(state: &AppState, id: i64) -> Result<Activity, ApiResponse> {
    load_or_404(state, &id.to_string()).await
}

// ---------------------------------------------------------------------------------------------
// Create / read / list.
// ---------------------------------------------------------------------------------------------

/// `POST /activities` → 201 with the activity.
async fn create(State(state): State<AppState>, Json(req): Json<NewActivityRequest>) -> ApiResponse {
    if !req
        .name
        .as_deref()
        .map(str::trim)
        .is_some_and(|name| !name.is_empty())
    {
        return api_error(StatusCode::BAD_REQUEST, "missing_field_name");
    }
    if req.action.as_deref() != Some(ACTION_RUN_PIPELINE)
        && !req
            .topic
            .as_deref()
            .map(str::trim)
            .is_some_and(|topic| !topic.is_empty())
    {
        return api_error(StatusCode::BAD_REQUEST, "missing_field_topic");
    }
    if req.schedule.is_none() {
        return api_error(StatusCode::BAD_REQUEST, "missing_field_schedule");
    }

    if let Err(failure) = validate_write(&state, &req, None).await {
        return failure.response();
    }

    let created = match db::create_activity(&state.pool, &req).await {
        Ok(activity) => activity,
        Err(e) if db::is_slug_taken(&e) => {
            return api_error(StatusCode::CONFLICT, "slug_taken");
        }
        Err(e) => {
            error!("activity api: {e}");
            return api_internal(&e);
        }
    };

    // First slot: what would fire if the schedule started now.
    let next = schedule::first_run(&created, Utc::now());
    if let Err(e) = db::set_next_run(
        &state.pool,
        created.id,
        next.map(db::formatar).as_deref(),
        &created.status,
    )
    .await
    {
        return api_internal(&e);
    }

    match reload(&state, created.id).await {
        Ok(activity) => api_activity(StatusCode::CREATED, &activity),
        Err(response) => response,
    }
}

/// `GET /activities/{id_or_slug}` → 200 with the activity.
async fn get_one(State(state): State<AppState>, Path(id_or_slug): Path<String>) -> ApiResponse {
    match load_or_404(&state, &id_or_slug).await {
        Ok(activity) => api_activity(StatusCode::OK, &activity),
        Err(response) => response,
    }
}

/// One `key=value` pair of the query string. Parsed as pairs rather than through a struct
/// because `tag` is repeatable (AND semantics) and `serde_urlencoded` cannot fill a `Vec` from a
/// single value.
type QueryPairs = Vec<(String, String)>;

/// Filters of `GET /activities`, built from the raw pairs (§2.5).
struct ListQuery {
    filter: ActivityFilter,
}

fn parse_list_query(pairs: &QueryPairs) -> Result<ListQuery, Failure> {
    let mut tags: Vec<String> = Vec::new();
    let mut q: Option<String> = None;
    let mut status: Option<String> = None;
    let mut limit = DEFAULT_LIMIT;
    let mut offset = 0;

    for (key, value) in pairs {
        match key.as_str() {
            "tag" => tags.push(value.clone()),
            "q" => q = Some(value.clone()),
            "status" => status = Some(value.clone()),
            "limit" => {
                limit = value
                    .parse::<i64>()
                    .map_err(|_| Failure::Code(StatusCode::BAD_REQUEST, "invalid_limit"))?;
            }
            "offset" => {
                offset = value
                    .parse::<i64>()
                    .map_err(|_| Failure::Code(StatusCode::BAD_REQUEST, "invalid_offset"))?;
            }
            // Unknown parameters are ignored: the query string is also written by hand.
            _ => {}
        }
    }

    if let Some(status) = status.as_deref() {
        if !STATUSES.contains(&status) {
            return Err(Failure::Code(StatusCode::BAD_REQUEST, "invalid_status"));
        }
    }

    Ok(ListQuery {
        filter: ActivityFilter {
            tags: db::normalize_tags(&tags),
            q,
            status,
            limit: limit.clamp(1, MAX_LIMIT),
            offset: offset.max(0),
        },
    })
}

/// `GET /activities` → `{"activities": [...], "total": N}`.
async fn list(State(state): State<AppState>, Query(pairs): Query<QueryPairs>) -> ApiResponse {
    let query = match parse_list_query(&pairs) {
        Ok(query) => query,
        Err(failure) => return failure.response(),
    };

    match db::list_activities(&state.pool, &query.filter).await {
        Ok((activities, total)) => match serde_json::to_value(&activities) {
            Ok(items) => api_json(
                StatusCode::OK,
                json!({ "activities": items, "total": total }),
            ),
            Err(e) => api_internal(&e),
        },
        Err(e) => {
            error!("activity api: {e}");
            api_internal(&e)
        }
    }
}

// ---------------------------------------------------------------------------------------------
// Update / delete.
// ---------------------------------------------------------------------------------------------

/// `PATCH /activities/{id_or_slug}` → 200 with the activity; absent fields are preserved.
async fn patch_one(
    State(state): State<AppState>,
    Path(id_or_slug): Path<String>,
    Json(req): Json<NewActivityRequest>,
) -> ApiResponse {
    let current = match load_or_404(&state, &id_or_slug).await {
        Ok(activity) => activity,
        Err(response) => return response,
    };

    if let Err(failure) = validate_write(&state, &req, Some(&current)).await {
        return failure.response();
    }

    let updated = match db::update_activity(&state.pool, current.id, &req).await {
        Ok(activity) => activity,
        Err(e) if db::is_slug_taken(&e) => {
            return api_error(StatusCode::CONFLICT, "slug_taken");
        }
        Err(e) if db::is_not_found(&e) => {
            return api_error(StatusCode::NOT_FOUND, "activity_not_found");
        }
        Err(e) => {
            error!("activity api: {e}");
            return api_internal(&e);
        }
    };

    if let Err(e) = reschedule(&state.pool, updated.id).await {
        error!("activity api: {e}");
        return api_internal(&e);
    }

    match reload(&state, updated.id).await {
        Ok(activity) => api_activity(StatusCode::OK, &activity),
        Err(response) => response,
    }
}

/// `DELETE /activities/{id_or_slug}` → 204; tags, pauses and runs go through `ON DELETE CASCADE`.
async fn delete_one(State(state): State<AppState>, Path(id_or_slug): Path<String>) -> ApiResponse {
    let activity = match load_or_404(&state, &id_or_slug).await {
        Ok(activity) => activity,
        Err(response) => return response,
    };

    match db::delete_activity(&state.pool, activity.id).await {
        Ok(true) => StatusCode::NO_CONTENT.into_response(),
        Ok(false) => api_error(StatusCode::NOT_FOUND, "activity_not_found"),
        Err(e) => {
            error!("activity api: {e}");
            api_internal(&e)
        }
    }
}

// ---------------------------------------------------------------------------------------------
// Runs.
// ---------------------------------------------------------------------------------------------

/// Pagination of `GET …/runs` and of the manual run response.
fn page_limit(pairs: &QueryPairs) -> Result<(i64, i64), Failure> {
    let mut limit = DEFAULT_LIMIT;
    let mut offset = 0;
    for (key, value) in pairs {
        match key.as_str() {
            "limit" => {
                limit = value
                    .parse::<i64>()
                    .map_err(|_| Failure::Code(StatusCode::BAD_REQUEST, "invalid_limit"))?;
            }
            "offset" => {
                offset = value
                    .parse::<i64>()
                    .map_err(|_| Failure::Code(StatusCode::BAD_REQUEST, "invalid_offset"))?;
            }
            _ => {}
        }
    }
    Ok((limit.clamp(1, MAX_LIMIT), offset.max(0)))
}

/// `GET /activities/{id_or_slug}/runs` → `{"runs": [...], "total": N}`, newest slot first.
async fn list_runs(
    State(state): State<AppState>,
    Path(id_or_slug): Path<String>,
    Query(pairs): Query<QueryPairs>,
) -> ApiResponse {
    let activity = match load_or_404(&state, &id_or_slug).await {
        Ok(activity) => activity,
        Err(response) => return response,
    };

    let (limit, offset) = match page_limit(&pairs) {
        Ok(page) => page,
        Err(failure) => return failure.response(),
    };

    match db::list_runs(&state.pool, activity.id, limit, offset).await {
        Ok((runs, total)) => match serde_json::to_value(&runs) {
            Ok(items) => api_json(StatusCode::OK, json!({ "runs": items, "total": total })),
            Err(e) => api_internal(&e),
        },
        Err(e) => {
            error!("activity api: {e}");
            api_internal(&e)
        }
    }
}

/// The `headers` column as the text the ingest path expects: `null` means "no headers".
fn headers_text(headers: Option<&Value>) -> Option<String> {
    match headers {
        None | Some(Value::Null) => None,
        Some(value) => Some(value.to_string()),
    }
}

/// `POST /activities/{id_or_slug}/run` → publishes right now, 202 with the run.
///
/// Same path as the scheduler (§2.6): the event enters through `service::ingest_event`, so
/// deliveries, webhooks and retries behave exactly like an event posted to the topic. The slot is
/// recorded as `running` first, then closed as `published` or `error`, and `next_run_at` is
/// recomputed afterwards so a manual run never desynchronizes the schedule.
async fn run_now(
    State(state): State<AppState>,
    Path(id_or_slug): Path<String>,
    headers: HeaderMap,
    uri: axum::http::Uri,
) -> ApiResponse {
    let path_q = uri.path_and_query().map(|p| p.as_str().to_string()).unwrap_or_else(|| format!("/activities/{id_or_slug}/run"));
    if let Some((status, json)) = crate::api::ensure_local_or_proxy_to_leader(&state, &headers, Method::POST, &path_q, &axum::body::Bytes::new()).await {
        return (status, json).into_response();
    }
    let activity = match load_or_404(&state, &id_or_slug).await {
        Ok(activity) => activity,
        Err(response) => return response,
    };

    let scheduled_for = db::now();
    let started_at = scheduled_for.clone();
    let run_id = match db::insert_run(
        &state.pool,
        activity.id,
        &scheduled_for,
        &started_at,
        "running",
    )
    .await
    {
        Ok(id) => id,
        Err(e) => {
            error!("activity api: {e}");
            return api_internal(&e);
        }
    };

    // A manual fire of a `run_pipeline` activity follows the same dispatch as a scheduler slot.
    if activity.action == ACTION_RUN_PIPELINE {
        return run_pipeline_now(&state, &activity, run_id, &scheduled_for, &started_at).await;
    }

    let body = serde_json::to_vec(&activity.payload).unwrap_or_else(|_| b"{}".to_vec());
    let headers = headers_text(activity.headers.as_ref());
    let idempotency = format!("activity:{}:{}", activity.slug, scheduled_for);

    let published = service::ingest_event(
        &state.pool,
        &SubscriberCache::new(),
        None,
        &activity.topic,
        &body,
        headers.as_deref(),
        Some(&idempotency),
        "",
    )
    .await;

    let finished_at = db::now();
    match published {
        Ok(event) => {
            if let Err(e) = db::finish_run(
                &state.pool,
                run_id,
                "published",
                Some(event.id),
                None,
                &finished_at,
            )
            .await
            {
                error!("activity api: {e}");
                return api_internal(&e);
            }
            if let Err(e) = db::bump_run(&state.pool, activity.id, &finished_at).await {
                error!("activity api: {e}");
                return api_internal(&e);
            }

            // The manual run counts as a run: the next slot moves forward from it.
            if let Err(e) = reschedule(&state.pool, activity.id).await {
                warn!("activity api: next_run recalculation after manual run failed: {e}");
            }

            let run = ActivityRun {
                id: run_id,
                activity_id: activity.id,
                scheduled_for,
                started_at,
                finished_at: Some(finished_at),
                event_id: Some(event.id),
                status: "published".to_string(),
                detail: None,
            };
            api_json(
                StatusCode::ACCEPTED,
                json!({
                    "run": run,
                    "event_id": event.id,
                    "deliveries_created": event.deliveries_created,
                }),
            )
        }
        Err(ErrorIngestao::TopicNotFound) => {
            close_failed_run(&state, run_id, "topic_not_found", &finished_at).await;
            api_error(StatusCode::NOT_FOUND, "topic_not_found")
        }
        Err(ErrorIngestao::Internal(e)) => {
            close_failed_run(&state, run_id, &e.to_string(), &finished_at).await;
            error!("activity api: manual run failed: {e}");
            api_internal(&e)
        }
        Err(ErrorIngestao::InvalidSignature) => {
            // Unreachable: the manual run publishes without a secret and without a signature.
            close_failed_run(&state, run_id, "invalid_signature", &finished_at).await;
            api_error(StatusCode::UNAUTHORIZED, "invalid_signature")
        }
    }
}

/// Manual fire of a `run_pipeline` activity: the activity slot is recorded exactly as before, but
/// its effect is a pipeline request instead of a published event.
async fn run_pipeline_now(
    state: &AppState,
    activity: &Activity,
    run_id: i64,
    scheduled_for: &str,
    started_at: &str,
) -> ApiResponse {
    let Some(worker) = state.pipeline_worker.as_deref() else {
        close_failed_run(state, run_id, "pipeline_worker_unavailable", &db::now()).await;
        return api_error(StatusCode::SERVICE_UNAVAILABLE, "pipeline_worker_unavailable");
    };

    let finished_at = db::now();
    match crate::scheduler::request_pipeline_run(worker, activity, scheduled_for).await {
        Ok(pipeline_run_id) => {
            if let Err(e) = db::finish_run(
                &state.pool,
                run_id,
                "published",
                None,
                Some(&format!("pipeline_run:{pipeline_run_id}")),
                &finished_at,
            )
            .await
            {
                error!("activity api: {e}");
                return api_internal(&e);
            }
            if let Err(e) = db::bump_run(&state.pool, activity.id, &finished_at).await {
                error!("activity api: {e}");
                return api_internal(&e);
            }
            if let Err(e) = reschedule(&state.pool, activity.id).await {
                warn!("activity api: next_run recalculation after manual run failed: {e}");
            }

            let run = ActivityRun {
                id: run_id,
                activity_id: activity.id,
                scheduled_for: scheduled_for.to_string(),
                started_at: started_at.to_string(),
                finished_at: Some(finished_at),
                event_id: None,
                status: "published".to_string(),
                detail: Some(format!("pipeline_run:{pipeline_run_id}")),
            };
            api_json(
                StatusCode::ACCEPTED,
                json!({ "run": run, "pipeline_run_id": pipeline_run_id }),
            )
        }
        Err(detail) => {
            close_failed_run(state, run_id, &detail, &finished_at).await;
            api_json(StatusCode::INTERNAL_SERVER_ERROR, json!({ "error": detail }))
        }
    }
}

/// Records a failed attempt without touching `runs_count`: a manual run that could not publish is
/// history, not a completed run.
async fn close_failed_run(state: &AppState, run_id: i64, detail: &str, finished_at: &str) {
    if let Err(e) = db::finish_run(
        &state.pool,
        run_id,
        "error",
        None,
        Some(detail),
        finished_at,
    )
    .await
    {
        warn!("activity api: could not close failing run {run_id}: {e}");
    }
}

// ---------------------------------------------------------------------------------------------
// Pause / resume.
// ---------------------------------------------------------------------------------------------

/// `POST /activities/{id_or_slug}/pause` → `status=paused`, `next_run_at=NULL`.
async fn pause(State(state): State<AppState>, Path(id_or_slug): Path<String>) -> ApiResponse {
    let activity = match load_or_404(&state, &id_or_slug).await {
        Ok(activity) => activity,
        Err(response) => return response,
    };

    if let Err(e) = db::set_status(&state.pool, activity.id, "paused", None).await {
        error!("activity api: {e}");
        return api_internal(&e);
    }

    match reload(&state, activity.id).await {
        Ok(activity) => api_activity(StatusCode::OK, &activity),
        Err(response) => response,
    }
}

/// `POST /activities/{id_or_slug}/resume` → `status=active` with a fresh `next_run_at`.
/// `finished` is terminal: resuming it is `400 activity_finished`, never a silent revival.
async fn resume(State(state): State<AppState>, Path(id_or_slug): Path<String>) -> ApiResponse {
    let activity = match load_or_404(&state, &id_or_slug).await {
        Ok(activity) => activity,
        Err(response) => return response,
    };

    if activity.status == "finished" {
        return api_error(StatusCode::BAD_REQUEST, "activity_finished");
    }

    let mut active = activity.clone();
    active.status = "active".to_string();
    let next = schedule::next_run(&active, Utc::now());
    let next_text = next.map(db::formatar);

    if let Err(e) = db::set_status(&state.pool, activity.id, "active", next_text.as_deref()).await {
        error!("activity api: {e}");
        return api_internal(&e);
    }

    match reload(&state, activity.id).await {
        Ok(activity) => api_activity(StatusCode::OK, &activity),
        Err(response) => response,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::extract::Query;

    fn pairs(query: &str) -> QueryPairs {
        let uri = format!("/activities?{query}");
        match Query::<QueryPairs>::try_from_uri(&uri.parse::<axum::http::Uri>().unwrap()) {
            Ok(Query(pairs)) => pairs,
            Err(e) => panic!("query {query:?} rejected: {e}"),
        }
    }

    #[test]
    fn repeated_tag_params_become_a_list() {
        let pairs = pairs("tag=anime&tag=scan&limit=10&offset=5&q=epi&status=active");
        let query = parse_list_query(&pairs).ok().expect("valid query");
        assert_eq!(query.filter.tags, vec!["anime", "scan"]);
        assert_eq!(query.filter.q.as_deref(), Some("epi"));
        assert_eq!(query.filter.status.as_deref(), Some("active"));
        assert_eq!(query.filter.limit, 10);
        assert_eq!(query.filter.offset, 5);
    }

    #[test]
    fn default_limit_and_offset() {
        let query = parse_list_query(&pairs("")).ok().expect("empty query");
        assert_eq!(query.filter.limit, DEFAULT_LIMIT);
        assert_eq!(query.filter.offset, 0);
        assert!(query.filter.tags.is_empty());
    }

    #[test]
    fn limit_is_clamped_to_two_hundred_offset_never_negative() {
        let query = parse_list_query(&pairs("limit=9999&offset=-3"))
            .ok()
            .expect("clamped query");
        assert_eq!(query.filter.limit, MAX_LIMIT);
        assert_eq!(query.filter.offset, 0);
    }

    #[test]
    fn tags_are_normalized() {
        let query = parse_list_query(&pairs("tag=%20Anime%20&tag=anime"))
            .ok()
            .unwrap();
        assert_eq!(query.filter.tags, vec!["anime"]);
    }

    #[test]
    fn unknown_status_is_rejected() {
        assert!(parse_list_query(&pairs("status=nope")).is_err());
    }

    #[test]
    fn slug_regex() {
        assert!(valid_slug("anime-episode-scan"));
        assert!(valid_slug("a"));
        assert!(valid_slug("7-days"));
        assert!(valid_slug(&"a".repeat(SLUG_MAX)));
        assert!(!valid_slug(""));
        assert!(!valid_slug(&"a".repeat(SLUG_MAX + 1)));
        assert!(!valid_slug("-leading"));
        assert!(!valid_slug("Upper"));
        assert!(!valid_slug("under_score"));
        assert!(!valid_slug("space here"));
    }

    #[test]
    fn headers_accept_object_of_strings_only() {
        assert!(valid_headers(&json!({ "x-source": "scheduler" })));
        assert!(valid_headers(&Value::Null));
        assert!(!valid_headers(&json!({ "x-count": 1 })));
        assert!(!valid_headers(&json!(["a"])));
    }
}
