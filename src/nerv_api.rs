//! `/nerv/*` — apply an external manifest and inspect the persisted source.
//!
//! The route layer (`require_configured_token_layer` in `api.rs`) is the only auth: without a
//! configured `x-mesh-token` both routes are closed before the body is read. The allowlist that
//! decides whether a `source` is trusted always comes from the **active hub config**
//! (`state.routes`), never from the submitted manifest — fail closed when no config is loaded.

use axum::body::Bytes;
use axum::extract::{Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::Deserialize;
use serde_json::{json, Value};

use crate::api::AppState;
use crate::db::nerv_sources::{AgentNervSourcesStore, NervSource};
use crate::repo_config;
use crate::routes::parse_nerv_source;

/// `/nerv/*` routes; `api.rs` attaches the fail-closed token layer.
pub fn router() -> Router<AppState> {
    Router::new()
        .route("/nerv/run", post(run))
        .route("/nerv/source", get(source))
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct NervRunRequest {
    namespace: String,
    config: String,
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    source: Option<String>,
    #[serde(default)]
    pipeline: Option<String>,
    #[serde(default)]
    input: Option<Value>,
}

#[derive(Debug, Deserialize)]
struct SourceQuery {
    #[serde(default)]
    name: Option<String>,
}

fn error(status: StatusCode, code: &str, detail: impl Into<String>) -> Response {
    (
        status,
        Json(json!({"error": code, "detail": detail.into()})),
    )
        .into_response()
}

/// `POST /nerv/run` — validate, apply the manifest, optionally start a pipeline, persist the source.
///
/// Each rejection happens before the step that mutates state: no SQLite write on a bad manifest,
/// a disallowed source or an unknown pipeline.
async fn run(State(state): State<AppState>, body: Bytes) -> Response {
    // 1. JSON shape (deny_unknown_fields): 400, never the extractor's 422.
    let req: NervRunRequest = match serde_json::from_slice(&body) {
        Ok(req) => req,
        Err(err) => return error(StatusCode::BAD_REQUEST, "invalid_request", err.to_string()),
    };

    // 2. The manifest must parse as `RepoConfigFile`.
    let cfg = match repo_config::parse(&req.config) {
        Ok(cfg) => cfg,
        Err(err) => return error(StatusCode::BAD_REQUEST, "invalid_manifest", err.to_string()),
    };

    // 3. Source: canonical shape + allowlist from the ACTIVE hub config (never the body).
    let spec = match req.source.as_deref() {
        Some(source) => {
            let spec = match parse_nerv_source(source) {
                Ok(spec) => spec,
                Err(err) => return error(StatusCode::BAD_REQUEST, "invalid_source", err),
            };
            let allowed = state
                .routes
                .as_ref()
                .map(|routes| {
                    // A rule for `github.com/<owner>/<repo>` authorizes the shorthand source even
                    // though it is fetched from `raw.githubusercontent.com`; a rule written for
                    // the raw host still matches through the canonical URL.
                    routes.nerv_sources.allows(&spec.canonical_url)
                        || spec
                            .github_logical_url()
                            .map(|logical| routes.nerv_sources.allows(&logical))
                            .unwrap_or(false)
                })
                .unwrap_or(false);
            if !allowed {
                return error(
                    StatusCode::BAD_REQUEST,
                    "source_not_allowed",
                    format!(
                        "source {:?} is not in the hub allowlist",
                        spec.canonical_url
                    ),
                );
            }
            Some(spec)
        }
        None => None,
    };

    // 4. `name` is the handle used by `nrv update`, so it only exists with a source.
    if req.name.is_some() && spec.is_none() {
        return error(
            StatusCode::BAD_REQUEST,
            "source_required",
            "`name` requires `source`",
        );
    }

    // 5. A requested pipeline must be declared in the submitted manifest (404, nothing applied).
    let pipeline = req
        .pipeline
        .as_deref()
        .map(str::trim)
        .filter(|slug| !slug.is_empty());
    if let Some(slug) = pipeline {
        if !cfg.pipelines.iter().any(|pipeline| pipeline.slug == slug) {
            return error(
                StatusCode::NOT_FOUND,
                "pipeline_not_found",
                format!("pipeline {slug:?} is not declared in the manifest"),
            );
        }
    }

    // 6. Apply the config; a failure is a 400 and writes no source.
    if let Err(err) =
        repo_config::apply_text(&state.pool, &req.namespace, &req.config, false, false).await
    {
        return error(StatusCode::BAD_REQUEST, "apply_failed", err.to_string());
    }
    let hash = crate::mesh::sha256_hex(req.config.as_bytes());

    // 7. Start the pipeline when requested (after the config landed, so the worker sees it).
    // A 503 (`pipeline_worker_unavailable`) or a `run_failed` 500 here happens *after* the apply:
    // the manifest stays applied and no source pin is written. There is no rollback on purpose;
    // the operator retries `nrv pipeline run`.
    let run_id = if let Some(slug) = pipeline {
        let Some(worker) = state.pipeline_worker.as_deref() else {
            return error(
                StatusCode::SERVICE_UNAVAILABLE,
                "pipeline_worker_unavailable",
                "pipeline worker is not running",
            );
        };
        let input = req.input.clone().unwrap_or_else(|| json!({}));
        match worker.request(slug, "manual", input).await {
            Ok(id) => Some(id),
            Err(err) => {
                return error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "run_failed",
                    err.to_string(),
                )
            }
        }
    } else {
        None
    };

    // 8. Persist the source pin (name + canonical URL + SHA-256 of the manifest).
    if let (Some(name), Some(spec)) = (
        req.name
            .as_deref()
            .map(str::trim)
            .filter(|name| !name.is_empty()),
        spec,
    ) {
        let store = AgentNervSourcesStore::new(state.pool.clone());
        let record = NervSource {
            name: name.to_string(),
            kind: spec.kind.to_string(),
            source: spec.canonical_url,
            git_ref: spec.git_ref.unwrap_or_default(),
            manifest_path: spec.manifest_path,
            hash: hash.clone(),
            updated_at: crate::db::now(),
        };
        if let Err(err) = store.upsert(&record).await {
            return error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "persist_failed",
                err.to_string(),
            );
        }
    }

    // 9. 202 when a run started, 200 when only the manifest was applied.
    match run_id {
        Some(run_id) => (
            StatusCode::ACCEPTED,
            Json(json!({"run_id": run_id, "applied": true, "hash": hash})),
        )
            .into_response(),
        None => (StatusCode::OK, Json(json!({"applied": true, "hash": hash}))).into_response(),
    }
}

/// `GET /nerv/source?name=` — the persisted source pin, or 404 when never saved.
async fn source(State(state): State<AppState>, Query(query): Query<SourceQuery>) -> Response {
    let name = query.name.as_deref().map(str::trim).unwrap_or_default();
    if name.is_empty() {
        return error(
            StatusCode::BAD_REQUEST,
            "name_required",
            "`name` is required",
        );
    }
    let store = AgentNervSourcesStore::new(state.pool.clone());
    match store.get(name).await {
        Ok(Some(record)) => (
            StatusCode::OK,
            Json(json!({
                "name": record.name,
                "kind": record.kind,
                "source": record.source,
                "git_ref": record.git_ref,
                "manifest_path": record.manifest_path,
                "hash": record.hash,
                "updated_at": record.updated_at,
            })),
        )
            .into_response(),
        Ok(None) => error(StatusCode::NOT_FOUND, "not_found", "source not found"),
        Err(err) => error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "db_error",
            err.to_string(),
        ),
    }
}
