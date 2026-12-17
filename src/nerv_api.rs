//! `/nerv/*` — apply an external manifest and inspect the persisted source.
//!
//! The route layer (`require_configured_token_layer` in `api.rs`) is the only auth: without a
//! configured `x-mesh-token` both routes are closed before the body is read. The allowlist that
//! decides whether a `source` is trusted always comes from the **active hub config**
//! (`state.routes`), never from the submitted manifest. With no hub config loaded at all, the
//! authenticated operator's source is accepted (WARN names it, same semantics as below); a
//! loaded config with NO `nerv_sources` section likewise accepts it (WARN names it); only a
//! present section enforces its list (`nerv_source_access`).

use axum::body::Bytes;
use axum::extract::{Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::Deserialize;
use serde_json::{json, Value};

use std::collections::BTreeMap;

use crate::api::AppState;
use crate::db::nerv_sources::{AgentNervSourcesStore, NervSource};
use crate::pipelines::{INPUT_META_KEY, SECRET_MASK};
use crate::repo_config;
use crate::routes::{
    nerv_source_access, parse_nerv_source, InputKind, NervSourceAccess, PipelineConfig,
};

/// `/nerv/*` routes; `api.rs` attaches the fail-closed token layer.
pub fn router() -> Router<AppState> {
    Router::new()
        .route("/nerv/run", post(run))
        .route("/nerv/source", get(source))
        .route("/nerv/update", post(update))
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct NervUpdateRequest {
    name: String,
    #[serde(default)]
    force: bool,
}

/// Outcome of the pure hash-pin decision + the writes that follow it.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum UpdateOutcome {
    /// Fetched manifest has the same hash: nothing is written.
    Unchanged { hash: String },
    /// Hash changed and `force` is false: nothing is written.
    Mismatch { stored: String, fetched: String },
    /// `force` re-applied the manifest and moved the stored hash forward.
    Applied { hash: String },
}

#[derive(Debug)]
pub(crate) enum UpdateError {
    InvalidManifest(String),
    Apply(String),
}

/// SHA-256 of the fetched manifest against the stored pin, then (only on `force`) apply + upsert.
///
/// This is the whole state machine of `/nerv/update`, kept out of the handler so a real temporary
/// DB can pin "no write" cases. A mismatch without `force` never touches SQLite.
pub(crate) async fn apply_update(
    pool: &sqlx::SqlitePool,
    record: &NervSource,
    text: &str,
    force: bool,
) -> Result<UpdateOutcome, UpdateError> {
    let fetched = crate::mesh::sha256_hex(text.as_bytes());
    if fetched == record.hash {
        return Ok(UpdateOutcome::Unchanged { hash: fetched });
    }
    if !force {
        return Ok(UpdateOutcome::Mismatch {
            stored: record.hash.clone(),
            fetched,
        });
    }
    let cfg =
        repo_config::parse(text).map_err(|err| UpdateError::InvalidManifest(err.to_string()))?;
    repo_config::validate(&cfg, &cfg.namespace)
        .map_err(|err| UpdateError::InvalidManifest(err.to_string()))?;
    repo_config::apply_text(pool, &cfg.namespace, text, false, false)
        .await
        .map_err(|err| UpdateError::Apply(err.to_string()))?;
    let store = AgentNervSourcesStore::new(pool.clone());
    let updated = NervSource {
        hash: fetched.clone(),
        updated_at: crate::db::now(),
        ..record.clone()
    };
    store
        .upsert(&updated)
        .await
        .map_err(|err| UpdateError::Apply(err.to_string()))?;
    Ok(UpdateOutcome::Applied { hash: fetched })
}

const FETCH_MAX_BYTES: usize = 512 * 1024;

/// Hub-side fetch of a stored source: HTTPS (guaranteed by the parser), 30s timeout, no redirects
/// and a 512 KiB cap applied per chunk, so a chunked body cannot allocate past the limit.
async fn fetch_manifest(url: &str) -> Result<String, String> {
    if !url.starts_with("https://") {
        return Err("stored source is not https".to_string());
    }
    let client = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(30))
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .map_err(|err| format!("client error: {err}"))?;
    let response = client
        .get(url)
        .send()
        .await
        .map_err(|err| format!("network error: {err}"))?;
    if !response.status().is_success() {
        return Err(format!("source fetch failed: HTTP {}", response.status()));
    }
    use futures_util::StreamExt;
    let mut stream = response.bytes_stream();
    let mut bytes: Vec<u8> = Vec::new();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|err| format!("network error: {err}"))?;
        if bytes.len() + chunk.len() > FETCH_MAX_BYTES {
            return Err(format!(
                "source too large (> {FETCH_MAX_BYTES} bytes limit)"
            ));
        }
        bytes.extend_from_slice(&chunk);
    }
    String::from_utf8(bytes).map_err(|_| "source is not valid UTF-8".to_string())
}

fn source_allowed(
    routes: &crate::routes::EventsConfig,
    spec: &crate::routes::NervSourceSpec,
) -> bool {
    let config = routes.nerv_sources.as_ref();
    let mut access = nerv_source_access(config, &spec.canonical_url);
    if access == NervSourceAccess::Denied {
        if let Some(logical) = spec.github_logical_url() {
            access = nerv_source_access(config, &logical);
        }
    }
    match access {
        NervSourceAccess::Listed => true,
        NervSourceAccess::NoAllowlist => {
            tracing::warn!(
                source = %spec.canonical_url,
                "accepting manifest source without a nerv_sources allowlist in the hub config; \
                 declare nerv_sources to restrict trusted sources"
            );
            true
        }
        NervSourceAccess::Denied => false,
    }
}

/// Single no-config decision for `/nerv/run` + `/nerv/update`: with no hub config loaded
/// (`state.routes` is `None`, clean install) the already token-authenticated operator's source
/// is accepted with a WARN naming it — the same semantics as a loaded config without a
/// `nerv_sources` section. A loaded config keeps deciding via [`source_allowed`].
fn source_allowed_from_routes(
    routes: Option<&crate::routes::EventsConfig>,
    spec: &crate::routes::NervSourceSpec,
) -> bool {
    match routes {
        Some(routes) => source_allowed(routes, spec),
        None => {
            tracing::warn!(
                source = %spec.canonical_url,
                "accepting manifest source without hub config loaded; authenticated operator \
                 source accepted without an allowlist; load a hub config with nerv_sources to \
                 restrict trusted sources"
            );
            true
        }
    }
}

/// `POST /nerv/update` — re-fetch the stored source and apply it only when the hash pin allows.
async fn update(State(state): State<AppState>, body: Bytes) -> Response {
    let req: NervUpdateRequest = match serde_json::from_slice(&body) {
        Ok(req) => req,
        Err(err) => return error(StatusCode::BAD_REQUEST, "invalid_request", err.to_string()),
    };
    let name = req.name.trim();
    if name.is_empty() {
        return error(
            StatusCode::BAD_REQUEST,
            "name_required",
            "`name` is required",
        );
    }

    let store = AgentNervSourcesStore::new(state.pool.clone());
    let record = match store.get(name).await {
        Ok(Some(record)) => record,
        Ok(None) => return error(StatusCode::NOT_FOUND, "not_found", "source not found"),
        Err(err) => {
            return error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "db_error",
                err.to_string(),
            )
        }
    };

    // Re-parse the stored source: the pin must still be a shape this hub accepts.
    let spec = match parse_nerv_source(&record.source) {
        Ok(spec) => spec,
        Err(_) => {
            return error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "invalid_stored_source",
                "stored source is not a valid pinned HTTPS source",
            )
        }
    };

    // Allowlist is the hub's, never the stored record's provenance. No config loaded
    // accepts the authenticated operator (single owner: `source_allowed_from_routes`);
    // a poisoned lock stays fail-closed.
    let allowed = match state.routes.read() {
        Ok(guard) => source_allowed_from_routes(guard.as_deref(), &spec),
        Err(_) => false,
    };
    if !allowed {
        return error(
            StatusCode::BAD_REQUEST,
            "source_not_allowed",
            "source is not in the hub allowlist",
        );
    }

    let text = match fetch_manifest(&spec.canonical_url).await {
        Ok(text) => text,
        Err(err) => return error(StatusCode::BAD_GATEWAY, "source_fetch_failed", err),
    };

    match apply_update(&state.pool, &record, &text, req.force).await {
        Ok(UpdateOutcome::Unchanged { hash }) => (
            StatusCode::OK,
            Json(json!({"updated": false, "name": record.name, "hash": hash})),
        )
            .into_response(),
        Ok(UpdateOutcome::Mismatch { stored, fetched }) => (
            StatusCode::CONFLICT,
            Json(json!({
                "error": "hash_mismatch",
                "name": record.name,
                "stored_hash": stored,
                "fetched_hash": fetched,
            })),
        )
            .into_response(),
        Ok(UpdateOutcome::Applied { hash }) => (
            StatusCode::ACCEPTED,
            Json(json!({"updated": true, "name": record.name, "hash": hash})),
        )
            .into_response(),
        Err(UpdateError::InvalidManifest(err)) => {
            error(StatusCode::BAD_REQUEST, "invalid_manifest", err)
        }
        Err(UpdateError::Apply(err)) => error(StatusCode::BAD_REQUEST, "apply_failed", err),
    }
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

/// Revalidates the run values against the declared `inputs` of the requested pipeline.
///
/// Only the `inputs` object is checked; the rest of `input` stays arbitrary (`environment`,
/// `matrix`, `trigger_key`, ...). Secrets are replaced by `"***"` in place and their real values
/// are returned to be kept in the worker's volatile `SecretStore`.
///
/// Rejections carry the error code the API returns; messages name the field, never its value.
fn prepare_run_inputs(
    pipeline: &PipelineConfig,
    input: &mut Value,
) -> Result<BTreeMap<String, String>, (&'static str, String)> {
    if pipeline.inputs.is_empty() {
        // A pipeline without declarations has nothing to inject; drop any metadata a direct
        // caller tried to smuggle into an otherwise arbitrary `input`.
        if let Value::Object(top) = input {
            top.remove(INPUT_META_KEY);
        }
        return Ok(BTreeMap::new());
    }
    let Value::Object(top) = input else {
        return Err((
            "invalid_input",
            format!(
                "pipeline {:?}: `input` must be an object with an `inputs` object",
                pipeline.slug
            ),
        ));
    };
    let provided = match top.get("inputs") {
        None => None,
        Some(Value::Object(map)) => Some(map),
        Some(_) => {
            return Err((
                "invalid_input",
                format!("pipeline {:?}: `input.inputs` must be an object", pipeline.slug),
            ))
        }
    };

    if let Some(map) = provided {
        for key in map.keys() {
            if !pipeline.inputs.iter().any(|field| &field.name == key) {
                return Err((
                    "unknown_input",
                    format!(
                        "pipeline {:?}: input {key:?} is not declared by the manifest",
                        pipeline.slug
                    ),
                ));
            }
        }
    }

    // String view of the provided inputs for the canonical `when` gate.
    let provided_strings: BTreeMap<String, String> = provided
        .map(|map| {
            map.iter()
                .filter_map(|(key, value)| value.as_str().map(|s| (key.clone(), s.to_string())))
                .collect()
        })
        .unwrap_or_default();

    let mut secrets = BTreeMap::new();
    let mut declared = Vec::new();
    let mut secret_names = Vec::new();
    for field in &pipeline.inputs {
        let Some(value) = provided.and_then(|map| map.get(&field.name)) else {
            // A conditional field the condition does not cover is not required here either;
            // an explicitly supplied value (present above) is kept regardless.
            if field.required && crate::routes::input_condition_met(field, &provided_strings) {
                return Err((
                    "missing_input",
                    format!("pipeline {:?}: input {:?} is required", pipeline.slug, field.name),
                ));
            }
            continue;
        };
        declared.push(field.name.clone());
        if field.kind == InputKind::Secret {
            secret_names.push(field.name.clone());
        }
        match field.kind {
            InputKind::Text | InputKind::Secret => {
                if !value.is_string() {
                    return Err((
                        "invalid_input",
                        format!(
                            "pipeline {:?}: input {:?} must be a string",
                            pipeline.slug, field.name
                        ),
                    ));
                }
                if field.required && value.as_str().is_some_and(|text| text.trim().is_empty()) {
                    return Err((
                        "missing_input",
                        format!(
                            "pipeline {:?}: input {:?} is required",
                            pipeline.slug, field.name
                        ),
                    ));
                }
            }
            InputKind::Select => {
                let Some(text) = value.as_str() else {
                    return Err((
                        "invalid_input",
                        format!(
                            "pipeline {:?}: input {:?} must be one of the declared options",
                            pipeline.slug, field.name
                        ),
                    ));
                };
                if !field.allows_option_value(text) {
                    return Err((
                        "invalid_input",
                        format!(
                            "pipeline {:?}: input {:?} is not one of the declared options",
                            pipeline.slug, field.name
                        ),
                    ));
                }
            }
            InputKind::Confirm => {
                let accepted = value.is_boolean()
                    || matches!(value.as_str(), Some("true") | Some("false"));
                if !accepted {
                    return Err((
                        "invalid_input",
                        format!(
                            "pipeline {:?}: input {:?} must be a boolean (or \"true\"/\"false\")",
                            pipeline.slug, field.name
                        ),
                    ));
                }
            }
        }
        if field.kind == InputKind::Secret {
            if let Some(text) = value.as_str() {
                secrets.insert(field.name.clone(), text.to_string());
            }
        }
    }

    // Mask in place: the persisted `pipeline_runs.input` only ever sees the shared sentinel.
    if let Some(map) = top.get_mut("inputs").and_then(Value::as_object_mut) {
        for name in &secret_names {
            if map.contains_key(name) {
                map.insert(name.clone(), Value::String(SECRET_MASK.to_string()));
            }
        }
    }
    // Persist the declaration set with the body: it makes the mask unambiguous (a text field may
    // legitimately hold `"***"`) and lets the worker inject only the declared intersection, even
    // after a restart.
    declared.sort();
    secret_names.sort();
    top.insert(
        INPUT_META_KEY.to_string(),
        json!({"declared": declared, "secret": secret_names}),
    );
    Ok(secrets)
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

    // 2. The manifest must parse as `RepoConfigFile`...
    let cfg = match repo_config::parse(&req.config) {
        Ok(cfg) => cfg,
        Err(err) => return error(StatusCode::BAD_REQUEST, "invalid_manifest", err.to_string()),
    };
    // ...and pass the same structural validation `apply_text` would run. `/nerv/run` and
    // `/nerv/update` do not go through `EventsConfig::validate`, so the declared `inputs` block
    // (including a `secret` with a literal default) must be refused here, before any write.
    if let Err(err) = repo_config::validate(&cfg, &cfg.namespace) {
        return error(StatusCode::BAD_REQUEST, "invalid_manifest", err.to_string());
    }

    // 3. Source: canonical shape + allowlist from the ACTIVE hub config (never the body).
    let spec = match req.source.as_deref() {
        Some(source) => {
            let spec = match parse_nerv_source(source) {
                Ok(spec) => spec,
                Err(err) => return error(StatusCode::BAD_REQUEST, "invalid_source", err),
            };
            let allowed = match state.routes.read() {
                Ok(guard) => source_allowed_from_routes(guard.as_deref(), &spec),
                Err(_) => false,
            };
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

    // 6. Revalidate the run values against the declared `inputs` BEFORE applying anything.
    let mut input = req.input.clone().unwrap_or_else(|| json!({}));
    let secrets = match pipeline.and_then(|slug| {
        cfg.pipelines
            .iter()
            .find(|declared| declared.slug == slug)
    }) {
        Some(declared) => match prepare_run_inputs(declared, &mut input) {
            Ok(secrets) => secrets,
            Err((code, detail)) => return error(StatusCode::BAD_REQUEST, code, detail),
        },
        None => BTreeMap::new(),
    };

    // 7. Apply the config; a failure is a 400 and writes no source.
    if let Err(err) =
        repo_config::apply_text(&state.pool, &req.namespace, &req.config, false, false).await
    {
        return error(StatusCode::BAD_REQUEST, "apply_failed", err.to_string());
    }
    let hash = crate::mesh::sha256_hex(req.config.as_bytes());

    // 8. Start the pipeline when requested (after the config landed, so the worker sees it).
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
        match worker
            .request_with_secrets(slug, "manual", input, secrets)
            .await
        {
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

    // 9. Persist the source pin (name + canonical URL + SHA-256 of the manifest).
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

    // 10. 202 when a run started, 200 when only the manifest was applied.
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::migration::init;
    use crate::db::nerv_sources::AgentNervSourcesStore;
    use sqlx::SqlitePool;

    const MANIFEST_A: &str = r#"{"version":1,"namespace":"anime2","pipelines":[{"slug":"a","name":"A","stages":[{"name":"s","command":"pipeline-capture"}]}]}"#;
    const MANIFEST_B: &str = r#"{"version":1,"namespace":"anime2","pipelines":[{"slug":"b","name":"B","stages":[{"name":"s","command":"pipeline-capture"}]}]}"#;
    const MANIFEST_INVALID_INPUTS: &str = r#"{"version":1,"namespace":"anime2","pipelines":[{"slug":"a","name":"A","stages":[{"name":"s","command":"pipeline-capture"}],"inputs":[{"name":"TOKEN","label":"Token","kind":"secret","default":"hunter2"}]}]}"#;

    async fn setup() -> (
        tempfile::TempDir,
        SqlitePool,
        AgentNervSourcesStore,
        NervSource,
    ) {
        let dir = tempfile::tempdir().expect("tmpdir");
        let path = dir.path().join("nerv-update.sqlite");
        let pool = init(path.to_str().expect("path")).await.expect("db");
        let store = AgentNervSourcesStore::new(pool.clone());
        let record = NervSource {
            name: "anime2".to_string(),
            kind: "github".to_string(),
            source: "https://github.com/ravileal/nervature@v1:nerv.json".to_string(),
            git_ref: "v1".to_string(),
            manifest_path: "nerv.json".to_string(),
            hash: crate::mesh::sha256_hex(MANIFEST_A.as_bytes()),
            updated_at: "2026-12-11T19:00:00Z".to_string(),
        };
        store.upsert(&record).await.expect("seed source");
        (dir, pool, store, record)
    }

    async fn pipeline_slugs(pool: &SqlitePool) -> Vec<String> {
        sqlx::query_scalar("SELECT slug FROM pipelines ORDER BY slug")
            .fetch_all(pool)
            .await
            .expect("pipelines")
    }

    #[tokio::test]
    async fn same_hash_is_unchanged_and_writes_nothing() {
        let (_dir, pool, store, record) = setup().await;
        let outcome = apply_update(&pool, &record, MANIFEST_A, false)
            .await
            .expect("update");
        assert_eq!(
            outcome,
            UpdateOutcome::Unchanged {
                hash: record.hash.clone()
            }
        );
        assert!(pipeline_slugs(&pool).await.is_empty(), "nothing applied");
        let after = store.get("anime2").await.expect("get").expect("row");
        assert_eq!(after.hash, record.hash);
        assert_eq!(after.updated_at, record.updated_at);
    }

    #[tokio::test]
    async fn changed_hash_without_force_is_mismatch_and_writes_nothing() {
        let (_dir, pool, store, record) = setup().await;
        let outcome = apply_update(&pool, &record, MANIFEST_B, false)
            .await
            .expect("update");
        assert_eq!(
            outcome,
            UpdateOutcome::Mismatch {
                stored: record.hash.clone(),
                fetched: crate::mesh::sha256_hex(MANIFEST_B.as_bytes()),
            }
        );
        assert!(pipeline_slugs(&pool).await.is_empty(), "nothing applied");
        let after = store.get("anime2").await.expect("get").expect("row");
        assert_eq!(after.hash, record.hash, "hash pin untouched");
        assert_eq!(after.updated_at, record.updated_at);
    }

    #[tokio::test]
    async fn changed_hash_with_force_applies_and_moves_the_pin() {
        let (_dir, pool, store, record) = setup().await;
        let fetched = crate::mesh::sha256_hex(MANIFEST_B.as_bytes());
        let outcome = apply_update(&pool, &record, MANIFEST_B, true)
            .await
            .expect("update");
        assert_eq!(
            outcome,
            UpdateOutcome::Applied {
                hash: fetched.clone()
            }
        );
        assert_eq!(pipeline_slugs(&pool).await, vec!["b".to_string()]);
        let after = store.get("anime2").await.expect("get").expect("row");
        assert_eq!(after.hash, fetched);
        assert_ne!(after.updated_at, record.updated_at, "updated_at moves");
        assert_eq!(after.git_ref, record.git_ref, "pin metadata preserved");
    }

    #[tokio::test]
    async fn invalid_declared_inputs_with_force_changes_nothing() {
        let (_dir, pool, store, record) = setup().await;
        let err = apply_update(&pool, &record, MANIFEST_INVALID_INPUTS, true)
            .await
            .expect_err("invalid inputs must be refused");
        let message = match err {
            UpdateError::InvalidManifest(message) => message,
            other => panic!("unexpected outcome: {other:?}"),
        };
        assert!(message.contains("secret"), "{message}");
        assert!(message.contains("default"), "{message}");
        assert!(pipeline_slugs(&pool).await.is_empty(), "nothing applied");
        let after = store.get("anime2").await.expect("get").expect("row");
        assert_eq!(after.hash, record.hash, "pin untouched");
        assert_eq!(after.updated_at, record.updated_at);
    }

    #[tokio::test]
    async fn invalid_manifest_with_force_changes_nothing() {
        let (_dir, pool, store, record) = setup().await;
        let err = apply_update(&pool, &record, "not a manifest {", true)
            .await
            .expect_err("invalid manifest");
        assert!(
            matches!(err, UpdateError::InvalidManifest(_)),
            "unexpected: {err:?}"
        );
        assert!(pipeline_slugs(&pool).await.is_empty());
        let after = store.get("anime2").await.expect("get").expect("row");
        assert_eq!(after.hash, record.hash);
        assert_eq!(after.updated_at, record.updated_at);
    }

    fn spec_fixture() -> crate::routes::NervSourceSpec {
        parse_nerv_source("https://github.com/ravileal/nervature@v1:nerv.json")
            .expect("valid source fixture")
    }

    fn routes_with_allowed(allowed: Value) -> crate::routes::EventsConfig {
        serde_json::from_value(json!({"nerv_sources": {"allowed": allowed}}))
            .expect("routes config fixture")
    }

    #[test]
    fn source_allowed_from_routes_without_config_accepts_authenticated_source() {
        // ANTES: no hub config loaded (clean install). DURANTE: authenticated operator.
        // DEPOIS: accepted (never source_not_allowed); negative below pins the deny path.
        assert!(source_allowed_from_routes(None, &spec_fixture()));
    }

    #[test]
    fn source_allowed_from_routes_without_section_accepts() {
        let routes = crate::routes::EventsConfig::default();
        assert!(routes.nerv_sources.is_none());
        assert!(source_allowed_from_routes(Some(&routes), &spec_fixture()));
    }

    #[test]
    fn source_allowed_from_routes_with_present_section_not_listing_source_denies() {
        let routes = routes_with_allowed(json!([
            {"domain":"https://raw.githubusercontent.com","repos":["other/repo"]}
        ]));
        assert!(!source_allowed_from_routes(Some(&routes), &spec_fixture()));
    }

    #[test]
    fn source_allowed_from_routes_with_listed_source_accepts() {
        let routes = routes_with_allowed(json!([
            {"domain":"https://raw.githubusercontent.com","repos":["ravileal/nervature"]}
        ]));
        assert!(source_allowed_from_routes(Some(&routes), &spec_fixture()));
    }
}
