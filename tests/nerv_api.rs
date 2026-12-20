//! Fail-closed auth of `POST /pipelines/{slug}/run` (Task 3, half A).
//!
//! The guard is a route layer, not a handler check: without a configured `x-mesh-token` the route
//! stays closed (401) even before the body extractor runs, `?token=` never authenticates, and the
//! read routes (`GET .../runs`) keep working without a token.

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use axum::Router;
use serde_json::{json, Value};
use sqlx::SqlitePool;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration as StdDuration, Instant};
use tokio::sync::watch;
use tower::ServiceExt;

use nervature::api::AppState;
use nervature::cache::SubscriberCache;
use nervature::db;
use nervature::destinations::{DeliveryContext, Executor, ExecutorConfig};
use nervature::fila::FilaAviso;
use nervature::mesh::MeshConfig;
use nervature::pipelines::PipelineWorker;
use nervature::provision;
use nervature::routes::EventsConfig;
use nervature::stream::StreamHub;

const SLUG: &str = "anime-tracker";

async fn pool_test(name: &str) -> SqlitePool {
    let path =
        std::env::temp_dir().join(format!("hub-nerv-api-{}-{}.db", name, std::process::id()));
    let _ = std::fs::remove_file(&path);
    db::init(path.to_str().expect("path")).await.expect("db")
}

fn ctx_local() -> Arc<DeliveryContext> {
    Arc::new(DeliveryContext {
        http: reqwest::Client::new(),
        executor: Executor::Local,
        config: ExecutorConfig {
            socket: String::new(),
            image: String::new(),
            network: String::new(),
            timeout_ms: 5_000,
            env: Vec::new(),
            peer_routes: String::new(),
            scripts: String::new(),
            bootstrap_dir: String::new(),
            stack_dir: String::new(),
            writable_root: String::new(),
            run_timeout_max_ms: 5_000,
            limits: std::sync::Arc::new(std::sync::RwLock::new(
                nervature::destinations::ExecutorLimits::default(),
            )),
        },
        stream: StreamHub::new(),
        group: None,
    })
}

/// Worker whose loop is already stopped: `request` enqueues a run, nothing claims it.
fn inert_worker(pool: &SqlitePool) -> Arc<PipelineWorker> {
    let (_tx, rx) = watch::channel(true);
    Arc::new(PipelineWorker::spawn_with_shutdown(
        pool.clone(),
        ctx_local(),
        FilaAviso::nova(),
        1,
        rx,
    ))
}

fn state(
    pool: SqlitePool,
    token: Option<&str>,
    worker: Option<Arc<PipelineWorker>>,
    routes: Option<Arc<EventsConfig>>,
) -> AppState {
    let (recarga, _rx) = tokio::sync::watch::channel(0u64);
    AppState {
        logs: Default::default(),
        pool,
        cache: Arc::new(SubscriberCache::new()),
        recarga,
        hmac_secret: None,
        routes: Arc::new(std::sync::RwLock::new(routes)),
        fila: FilaAviso::nova(),
        http: nervature::dashboard::probe_client().expect("probe client"),
        started: chrono::Utc::now(),
        stream: StreamHub::new(),
        executor: None,
        mesh: MeshConfig {
            name: Some("node-a".into()),
            token: token.map(str::to_string),
            ..Default::default()
        },
        group_gate: None,
        ephemeral: None,
        mdns: Arc::new(std::sync::RwLock::new(None)),
        mdns_config: Arc::new(std::sync::RwLock::new(Default::default())),
        legacy_mdns: Arc::new(std::sync::RwLock::new(None)),
        pipeline_worker: worker,
        pipeline_events: std::sync::Arc::new(nervature::pipeline_events::PipelineEventHub::default()),
        nginx: None,
        config_path: std::path::PathBuf::new(),
        executor_scripts: std::path::PathBuf::new(),
        reload_lock: Arc::new(tokio::sync::Mutex::new(())),
    }
}

async fn app(pool: SqlitePool, token: Option<&str>, worker: Option<Arc<PipelineWorker>>) -> Router {
    nervature::api::router(state(pool, token, worker, None))
}

async fn seed_pipeline(pool: &SqlitePool) {
    let cfg: EventsConfig = serde_json::from_value(json!({
        "topics": {},
        "pipelines": [{
            "slug": SLUG,
            "name": "Anime tracker",
            "stages": [{"name": "capture", "command": "pipeline-capture"}]
        }]
    }))
    .expect("config parses");
    provision::aplicar(pool, &cfg, false, false)
        .await
        .expect("seed pipeline");
}

/// Same pipeline, but declaring an `inputs` block so the injection path is live.
async fn seed_input_pipeline(pool: &SqlitePool, command: &str) {
    let cfg: EventsConfig = serde_json::from_value(json!({
        "topics": {},
        "pipelines": [{
            "slug": SLUG,
            "name": "Anime tracker",
            "inputs": [
                {"name": "TARGET", "label": "Target", "required": true},
                {"name": "TOKEN", "label": "Token", "kind": "secret", "required": true}
            ],
            "stages": [{"name": "capture", "command": command}]
        }]
    }))
    .expect("config parses");
    provision::aplicar(pool, &cfg, false, false)
        .await
        .expect("seed input pipeline");
}

fn script(dir: &Path, name: &str, body: &str) -> String {
    let path = dir.join(name);
    std::fs::write(&path, format!("#!/bin/sh\n{body}\n")).expect("write script");
    let mut perms = std::fs::metadata(&path).expect("metadata").permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(&path, perms).expect("chmod");
    path.to_str().expect("utf8 path").to_string()
}

async fn runs_count(pool: &SqlitePool) -> i64 {
    sqlx::query_scalar("SELECT COUNT(*) FROM pipeline_runs")
        .fetch_one(pool)
        .await
        .expect("count runs")
}

async fn send(
    app: &Router,
    method: Method,
    uri: &str,
    token: Option<&str>,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let mut builder = Request::builder().method(method).uri(uri);
    if let Some(token) = token {
        builder = builder.header("x-mesh-token", token);
    }
    let body = match body {
        Some(value) => {
            builder = builder.header("content-type", "application/json");
            Body::from(value.to_string())
        }
        None => Body::empty(),
    };
    let response = app
        .clone()
        .oneshot(builder.body(body).expect("request"))
        .await
        .expect("response");
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body");
    let value = serde_json::from_slice(&bytes)
        .unwrap_or_else(|_| json!({"raw": String::from_utf8_lossy(&bytes).to_string()}));
    (status, value)
}

// 1. No configured token + no header -> 401 and no run created.
#[tokio::test]
async fn no_configured_token_closes_run_and_creates_nothing() {
    let pool = pool_test("no-token").await;
    seed_pipeline(&pool).await;
    let app = app(pool.clone(), None, Some(inert_worker(&pool))).await;

    let (status, body) = send(
        &app,
        Method::POST,
        &format!("/pipelines/{SLUG}/run"),
        None,
        Some(json!({"url": "x"})),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "body: {body}");
    assert_eq!(body["error"], json!("unauthorized"));

    // Negative: the request never reached the handler, so nothing was enqueued.
    assert_eq!(runs_count(&pool).await, 0);

    // 2. A configured-nowhere hub stays closed even when a header is sent.
    let (status, _) = send(
        &app,
        Method::POST,
        &format!("/pipelines/{SLUG}/run"),
        Some("anything"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_eq!(runs_count(&pool).await, 0);
}

// 3-5. Configured token: missing, wrong, or query-only must all fail closed.
#[tokio::test]
async fn configured_token_rejects_missing_wrong_and_query_tokens() {
    let pool = pool_test("bad-token").await;
    seed_pipeline(&pool).await;
    let app = app(pool.clone(), Some("secret"), Some(inert_worker(&pool))).await;
    let uri = format!("/pipelines/{SLUG}/run");

    for token in [None, Some("wrong"), Some("")] {
        let (status, body) = send(&app, Method::POST, &uri, token, Some(json!({"url": "x"}))).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "token {token:?}: {body}");
        assert_eq!(body["error"], json!("unauthorized"));
    }

    // `?token=` is a query value, never an authenticator.
    let (status, body) = send(
        &app,
        Method::POST,
        &format!("{uri}?token=secret"),
        None,
        Some(json!({"url": "x"})),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "body: {body}");

    // Negative: no unauthorized attempt created a run.
    assert_eq!(runs_count(&pool).await, 0);
}

// 6. Correct token -> accepted and exactly one run.
#[tokio::test]
async fn correct_token_accepts_and_enqueues_one_run() {
    let pool = pool_test("ok-token").await;
    seed_pipeline(&pool).await;
    let app = app(pool.clone(), Some("secret"), Some(inert_worker(&pool))).await;

    let (status, body) = send(
        &app,
        Method::POST,
        &format!("/pipelines/{SLUG}/run"),
        Some("secret"),
        Some(json!({"url": "manual-1"})),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "body: {body}");
    assert!(body["run_id"].as_i64().is_some(), "body: {body}");
    assert_eq!(runs_count(&pool).await, 1);

    // Empty body with the right token is still a valid run (no input).
    let (status, body) = send(
        &app,
        Method::POST,
        &format!("/pipelines/{SLUG}/run"),
        Some("secret"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "body: {body}");
    assert_eq!(runs_count(&pool).await, 2);
}

// 6b. Final review: the direct route strips the internal declaration metadata, so a caller with
// the mesh token cannot forge `__nrv_inputs` and inject `EVENT_HUB_INPUT_*`.
#[tokio::test]
async fn direct_run_strips_forged_input_metadata() {
    let pool = pool_test("direct-forged-metadata").await;
    let dir = tempfile::tempdir().expect("tempdir");
    let env_dump = dir.path().join("input-env.txt");
    let event_dump = dir.path().join("event.json");
    let command = script(
        dir.path(),
        "dump.sh",
        &format!(
            "set | grep '^EVENT_HUB_INPUT_' > '{env}' || true\n\
             printf '%s' \"$EVENT_HUB_EVENT\" > '{event}'",
            env = env_dump.display(),
            event = event_dump.display()
        ),
    );
    seed_input_pipeline(&pool, &command).await;
    let worker = Arc::new(PipelineWorker::spawn(
        pool.clone(),
        ctx_local(),
        FilaAviso::nova(),
        2,
    ));
    let app = app(pool.clone(), Some("secret"), Some(worker.clone())).await;

    // BEFORE: nothing queued.
    assert_eq!(runs_count(&pool).await, 0);

    let (status, body) = send(
        &app,
        Method::POST,
        &format!("/pipelines/{SLUG}/run"),
        Some("secret"),
        Some(json!({
            "inputs": {"TOKEN": "forged-value"},
            "__nrv_inputs": {"declared": ["TOKEN"], "secret": []}
        })),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "body: {body}");
    let run_id = body["run_id"].as_i64().expect("run id");

    // DURING/AFTER: wait for the real stage to run, then measure what it saw.
    let deadline = Instant::now() + StdDuration::from_secs(10);
    loop {
        let status: String = sqlx::query_scalar("SELECT status FROM pipeline_runs WHERE id = ?")
            .bind(run_id)
            .fetch_one(&pool)
            .await
            .expect("run status");
        if status == "succeeded" {
            break;
        }
        assert_ne!(status, "failed", "the run failed instead of completing");
        assert!(Instant::now() < deadline, "timeout waiting for the run");
        tokio::time::sleep(StdDuration::from_millis(20)).await;
    }

    // Negative: the forged declaration never reached the stage environment.
    let env_text = std::fs::read_to_string(&env_dump).expect("env dump");
    assert!(
        !env_text.contains("EVENT_HUB_INPUT_"),
        "forged metadata injected an env var: {env_text:?}"
    );
    assert!(
        !env_text.contains("forged-value"),
        "the forged value reached the env: {env_text:?}"
    );
    // Positive control: the stage ran and the arbitrary input stayed in `EVENT_HUB_EVENT`.
    let event = std::fs::read_to_string(&event_dump).expect("event dump");
    assert!(
        event.contains("\"TOKEN\":\"forged-value\""),
        "arbitrary input dropped: {event:?}"
    );
    assert!(
        !event.contains("__nrv_inputs"),
        "the reserved key leaked into the event: {event:?}"
    );
    let stored = run_input(&pool, run_id).await.expect("stored input");
    assert!(
        !stored.contains("__nrv_inputs"),
        "forged metadata was persisted: {stored}"
    );
    worker.shutdown().await;
}

// 7. Correct token + unknown slug -> 404, no orphan run.
#[tokio::test]
async fn correct_token_unknown_slug_is_404_without_orphan_run() {
    let pool = pool_test("unknown-slug").await;
    seed_pipeline(&pool).await;
    let app = app(pool.clone(), Some("secret"), Some(inert_worker(&pool))).await;

    let (status, body) = send(
        &app,
        Method::POST,
        "/pipelines/does-not-exist/run",
        Some("secret"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "body: {body}");
    assert_eq!(body["error"], json!("pipeline_not_found"));
    assert_eq!(
        runs_count(&pool).await,
        0,
        "no orphan run for a missing slug"
    );
}

// 8. Auth does not leak into the read routes.
#[tokio::test]
async fn read_routes_stay_open_with_token_configured() {
    let pool = pool_test("read-open").await;
    seed_pipeline(&pool).await;
    let app = app(pool.clone(), Some("secret"), Some(inert_worker(&pool))).await;

    let (status, body) = send(
        &app,
        Method::GET,
        &format!("/pipelines/{SLUG}/runs"),
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {body}");

    let (status, _) = send(&app, Method::GET, "/pipelines", None, None).await;
    assert_eq!(status, StatusCode::OK);

    // Negative: the write route still requires the token (the layer is route-scoped).
    let (status, _) = send(
        &app,
        Method::POST,
        &format!("/pipelines/{SLUG}/run"),
        None,
        Some(json!({})),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
}

// 9. Auth runs before the body extractor: empty body without token is 401, not 400/415.
#[tokio::test]
async fn empty_body_without_token_is_401_not_400_or_415() {
    let pool = pool_test("empty-body").await;
    seed_pipeline(&pool).await;
    let app = app(pool.clone(), Some("secret"), Some(inert_worker(&pool))).await;

    let (status, body) = send(
        &app,
        Method::POST,
        &format!("/pipelines/{SLUG}/run"),
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "body: {body}");
    assert_ne!(status, StatusCode::BAD_REQUEST);
    assert_ne!(status, StatusCode::UNSUPPORTED_MEDIA_TYPE);
    assert_eq!(runs_count(&pool).await, 0);
}

// ---------------------------------------------------------------------------------------------
// Task 3 half B — `POST /nerv/run` + `GET /nerv/source`.
// ---------------------------------------------------------------------------------------------

const MANIFEST: &str = r#"{
  "version": 1,
  "namespace": "anime2",
  "pipelines": [{
    "slug": "anime-tracker",
    "name": "Anime tracker",
    "stages": [{"name": "capture", "command": "pipeline-capture"}]
  }]
}"#;

const GITHUB_SOURCE: &str = "https://github.com/ravileal/nervature@v1:nerv.json";
const CANONICAL_SOURCE: &str = "https://raw.githubusercontent.com/ravileal/nervature/v1/nerv.json";

/// Active hub config with NO `nerv_sources` section at all (clean install).
fn hub_routes_without_section() -> Arc<EventsConfig> {
    let cfg: EventsConfig =
        serde_json::from_value(json!({})).expect("routes config without section");
    Arc::new(cfg)
}

/// Active hub config with the canonical raw host allowlisted for the sample repo.
fn hub_routes() -> Arc<EventsConfig> {
    hub_routes_with(json!([
        {"domain":"https://raw.githubusercontent.com","repos":["ravileal/nervature"]}
    ]))
}

fn hub_routes_with(allowed: Value) -> Arc<EventsConfig> {
    let cfg: EventsConfig = serde_json::from_value(json!({
        "nerv_sources": {"allowed": allowed}
    }))
    .expect("routes config");
    Arc::new(cfg)
}

async fn app_with_hub(
    pool: SqlitePool,
    token: Option<&str>,
    worker: Option<Arc<PipelineWorker>>,
    routes: Option<Arc<EventsConfig>>,
) -> Router {
    nervature::api::router(state(pool, token, worker, routes))
}

async fn pipeline_slugs(app: &Router) -> Vec<String> {
    let (status, body) = send(app, Method::GET, "/pipelines", Some("secret"), None).await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    body.as_array()
        .map(|list| {
            list.iter()
                .filter_map(|p| p["slug"].as_str().map(str::to_string))
                .collect()
        })
        .unwrap_or_default()
}

async fn source_record(app: &Router, name: &str) -> (StatusCode, Value) {
    send(
        app,
        Method::GET,
        &format!("/nerv/source?name={name}"),
        Some("secret"),
        None,
    )
    .await
}

// 1. Valid run: applies the manifest, persists the source (hash pinned) and starts the pipeline.
#[tokio::test]
async fn nerv_run_applies_persists_and_starts_the_pipeline() {
    let pool = pool_test("nerv-ok").await;
    let app = app_with_hub(
        pool.clone(),
        Some("secret"),
        Some(inert_worker(&pool)),
        Some(hub_routes()),
    )
    .await;

    let (status, body) = send(
        &app,
        Method::POST,
        "/nerv/run",
        Some("secret"),
        Some(json!({
            "namespace": "anime2",
            "config": MANIFEST,
            "name": "anime2",
            "source": GITHUB_SOURCE,
            "pipeline": SLUG,
            "input": {"url": "episode-1"}
        })),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "body: {body}");
    assert!(body["run_id"].as_i64().is_some(), "body: {body}");
    assert_eq!(runs_count(&pool).await, 1);

    // Positive: the config landed and the source record carries the canonical form + SHA-256.
    assert!(pipeline_slugs(&app).await.contains(&SLUG.to_string()));
    let (status, record) = source_record(&app, "anime2").await;
    assert_eq!(status, StatusCode::OK, "record: {record}");
    assert_eq!(record["kind"], json!("github"));
    assert_eq!(record["source"], json!(CANONICAL_SOURCE));
    assert_eq!(record["git_ref"], json!("v1"));
    assert_eq!(record["manifest_path"], json!("nerv.json"));
    assert_eq!(record["hash"].as_str().map(str::len), Some(64));

    // Negative: nothing was stored under another name.
    let (status, _) = source_record(&app, "outro").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

// 2. Invalid manifest: 400 before touching SQLite.
#[tokio::test]
async fn nerv_run_invalid_manifest_writes_nothing() {
    let pool = pool_test("nerv-bad-manifest").await;
    let app = app_with_hub(
        pool.clone(),
        Some("secret"),
        Some(inert_worker(&pool)),
        Some(hub_routes()),
    )
    .await;

    let (status, body) = send(
        &app,
        Method::POST,
        "/nerv/run",
        Some("secret"),
        Some(json!({
            "namespace": "anime2",
            "config": "not a manifest {",
            "name": "anime2",
            "source": GITHUB_SOURCE,
            "pipeline": SLUG
        })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "body: {body}");
    assert_eq!(body["error"], json!("invalid_manifest"));

    assert_eq!(runs_count(&pool).await, 0);
    assert!(pipeline_slugs(&app).await.is_empty());
    let (status, _) = source_record(&app, "anime2").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

// 3. Source outside the allowlist: 400, nothing applied/stored/run.
#[tokio::test]
async fn nerv_run_source_outside_allowlist_is_rejected() {
    let pool = pool_test("nerv-not-allowed").await;
    let app = app_with_hub(
        pool.clone(),
        Some("secret"),
        Some(inert_worker(&pool)),
        Some(hub_routes()),
    )
    .await;

    let (status, body) = send(
        &app,
        Method::POST,
        "/nerv/run",
        Some("secret"),
        Some(json!({
            "namespace": "anime2",
            "config": MANIFEST,
            "name": "anime2",
            "source": "https://github.com/evil/repo@v1:nerv.json",
            "pipeline": SLUG
        })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "body: {body}");
    assert_eq!(body["error"], json!("source_not_allowed"));

    assert_eq!(runs_count(&pool).await, 0);
    assert!(
        pipeline_slugs(&app).await.is_empty(),
        "config must not be applied"
    );
    let (status, _) = source_record(&app, "anime2").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

// 3b. Hub WITHOUT a `nerv_sources` section (clean install): an authenticated operator's
// manifest source is accepted (no allowlist configured), never 400 source_not_allowed.
#[tokio::test]
async fn nerv_run_source_without_allowlist_section_is_accepted() {
    let pool = pool_test("nerv-no-allowlist-section").await;
    let app = app_with_hub(
        pool.clone(),
        Some("secret"),
        Some(inert_worker(&pool)),
        Some(hub_routes_without_section()),
    )
    .await;

    let (status, body) = send(
        &app,
        Method::POST,
        "/nerv/run",
        Some("secret"),
        Some(json!({
            "namespace": "anime2",
            "config": MANIFEST,
            "name": "anime2",
            "source": GITHUB_SOURCE,
            "pipeline": SLUG,
            "input": {"url": "episode-1"}
        })),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "body: {body}");
    assert!(
        body["error"].is_null(),
        "no error without allowlist: {body}"
    );
    assert!(body["run_id"].as_i64().is_some(), "body: {body}");
    assert_eq!(runs_count(&pool).await, 1);

    // Positive: the source landed in canonical form; negative: nothing under another name.
    let (status, record) = source_record(&app, "anime2").await;
    assert_eq!(status, StatusCode::OK, "record: {record}");
    assert_eq!(record["source"], json!(CANONICAL_SOURCE));
    let (status, _) = source_record(&app, "outro").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

// 3c. A PRESENT but empty `nerv_sources` section still enforces the (empty) allowlist: 400.
#[tokio::test]
async fn nerv_run_source_with_present_empty_allowlist_is_rejected() {
    let pool = pool_test("nerv-empty-allowlist").await;
    let app = app_with_hub(
        pool.clone(),
        Some("secret"),
        Some(inert_worker(&pool)),
        Some(hub_routes_with(json!([]))),
    )
    .await;

    let (status, body) = send(
        &app,
        Method::POST,
        "/nerv/run",
        Some("secret"),
        Some(json!({
            "namespace": "anime2",
            "config": MANIFEST,
            "name": "anime2",
            "source": GITHUB_SOURCE,
            "pipeline": SLUG
        })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "body: {body}");
    assert_eq!(body["error"], json!("source_not_allowed"));

    assert_eq!(runs_count(&pool).await, 0);
    assert!(pipeline_slugs(&app).await.is_empty());
    let (status, _) = source_record(&app, "anime2").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

// 4. A domain-only URL (`https://host/nerv.json`) has no owner/repo and is refused.
#[tokio::test]
async fn nerv_run_domain_only_source_is_rejected() {
    let pool = pool_test("nerv-domain-only").await;
    let app = app_with_hub(
        pool.clone(),
        Some("secret"),
        Some(inert_worker(&pool)),
        Some(hub_routes()),
    )
    .await;

    let (status, body) = send(
        &app,
        Method::POST,
        "/nerv/run",
        Some("secret"),
        Some(json!({
            "namespace": "anime2",
            "config": MANIFEST,
            "source": "https://cdn.example.com/nerv.json"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "body: {body}");
    assert_eq!(body["error"], json!("invalid_source"));

    assert_eq!(runs_count(&pool).await, 0);
    assert!(pipeline_slugs(&app).await.is_empty());
}

// 5. Unknown pipeline slug: 404 before apply, no orphan run/source.
#[tokio::test]
async fn nerv_run_unknown_pipeline_is_404_before_apply() {
    let pool = pool_test("nerv-unknown-pipeline").await;
    let app = app_with_hub(
        pool.clone(),
        Some("secret"),
        Some(inert_worker(&pool)),
        Some(hub_routes()),
    )
    .await;

    let (status, body) = send(
        &app,
        Method::POST,
        "/nerv/run",
        Some("secret"),
        Some(json!({
            "namespace": "anime2",
            "config": MANIFEST,
            "name": "anime2",
            "source": GITHUB_SOURCE,
            "pipeline": "ghost"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "body: {body}");
    assert_eq!(body["error"], json!("pipeline_not_found"));

    assert_eq!(runs_count(&pool).await, 0);
    assert!(
        pipeline_slugs(&app).await.is_empty(),
        "nothing may be applied on a 404"
    );
    let (status, _) = source_record(&app, "anime2").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

// 6. `name` without `source`: 400 and no side effect.
#[tokio::test]
async fn nerv_run_name_without_source_is_rejected() {
    let pool = pool_test("nerv-name-no-source").await;
    let app = app_with_hub(
        pool.clone(),
        Some("secret"),
        Some(inert_worker(&pool)),
        Some(hub_routes()),
    )
    .await;

    let (status, body) = send(
        &app,
        Method::POST,
        "/nerv/run",
        Some("secret"),
        Some(json!({
            "namespace": "anime2",
            "config": MANIFEST,
            "name": "anime2"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "body: {body}");
    assert_eq!(body["error"], json!("source_required"));

    assert_eq!(runs_count(&pool).await, 0);
    assert!(pipeline_slugs(&app).await.is_empty());
}

// 7. No pipeline requested: apply + persist only, 200 with the hash.
#[tokio::test]
async fn nerv_run_without_pipeline_applies_and_returns_hash() {
    let pool = pool_test("nerv-apply-only").await;
    let app = app_with_hub(
        pool.clone(),
        Some("secret"),
        Some(inert_worker(&pool)),
        Some(hub_routes()),
    )
    .await;

    let (status, body) = send(
        &app,
        Method::POST,
        "/nerv/run",
        Some("secret"),
        Some(json!({
            "namespace": "anime2",
            "config": MANIFEST,
            "name": "anime2",
            "source": GITHUB_SOURCE
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert_eq!(body["applied"], json!(true));
    assert_eq!(body["hash"].as_str().map(str::len), Some(64));

    assert_eq!(runs_count(&pool).await, 0, "no pipeline requested, no run");
    assert!(pipeline_slugs(&app).await.contains(&SLUG.to_string()));
    let (status, record) = source_record(&app, "anime2").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(record["hash"], body["hash"]);
}

// 8. `GET /nerv/source`: token required, unknown name 404, missing name 400.
#[tokio::test]
async fn nerv_source_requires_token_and_reports_missing() {
    let pool = pool_test("nerv-source").await;
    let app = app_with_hub(
        pool.clone(),
        Some("secret"),
        Some(inert_worker(&pool)),
        Some(hub_routes()),
    )
    .await;

    let (status, body) = send(&app, Method::GET, "/nerv/source?name=anime2", None, None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "body: {body}");

    let (status, body) = send(
        &app,
        Method::GET,
        "/nerv/source?name=naoexiste",
        Some("secret"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "body: {body}");
    assert_eq!(body["error"], json!("not_found"));

    let (status, body) = send(&app, Method::GET, "/nerv/source", Some("secret"), None).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "body: {body}");
}

// 9. A query token never authenticates `/nerv/run`.
#[tokio::test]
async fn nerv_run_query_token_never_authenticates() {
    let pool = pool_test("nerv-query-token").await;
    let app = app_with_hub(
        pool.clone(),
        Some("secret"),
        Some(inert_worker(&pool)),
        Some(hub_routes()),
    )
    .await;

    let (status, body) = send(
        &app,
        Method::POST,
        "/nerv/run?token=secret",
        None,
        Some(json!({"namespace": "anime2", "config": MANIFEST})),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "body: {body}");
    assert_eq!(runs_count(&pool).await, 0);
    assert!(pipeline_slugs(&app).await.is_empty());
}

// 10. No active hub config (spec 32, item 2): the authenticated operator's source is
// accepted and applied. This test previously pinned fail-closed `source_not_allowed` for
// routes=None; spec 32 deliberately reverses that pin (clean install without `--config`),
// so the expectation flips here — the guard still demands the token first.
#[tokio::test]
async fn nerv_run_without_active_routes_accepts_authenticated_source() {
    let pool = pool_test("nerv-no-routes").await;
    let app = app_with_hub(
        pool.clone(),
        Some("secret"),
        Some(inert_worker(&pool)),
        None,
    )
    .await;

    // ANTES (no token): the guard closes the route; nothing applied or persisted.
    let (status, body) = send(
        &app,
        Method::POST,
        "/nerv/run",
        None,
        Some(json!({
            "namespace": "anime2",
            "config": MANIFEST,
            "name": "anime2",
            "source": GITHUB_SOURCE
        })),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "body: {body}");
    assert_eq!(body["error"], json!("unauthorized"));
    assert!(pipeline_slugs(&app).await.is_empty());
    let (status, _) = source_record(&app, "anime2").await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    // DEPOIS (authenticated operator, no hub config loaded): accepted, applied, pinned.
    let (status, body) = send(
        &app,
        Method::POST,
        "/nerv/run",
        Some("secret"),
        Some(json!({
            "namespace": "anime2",
            "config": MANIFEST,
            "name": "anime2",
            "source": GITHUB_SOURCE
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert!(
        body["error"].is_null(),
        "no error without hub config: {body}"
    );
    assert_eq!(body["applied"], json!(true));
    assert_eq!(body["hash"].as_str().map(str::len), Some(64));
    assert_eq!(
        runs_count(&pool).await,
        0,
        "applied only; no pipeline requested"
    );

    assert!(pipeline_slugs(&app).await.contains(&SLUG.to_string()));
    let (status, record) = source_record(&app, "anime2").await;
    assert_eq!(status, StatusCode::OK, "record: {record}");
    assert_eq!(record["source"], json!(CANONICAL_SOURCE));

    // Negative: nothing was stored under another name.
    let (status, _) = source_record(&app, "outro").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

// ---------------------------------------------------------------------------------------------
// `parse_nerv_source` — single owner of the accepted source shapes (reused by the CLI in Task 4).
// ---------------------------------------------------------------------------------------------

#[test]
fn parse_nerv_source_github_shorthand_is_canonicalized() {
    let spec = nervature::routes::parse_nerv_source(
        "https://github.com/ravileal/nervature@v1:stacks/anime2/nerv.json",
    )
    .expect("shorthand parses");
    assert_eq!(spec.kind, "github");
    assert_eq!(
        spec.canonical_url,
        "https://raw.githubusercontent.com/ravileal/nervature/v1/stacks/anime2/nerv.json"
    );
    assert_eq!(spec.git_ref.as_deref(), Some("v1"));
    assert_eq!(spec.manifest_path, "stacks/anime2/nerv.json");

    // Default path when `:path` is omitted.
    let spec = nervature::routes::parse_nerv_source("https://github.com/ravileal/nervature@main")
        .expect("shorthand without path parses");
    assert_eq!(spec.manifest_path, "nerv.json");
    assert_eq!(spec.git_ref.as_deref(), Some("main"));
}

#[test]
fn parse_nerv_source_raw_url_needs_an_explicit_ref() {
    let spec = nervature::routes::parse_nerv_source(
        "https://github.com/ravileal/nervature/raw/main/nerv.json",
    )
    .expect("raw form parses");
    assert_eq!(spec.kind, "https");
    assert_eq!(spec.git_ref.as_deref(), Some("main"));
    assert_eq!(spec.manifest_path, "nerv.json");

    let spec = nervature::routes::parse_nerv_source(
        "https://cdn.example.com/ravileal/nervature@v2/nerv.json",
    )
    .expect("@ref form parses");
    assert_eq!(spec.git_ref.as_deref(), Some("v2"));

    // Negative: a generic raw URL without any pinned-ref marker is refused.
    assert!(
        nervature::routes::parse_nerv_source(
            "https://raw.githubusercontent.com/ravileal/nervature/main/nerv.json"
        )
        .is_ok(),
        "canonical raw.githubusercontent.com form is a pinned GitHub source"
    );
    assert!(
        nervature::routes::parse_nerv_source(
            "https://cdn.example.com/ravileal/nervature/nerv.json"
        )
        .is_err(),
        "unpinned generic raw URL must not parse"
    );
}

#[test]
fn parse_nerv_source_canonical_raw_github_form_is_github_kind() {
    let spec = nervature::routes::parse_nerv_source(
        "https://raw.githubusercontent.com/ravileal/nervature/v1/stacks/anime2/nerv.json",
    )
    .expect("canonical raw form parses");
    assert_eq!(spec.kind, "github");
    assert_eq!(
        spec.canonical_url,
        "https://raw.githubusercontent.com/ravileal/nervature/v1/stacks/anime2/nerv.json"
    );
    assert_eq!(spec.git_ref.as_deref(), Some("v1"));
    assert_eq!(spec.manifest_path, "stacks/anime2/nerv.json");

    // No path segment: the default manifest name applies.
    let spec = nervature::routes::parse_nerv_source(
        "https://raw.githubusercontent.com/ravileal/nervature/main",
    )
    .expect("canonical raw form without path parses");
    assert_eq!(spec.manifest_path, "nerv.json");
    assert_eq!(spec.git_ref.as_deref(), Some("main"));

    // Negative: the same URL under a non-GitHub host keeps needing an explicit marker.
    assert!(nervature::routes::parse_nerv_source(
        "https://cdn.example.com/ravileal/nervature/v1/nerv.json"
    )
    .is_err());
}

#[test]
fn parse_nerv_source_is_idempotent_on_its_own_canonical_url() {
    // `nrv update` re-parses the stored canonical URL: parse(parse(x).canonical) must be stable.
    for x in [
        "https://github.com/ravileal/nervature@v1:stacks/nerv.json",
        "https://github.com/ravileal/nervature@main",
        "https://raw.githubusercontent.com/ravileal/nervature/v1/stacks/nerv.json",
        "https://raw.githubusercontent.com/ravileal/nervature/main/nerv.json",
        "https://github.com/ravileal/nervature/raw/main/nerv.json",
    ] {
        let first = nervature::routes::parse_nerv_source(x)
            .unwrap_or_else(|e| panic!("{x} must parse: {e}"));
        let second = nervature::routes::parse_nerv_source(&first.canonical_url)
            .unwrap_or_else(|e| panic!("canonical {} must reparse: {e}", first.canonical_url));
        assert_eq!(first, second, "parse must be idempotent for {x}");
    }
}

#[test]
fn parse_nerv_source_rejects_domain_only_http_and_bad_ports() {
    for bad in [
        "https://cdn.example.com/nerv.json",
        "https://cdn.example.com/",
        "http://github.com/ravileal/nervature@v1",
        "https://github.com/ravileal/nervature",
        "https://github.com/ravileal/nervature@:nerv.json",
        "https://github.com:8443/ravileal/nervature@v1",
        "",
    ] {
        assert!(
            nervature::routes::parse_nerv_source(bad).is_err(),
            "{bad:?} must be refused"
        );
    }
}

// F4b — adversarial: the allowlist is the hub's, never the submitted manifest's.
#[tokio::test]
async fn submitted_manifest_allowlist_never_authorizes_its_own_source() {
    let pool = pool_test("nerv-self-allow").await;
    // The body declares a nerv_sources block that WOULD trust evil/repo...
    let self_allowing_manifest = r#"{
      "version": 1,
      "namespace": "anime2",
      "nerv_sources": {"allowed":[{"domain":"https://raw.githubusercontent.com","repos":["evil/repo"]}]},
      "pipelines": [{"slug":"anime-tracker","name":"Anime tracker","stages":[{"name":"capture","command":"pipeline-capture"}]}]
    }"#;
    // ...but the hub's active config only trusts ravileal/nervature.
    let app = app_with_hub(
        pool.clone(),
        Some("secret"),
        Some(inert_worker(&pool)),
        Some(hub_routes()),
    )
    .await;

    let (status, body) = send(
        &app,
        Method::POST,
        "/nerv/run",
        Some("secret"),
        Some(json!({
            "namespace": "anime2",
            "config": self_allowing_manifest,
            "name": "evil",
            "source": "https://github.com/evil/repo@v1:nerv.json",
            "pipeline": SLUG
        })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "body: {body}");
    assert_eq!(body["error"], json!("source_not_allowed"));
    // Negative: nothing applied, nothing persisted.
    assert_eq!(runs_count(&pool).await, 0);
    assert!(pipeline_slugs(&app).await.is_empty());
    let (status, _) = source_record(&app, "evil").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

// F4b — query token never authenticates the read route either.
#[tokio::test]
async fn nerv_source_query_token_never_authenticates() {
    let pool = pool_test("nerv-source-query").await;
    let app = app_with_hub(
        pool.clone(),
        Some("secret"),
        Some(inert_worker(&pool)),
        Some(hub_routes()),
    )
    .await;

    let (status, body) = send(
        &app,
        Method::GET,
        "/nerv/source?name=anime2&token=secret",
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "body: {body}");
}

// F4b — credentials in a malformed source are never echoed back.
#[tokio::test]
async fn invalid_source_detail_redacts_credentials() {
    let pool = pool_test("nerv-redact").await;
    let app = app_with_hub(
        pool.clone(),
        Some("secret"),
        Some(inert_worker(&pool)),
        Some(hub_routes()),
    )
    .await;

    let (status, body) = send(
        &app,
        Method::POST,
        "/nerv/run",
        Some("secret"),
        Some(json!({
            "namespace": "anime2",
            "config": MANIFEST,
            "source": "https://user:supersecret@github.com/ravileal/nervature@v1"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "body: {body}");
    assert_eq!(body["error"], json!("invalid_source"));
    let text = body.to_string();
    assert!(!text.contains("supersecret"), "credential leaked: {text}");
    assert!(!text.contains("user:"), "userinfo leaked: {text}");
}

// F4b — a github.com rule authorizes the shorthand source (logical URL), not other hosts.
#[tokio::test]
async fn github_rule_authorizes_shorthand_but_not_other_hosts() {
    let pool = pool_test("nerv-github-rule").await;
    let app = app_with_hub(
        pool.clone(),
        Some("secret"),
        Some(inert_worker(&pool)),
        Some(hub_routes_with(json!([
            {"domain":"https://github.com","repos":["ravileal/nervature"]}
        ]))),
    )
    .await;

    let (status, body) = send(
        &app,
        Method::POST,
        "/nerv/run",
        Some("secret"),
        Some(json!({
            "namespace": "anime2",
            "config": MANIFEST,
            "name": "anime2",
            "source": GITHUB_SOURCE,
            "pipeline": SLUG
        })),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "body: {body}");
    assert_eq!(runs_count(&pool).await, 1);
    let (status, record) = source_record(&app, "anime2").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(record["source"], json!(CANONICAL_SOURCE));

    // Negative: the same github.com rule does not authorize another host (kind https).
    let (status, body) = send(
        &app,
        Method::POST,
        "/nerv/run",
        Some("secret"),
        Some(json!({
            "namespace": "anime2",
            "config": MANIFEST,
            "name": "outro",
            "source": "https://cdn.example.com/ravileal/nervature@v1/nerv.json"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "body: {body}");
    assert_eq!(body["error"], json!("source_not_allowed"));
}

#[test]
fn parse_nerv_source_errors_never_echo_credentials() {
    let err = nervature::routes::parse_nerv_source(
        "https://user:supersecret@github.com/ravileal/nervature@v1",
    )
    .expect_err("userinfo must be refused");
    assert!(!err.contains("supersecret"), "credential leaked: {err}");
    assert!(!err.contains("user:"), "userinfo leaked: {err}");

    // Query strings are masked too: a token in the query never reaches the message.
    let err =
        nervature::routes::parse_nerv_source("https://cdn.example.com/nerv.json?token=supersecret")
            .expect_err("domain-only must be refused");
    assert!(!err.contains("supersecret"), "query leaked: {err}");
}

// ---------------------------------------------------------------------------------------------
// Task 5 — `POST /nerv/update` (hash pin). State machine is unit-tested in-crate; here is the HTTP
// surface: auth, 404, allowlist and fetch failure.
// ---------------------------------------------------------------------------------------------

async fn seed_source(pool: &SqlitePool, name: &str, source: &str) {
    let store = nervature::db::AgentNervSourcesStore::new(pool.clone());
    store
        .upsert(&nervature::db::NervSource {
            name: name.to_string(),
            kind: "github".to_string(),
            source: source.to_string(),
            git_ref: "v1".to_string(),
            manifest_path: "nerv.json".to_string(),
            hash: "a".repeat(64),
            updated_at: "2026-12-11T19:00:00Z".to_string(),
        })
        .await
        .expect("seed source");
}

#[tokio::test]
async fn nerv_update_requires_token_and_ignores_query_token() {
    let pool = pool_test("nerv-update-auth").await;
    seed_source(&pool, "anime2", GITHUB_SOURCE).await;
    let app = app_with_hub(
        pool.clone(),
        Some("secret"),
        Some(inert_worker(&pool)),
        Some(hub_routes()),
    )
    .await;

    let (status, body) = send(
        &app,
        Method::POST,
        "/nerv/update",
        None,
        Some(json!({"name": "anime2"})),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "body: {body}");

    let (status, _) = send(
        &app,
        Method::POST,
        "/nerv/update?token=secret",
        None,
        Some(json!({"name": "anime2"})),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    // Negative: nothing moved, no source was created by the rejected calls.
    let (status, record) = source_record(&app, "anime2").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(record["hash"], "a".repeat(64));
}

#[tokio::test]
async fn nerv_update_unknown_name_is_404() {
    let pool = pool_test("nerv-update-404").await;
    let app = app_with_hub(
        pool.clone(),
        Some("secret"),
        Some(inert_worker(&pool)),
        Some(hub_routes()),
    )
    .await;

    let (status, body) = send(
        &app,
        Method::POST,
        "/nerv/update",
        Some("secret"),
        Some(json!({"name": "naoexiste"})),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "body: {body}");
    assert_eq!(body["error"], json!("not_found"));
}

#[tokio::test]
async fn nerv_update_source_outside_allowlist_is_rejected() {
    let pool = pool_test("nerv-update-not-allowed").await;
    seed_source(&pool, "evil", "https://github.com/evil/repo@v1:nerv.json").await;
    let app = app_with_hub(
        pool.clone(),
        Some("secret"),
        Some(inert_worker(&pool)),
        Some(hub_routes()),
    )
    .await;

    let (status, body) = send(
        &app,
        Method::POST,
        "/nerv/update",
        Some("secret"),
        Some(json!({"name": "evil", "force": true})),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "body: {body}");
    assert_eq!(body["error"], json!("source_not_allowed"));

    // Negative: the pin is untouched.
    let (status, record) = source_record(&app, "evil").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(record["hash"], "a".repeat(64));
    assert!(pipeline_slugs(&app).await.is_empty());
}

#[tokio::test]
async fn nerv_update_fetch_failure_is_502() {
    let pool = pool_test("nerv-update-502").await;
    seed_source(
        &pool,
        "local",
        "https://127.0.0.1:443/ravileal/nervature/raw/v1/nerv.json",
    )
    .await;
    let routes = hub_routes_with(json!([
        {"domain":"https://127.0.0.1","repos":["ravileal/nervature"]}
    ]));
    let app = app_with_hub(
        pool.clone(),
        Some("secret"),
        Some(inert_worker(&pool)),
        Some(routes),
    )
    .await;

    let (status, body) = send(
        &app,
        Method::POST,
        "/nerv/update",
        Some("secret"),
        Some(json!({"name": "local", "force": true})),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_GATEWAY, "body: {body}");
    assert_eq!(body["error"], json!("source_fetch_failed"));

    // Negative: nothing applied nor persisted by a failed fetch.
    assert!(pipeline_slugs(&app).await.is_empty());
    let (status, record) = source_record(&app, "local").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(record["hash"], "a".repeat(64));
}

// F6d — a raw.githubusercontent.com input URL is authorized by the github.com logical rule.
#[tokio::test]
async fn raw_github_input_is_authorized_by_the_logical_rule() {
    let pool = pool_test("nerv-raw-input").await;
    let app = app_with_hub(
        pool.clone(),
        Some("secret"),
        Some(inert_worker(&pool)),
        Some(hub_routes_with(json!([
            {"domain":"https://github.com","repos":["ravileal/nervature"]}
        ]))),
    )
    .await;

    let (status, body) = send(
        &app,
        Method::POST,
        "/nerv/run",
        Some("secret"),
        Some(json!({
            "namespace": "anime2",
            "config": MANIFEST,
            "name": "anime2",
            "source": "https://raw.githubusercontent.com/ravileal/nervature/v1/nerv.json",
            "pipeline": SLUG
        })),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "body: {body}");
    let (status, record) = source_record(&app, "anime2").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(record["source"], json!(CANONICAL_SOURCE));

    // Negative: a raw URL on another host is not covered by the github.com rule.
    let (status, body) = send(
        &app,
        Method::POST,
        "/nerv/run",
        Some("secret"),
        Some(json!({
            "namespace": "anime2",
            "config": MANIFEST,
            "name": "outro",
            "source": "https://cdn.example.com/ravileal/nervature/raw/v1/nerv.json"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "body: {body}");
    assert_eq!(body["error"], json!("source_not_allowed"));
}

// F6 gate — a stored source that no longer parses is a 500 and changes nothing.
#[tokio::test]
async fn nerv_update_invalid_stored_source_is_500_and_changes_nothing() {
    let pool = pool_test("nerv-update-invalid-stored").await;
    // Inserted directly: the API would never persist this shape.
    seed_source(&pool, "broken", "https://cdn.example.com/nerv.json").await;
    let app = app_with_hub(
        pool.clone(),
        Some("secret"),
        Some(inert_worker(&pool)),
        Some(hub_routes()),
    )
    .await;

    let (status, body) = send(
        &app,
        Method::POST,
        "/nerv/update",
        Some("secret"),
        Some(json!({"name": "broken", "force": true})),
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "body: {body}");
    assert_eq!(body["error"], json!("invalid_stored_source"));

    // Negative: the pin and the pipeline set are untouched.
    let (status, record) = source_record(&app, "broken").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(record["hash"], "a".repeat(64));
    assert!(pipeline_slugs(&app).await.is_empty());
}

// ---------------------------------------------------------------------------------------------
// Task 2 — declared inputs are revalidated in `/nerv/run` and secrets never reach SQLite.
// ---------------------------------------------------------------------------------------------

const MANIFEST_INPUTS: &str = r#"{
  "version": 1,
  "namespace": "anime2",
  "pipelines": [{
    "slug": "anime-tracker",
    "name": "Anime tracker",
    "stages": [{"name": "capture", "command": "pipeline-capture"}],
    "inputs": [
      {"name": "TARGET", "label": "Target", "kind": "text", "required": true},
      {"name": "MODE", "label": "Mode", "kind": "select", "required": true, "options": ["a", "b"]},
      {"name": "FORCE", "label": "Force", "kind": "confirm"},
      {"name": "TOKEN", "label": "Token", "kind": "secret", "required": true}
    ]
  }]
}"#;

const MANIFEST_SECRET_DEFAULT: &str = r#"{
  "version": 1,
  "namespace": "anime2",
  "pipelines": [{
    "slug": "anime-tracker",
    "name": "Anime tracker",
    "stages": [{"name": "capture", "command": "pipeline-capture"}],
    "inputs": [{"name": "TOKEN", "label": "Token", "kind": "secret", "default": "hunter2"}]
  }]
}"#;

async fn run_input(pool: &SqlitePool, run_id: i64) -> Option<String> {
    sqlx::query_scalar("SELECT input FROM pipeline_runs WHERE id = ?")
        .bind(run_id)
        .fetch_one(pool)
        .await
        .expect("run input")
}

fn declared_inputs() -> Value {
    json!({"inputs": {
        "TARGET": "anime2",
        "MODE": "a",
        "FORCE": "true",
        "TOKEN": "hunter2"
    }})
}

async fn post_declared_run(app: &Router, input: Value) -> (StatusCode, Value) {
    send(
        app,
        Method::POST,
        "/nerv/run",
        Some("secret"),
        Some(json!({
            "namespace": "anime2",
            "config": MANIFEST_INPUTS,
            "name": "anime2",
            "source": GITHUB_SOURCE,
            "pipeline": SLUG,
            "input": input
        })),
    )
    .await
}

#[tokio::test]
async fn nerv_run_unknown_input_is_400_before_apply() {
    let pool = pool_test("nerv-unknown-input").await;
    let app = app_with_hub(
        pool.clone(),
        Some("secret"),
        Some(inert_worker(&pool)),
        Some(hub_routes()),
    )
    .await;

    let mut input = declared_inputs();
    input["inputs"]["NOPE"] = json!("x");
    let (status, body) = post_declared_run(&app, input).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "body: {body}");
    assert_eq!(body["error"], json!("unknown_input"));

    // Negative: rejected before apply, so no pipeline, run or source pin was written.
    assert_eq!(runs_count(&pool).await, 0);
    assert!(pipeline_slugs(&app).await.is_empty());
    let (status, _) = source_record(&app, "anime2").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn nerv_run_invalid_input_type_or_option_is_400_before_apply() {
    let pool = pool_test("nerv-invalid-input").await;
    let app = app_with_hub(
        pool.clone(),
        Some("secret"),
        Some(inert_worker(&pool)),
        Some(hub_routes()),
    )
    .await;

    let cases = [
        ("TARGET", json!(7)),
        ("MODE", json!(1)),
        ("MODE", json!("c")),
        ("FORCE", json!("maybe")),
        ("TOKEN", json!(false)),
    ];
    for (field, value) in cases {
        let mut input = declared_inputs();
        input["inputs"][field] = value.clone();
        let (status, body) = post_declared_run(&app, input).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{field}={value}: {body}");
        assert_eq!(body["error"], json!("invalid_input"), "{field}: {body}");
    }

    assert_eq!(runs_count(&pool).await, 0);
    assert!(pipeline_slugs(&app).await.is_empty());
}

#[tokio::test]
async fn nerv_run_missing_required_input_is_400_before_apply() {
    let pool = pool_test("nerv-missing-input").await;
    let app = app_with_hub(
        pool.clone(),
        Some("secret"),
        Some(inert_worker(&pool)),
        Some(hub_routes()),
    )
    .await;

    // Absent key, empty and whitespace-only secret all count as missing required values.
    let mut without = declared_inputs();
    without["inputs"]
        .as_object_mut()
        .expect("object")
        .remove("TOKEN");
    for input in [
        without,
        json!({"inputs": {"TARGET": "anime2", "MODE": "a", "TOKEN": ""}}),
        json!({"inputs": {"TARGET": "anime2", "MODE": "a", "TOKEN": "   "}}),
    ] {
        let (status, body) = post_declared_run(&app, input).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "body: {body}");
        assert_eq!(body["error"], json!("missing_input"), "body: {body}");
    }

    // No `inputs` object at all cannot satisfy the declared required fields.
    let (status, body) = post_declared_run(&app, json!({"url": "episode-1"})).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "body: {body}");
    assert_eq!(body["error"], json!("missing_input"));

    assert_eq!(runs_count(&pool).await, 0);
    assert!(pipeline_slugs(&app).await.is_empty());
}

const MANIFEST_CONDITIONAL: &str = r#"{
  "version": 1,
  "namespace": "anime2",
  "pipelines": [{
    "slug": "anime-tracker",
    "name": "Anime tracker",
    "stages": [{"name": "capture", "command": "pipeline-capture"}],
    "inputs": [
      {"name": "STACK", "label": "Stack", "kind": "select", "required": true, "options": ["headless", "plex"]},
      {"name": "CLAIM", "label": "Claim", "kind": "secret", "required": true, "when": "STACK=plex"}
    ]
  }]
}"#;

#[tokio::test]
async fn conditional_required_input_only_bites_when_condition_matches() {
    let pool = pool_test("nerv-conditional-input").await;
    let app = app_with_hub(
        pool.clone(),
        Some("secret"),
        Some(inert_worker(&pool)),
        Some(hub_routes()),
    )
    .await;

    let post = |input: Value| {
        let app = app.clone();
        async move {
            send(
                &app,
                Method::POST,
                "/nerv/run",
                Some("secret"),
                Some(json!({
                    "namespace": "anime2",
                    "config": MANIFEST_CONDITIONAL,
                    "pipeline": SLUG,
                    "input": input
                })),
            )
            .await
        }
    };

    // Condition misses (headless): the conditional required field may be absent.
    let (status, body) = post(json!({"inputs": {"STACK": "headless"}})).await;
    assert_eq!(status, StatusCode::ACCEPTED, "body: {body}");

    // Condition matches (plex) without the field: still missing_input, nothing applied.
    let (status, body) = post(json!({"inputs": {"STACK": "plex"}})).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "body: {body}");
    assert_eq!(body["error"], json!("missing_input"), "body: {body}");

    // Condition matches with the field: accepted.
    let (status, body) = post(json!({"inputs": {"STACK": "plex", "CLAIM": "claim-1"}})).await;
    assert_eq!(status, StatusCode::ACCEPTED, "body: {body}");

    assert_eq!(runs_count(&pool).await, 2);
}

const MANIFEST_LABELED_SELECT: &str = r#"{
  "version": 1,
  "namespace": "anime2",
  "pipelines": [{
    "slug": "anime-tracker",
    "name": "Anime tracker",
    "stages": [{"name": "capture", "command": "pipeline-capture"}],
    "inputs": [
      {"name": "STACK", "label": "Stack", "kind": "select", "required": true, "default": "headless",
       "options": [{"value": "headless", "label": "AniDeck"}, "plex", "jellyfin"]}
    ]
  }]
}"#;

#[tokio::test]
async fn labeled_select_accepts_value_and_rejects_label() {
    let pool = pool_test("nerv-labeled-select").await;
    let app = app_with_hub(
        pool.clone(),
        Some("secret"),
        Some(inert_worker(&pool)),
        Some(hub_routes()),
    )
    .await;

    let post = |input: Value| {
        let app = app.clone();
        async move {
            send(
                &app,
                Method::POST,
                "/nerv/run",
                Some("secret"),
                Some(json!({
                    "namespace": "anime2",
                    "config": MANIFEST_LABELED_SELECT,
                    "pipeline": SLUG,
                    "input": input
                })),
            )
            .await
        }
    };

    // The value is what the run carries; the label is display-only.
    let (status, body) = post(json!({"inputs": {"STACK": "headless"}})).await;
    assert_eq!(status, StatusCode::ACCEPTED, "body: {body}");

    let (status, body) = post(json!({"inputs": {"STACK": "AniDeck"}})).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "body: {body}");
    assert_eq!(body["error"], json!("invalid_input"), "body: {body}");

    assert_eq!(runs_count(&pool).await, 1);
}

#[tokio::test]
async fn nerv_run_masks_secret_in_sqlite_and_keeps_the_value_in_memory() {
    let pool = pool_test("nerv-secret-mask").await;
    let worker = inert_worker(&pool);
    let app = app_with_hub(
        pool.clone(),
        Some("secret"),
        Some(worker.clone()),
        Some(hub_routes()),
    )
    .await;

    let (status, body) = post_declared_run(&app, declared_inputs()).await;
    assert_eq!(status, StatusCode::ACCEPTED, "body: {body}");
    let run_id = body["run_id"].as_i64().expect("run id");

    let text = run_input(&pool, run_id).await.expect("stored input");
    let stored: Value = serde_json::from_str(&text).expect("input json");
    assert_eq!(stored["inputs"]["TOKEN"], json!("***"));
    assert_eq!(stored["inputs"]["TARGET"], json!("anime2"));
    // The persisted body records which names the manifest declared, so the worker injects only
    // the intersection and never invents an `EVENT_HUB_INPUT_*` from arbitrary input.
    assert_eq!(
        stored["__nrv_inputs"]["declared"],
        json!(["FORCE", "MODE", "TARGET", "TOKEN"])
    );
    assert_eq!(stored["__nrv_inputs"]["secret"], json!(["TOKEN"]));
    assert!(!text.contains("hunter2"), "secret leaked to SQLite: {text}");

    // The real value lives only in the worker's volatile map, keyed by run id.
    assert_eq!(worker.secret(run_id, "TOKEN").as_deref(), Some("hunter2"));
    assert!(worker.secret(run_id, "TARGET").is_none());
}

#[tokio::test]
async fn read_routes_hide_the_internal_input_metadata() {
    let pool = pool_test("nerv-read-input-meta").await;
    let app = app_with_hub(
        pool.clone(),
        Some("secret"),
        Some(inert_worker(&pool)),
        Some(hub_routes()),
    )
    .await;

    let (status, body) = post_declared_run(&app, declared_inputs()).await;
    assert_eq!(status, StatusCode::ACCEPTED, "body: {body}");
    let run_id = body["run_id"].as_i64().expect("run id");

    let (status, detail) = send(
        &app,
        Method::GET,
        &format!("/pipeline-runs/{run_id}"),
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {detail}");
    assert!(
        detail["run"]["input"].get("__nrv_inputs").is_none(),
        "internal metadata leaked from the detail: {detail}"
    );
    assert_eq!(detail["run"]["input"]["inputs"]["TARGET"], json!("anime2"));
    assert_eq!(detail["run"]["input"]["inputs"]["TOKEN"], json!("***"));

    let (status, body) = send(
        &app,
        Method::GET,
        &format!("/pipelines/{SLUG}/runs"),
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    let runs = body.as_array().expect("runs array");
    assert_eq!(runs.len(), 1, "body: {body}");
    assert!(
        runs[0]["input"].get("__nrv_inputs").is_none(),
        "internal metadata leaked from the list: {}",
        runs[0]
    );
    assert_eq!(runs[0]["input"]["inputs"]["TARGET"], json!("anime2"));
    assert_eq!(runs[0]["input"]["inputs"]["TOKEN"], json!("***"));
}

#[tokio::test]
async fn nerv_run_without_declared_inputs_keeps_arbitrary_input() {
    let pool = pool_test("nerv-arbitrary-input").await;
    let app = app_with_hub(
        pool.clone(),
        Some("secret"),
        Some(inert_worker(&pool)),
        Some(hub_routes()),
    )
    .await;

    let input = json!({"inputs": {"UNKNOWN": "still allowed"}, "matrix": {"os": ["linux"]}});
    let (status, body) = send(
        &app,
        Method::POST,
        "/nerv/run",
        Some("secret"),
        Some(json!({
            "namespace": "anime2",
            "config": MANIFEST,
            "name": "anime2",
            "source": GITHUB_SOURCE,
            "pipeline": SLUG,
            "input": input
        })),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "body: {body}");

    let run_id = body["run_id"].as_i64().expect("run id");
    let text = run_input(&pool, run_id).await.expect("stored input");
    let stored: Value = serde_json::from_str(&text).expect("input json");
    assert_eq!(stored, input, "arbitrary input is stored untouched");
}

#[tokio::test]
async fn nerv_run_rejects_invalid_declared_inputs_block_before_apply() {
    let pool = pool_test("nerv-invalid-inputs-block").await;
    let app = app_with_hub(
        pool.clone(),
        Some("secret"),
        Some(inert_worker(&pool)),
        Some(hub_routes()),
    )
    .await;

    let (status, body) = send(
        &app,
        Method::POST,
        "/nerv/run",
        Some("secret"),
        Some(json!({
            "namespace": "anime2",
            "config": MANIFEST_SECRET_DEFAULT,
            "name": "anime2",
            "source": GITHUB_SOURCE,
            "pipeline": SLUG
        })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "body: {body}");
    assert_eq!(body["error"], json!("invalid_manifest"));
    let detail = body["detail"].as_str().unwrap_or_default();
    assert!(detail.contains("secret"), "detail: {detail}");
    assert!(detail.contains("default"), "detail: {detail}");

    // Negative: nothing applied, run created or pin persisted.
    assert_eq!(runs_count(&pool).await, 0);
    assert!(pipeline_slugs(&app).await.is_empty());
    let (status, _) = source_record(&app, "anime2").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}
