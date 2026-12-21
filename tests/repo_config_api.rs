use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use axum::Router;
use serde_json::{json, Value};
use sqlx::SqlitePool;
use std::sync::Arc;
use tower::ServiceExt;

use nervature::api::{self, AppState};
use nervature::cache::SubscriberCache;
use nervature::db;
use nervature::mesh;

fn base_state(pool: SqlitePool, mesh_cfg: mesh::MeshConfig) -> AppState {
    let (recarga, _rx) = tokio::sync::watch::channel(0u64);
    AppState {
        logs: Default::default(),
        pool,
        cache: Arc::new(SubscriberCache::new()),
        recarga,
        hmac_secret: None,
        routes: Arc::new(std::sync::RwLock::new(None)),
        fila: nervature::fila::FilaAviso::nova(),
        http: nervature::dashboard::probe_client().expect("probe client"),
        started: chrono::Utc::now(),
        stream: nervature::stream::StreamHub::new(),
        executor: None,
        pipeline_worker: None,
        pipeline_events: std::sync::Arc::new(nervature::pipeline_events::PipelineEventHub::default()),
        mesh: mesh_cfg,
        group_gate: None,
        ephemeral: None,
        mdns: Arc::new(std::sync::RwLock::new(None)),
        mdns_config: Arc::new(std::sync::RwLock::new(Default::default())),
        legacy_mdns: Arc::new(std::sync::RwLock::new(None)),
        nginx: None,
        config_path: std::path::PathBuf::new(),
        executor_scripts: std::path::PathBuf::new(),
        reload_lock: Arc::new(tokio::sync::Mutex::new(())),
    }
}

fn mesh_cfg() -> mesh::MeshConfig {
    mesh::MeshConfig {
        name: Some("node-a".into()),
        token: Some("secret".into()),
        ..Default::default()
    }
}

fn app(pool: SqlitePool) -> Router {
    api::router(base_state(pool, mesh_cfg()))
}

async fn pool_temporario() -> (SqlitePool, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("temp dir");
    let path = dir.path().join("test.db");
    let pool = db::init(path.to_str().unwrap()).await.expect("init db");
    (pool, dir)
}

async fn send(
    app: &Router,
    method: Method,
    uri: &str,
    body: Option<Value>,
    token: Option<&str>,
) -> (StatusCode, Value) {
    let mut builder = Request::builder().method(method).uri(uri);
    if let Some(token) = token {
        builder = builder.header("x-mesh-token", token);
    }
    let req = if let Some(body) = body {
        builder
            .header("content-type", "application/json")
            .body(Body::from(serde_json::to_vec(&body).unwrap()))
            .unwrap()
    } else {
        builder.body(Body::empty()).unwrap()
    };
    let resp = app.clone().oneshot(req).await.expect("response");
    let status = resp.status();
    let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .unwrap();
    let json: Value = serde_json::from_slice(&bytes)
        .unwrap_or_else(|_| json!({"_raw": String::from_utf8_lossy(&bytes).to_string()}));
    (status, json)
}

fn config_yaml(ns: &str, topic: &str) -> String {
    format!(
        "version: 1\nnamespace: {ns}\ntopics:\n  {topic}:\n    description: d\n    subscribers: []\n"
    )
}

#[tokio::test]
async fn plan_does_not_apply_and_returns_summary() {
    let (pool, _dir) = pool_temporario().await;
    let app = app(pool.clone());

    let (status, body) = send(
        &app,
        Method::POST,
        "/config/plan",
        Some(json!({
            "namespace": "anime2",
            "config": config_yaml("anime2", "anime.downloaded")
        })),
        Some("secret"),
    )
    .await;

    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["dry_run"], true);
    assert_eq!(body["changed"], true);
    assert_eq!(body["summary"]["topics_criados"], 1);

    // Plan must not create the topic.
    let topics = db::topics::list_topics(&pool).await.unwrap();
    assert!(
        topics.iter().all(|t| t.name != "anime.downloaded"),
        "plan must not apply: {:?}",
        topics.iter().map(|t| &t.name).collect::<Vec<_>>()
    );

    // Plan must not record a sync run.
    let runs = db::config_sync::list_sync_runs(
        &pool,
        db::config_sync::SyncRunFilter {
            namespace: Some("anime2"),
            repo: None,
            limit: 50,
        },
    )
    .await
    .unwrap();
    assert!(runs.is_empty(), "plan must not record runs: {:?}", runs.len());
}

#[tokio::test]
async fn apply_records_run_and_list_runs_returns_it() {
    let (pool, _dir) = pool_temporario().await;
    let app = app(pool.clone());

    let (status, body) = send(
        &app,
        Method::POST,
        "/config/apply",
        Some(json!({
            "namespace": "anime2",
            "config": config_yaml("anime2", "anime.downloaded"),
            "dry_run": false,
            "prune": false
        })),
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["changed"], true);

    let (status, listed) = send(
        &app,
        Method::GET,
        "/config/sync-runs?namespace=anime2&limit=10",
        None,
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{listed}");
    let runs = listed["runs"].as_array().expect("runs array");
    assert_eq!(runs.len(), 1);
    assert_eq!(runs[0]["namespace"], "anime2");
    assert_eq!(runs[0]["status"], "applied");
    // config_body must not leak in listing
    assert!(runs[0].get("config_body").is_none(), "config_body must not be serialized: {listed}");

    // status summary
    let (status, st) = send(&app, Method::GET, "/config/status", None, Some("secret")).await;
    assert_eq!(status, StatusCode::OK, "{st}");
    let counts = st["counts_by_status"].as_array().unwrap();
    assert!(counts.iter().any(|c| c["status"] == "applied" && c["count"] == 1), "{st}");
    let last = st["last_runs_by_target"].as_array().unwrap();
    assert_eq!(last.len(), 1);
    assert_eq!(last[0]["namespace"], "anime2");
    assert_eq!(last[0]["status"], "applied");
}

#[tokio::test]
async fn rollback_reapplies_last_applied_config() {
    let (pool, _dir) = pool_temporario().await;
    let app = app(pool.clone());

    // v1: one topic
    let (status, _) = send(
        &app,
        Method::POST,
        "/config/apply",
        Some(json!({
            "namespace": "anime2",
            "config": config_yaml("anime2", "anime.downloaded")
        })),
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    // v2: different topic (adds another topic; prune false so v1 remains but history records v2)
    let (status, _) = send(
        &app,
        Method::POST,
        "/config/apply",
        Some(json!({
            "namespace": "anime2",
            "config": config_yaml("anime2", "anime.updated")
        })),
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    // confirm v2 created anime.updated
    let topics = db::topics::list_topics(&pool).await.unwrap();
    assert!(topics.iter().any(|t| t.name == "anime.updated"));

    // rollback should reapply the last applied (v2) config body. Applying v2 again is idempotent.
    let (status, body) = send(
        &app,
        Method::POST,
        "/config/rollback",
        Some(json!({"namespace": "anime2"})),
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["namespace"], "anime2");
    assert!(body["rolled_back_to_run_id"].as_i64().unwrap() > 0);
    assert_eq!(body["changed"], false, "reapplying same config should be no-op: {body}");
    assert!(body["summary"].is_object());

    // rollback itself is recorded as an applied run
    let (status, listed) = send(
        &app,
        Method::GET,
        "/config/sync-runs?namespace=anime2&limit=10",
        None,
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{listed}");
    let runs = listed["runs"].as_array().unwrap();
    // v1 apply + v2 apply + rollback apply = 3
    assert_eq!(runs.len(), 3, "{listed}");
    assert_eq!(runs[0]["status"], "applied");
    assert_eq!(runs[0]["provider"], "rollback");
}

#[tokio::test]
async fn rollback_returns_error_when_no_history() {
    let (pool, _dir) = pool_temporario().await;
    let app = app(pool.clone());

    let (status, body) = send(
        &app,
        Method::POST,
        "/config/rollback",
        Some(json!({"namespace": "missing"})),
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    let err = body["error"].as_str().unwrap_or("");
    assert!(err.contains("no applied config") || err.contains("not found"), "{body}");
    assert_eq!(body["namespace"], "missing");
}

#[tokio::test]
async fn rollback_returns_error_when_body_too_large_not_stored() {
    let (pool, _dir) = pool_temporario().await;
    // Insert an applied run manually with no config_body to simulate old/oversized row.
    let run = db::config_sync::insert_sync_run(
        &pool,
        &db::config_sync::NewConfigSyncRun {
            provider: "github",
            repo: "acme/repo",
            namespace: "big",
            ref_name: Some("refs/heads/main"),
            sha: "sha1",
            config_path: Some(".event-hub.yml"),
            status: "applied",
            summary_json: None,
            error: None,
            config_body: None,
        },
    )
    .await
    .unwrap();
    assert!(run.config_body.is_none());

    let app = app(pool);
    let (status, body) = send(
        &app,
        Method::POST,
        "/config/rollback",
        Some(json!({"namespace": "big"})),
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
}

#[tokio::test]
async fn sync_runs_endpoint_requires_token_when_configured() {
    let (pool, _dir) = pool_temporario().await;
    let app = app(pool);

    let (status, body) = send(&app, Method::GET, "/config/sync-runs", None, None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "{body}");

    let (status, _body) = send(&app, Method::GET, "/config/status", None, None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn applied_run_stores_body_only_when_small_enough() {
    let (pool, _dir) = pool_temporario().await;

    // Small applied body is stored.
    let small = "version: 1\nnamespace: anime2\ntopics: {}\n";
    let run = db::config_sync::insert_sync_run(
        &pool,
        &db::config_sync::NewConfigSyncRun {
            provider: "manual",
            repo: "manual/anime2",
            namespace: "anime2",
            ref_name: None,
            sha: "sha-small",
            config_path: None,
            status: "applied",
            summary_json: None,
            error: None,
            config_body: Some(small),
        },
    )
    .await
    .unwrap();
    assert_eq!(run.config_body.as_deref(), Some(small));

    // Too-large applied body is NOT stored.
    let big = "a".repeat(db::config_sync::MAX_STORED_CONFIG_BODY_BYTES + 1);
    let run_big = db::config_sync::insert_sync_run(
        &pool,
        &db::config_sync::NewConfigSyncRun {
            provider: "manual",
            repo: "manual/anime2",
            namespace: "anime2",
            ref_name: None,
            sha: "sha-big",
            config_path: None,
            status: "applied",
            summary_json: None,
            error: None,
            config_body: Some(&big),
        },
    )
    .await
    .unwrap();
    assert!(run_big.config_body.is_none(), "big body must not be stored");

    // Non-applied status is not stored even if small.
    let run_err = db::config_sync::insert_sync_run(
        &pool,
        &db::config_sync::NewConfigSyncRun {
            provider: "manual",
            repo: "manual/anime2",
            namespace: "anime2",
            ref_name: None,
            sha: "sha-err",
            config_path: None,
            status: "error",
            summary_json: None,
            error: Some("boom"),
            config_body: Some(small),
        },
    )
    .await
    .unwrap();
    assert!(run_err.config_body.is_none(), "non-applied must not store body");
}

#[tokio::test]
async fn github_sync_applied_run_is_rollbackable() {
    let (pool, _dir) = pool_temporario().await;

    // seed mapping + sync (applied) so config_body is stored by sync path
    db::config_sync::upsert_mapping(
        &pool,
        &db::config_sync::NewConfigRepoMapping {
            provider: "github",
            repo: "acme/anime2",
            namespace: "anime2",
            config_path: ".event-hub.yml",
            enabled: true,
        },
    )
    .await
    .unwrap();

    #[derive(Clone, Default)]
    struct F {
        files: std::sync::Arc<std::sync::Mutex<std::collections::BTreeMap<String, String>>>,
    }
    impl nervature::repo_sync::ConfigFetcher for F {
        async fn fetch_config(&self, repo: &str, path: &str, sha: &str) -> anyhow::Result<Option<String>> {
            Ok(self.files.lock().unwrap().get(&format!("{repo}\0{path}\0{sha}")).cloned())
        }
    }

    let fetcher = F::default();
    fetcher.files.lock().unwrap().insert(
        "acme/anime2\0.event-hub.yml\0sha1".to_string(),
        "version: 1\nnamespace: anime2\ntopics:\n  anime.downloaded:\n    subscribers: []\n".to_string(),
    );
    let payload = serde_json::json!({
        "ref": "refs/heads/main",
        "after": "sha1",
        "repository": { "full_name": "acme/anime2" }
    });
    let out = nervature::repo_sync::sync_github_push(&pool, &fetcher, &payload).await.unwrap();
    assert_eq!(out.status, "applied");

    // Rollback endpoint should find the stored body.
    let app = app(pool.clone());
    let (status, body) = send(
        &app,
        Method::POST,
        "/config/rollback",
        Some(json!({"namespace":"anime2"})),
        Some("secret"),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["namespace"], "anime2");
    assert_eq!(body["changed"], false);
}
