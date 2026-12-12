//! Task 2 of the online config reload: `POST /config/reload`.
//!
//! The route is fail-closed (no configured token = 401, like `/nginx/*`), rejects an invalid
//! manifest with 400 *before* mutating the DB, and on success applies the declarative sections
//! with `prune=false` and signals the subscriber-cache reload (`recarga`).

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use axum::Router;
use serde_json::{json, Value};
use sqlx::SqlitePool;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::sync::watch;
use tower::ServiceExt;

use nervature::api::{self, AppState};
use nervature::cache::SubscriberCache;
use nervature::db;
use nervature::mesh;

fn base_state(
    pool: SqlitePool,
    mesh_cfg: mesh::MeshConfig,
    config_path: PathBuf,
    recarga: watch::Sender<u64>,
) -> AppState {
    AppState {
        pool,
        cache: Arc::new(SubscriberCache::new()),
        recarga,
        hmac_secret: None,
        routes: Arc::new(std::sync::RwLock::new(None)),
        config_path,
        reload_lock: Arc::new(tokio::sync::Mutex::new(())),
        fila: nervature::fila::FilaAviso::nova(),
        http: nervature::dashboard::probe_client().expect("probe client"),
        started: chrono::Utc::now(),
        stream: nervature::stream::StreamHub::new(),
        executor: None,
        pipeline_worker: None,
        mesh: mesh_cfg,
        group_gate: None,
        ephemeral: None,
        mdns: Arc::new(std::sync::RwLock::new(None)),
        mdns_config: Arc::new(std::sync::RwLock::new(Default::default())),
        legacy_mdns: Arc::new(std::sync::RwLock::new(None)),
        nginx: None,
    }
}

fn mesh_cfg(token: Option<&str>) -> mesh::MeshConfig {
    mesh::MeshConfig {
        name: Some("node-a".into()),
        token: token.map(str::to_string),
        ..Default::default()
    }
}

async fn pool_temporario() -> (SqlitePool, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("temp dir");
    let path = dir.path().join("test.db");
    let pool = db::init(path.to_str().unwrap()).await.expect("init db");
    (pool, dir)
}

async fn send(app: &Router, token: Option<&str>) -> (StatusCode, Value) {
    let mut builder = Request::builder()
        .method(Method::POST)
        .uri("/config/reload");
    if let Some(token) = token {
        builder = builder.header("x-mesh-token", token);
    }
    let resp = app
        .clone()
        .oneshot(builder.body(Body::empty()).unwrap())
        .await
        .expect("response");
    let status = resp.status();
    let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .unwrap();
    let json: Value = serde_json::from_slice(&bytes)
        .unwrap_or_else(|_| json!({"_raw": String::from_utf8_lossy(&bytes).to_string()}));
    (status, json)
}

fn write_config(path: &Path, body: &str) {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).unwrap();
    }
    std::fs::write(path, body).unwrap();
}

const CONFIG: &str = r#"{
  "topics": {
    "anime.downloaded": {
      "description": "episode downloaded",
      "subscribers": []
    }
  }
}"#;

/// A config that passes `validate()` but fails `provision::aplicar(dry_run=true)`: the duplicate
/// activity slug is only caught when the reconcile walks the rows, which is exactly why the reload
/// runs a dry-run before touching the DB.
const DUPLICATE_ACTIVITY: &str = r#"{
  "topics": {
    "anime.scan": {"subscribers": []}
  },
  "activities": [
    {"slug": "dup", "name": "A", "topic": "anime.scan",
     "schedule": {"kind": "interval", "interval_minutes": 30}},
    {"slug": "dup", "name": "B", "topic": "anime.scan",
     "schedule": {"kind": "interval", "interval_minutes": 60}}
  ]
}"#;

fn app(pool: SqlitePool, token: Option<&str>, path: PathBuf) -> (Router, watch::Receiver<u64>) {
    let (recarga, rx) = watch::channel(0u64);
    let state = base_state(pool, mesh_cfg(token), path, recarga);
    (api::router(state), rx)
}

async fn topic_names(pool: &SqlitePool) -> Vec<String> {
    db::topics::list_topics(pool)
        .await
        .unwrap()
        .into_iter()
        .map(|t| t.name)
        .collect()
}

#[tokio::test]
async fn reload_without_configured_token_is_401_and_mutates_nothing() {
    let (pool, dir) = pool_temporario().await;
    let path = dir.path().join("events.json");
    write_config(&path, CONFIG);
    let (app, rx) = app(pool.clone(), None, path);

    // Empty token configured: the route stays closed even with a header.
    let (status, body) = send(&app, Some("anything")).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "{body}");

    // ANTES == DEPOIS: nothing was provisioned and the cache reload was not signaled.
    assert!(topic_names(&pool).await.is_empty());
    assert!(!rx.has_changed().unwrap());
}

#[tokio::test]
async fn reload_with_wrong_token_is_401_and_mutates_nothing() {
    let (pool, dir) = pool_temporario().await;
    let path = dir.path().join("events.json");
    write_config(&path, CONFIG);
    let (app, rx) = app(pool.clone(), Some("secret"), path);

    for token in [None, Some("wrong")] {
        let (status, body) = send(&app, token).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "{body}");
    }
    // `?token=` in the query is not an auth path and is never consulted (route has no query auth).
    assert!(topic_names(&pool).await.is_empty());
    assert!(!rx.has_changed().unwrap());
}

#[tokio::test]
async fn invalid_manifest_is_400_and_leaves_the_db_untouched() {
    let (pool, dir) = pool_temporario().await;
    let path = dir.path().join("events.json");
    write_config(&path, "{ this is not json");
    let (app, rx) = app(pool.clone(), Some("secret"), path);

    let (status, body) = send(&app, Some("secret")).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(body["error"], json!("invalid_config"), "{body}");
    assert_eq!(body["applied"], json!([]));
    assert_eq!(body["failed"], json!(["config"]));

    assert!(topic_names(&pool).await.is_empty());
    assert!(!rx.has_changed().unwrap());

    // NEGATIVO: a 400 is not a 200 with `failed` — the caller must see the invalid config.
    assert_ne!(status, StatusCode::OK);
}

#[tokio::test]
async fn config_that_passes_validate_but_fails_the_dry_run_is_400_with_no_mutation() {
    let (pool, dir) = pool_temporario().await;
    let path = dir.path().join("events.json");
    write_config(&path, DUPLICATE_ACTIVITY);
    let (app, rx) = app(pool.clone(), Some("secret"), path);

    let (status, body) = send(&app, Some("secret")).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(body["error"], json!("invalid_config"), "{body}");

    // The dry-run found the duplicate before the real apply: no topic, no activity, no reload.
    assert!(topic_names(&pool).await.is_empty());
    assert!(!rx.has_changed().unwrap());
}

#[tokio::test]
async fn valid_manifest_applies_the_db_and_signals_recarga() {
    let (pool, dir) = pool_temporario().await;
    let path = dir.path().join("events.json");
    write_config(&path, CONFIG);
    let (app, mut rx) = app(pool.clone(), Some("secret"), path);

    // ANTES: no topic, cache reload not signaled.
    assert!(topic_names(&pool).await.is_empty());
    assert!(!rx.has_changed().unwrap());

    let (status, body) = send(&app, Some("secret")).await;

    // DURANTE/DEPOIS: 200 with the section report, the topic exists and `recarga` moved.
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["applied"], json!(["db", "routes"]), "{body}");
    // `mdns` is an inert block here (absent in CONFIG): reported unchanged, never applied.
    assert_eq!(body["unchanged"], json!(["mdns"]), "{body}");
    assert_eq!(body["failed"], json!([]), "{body}");
    assert_eq!(
        body["requires_restart"],
        json!(["mesh", "token", "dashboard"]),
        "{body}"
    );
    assert_eq!(
        topic_names(&pool).await,
        vec!["anime.downloaded".to_string()]
    );
    assert!(rx.has_changed().unwrap());
    assert_eq!(*rx.borrow_and_update(), 1);
}
