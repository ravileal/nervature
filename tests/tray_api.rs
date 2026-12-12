//! Task 2 of the tray launcher: `GET /tray/menu`.
//!
//! Contract pinned here:
//! - the route reuses the fail-closed `/nginx/*` guard: no configured token or a wrong/absent
//!   header answers `401`, and the menu is never rendered in that case;
//! - a valid token answers `200` with exactly the declared items, in declaration order;
//! - when `--executor-scripts` points at a directory readable by this process, items whose
//!   script does not exist are omitted (positive and negative assertions);
//! - when that directory does not exist in this process, the declared items are served as-is;
//! - a `nrv config reload` swap is visible to the next request without restarting the hub.

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use axum::Router;
use serde_json::{json, Value};
use sqlx::SqlitePool;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};
use tokio::sync::watch;
use tower::ServiceExt;

use nervature::api::{self, AppState};
use nervature::cache::SubscriberCache;
use nervature::config_reload;
use nervature::db;
use nervature::mesh;
use nervature::routes::EventsConfig;

fn base_state(
    pool: SqlitePool,
    token: Option<&str>,
    routes: Option<Arc<EventsConfig>>,
    executor_scripts: PathBuf,
    config_path: PathBuf,
) -> AppState {
    let (recarga, _rx) = watch::channel(0u64);
    AppState {
        pool,
        cache: Arc::new(SubscriberCache::new()),
        recarga,
        hmac_secret: None,
        routes: Arc::new(RwLock::new(routes)),
        config_path,
        executor_scripts,
        reload_lock: Arc::new(tokio::sync::Mutex::new(())),
        fila: nervature::fila::FilaAviso::nova(),
        http: nervature::dashboard::probe_client().expect("probe client"),
        started: chrono::Utc::now(),
        stream: nervature::stream::StreamHub::new(),
        executor: None,
        pipeline_worker: None,
        mesh: mesh::MeshConfig {
            name: Some("node-a".into()),
            token: token.map(str::to_string),
            ..Default::default()
        },
        group_gate: None,
        ephemeral: None,
        mdns: Arc::new(RwLock::new(None)),
        mdns_config: Arc::new(RwLock::new(Default::default())),
        legacy_mdns: Arc::new(RwLock::new(None)),
        nginx: None,
    }
}

async fn pool_temporario() -> (SqlitePool, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("temp dir");
    let path = dir.path().join("test.db");
    let pool = db::init(path.to_str().unwrap()).await.expect("init db");
    (pool, dir)
}

fn tray_config(items: &[(&str, &str, Option<u64>)]) -> Arc<EventsConfig> {
    let items: Vec<Value> = items
        .iter()
        .map(|(command, label, timeout_ms)| {
            json!({"command": command, "label": label, "timeout_ms": timeout_ms})
        })
        .collect();
    let raw = json!({"tray": {"enabled": true, "items": items}});
    Arc::new(serde_json::from_value(raw).expect("tray config must parse"))
}

async fn get_menu(app: &Router, token: Option<&str>) -> (StatusCode, Value) {
    let mut builder = Request::builder().method(Method::GET).uri("/tray/menu");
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

fn write_config(path: &Path, items: &[(&str, &str, Option<u64>)]) {
    let items: Vec<Value> = items
        .iter()
        .map(|(command, label, timeout_ms)| {
            json!({"command": command, "label": label, "timeout_ms": timeout_ms})
        })
        .collect();
    let body = json!({"tray": {"enabled": true, "items": items}});
    std::fs::write(path, body.to_string()).unwrap();
}

fn app_with(
    pool: SqlitePool,
    token: Option<&str>,
    routes: Option<Arc<EventsConfig>>,
    executor_scripts: PathBuf,
    config_path: PathBuf,
) -> (Router, AppState) {
    let state = base_state(pool, token, routes, executor_scripts, config_path);
    (api::router(state.clone()), state)
}

#[tokio::test]
async fn menu_is_401_without_configured_token_or_valid_header() {
    let (pool, _dir) = pool_temporario().await;
    let routes = tray_config(&[("hello", "Ping", None)]);

    // No token configured at boot: the route stays closed even when a header is sent.
    let (app, _state) = app_with(
        pool.clone(),
        None,
        Some(routes.clone()),
        PathBuf::from("/nonexistent-scripts"),
        PathBuf::new(),
    );
    let (status, body) = get_menu(&app, Some("anything")).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "{body}");
    assert_eq!(body, json!({"error": "unauthorized"}));

    // Token configured: absent and wrong headers are refused, the valid one passes.
    let (app, _state) = app_with(
        pool,
        Some("s3cr3t"),
        Some(routes),
        PathBuf::from("/nonexistent-scripts"),
        PathBuf::new(),
    );
    let (status, body) = get_menu(&app, None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "{body}");

    let (status, body) = get_menu(&app, Some("wrong")).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "{body}");

    let (status, body) = get_menu(&app, Some("s3cr3t")).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body.as_array().map(Vec::len), Some(1), "{body}");
}

#[tokio::test]
async fn readable_scripts_dir_omits_declared_items_without_a_script() {
    let (pool, _dir) = pool_temporario().await;
    let scripts = tempfile::tempdir().unwrap();
    std::fs::write(scripts.path().join("hello.sh"), "#!/bin/sh\nexit 0\n").unwrap();
    std::fs::write(scripts.path().join("deploy.sh"), "#!/bin/sh\nexit 0\n").unwrap();

    // `ghost` is declared but has no script: it must be omitted.
    let routes = tray_config(&[
        ("hello", "Ping de teste", Some(30000)),
        ("ghost", "Fantasma", None),
        ("deploy", "Deploy", None),
    ]);
    let (app, _state) = app_with(
        pool,
        Some("s3cr3t"),
        Some(routes),
        scripts.path().to_path_buf(),
        PathBuf::new(),
    );

    let (status, body) = get_menu(&app, Some("s3cr3t")).await;
    assert_eq!(status, StatusCode::OK, "{body}");

    // AFTER: only the existing scripts, declaration order preserved, labels/timeouts mapped.
    assert_eq!(
        body,
        json!([
            {"command": "hello", "label": "Ping de teste", "timeout_ms": 30000},
            {"command": "deploy", "label": "Deploy", "timeout_ms": null}
        ])
    );

    // Negative assertion: the missing script never leaks into the menu.
    let commands: Vec<&str> = body
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|item| item.get("command").and_then(Value::as_str))
        .collect();
    assert!(
        !commands.contains(&"ghost"),
        "ghost must be omitted: {body}"
    );
}

#[tokio::test]
async fn absent_scripts_dir_serves_the_declared_items() {
    let (pool, _dir) = pool_temporario().await;
    let missing = tempfile::tempdir().unwrap().path().join("does-not-exist");
    assert!(!missing.exists());

    let routes = tray_config(&[("hello", "Ping", None), ("ghost", "Fantasma", Some(5000))]);
    let (app, _state) = app_with(pool, Some("s3cr3t"), Some(routes), missing, PathBuf::new());

    let (status, body) = get_menu(&app, Some("s3cr3t")).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        body,
        json!([
            {"command": "hello", "label": "Ping", "timeout_ms": null},
            {"command": "ghost", "label": "Fantasma", "timeout_ms": 5000}
        ])
    );
}

#[tokio::test]
async fn disabled_or_absent_config_serves_an_empty_menu() {
    let (pool, _dir) = pool_temporario().await;

    // ANTES: no routes slot (hub booted without `--config`).
    let (app, _state) = app_with(
        pool.clone(),
        Some("s3cr3t"),
        None,
        PathBuf::new(),
        PathBuf::new(),
    );
    let (status, body) = get_menu(&app, Some("s3cr3t")).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body, json!([]));

    // DEPOIS: a declared but disabled block is inert too.
    let disabled: EventsConfig =
        serde_json::from_value(json!({"tray": {"enabled": false, "items": [
            {"command": "hello", "label": "Ping"}
        ]}}))
        .unwrap();
    let (app, _state) = app_with(
        pool,
        Some("s3cr3t"),
        Some(Arc::new(disabled)),
        PathBuf::new(),
        PathBuf::new(),
    );
    let (status, body) = get_menu(&app, Some("s3cr3t")).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body, json!([]));
}

#[tokio::test]
async fn config_reload_swaps_the_menu_without_restart() {
    let (pool, _dir) = pool_temporario().await;
    let scripts = tempfile::tempdir().unwrap();
    for name in ["hello.sh", "second.sh"] {
        std::fs::write(scripts.path().join(name), "#!/bin/sh\nexit 0\n").unwrap();
    }
    let config_dir = tempfile::tempdir().unwrap();
    let config_path = config_dir.path().join("events.json");
    write_config(&config_path, &[("hello", "Ping", None)]);

    let loaded = EventsConfig::load(&config_path).expect("load config");
    let (app, state) = app_with(
        pool,
        Some("s3cr3t"),
        Some(Arc::new(loaded)),
        scripts.path().to_path_buf(),
        config_path.clone(),
    );

    // ANTES: the boot snapshot has one item.
    let (status, body) = get_menu(&app, Some("s3cr3t")).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body.as_array().map(Vec::len), Some(1), "{body}");

    // DURANTE: rewrite the file and apply it through the same online reload used by `nrv config reload`.
    write_config(
        &config_path,
        &[("hello", "Ping", None), ("second", "Segundo", Some(1000))],
    );
    let report = config_reload::reload(&state).await;
    assert!(
        report.applied.iter().any(|section| section == "routes"),
        "reload must swap the routes snapshot: {report:?}"
    );
    assert!(!report.config_rejected(), "{report:?}");

    // DEPOIS: the same router/state serves the new list; no restart happened.
    let (status, body) = get_menu(&app, Some("s3cr3t")).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        body,
        json!([
            {"command": "hello", "label": "Ping", "timeout_ms": null},
            {"command": "second", "label": "Segundo", "timeout_ms": 1000}
        ])
    );
}
