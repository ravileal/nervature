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
        logs: Default::default(),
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
        pipeline_events: std::sync::Arc::new(nervature::pipeline_events::PipelineEventHub::default()),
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

/// A query error (`NotADirectory`) is not the same as an absent directory: it must fail closed.
///
/// Regression for the `is_dir()` bug: `false` collapsed every error into "absent" and served the
/// declared items unfiltered.
#[tokio::test]
async fn scripts_path_query_error_is_not_treated_as_absent() {
    let (pool, _dir) = pool_temporario().await;
    let holder = tempfile::tempdir().unwrap();
    let blocker = holder.path().join("blocker");
    std::fs::write(&blocker, "not a directory").unwrap();
    // `blocker/child` exists as a path but its parent is a regular file: metadata fails with
    // ENOTDIR, which is NOT `ErrorKind::NotFound`.
    let broken = blocker.join("child");
    assert!(std::fs::metadata(&broken).is_err());

    let routes = tray_config(&[("hello", "Ping", None)]);
    let (app, _state) = app_with(pool, Some("s3cr3t"), Some(routes), broken, PathBuf::new());

    let (status, body) = get_menu(&app, Some("s3cr3t")).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    // Fail closed: the declared item must NOT be served when the existence check itself failed.
    assert_eq!(body, json!([]));
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn extensionless_scripts_need_the_executable_bit_on_linux() {
    use std::os::unix::fs::PermissionsExt;

    let (pool, _dir) = pool_temporario().await;
    let scripts = tempfile::tempdir().unwrap();
    let tool = scripts.path().join("tool");
    let notes = scripts.path().join("notes");
    std::fs::write(&tool, "#!/bin/sh\nexit 0\n").unwrap();
    std::fs::write(&notes, "just text\n").unwrap();
    std::fs::write(scripts.path().join("alpha.py"), "print('ok')\n").unwrap();
    std::fs::set_permissions(&tool, std::fs::Permissions::from_mode(0o755)).unwrap();
    std::fs::set_permissions(&notes, std::fs::Permissions::from_mode(0o644)).unwrap();

    let routes = tray_config(&[
        ("tool", "Ferramenta", None),
        ("notes", "Notas", None),
        ("alpha", "Alpha", None),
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
    // Positive: executable extensionless file and a known-extension file are both listed.
    assert_eq!(
        body,
        json!([
            {"command": "tool", "label": "Ferramenta", "timeout_ms": null},
            {"command": "alpha", "label": "Alpha", "timeout_ms": null}
        ])
    );
    // Negative: a non-executable extensionless file is not dispatchable, so it is omitted.
    let commands: Vec<&str> = body
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|item| item.get("command").and_then(Value::as_str))
        .collect();
    assert!(
        !commands.contains(&"notes"),
        "notes must be omitted: {body}"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn unreadable_scripts_dir_fails_closed() {
    use std::os::unix::fs::PermissionsExt;

    let (pool, _dir) = pool_temporario().await;
    let scripts = tempfile::tempdir().unwrap();
    std::fs::write(scripts.path().join("hello.sh"), "#!/bin/sh\nexit 0\n").unwrap();
    std::fs::set_permissions(scripts.path(), std::fs::Permissions::from_mode(0o000)).unwrap();

    // Root bypasses permission bits, so chmod 000 still reads. In that case inject a
    // deterministic stat error instead of returning green without exercising a failure:
    // a self-referencing symlink gives ELOOP and follows the same fail-closed branch.
    let executor_scripts = if std::fs::read_dir(scripts.path()).is_ok() {
        std::fs::set_permissions(scripts.path(), std::fs::Permissions::from_mode(0o755)).unwrap();
        let looped = scripts.path().join("self-loop");
        std::os::unix::fs::symlink("self-loop", &looped).unwrap();
        looped
    } else {
        scripts.path().to_path_buf()
    };

    let routes = tray_config(&[("hello", "Ping", None)]);
    let (app, _state) = app_with(
        pool,
        Some("s3cr3t"),
        Some(routes),
        executor_scripts,
        PathBuf::new(),
    );
    let (status, body) = get_menu(&app, Some("s3cr3t")).await;

    // Restore before asserting so the tempdir can always be removed.
    std::fs::set_permissions(scripts.path(), std::fs::Permissions::from_mode(0o755)).unwrap();
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body, json!([]), "EACCES must serve an empty menu: {body}");
}

#[cfg(unix)]
#[tokio::test]
async fn symlinked_scripts_are_listed_only_while_they_resolve() {
    let (pool, _dir) = pool_temporario().await;
    let scripts = tempfile::tempdir().unwrap();
    std::fs::write(scripts.path().join("real.sh"), "#!/bin/sh\nexit 0\n").unwrap();
    std::os::unix::fs::symlink("real.sh", scripts.path().join("alias.sh")).unwrap();
    std::os::unix::fs::symlink("missing.sh", scripts.path().join("dead.sh")).unwrap();

    let routes = tray_config(&[
        ("real", "Real", None),
        ("alias", "Alias", None),
        ("dead", "Dead", None),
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
    // A resolving symlink is listed (the executor follows it too); a broken one is omitted.
    assert_eq!(
        body,
        json!([
            {"command": "real", "label": "Real", "timeout_ms": null},
            {"command": "alias", "label": "Alias", "timeout_ms": null}
        ])
    );
}

/// Parity guard: `runner.py` owns the interpreter list; the hub copy must never drift.
///
/// The executor file is located through `RUNNER_PY`, or by walking up from the crate looking for
/// `media-stack/executor/runner.py` (the sibling checkout used during development).
#[test]
fn interpreter_extensions_match_runner_py() {
    fn find_runner_py() -> PathBuf {
        if let Ok(path) = std::env::var("RUNNER_PY") {
            return PathBuf::from(path);
        }
        let manifest = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
        for ancestor in manifest.ancestors() {
            for rel in ["media-stack/executor/runner.py", "executor/runner.py"] {
                let candidate = ancestor.join(rel);
                if candidate.is_file() {
                    return candidate;
                }
            }
        }
        panic!("runner.py not found; set RUNNER_PY to the executor file");
    }

    fn parse_extensions(path: &Path) -> Vec<String> {
        let body = std::fs::read_to_string(path)
            .unwrap_or_else(|err| panic!("reading {}: {err}", path.display()));
        let mut extensions = Vec::new();
        let mut in_block = false;
        for line in body.lines() {
            let line = line.trim();
            if !in_block {
                if line.starts_with("INTERPRETERS = (") {
                    in_block = true;
                }
                continue;
            }
            if line.starts_with(')') {
                break;
            }
            let Some(rest) = line.strip_prefix("(\".") else {
                continue;
            };
            let extension = rest.split('"').next().unwrap_or_default();
            extensions.push(format!(".{extension}"));
        }
        assert!(
            !extensions.is_empty(),
            "could not parse INTERPRETERS from {}",
            path.display()
        );
        extensions
    }

    let runner = find_runner_py();
    let expected = parse_extensions(&runner);
    assert_eq!(
        nervature::tray_api::INTERPRETER_EXTENSIONS.to_vec(),
        expected,
        "hub extension list diverged from {}",
        runner.display()
    );
}
