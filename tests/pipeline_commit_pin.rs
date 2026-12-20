//! Task 4 — pinned commit end-to-end (spec/47).
//! RED/GREEN: tests written before implementation was completed.

use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use axum::Router;
use chrono::Utc;
use nervature::api::AppState;
use nervature::cache::SubscriberCache;
use nervature::db;
use nervature::destinations::{DeliveryContext, Executor, ExecutorConfig};
use nervature::fila::FilaAviso;
use nervature::pipelines::{PipelineWorker, QueueOptions};
use nervature::provision;
use nervature::routes::EventsConfig;
use nervature::stream::StreamHub;
use serde_json::{json, Value};
use sqlx::SqlitePool;
use tokio::sync::watch;
use tower::ServiceExt;

const TEST_TOKEN: &str = "test-token";

async fn pool_test(name: &str) -> SqlitePool {
    let path = std::env::temp_dir().join(format!(
        "hub-pipeline-commit-pin-{}-{}.db",
        name,
        std::process::id()
    ));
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
            timeout_ms: 10_000,
            env: Vec::new(),
            peer_routes: String::new(),
            scripts: String::new(),
            bootstrap_dir: String::new(),
            stack_dir: String::new(),
            writable_root: String::new(),
            run_timeout_max_ms: 10_000,
            limits: Arc::new(std::sync::RwLock::new(
                nervature::destinations::ExecutorLimits::default(),
            )),
        },
        stream: StreamHub::new(),
        group: None,
    })
}


fn ctx_with_bootstrap(bootstrap_dir: &Path) -> Arc<DeliveryContext> {
    Arc::new(DeliveryContext {
        http: reqwest::Client::new(),
        executor: Executor::Local,
        config: ExecutorConfig {
            socket: String::new(),
            image: String::new(),
            network: String::new(),
            timeout_ms: 10_000,
            env: Vec::new(),
            peer_routes: String::new(),
            scripts: String::new(),
            bootstrap_dir: bootstrap_dir.to_str().unwrap().to_string(),
            stack_dir: String::new(),
            writable_root: String::new(),
            run_timeout_max_ms: 10_000,
            limits: Arc::new(std::sync::RwLock::new(
                nervature::destinations::ExecutorLimits::default(),
            )),
        },
        stream: StreamHub::new(),
        group: None,
    })
}
fn state(pool: SqlitePool, worker: Option<Arc<PipelineWorker>>) -> AppState {
    let (recarga, _rx) = watch::channel(0u64);
    AppState {
        logs: Default::default(),
        pool,
        cache: Arc::new(SubscriberCache::new()),
        recarga,
        hmac_secret: None,
        routes: Arc::new(std::sync::RwLock::new(None)),
        fila: FilaAviso::nova(),
        http: nervature::dashboard::probe_client().expect("probe client"),
        started: Utc::now(),
        stream: StreamHub::new(),
        executor: None,
        mesh: nervature::mesh::MeshConfig {
            name: Some("node-a".into()),
            token: Some(TEST_TOKEN.to_string()),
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

fn app(pool: SqlitePool, worker: Option<Arc<PipelineWorker>>) -> Router {
    nervature::api::router(state(pool, worker))
}

async fn send(app: &Router, method: Method, uri: &str, body: Option<Value>) -> (StatusCode, Value) {
    let mut builder = Request::builder()
        .method(method)
        .uri(uri)
        .header("x-mesh-token", TEST_TOKEN);
    let body = match body {
        Some(value) => {
            builder = builder.header("content-type", "application/json");
            Body::from(value.to_string())
        }
        None => Body::empty(),
    };
    let response = app.clone().oneshot(builder.body(body).expect("request")).await.expect("response");
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX).await.expect("body");
    let value = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).unwrap_or_else(|e| {
            panic!("body of {uri} is not JSON ({e}): {:?}", String::from_utf8_lossy(&bytes))
        })
    };
    (status, value)
}

fn script(dir: &Path, name: &str, body: &str) -> String {
    let path = dir.join(name);
    std::fs::write(&path, format!("#!/bin/sh\n{body}\n")).expect("write script");
    let mut perms = std::fs::metadata(&path).expect("metadata").permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(&path, perms).expect("chmod");
    path.to_str().expect("utf8 path").to_string()
}

fn git(dir: &Path, args: &[&str]) -> String {
    let out = std::process::Command::new("git")
        .args(args)
        .current_dir(dir)
        .env("GIT_AUTHOR_NAME", "t")
        .env("GIT_AUTHOR_EMAIL", "t@t")
        .env("GIT_COMMITTER_NAME", "t")
        .env("GIT_COMMITTER_EMAIL", "t@t")
        .output()
        .unwrap_or_else(|e| panic!("git {:?}: {e}", args));
    assert!(out.status.success(), "git {:?} failed: {}", args, String::from_utf8_lossy(&out.stderr));
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

fn init_repo(tag: &str) -> PathBuf {
    let root = std::env::temp_dir().join(format!("hub-commit-pin-repo-{}-{}", tag, std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(root.join("executor/scripts")).unwrap();
    git(&root, &["init", "-q"]);
    git(&root, &["checkout", "-qb", "develop"]);
    std::fs::write(root.join("file.txt"), "A\n").unwrap();
    root
}

fn commit_all(repo: &Path, msg: &str) -> String {
    git(repo, &["add", "."]);
    git(repo, &["commit", "-qm", msg]);
    git(repo, &["rev-parse", "HEAD"])
}

fn commit_b(repo: &Path) -> String {
    std::fs::write(repo.join("file.txt"), "B\n").unwrap();
    commit_all(repo, "B")
}

fn write_repo_script(repo: &Path, name: &str, body: &str) {
    let p = repo.join("executor/scripts").join(format!("{name}.sh"));
    std::fs::write(&p, format!("#!/bin/sh\n{body}\n")).unwrap();
    let mut perms = std::fs::metadata(&p).unwrap().permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(&p, perms).unwrap();
}

macro_rules! wait_for {
    ($what:expr, $cond:expr) => {{
        let deadline = Instant::now() + Duration::from_secs(12);
        loop {
            if $cond { break; }
            assert!(Instant::now() < deadline, "timeout waiting for {}", $what);
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }};
}

async fn status_of(pool: &SqlitePool, run_id: i64) -> String {
    sqlx::query_scalar("SELECT status FROM pipeline_runs WHERE id = ?")
        .bind(run_id).fetch_one(pool).await.expect("status")
}

async fn commit_of(pool: &SqlitePool, run_id: i64) -> Option<String> {
    sqlx::query_scalar("SELECT \"commit\" FROM pipeline_runs WHERE id = ?")
        .bind(run_id).fetch_one(pool).await.expect("commit")
}

#[tokio::test]
async fn movable_ref_pins_commit_a_across_ref_move_and_exposes_in_api() {
    let pool = pool_test("movable-ref").await;
    let repo = init_repo("movable-ref");
    let a = commit_all(&repo, "A");
    let b_probe = commit_b(&repo);
    // move back to A as develop tip so request resolves A
    git(&repo, &["checkout", "-q", "-B", "develop", &a]);
    assert_ne!(a, b_probe);

    let dir = std::env::temp_dir().join(format!("hub-pin-scripts-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let gate = dir.join("gate");
    let out = dir.join("seen.txt");
    let cmd = script(&dir, "pin-stage.sh", &format!(
        "while [ ! -f {gate} ]; do sleep 0.05; done; printf '%s|%s\\n' \"${{EVENT_HUB_PINNED_COMMIT:-}}\" \"${{EVENT_HUB_ARTIFACT:-}}\" >> {out}; echo ok",
        gate = gate.display(), out = out.display()
    ));

    // No executor_source: request resolves via input.repo_url+ref and stages run locally.
    let cfg: EventsConfig = serde_json::from_value(json!({
        "pipelines": [{
            "slug": "pin-movable",
            "name": "Pin movable",
            "stages": [
                {"name": "one", "command": cmd},
                {"name": "two", "command": cmd}
            ]
        }]
    })).unwrap();
    provision::aplicar(&pool, &cfg, false, false).await.unwrap();

    let worker = Arc::new(PipelineWorker::spawn_with_options(pool.clone(), ctx_local(), FilaAviso::nova(), 1, QueueOptions::from_env()));
    let app = app(pool.clone(), Some(worker.clone()));

    let (status, body) = send(&app, Method::POST, "/pipelines/pin-movable/run", Some(json!({"ref":"develop", "repo_url": repo.to_str().unwrap()}))).await;
    assert_eq!(status, StatusCode::ACCEPTED, "body={body}");
    let run_id = body["run_id"].as_i64().unwrap();

    // commit pinned at request time = A
    let c = commit_of(&pool, run_id).await;
    assert_eq!(c.as_deref(), Some(a.as_str()), "request must pin commit A");

    // move develop to B BEFORE the stage runs (gate still closed)
    let b = commit_b(&repo);
    assert_ne!(a, b);
    std::fs::write(&gate, "go").unwrap();

    wait_for!("run terminal", matches!(status_of(&pool, run_id).await.as_str(), "succeeded" | "failed" | "cancelled" | "interrupted"));
    let final_status = status_of(&pool, run_id).await;
    let detail = db::pipelines::get_run_detail(&pool, run_id).await.unwrap().unwrap();
    assert_eq!(final_status, "succeeded", "run failed: {:?} steps={:?}", detail.run.error, detail.steps.iter().map(|s| (&s.name, &s.status, &s.error)).collect::<Vec<_>>());
    assert_eq!(detail.run.commit.as_deref(), Some(a.as_str()), "run commit must stay A");

    let seen = std::fs::read_to_string(&out).unwrap();
    for line in seen.lines().filter(|l| !l.trim().is_empty()) {
        let parts: Vec<&str> = line.splitn(2, '|').collect();
        assert_eq!(parts[0], a, "EVENT_HUB_PINNED_COMMIT must be A: {line}");
        assert!(!line.contains(&b), "B must never appear in stage env/artifact: {line}");
    }
    assert!(seen.lines().filter(|l| !l.is_empty()).count() >= 2, "both stages must run: {seen}");

    let (s2, body2) = send(&app, Method::GET, &format!("/pipeline-runs/{run_id}"), None).await;
    assert_eq!(s2, StatusCode::OK);
    assert_eq!(body2["run"]["commit"].as_str(), Some(a.as_str()));
    assert!(!body2.to_string().contains(&b), "API response must not leak B");

    worker.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(&repo);
}

#[tokio::test]
async fn explicit_commit_used_and_invalid_commit_rejected_400() {
    let pool = pool_test("explicit").await;
    let repo = init_repo("explicit");
    let a = commit_all(&repo, "A");

    let dir = std::env::temp_dir().join(format!("hub-pin-explicit-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let out = dir.join("out.txt");
    let cmd = script(&dir, "echo-pin.sh", &format!("printf '%s\\n' \"${{EVENT_HUB_PINNED_COMMIT:-}}\" >> {} ; echo ok", out.display()));

    // No executor_source: explicit commit is accepted at request and injected in env.
    let cfg: EventsConfig = serde_json::from_value(json!({
        "pipelines": [{
            "slug": "pin-explicit",
            "name": "Pin explicit",
            "stages": [{"name": "one", "command": cmd}]
        }]
    })).unwrap();
    provision::aplicar(&pool, &cfg, false, false).await.unwrap();
    let worker = Arc::new(PipelineWorker::spawn_with_options(pool.clone(), ctx_local(), FilaAviso::nova(), 1, QueueOptions::from_env()));
    let app = app(pool.clone(), Some(worker.clone()));

    // invalid commit => 400 named
    let (bad_status, bad_body) = send(&app, Method::POST, "/pipelines/pin-explicit/run", Some(json!({"commit":"not-a-sha!!!"}))).await;
    assert_eq!(bad_status, StatusCode::BAD_REQUEST, "body={bad_body}");
    let err = bad_body["error"].as_str().unwrap_or("");
    assert!(err.contains("invalid_commit"), "expected invalid_commit, got {bad_body}");

    // explicit valid commit used without consulting ref
    let (ok_status, ok_body) = send(&app, Method::POST, "/pipelines/pin-explicit/run", Some(json!({"commit": a, "ref":"develop"}))).await;
    assert_eq!(ok_status, StatusCode::ACCEPTED, "body={ok_body}");
    let run_id = ok_body["run_id"].as_i64().unwrap();
    wait_for!("terminal", matches!(status_of(&pool, run_id).await.as_str(), "succeeded" | "failed" | "cancelled" | "interrupted"));
    let detail = db::pipelines::get_run_detail(&pool, run_id).await.unwrap().unwrap();
    assert_eq!(detail.run.commit.as_deref(), Some(a.as_str()));
    assert_eq!(detail.run.status, "succeeded", "err={:?}", detail.run.error);
    let seen = std::fs::read_to_string(&out).unwrap();
    assert!(seen.contains(&a), "stage must see pinned commit env: {seen}");

    worker.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(&repo);
}

#[tokio::test]
async fn no_source_no_ref_keeps_commit_null_legacy() {
    let pool = pool_test("legacy-null").await;
    let dir = std::env::temp_dir().join(format!("hub-pin-legacy-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    script(&dir, "noop.sh", "echo ok");
    let cfg: EventsConfig = serde_json::from_value(json!({
        "pipelines": [{
            "slug": "pin-legacy",
            "name": "Pin legacy",
            "stages": [{"name": "one", "command": "noop"}]
        }]
    })).unwrap();
    provision::aplicar(&pool, &cfg, false, false).await.unwrap();
    let ctx = Arc::new(DeliveryContext {
        http: reqwest::Client::new(),
        executor: Executor::Local,
        config: ExecutorConfig {
            socket: String::new(),
            image: String::new(),
            network: String::new(),
            timeout_ms: 10_000,
            env: Vec::new(),
            peer_routes: String::new(),
            scripts: dir.to_str().unwrap().to_string(),
            bootstrap_dir: String::new(),
            stack_dir: String::new(),
            writable_root: String::new(),
            run_timeout_max_ms: 10_000,
            limits: Arc::new(std::sync::RwLock::new(
                nervature::destinations::ExecutorLimits::default(),
            )),
        },
        stream: StreamHub::new(),
        group: None,
    });
    let worker = Arc::new(PipelineWorker::spawn_with_options(pool.clone(), ctx, FilaAviso::nova(), 1, QueueOptions::from_env()));
    let app = app(pool.clone(), Some(worker.clone()));

    let (status, body) = send(&app, Method::POST, "/pipelines/pin-legacy/run", Some(json!({"hello":"world"}))).await;
    assert_eq!(status, StatusCode::ACCEPTED, "body={body}");
    let run_id = body["run_id"].as_i64().unwrap();
    // No URL/ref resolvable at request => commit must remain NULL (legacy behavior preserved).
    let c = commit_of(&pool, run_id).await;
    assert!(c.is_none(), "no source/ref => commit must stay NULL at request, got {:?}", c);

    worker.shutdown().await;
    let detail = db::pipelines::get_run_detail(&pool, run_id).await.unwrap().unwrap();
    assert!(detail.run.commit.is_none(), "no source/ref => commit must stay NULL, got {:?}", detail.run.commit);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn claim_fallback_resolves_once_and_does_not_reresolve_after_move() {
    let pool = pool_test("claim-fallback").await;
    let repo = init_repo("claim-fallback");
    let dir = std::env::temp_dir().join(format!("hub-pin-claim-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let out = dir.join("seen.txt");
    // Script exists in repo for bootstrap command resolution. We still prove pinning via
    // persisted commit (run may fail in local-exec path; commit is resolved before bootstrap).
    write_repo_script(&repo, "report", &format!(
        "printf '%s\\n' \"${{EVENT_HUB_PINNED_COMMIT:-}}\" >> {out}; echo ok",
        out = out.display()
    ));
    let a = commit_all(&repo, "A");

    let cfg: EventsConfig = serde_json::from_value(json!({
        "pipelines": [{
            "slug": "pin-claim",
            "name": "Pin claim",
            "executor_source": {"url": repo.to_str().unwrap(), "ref": "develop"},
            "stages": [{"name": "one", "command": "report"}]
        }]
    })).unwrap();
    provision::aplicar(&pool, &cfg, false, false).await.unwrap();

    // create run directly with NO commit (simulates no request-time resolution)
    let pipeline = db::pipelines::get_pipeline(&pool, "pin-claim").await.unwrap().unwrap();
    let run = db::pipelines::create_run(&pool, pipeline.id, "manual", "manual:claim-fallback", Some("{}"), None).await.unwrap();
    assert!(run.commit.is_none(), "precondition: no commit at creation");

    // Start worker (will claim and resolve once)
    let bootstrap_dir = dir.join("bootstrap");
    std::fs::create_dir_all(&bootstrap_dir).unwrap();
    let worker = Arc::new(PipelineWorker::spawn_with_options(pool.clone(), ctx_with_bootstrap(&bootstrap_dir), FilaAviso::nova(), 1, QueueOptions::from_env()));
    // Wait until claim resolved/persisted commit
    wait_for!("commit resolved at claim", {
        let c = commit_of(&pool, run.id).await;
        c.as_deref() == Some(a.as_str())
    });
    // move ref to B AFTER commit was pinned/persisted
    let b = commit_b(&repo);
    assert_ne!(a, b);

    // Commit must remain the one resolved at claim, regardless of ref move.
    let detail = db::pipelines::get_run_detail(&pool, run.id).await.unwrap().unwrap();
    assert_eq!(detail.run.commit.as_deref(), Some(a.as_str()), "claim fallback must pin A once; err={:?}", detail.run.error);
    assert_ne!(detail.run.commit.as_deref(), Some(b.as_str()));

    let detail = db::pipelines::get_run_detail(&pool, run.id).await.unwrap().unwrap();
    assert_eq!(detail.run.commit.as_deref(), Some(a.as_str()), "commit must not drift after shutdown/re-evaluation");

    // A "recovery/new tick" must not re-resolve: simulate by asking DB to ensure commit stays.
    let before = commit_of(&pool, run.id).await;
    let _ = db::pipelines::set_run_commit_once(&pool, run.id, &b).await;
    let after = commit_of(&pool, run.id).await;
    assert_eq!(before, after, "set_run_commit_once must not overwrite an existing pinned commit");

    worker.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(&repo);
}

#[tokio::test]
async fn explicit_artifact_divergent_commit_fails_and_same_commit_preserved() {
    // negative: explicit artifact commit diverges from pinned commit => run fails named
    let pool = pool_test("artifact-div").await;
    let dir = std::env::temp_dir().join(format!("hub-pin-art-{}-{}", "div", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let out = dir.join("out.txt");
    let cmd = script(&dir, "echo-pin.sh", &format!("printf '%s\\n' \"${{EVENT_HUB_PINNED_COMMIT:-}}\" >> {} ; echo ok", out.display()));
    let cfg: EventsConfig = serde_json::from_value(json!({
        "pipelines": [{"slug":"pin-art","name":"Pin art","stages":[{"name":"one","command":cmd}]}]
    })).unwrap();
    provision::aplicar(&pool, &cfg, false, false).await.unwrap();
    let worker = Arc::new(PipelineWorker::spawn_with_options(pool.clone(), ctx_local(), FilaAviso::nova(), 1, QueueOptions::from_env()));
    let app = app(pool.clone(), Some(worker.clone()));

    let a = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    let b = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    let (status, body) = send(&app, Method::POST, "/pipelines/pin-art/run", Some(json!({"commit": a, "artifact": {"kind":"source","commit": b}}))).await;
    assert_eq!(status, StatusCode::ACCEPTED, "body={body}");
    let run_id = body["run_id"].as_i64().unwrap();
    wait_for!("terminal", matches!(status_of(&pool, run_id).await.as_str(), "succeeded" | "failed" | "cancelled" | "interrupted"));
    let detail = db::pipelines::get_run_detail(&pool, run_id).await.unwrap().unwrap();
    assert_eq!(detail.run.status, "failed", "expected fail, got {:?}", detail.run);
    let err = detail.run.error.unwrap_or_default();
    assert!(err.contains("pinned_commit_mismatch"), "err={err}");

    // positive: same commit in artifact => preserved (no overwrite), run succeeds
    let (s2, b2) = send(&app, Method::POST, "/pipelines/pin-art/run", Some(json!({"commit": a, "artifact": {"kind":"source","commit": a, "ref":"x"}}))).await;
    assert_eq!(s2, StatusCode::ACCEPTED, "body={b2}");
    let run2 = b2["run_id"].as_i64().unwrap();
    wait_for!("terminal2", matches!(status_of(&pool, run2).await.as_str(), "succeeded" | "failed" | "cancelled" | "interrupted"));
    let d2 = db::pipelines::get_run_detail(&pool, run2).await.unwrap().unwrap();
    assert_eq!(d2.run.status, "succeeded", "err={:?}", d2.run.error);
    assert_eq!(d2.run.commit.as_deref(), Some(a));

    worker.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn intended_url_ref_resolution_failure_returns_502_named() {
    let pool = pool_test("resolve-fail").await;
    let cfg: EventsConfig = serde_json::from_value(json!({
        "pipelines": [{
            "slug": "pin-resolve-fail",
            "name": "Pin resolve fail",
            "stages": [{"name": "one", "command": "echo ok"}]
        }]
    }))
    .unwrap();
    provision::aplicar(&pool, &cfg, false, false).await.unwrap();
    let worker = Arc::new(PipelineWorker::spawn_with_options(
        pool.clone(),
        ctx_local(),
        FilaAviso::nova(),
        1,
        QueueOptions::from_env(),
    ));
    let app = app(pool.clone(), Some(worker.clone()));

    // URL+ref are intended but the ref cannot be resolved => explicit named 502.
    let (status, body) = send(
        &app,
        Method::POST,
        "/pipelines/pin-resolve-fail/run",
        Some(json!({
            "ref": "develop",
            "repo_url": "/no/such/repo/for-commit-pin-test"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_GATEWAY, "body={body}");
    let err = body["error"].as_str().unwrap_or("");
    assert!(
        err.contains("commit_resolution_failed"),
        "expected commit_resolution_failed, got {body}"
    );

    // Resolution failed at request time: no run must be enqueued.
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM pipeline_runs")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(count, 0, "resolution failure must not enqueue a run");

    worker.shutdown().await;
}
