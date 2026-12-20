//! Task 2 — queue scheduler in the pipeline worker: locks/lease, dependencies/health, FIFO,
//! global `max_runs`, expiry and clean shutdown.
//!
//! Every test uses `Executor::Local` with throwaway shell scripts (no Docker, no second pool).
//! Stateful paths are measured BEFORE, DURING and AFTER with positive and negative assertions.

use std::collections::BTreeMap;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use nervature::db;
use nervature::destinations::{DeliveryContext, Executor, ExecutorConfig};
use nervature::fila::FilaAviso;
use nervature::pipelines::{PipelineWorker, QueueOptions};
use nervature::provision;
use nervature::routes::EventsConfig;
use nervature::stream::StreamHub;
use serde_json::{json, Value};
use sqlx::SqlitePool;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::watch;

async fn pool_test(name: &str) -> SqlitePool {
    let path = std::env::temp_dir().join(format!(
        "hub-pipeline-queue-worker-{}-{}.db",
        name,
        std::process::id()
    ));
    let _ = std::fs::remove_file(&path);
    db::init(path.to_str().expect("path")).await.expect("db")
}

fn ctx() -> Arc<DeliveryContext> {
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

fn inert_worker(pool: &SqlitePool) -> PipelineWorker {
    let (_tx, rx) = watch::channel(true);
    PipelineWorker::spawn_with_shutdown(pool.clone(), ctx(), FilaAviso::nova(), 1, rx)
}

fn script(dir: &Path, name: &str, body: &str) -> String {
    let path = dir.join(name);
    std::fs::write(&path, format!("#!/bin/sh\n{body}\n")).expect("write script");
    let mut perms = std::fs::metadata(&path).expect("metadata").permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(&path, perms).expect("chmod");
    path.to_str().expect("utf8 path").to_string()
}

async fn seed(pool: &SqlitePool, config: Value) {
    let cfg: EventsConfig = serde_json::from_value(config).expect("config parses");
    provision::aplicar(pool, &cfg, false, false)
        .await
        .expect("seed");
}

macro_rules! wait_for {
    ($what:expr, $cond:expr) => {{
        let deadline = Instant::now() + Duration::from_secs(12);
        loop {
            if $cond {
                break;
            }
            assert!(Instant::now() < deadline, "timeout waiting for {}", $what);
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    }};
}

/// `(status, error, waiting_reason, blocked_on, started_at, finished_at)`
async fn run_row(
    pool: &SqlitePool,
    run_id: i64,
) -> (
    String,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
) {
    sqlx::query_as(
        "SELECT status, error, waiting_reason, blocked_on, started_at, finished_at \
         FROM pipeline_runs WHERE id = ?",
    )
    .bind(run_id)
    .fetch_one(pool)
    .await
    .expect("run row")
}

async fn status_of(pool: &SqlitePool, run_id: i64) -> String {
    run_row(pool, run_id).await.0
}

fn intervals(path: &Path) -> Vec<(i64, u128, u128)> {
    let text = std::fs::read_to_string(path).unwrap_or_default();
    let mut starts: BTreeMap<i64, u128> = BTreeMap::new();
    let mut out = Vec::new();
    for line in text.lines() {
        let parts: Vec<&str> = line.split_whitespace().collect();
        if parts.len() != 3 {
            continue;
        }
        let rid: i64 = parts[1].parse().expect("run id");
        let ns: u128 = parts[2].parse().expect("ns");
        if parts[0] == "start" {
            starts.insert(rid, ns);
        } else if parts[0] == "end" {
            if let Some(start) = starts.remove(&rid) {
                out.push((rid, start, ns));
            }
        }
    }
    out.sort_by_key(|(_, start, _)| *start);
    out
}

fn assert_no_overlap(iv: &[(i64, u128, u128)]) {
    for pair in iv.windows(2) {
        assert!(
            pair[0].2 <= pair[1].1,
            "executions overlapped: {:?} vs {:?}",
            pair[0],
            pair[1]
        );
    }
}

fn trace_body(trace: &Path) -> String {
    format!(
        "rid=\"$EVENT_HUB_RUN_ID\"\n\
         printf 'start %s %s\\n' \"$rid\" \"$(date +%s%N)\" >> '{t}'\n\
         sleep 0.5\n\
         printf 'end %s %s\\n' \"$rid\" \"$(date +%s%N)\" >> '{t}'",
        t = trace.display()
    )
}

/// Minimal local HTTP health server: responds `code` to every request; flipped by a shared flag.
fn spawn_health_server(flag: Arc<AtomicBool>) -> (String, tokio::task::JoinHandle<()>) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
    listener.set_nonblocking(true).expect("nonblocking");
    let addr = listener.local_addr().expect("addr");
    let handle = tokio::spawn(async move {
        let listener = TcpListener::from_std(listener).expect("tokio listener");
        loop {
            let Ok((mut sock, _)) = listener.accept().await else {
                break;
            };
            let healthy = flag.clone();
            tokio::spawn(async move {
                let mut buf = [0u8; 1024];
                let _ = sock.read(&mut buf).await;
                let code = if healthy.load(Ordering::SeqCst) {
                    "200 OK"
                } else {
                    "503 Service Unavailable"
                };
                let resp = format!(
                    "HTTP/1.1 {code}\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok"
                );
                let _ = sock.write_all(resp.as_bytes()).await;
            });
        }
    });
    (format!("http://{addr}/ready"), handle)
}

/// Slow local HTTP server: accepts but answers only after `delay`.
fn spawn_slow_server(delay: Duration) -> (String, tokio::task::JoinHandle<()>) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
    listener.set_nonblocking(true).expect("nonblocking");
    let addr = listener.local_addr().expect("addr");
    let handle = tokio::spawn(async move {
        let listener = TcpListener::from_std(listener).expect("tokio listener");
        loop {
            let Ok((mut sock, _)) = listener.accept().await else {
                break;
            };
            tokio::spawn(async move {
                let mut buf = [0u8; 1024];
                let _ = sock.read(&mut buf).await;
                tokio::time::sleep(delay).await;
                let _ = sock
                    .write_all(
                        b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok",
                    )
                    .await;
            });
        }
    });
    (format!("http://{addr}/ready"), handle)
}

// ---------------------------------------------------------------------------------------------
// CHK-2: locks serialize runs, blocker names resource/holder/pipeline, multiple locks, failure
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn locks_serialize_two_pipelines_without_overlap_and_name_blocker() {
    let pool = pool_test("locks-serialize").await;
    let dir = tempfile::tempdir().expect("tempdir");
    let trace = dir.path().join("trace.txt");
    let cmd = script(dir.path(), "hold.sh", &trace_body(&trace));
    seed(
        &pool,
        json!({
            "topics": {},
            "pipelines": [
                {"slug": "locker-a", "name": "Locker A", "locks": ["stack:anime2"],
                 "stages": [{"name": "hold", "command": cmd}]},
                {"slug": "locker-b", "name": "Locker B", "locks": ["stack:anime2"],
                 "stages": [{"name": "hold", "command": cmd}]}
            ]
        }),
    )
    .await;

    let worker = PipelineWorker::spawn_with_options(
        pool.clone(),
        ctx(),
        FilaAviso::nova(),
        2,
        QueueOptions::new(20, 5_000),
    );

    // BEFORE: first run queued, no steps, no locks.
    let first = worker
        .request("locker-a", "manual", json!({"trigger_key": "manual:lock-1"}))
        .await
        .expect("first");
    wait_for!("first running", status_of(&pool, first).await == "running");
    let held = db::pipeline_queue::list_locks(&pool).await.expect("locks");
    assert_eq!(held.len(), 1);
    assert_eq!(held[0].resource, "stack:anime2");
    assert_eq!(held[0].run_id, first);
    assert_eq!(held[0].pipeline, "locker-a");

    // DURING: second run of another pipeline shares the resource -> waiting_lock with blocker.
    let second = worker
        .request("locker-b", "manual", json!({"trigger_key": "manual:lock-2"}))
        .await
        .expect("second");
    wait_for!(
        "second waiting_lock",
        status_of(&pool, second).await == "waiting_lock"
    );
    let during = run_row(&pool, second).await;
    let reason = during.2.clone().expect("waiting_reason");
    assert!(reason.contains("stack:anime2"), "reason: {reason}");
    assert!(reason.contains(&format!("run {first}")), "reason: {reason}");
    assert!(reason.contains("locker-a"), "reason: {reason}");
    let blocked: Value =
        serde_json::from_str(during.3.as_deref().expect("blocked_on")).expect("blocked_on json");
    let blocker = &blocked["resources"][0];
    assert_eq!(blocker["resource"], "stack:anime2");
    assert_eq!(blocker["run_id"], first);
    assert_eq!(blocker["pipeline"], "locker-a");
    assert!(blocker["expires_at"]
        .as_str()
        .is_some_and(|s| !s.is_empty()));
    // DURING negatives: never two running, second holds no lock, second did not execute.
    let running: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM pipeline_runs WHERE status = 'running'")
        .fetch_one(&pool)
        .await
        .expect("count running");
    assert_eq!(running, 1, "never two running runs on the same resource");
    let locks = db::pipeline_queue::list_locks(&pool).await.expect("locks");
    assert_eq!(locks.len(), 1, "blocked run must not hold any lock");
    assert_eq!(locks[0].run_id, first);
    let trace_during = std::fs::read_to_string(&trace).unwrap_or_default();
    assert!(
        !trace_during.contains(&format!("start {second} ")),
        "blocked run must not have started"
    );
    assert!(trace_during.contains(&format!("start {first} ")));

    // AFTER: both succeed in order, no overlap, no lock left.
    wait_for!(
        "both succeeded",
        status_of(&pool, first).await == "succeeded" && status_of(&pool, second).await == "succeeded"
    );
    let iv = intervals(&trace);
    assert_eq!(iv.len(), 2, "both runs executed exactly once");
    assert_eq!(iv[0].0, first, "first holder runs first");
    assert_eq!(iv[1].0, second);
    assert_no_overlap(&iv);
    assert!(
        db::pipeline_queue::list_locks(&pool).await.expect("locks").is_empty(),
        "terminal runs must not leave locks"
    );
    // AFTER negatives: second no longer waiting_lock / blocked.
    let after = run_row(&pool, second).await;
    assert_eq!(after.0, "succeeded");
    assert!(after.2.is_none() && after.3.is_none(), "waiting metadata cleared");
    worker.shutdown().await;
}

#[tokio::test]
async fn multiple_locks_are_all_or_none_and_blockers_name_each_resource() {
    let pool = pool_test("locks-multi").await;
    let dir = tempfile::tempdir().expect("tempdir");
    let trace = dir.path().join("trace.txt");
    let cmd = script(dir.path(), "hold.sh", &trace_body(&trace));
    seed(
        &pool,
        json!({
            "topics": {},
            "pipelines": [
                {"slug": "multi-a", "name": "Multi A", "locks": ["stack:x", "stack:y"],
                 "stages": [{"name": "hold", "command": cmd}]},
                {"slug": "multi-b", "name": "Multi B", "locks": ["stack:y"],
                 "stages": [{"name": "hold", "command": cmd}]}
            ]
        }),
    )
    .await;
    let worker = PipelineWorker::spawn_with_options(
        pool.clone(),
        ctx(),
        FilaAviso::nova(),
        2,
        QueueOptions::new(20, 5_000),
    );
    let a = worker
        .request("multi-a", "manual", json!({"trigger_key": "manual:multi-1"}))
        .await
        .expect("a");
    wait_for!("a running", status_of(&pool, a).await == "running");
    let b = worker
        .request("multi-b", "manual", json!({"trigger_key": "manual:multi-2"}))
        .await
        .expect("b");
    wait_for!("b waiting_lock", status_of(&pool, b).await == "waiting_lock");
    let row = run_row(&pool, b).await;
    let blocked: Value = serde_json::from_str(row.3.as_deref().expect("blocked_on")).expect("json");
    let resources = blocked["resources"].as_array().expect("resources");
    assert_eq!(resources.len(), 1, "only the contested resource blocks");
    assert_eq!(resources[0]["resource"], "stack:y");
    assert_eq!(resources[0]["run_id"], a);
    let locks = db::pipeline_queue::list_locks(&pool).await.expect("locks");
    let held: Vec<&str> = locks.iter().map(|l| l.resource.as_str()).collect();
    assert_eq!(held, vec!["stack:x", "stack:y"], "holder keeps both locks; waiter none");
    wait_for!(
        "both succeeded",
        status_of(&pool, a).await == "succeeded" && status_of(&pool, b).await == "succeeded"
    );
    assert_no_overlap(&intervals(&trace));
    worker.shutdown().await;
}

#[tokio::test]
async fn failed_run_releases_locks_and_next_run_acquires() {
    let pool = pool_test("locks-fail-release").await;
    let dir = tempfile::tempdir().expect("tempdir");
    let marker = dir.path().join("marker");
    let cmd = script(
        dir.path(),
        "flaky.sh",
        &format!(
            "if [ -f '{m}' ]; then echo '{{\"ok\":true}}'; exit 0; fi; touch '{m}'; echo boom >&2; exit 1",
            m = marker.display()
        ),
    );
    seed(
        &pool,
        json!({
            "topics": {},
            "pipelines": [{
                "slug": "fail-lock", "name": "Fail Lock", "locks": ["stack:f"],
                "stages": [{"name": "flaky", "command": cmd, "max_attempts": 1, "backoff_ms": 10}]
            }]
        }),
    )
    .await;
    let worker = PipelineWorker::spawn_with_options(
        pool.clone(),
        ctx(),
        FilaAviso::nova(),
        2,
        QueueOptions::new(20, 5_000),
    );
    let first = worker
        .request("fail-lock", "manual", json!({"trigger_key": "manual:fail-1"}))
        .await
        .expect("first");
    wait_for!("first failed", status_of(&pool, first).await == "failed");
    assert!(run_row(&pool, first).await.1.is_some());
    assert!(
        db::pipeline_queue::list_locks(&pool).await.expect("locks").is_empty(),
        "failure must release every lock"
    );
    let second = worker
        .request("fail-lock", "manual", json!({"trigger_key": "manual:fail-2"}))
        .await
        .expect("second");
    wait_for!("second succeeded", status_of(&pool, second).await == "succeeded");
    assert!(db::pipeline_queue::list_locks(&pool).await.expect("locks").is_empty());
    worker.shutdown().await;
}

// ---------------------------------------------------------------------------------------------
// CHK-3: dependencies (without and with health_url)
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn dependency_without_health_blocks_until_prereq_succeeds() {
    let pool = pool_test("dep-no-health").await;
    let dir = tempfile::tempdir().expect("tempdir");
    let trace = dir.path().join("dep.txt");
    let app_cmd = script(
        dir.path(),
        "app.sh",
        &format!(
            "printf 'app:%s\\n' \"$EVENT_HUB_RUN_ID\" >> '{t}'",
            t = trace.display()
        ),
    );
    let dep_cmd = script(
        dir.path(),
        "dep.sh",
        &format!(
            "sleep 0.25; printf 'dep:%s\\n' \"$EVENT_HUB_RUN_ID\" >> '{t}'",
            t = trace.display()
        ),
    );
    seed(
        &pool,
        json!({
            "topics": {},
            "pipelines": [
                {"slug": "dep-app", "name": "App",
                 "depends_on": [{"pipeline": "dep-base"}],
                 "stages": [{"name": "run", "command": app_cmd}]},
                {"slug": "dep-base", "name": "Base",
                 "stages": [{"name": "run", "command": dep_cmd}]}
            ]
        }),
    )
    .await;
    let worker = PipelineWorker::spawn_with_options(
        pool.clone(),
        ctx(),
        FilaAviso::nova(),
        2,
        QueueOptions::new(20, 5_000),
    );

    // BEFORE: app waits on a prerequisite with no finished run.
    let app = worker
        .request("dep-app", "manual", json!({"trigger_key": "manual:dep-app-1"}))
        .await
        .expect("app");
    wait_for!(
        "app waiting_dependencies",
        status_of(&pool, app).await == "waiting_dependencies"
    );
    let before = run_row(&pool, app).await;
    let reason = before.2.clone().expect("reason");
    assert!(reason.contains("dep-base"), "reason: {reason}");
    let blocked: Value = serde_json::from_str(before.3.as_deref().expect("blocked_on")).expect("json");
    let dep = &blocked["dependencies"][0];
    assert_eq!(dep["pipeline"], "dep-base");
    assert!(dep["reason"].as_str().is_some_and(|r| r.contains("no finished run")));
    assert!(dep.get("run_id").is_none() || dep["run_id"].is_null());
    assert!(
        !std::fs::read_to_string(&trace).unwrap_or_default().contains("app:"),
        "blocked run must not execute"
    );

    // DURING: prerequisite runs (queued after) - app stays blocked until it finishes.
    let base = worker
        .request("dep-base", "manual", json!({"trigger_key": "manual:dep-base-1"}))
        .await
        .expect("base");
    wait_for!("base running", status_of(&pool, base).await == "running");
    assert_eq!(status_of(&pool, app).await, "waiting_dependencies");
    assert!(
        !std::fs::read_to_string(&trace).unwrap_or_default().contains("app:"),
        "app must not run while prerequisite is in flight"
    );

    // AFTER: prerequisite succeeded -> app promotes and completes.
    wait_for!(
        "both succeeded",
        status_of(&pool, base).await == "succeeded" && status_of(&pool, app).await == "succeeded"
    );
    let text = std::fs::read_to_string(&trace).unwrap_or_default();
    assert_eq!(
        text,
        format!("dep:{base}\napp:{app}\n"),
        "prerequisite must finish before dependent starts"
    );
    let after = run_row(&pool, app).await;
    assert_eq!(after.0, "succeeded");
    assert!(
        after.2.is_none() && after.3.is_none(),
        "waiting metadata cleared on promotion"
    );
    worker.shutdown().await;
}

#[tokio::test]
async fn failed_last_prerequisite_keeps_dependent_blocked_until_a_later_success() {
    let pool = pool_test("dep-failed").await;
    let dir = tempfile::tempdir().expect("tempdir");
    let trace = dir.path().join("dep.txt");
    let marker = dir.path().join("marker");
    let base_cmd = script(
        dir.path(),
        "base.sh",
        &format!(
            "if [ -f '{m}' ]; then printf 'base-ok:%s\\n' \"$EVENT_HUB_RUN_ID\" >> '{t}'; exit 0; fi; \
             touch '{m}'; printf 'base-fail:%s\\n' \"$EVENT_HUB_RUN_ID\" >> '{t}'; exit 1",
            m = marker.display(),
            t = trace.display()
        ),
    );
    let app_cmd = script(
        dir.path(),
        "app.sh",
        &format!("printf 'app:%s\\n' \"$EVENT_HUB_RUN_ID\" >> '{t}'", t = trace.display()),
    );
    seed(
        &pool,
        json!({
            "topics": {},
            "pipelines": [
                {"slug": "fail-app", "name": "App",
                 "depends_on": [{"pipeline": "fail-base"}],
                 "stages": [{"name": "run", "command": app_cmd}]},
                {"slug": "fail-base", "name": "Base",
                 "stages": [{"name": "run", "command": base_cmd, "max_attempts": 1, "backoff_ms": 10}]}
            ]
        }),
    )
    .await;
    let worker = PipelineWorker::spawn_with_options(
        pool.clone(),
        ctx(),
        FilaAviso::nova(),
        2,
        QueueOptions::new(20, 5_000),
    );
    let failed = worker
        .request("fail-base", "manual", json!({"trigger_key": "manual:fb-1"}))
        .await
        .expect("base");
    wait_for!("base failed", status_of(&pool, failed).await == "failed");
    let app = worker
        .request("fail-app", "manual", json!({"trigger_key": "manual:fa-1"}))
        .await
        .expect("app");
    wait_for!(
        "app waiting_dependencies",
        status_of(&pool, app).await == "waiting_dependencies"
    );
    let row = run_row(&pool, app).await;
    let reason = row.2.clone().expect("reason");
    assert!(reason.contains("fail-base"), "reason: {reason}");
    assert!(reason.contains("failed"), "reason names last status: {reason}");
    let blocked: Value = serde_json::from_str(row.3.as_deref().expect("blocked_on")).expect("json");
    assert_eq!(blocked["dependencies"][0]["pipeline"], "fail-base");
    assert_eq!(blocked["dependencies"][0]["run_id"], failed);
    tokio::time::sleep(Duration::from_millis(120)).await;
    assert_eq!(status_of(&pool, app).await, "waiting_dependencies");
    assert!(!std::fs::read_to_string(&trace).unwrap_or_default().contains("app:"));

    // A new base run promoting to running still keeps app blocked until success.
    let later = worker
        .request("fail-base", "manual", json!({"trigger_key": "manual:fb-2"}))
        .await
        .expect("base2");
    wait_for!(
        "both succeeded",
        status_of(&pool, later).await == "succeeded" && status_of(&pool, app).await == "succeeded"
    );
    let text = std::fs::read_to_string(&trace).unwrap_or_default();
    let lines: Vec<&str> = text.lines().collect();
    assert_eq!(lines.len(), 3, "trace: {text}");
    assert_eq!(lines[0], format!("base-fail:{failed}"));
    assert_eq!(lines[1], format!("base-ok:{later}"));
    assert_eq!(lines[2], format!("app:{app}"));
    worker.shutdown().await;
}

#[tokio::test]
async fn cancelled_last_prerequisite_keeps_dependent_blocked() {
    let pool = pool_test("dep-cancelled").await;
    let dir = tempfile::tempdir().expect("tempdir");
    let trace = dir.path().join("dep.txt");
    let app_cmd = script(
        dir.path(),
        "app.sh",
        &format!("printf 'app:%s\\n' \"$EVENT_HUB_RUN_ID\" >> '{t}'", t = trace.display()),
    );
    let base_cmd = script(dir.path(), "base.sh", "exit 0");
    seed(
        &pool,
        json!({
            "topics": {},
            "pipelines": [
                {"slug": "cancel-app", "name": "App",
                 "depends_on": [{"pipeline": "cancel-base"}],
                 "stages": [{"name": "run", "command": app_cmd}]},
                {"slug": "cancel-base", "name": "Base",
                 "stages": [{"name": "run", "command": base_cmd}]}
            ]
        }),
    )
    .await;
    // Enqueue the base run with an inert worker and cancel it immediately (queued -> cancelled).
    let inert = inert_worker(&pool);
    let cancelled = inert
        .request("cancel-base", "manual", json!({"trigger_key": "manual:cb-1"}))
        .await
        .expect("base");
    let (outcome, _ev) = db::pipeline_queue::request_cancel(&pool, cancelled)
        .await
        .expect("cancel");
    assert_eq!(outcome, db::pipeline_queue::CancelOutcome::CancelledImmediate);
    drop(inert);

    let worker = PipelineWorker::spawn_with_options(
        pool.clone(),
        ctx(),
        FilaAviso::nova(),
        2,
        QueueOptions::new(20, 5_000),
    );
    let app = worker
        .request("cancel-app", "manual", json!({"trigger_key": "manual:ca-1"}))
        .await
        .expect("app");
    wait_for!(
        "app waiting_dependencies",
        status_of(&pool, app).await == "waiting_dependencies"
    );
    let row = run_row(&pool, app).await;
    let reason = row.2.clone().expect("reason");
    assert!(reason.contains("cancel-base"), "reason: {reason}");
    assert!(reason.contains("cancelled"), "reason: {reason}");
    tokio::time::sleep(Duration::from_millis(120)).await;
    assert_eq!(status_of(&pool, app).await, "waiting_dependencies");
    assert!(!std::fs::read_to_string(&trace).unwrap_or_default().contains("app:"));
    worker.shutdown().await;
}

#[tokio::test]
async fn health_url_503_blocks_and_200_promotes() {
    let pool = pool_test("dep-health").await;
    let dir = tempfile::tempdir().expect("tempdir");
    let trace = dir.path().join("health.txt");
    let app_cmd = script(
        dir.path(),
        "app.sh",
        &format!("printf 'app:%s\\n' \"$EVENT_HUB_RUN_ID\" >> '{t}'", t = trace.display()),
    );
    let base_cmd = script(dir.path(), "base.sh", "exit 0");
    let healthy = Arc::new(AtomicBool::new(false));
    let (url, server) = spawn_health_server(healthy.clone());
    seed(
        &pool,
        json!({
            "topics": {},
            "pipelines": [
                {"slug": "health-app", "name": "App",
                 "depends_on": [{
                     "pipeline": "health-base", "service": "hub",
                     "health_url": url, "health_timeout_ms": 300
                 }],
                 "stages": [{"name": "run", "command": app_cmd}]},
                {"slug": "health-base", "name": "Base",
                 "stages": [{"name": "run", "command": base_cmd}]}
            ]
        }),
    )
    .await;
    let worker = PipelineWorker::spawn_with_options(
        pool.clone(),
        ctx(),
        FilaAviso::nova(),
        2,
        QueueOptions::new(20, 5_000),
    );
    let base = worker
        .request("health-base", "manual", json!({"trigger_key": "manual:hb-1"}))
        .await
        .expect("base");
    wait_for!("base succeeded", status_of(&pool, base).await == "succeeded");
    let app = worker
        .request("health-app", "manual", json!({"trigger_key": "manual:ha-1"}))
        .await
        .expect("app");
    wait_for!(
        "app waiting_dependencies",
        status_of(&pool, app).await == "waiting_dependencies"
    );
    // BEFORE: health 503 keeps blocked; blocker names pipeline/service/url/run.
    let before = run_row(&pool, app).await;
    let reason = before.2.clone().expect("reason");
    assert!(reason.contains("health-base"), "reason: {reason}");
    assert!(reason.contains("503"), "reason: {reason}");
    let blocked: Value = serde_json::from_str(before.3.as_deref().expect("blocked_on")).expect("json");
    let dep = &blocked["dependencies"][0];
    assert_eq!(dep["pipeline"], "health-base");
    assert_eq!(dep["service"], "hub");
    assert_eq!(dep["health_url"], url.as_str());
    assert_eq!(dep["run_id"], base);
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert_eq!(status_of(&pool, app).await, "waiting_dependencies");
    assert!(
        !std::fs::read_to_string(&trace).unwrap_or_default().contains("app:"),
        "unhealthy prerequisite must not start dependent"
    );

    // AFTER: 200 promotes and completes, old waiting state gone.
    healthy.store(true, Ordering::SeqCst);
    wait_for!("app succeeded", status_of(&pool, app).await == "succeeded");
    let after = run_row(&pool, app).await;
    assert!(after.2.is_none() && after.3.is_none());
    assert_eq!(
        std::fs::read_to_string(&trace).unwrap_or_default(),
        format!("app:{app}\n")
    );
    server.abort();
    worker.shutdown().await;
}

#[tokio::test]
async fn health_url_timeout_and_refused_keep_dependent_blocked() {
    let pool = pool_test("dep-health-bad").await;
    let dir = tempfile::tempdir().expect("tempdir");
    let trace = dir.path().join("bad.txt");
    let app_cmd = script(
        dir.path(),
        "app.sh",
        &format!("printf 'ran:%s\\n' \"$EVENT_HUB_RUN_ID\" >> '{t}'", t = trace.display()),
    );
    let base_cmd = script(dir.path(), "base.sh", "exit 0");
    let (slow_url, slow_server) = spawn_slow_server(Duration::from_millis(700));
    seed(
        &pool,
        json!({
            "topics": {},
            "pipelines": [
                {"slug": "slow-app", "name": "Slow App",
                 "depends_on": [{
                     "pipeline": "bad-base", "service": "hub",
                     "health_url": slow_url, "health_timeout_ms": 120
                 }],
                 "stages": [{"name": "run", "command": app_cmd}]},
                {"slug": "down-app", "name": "Down App",
                 "depends_on": [{
                     "pipeline": "bad-base", "service": "edge",
                     "health_url": "http://127.0.0.1:1/ready", "health_timeout_ms": 150
                 }],
                 "stages": [{"name": "run", "command": app_cmd}]},
                {"slug": "bad-base", "name": "Base",
                 "stages": [{"name": "run", "command": base_cmd}]}
            ]
        }),
    )
    .await;
    let worker = PipelineWorker::spawn_with_options(
        pool.clone(),
        ctx(),
        FilaAviso::nova(),
        3,
        QueueOptions::new(20, 5_000),
    );
    let base = worker
        .request("bad-base", "manual", json!({"trigger_key": "manual:bb-1"}))
        .await
        .expect("base");
    wait_for!("base succeeded", status_of(&pool, base).await == "succeeded");

    let slow = worker
        .request("slow-app", "manual", json!({"trigger_key": "manual:sa-1"}))
        .await
        .expect("slow");
    let down = worker
        .request("down-app", "manual", json!({"trigger_key": "manual:da-1"}))
        .await
        .expect("down");
    wait_for!(
        "both blocked",
        status_of(&pool, slow).await == "waiting_dependencies"
            && status_of(&pool, down).await == "waiting_dependencies"
    );
    let slow_row = run_row(&pool, slow).await;
    let down_row = run_row(&pool, down).await;
    assert!(
        slow_row.2.as_deref().is_some_and(|r| r.contains("bad-base") && r.contains("health")),
        "slow reason: {:?}",
        slow_row.2
    );
    assert!(
        down_row.2.as_deref().is_some_and(|r| r.contains("bad-base") && r.contains("health")),
        "down reason: {:?}",
        down_row.2
    );
    let slow_blocked: Value =
        serde_json::from_str(slow_row.3.as_deref().expect("blocked_on")).expect("json");
    assert_eq!(slow_blocked["dependencies"][0]["service"], "hub");
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(status_of(&pool, slow).await, "waiting_dependencies");
    assert_eq!(status_of(&pool, down).await, "waiting_dependencies");
    assert!(
        !std::fs::read_to_string(&trace).unwrap_or_default().contains("ran:"),
        "unhealthy dependents must never execute"
    );
    slow_server.abort();
    worker.shutdown().await;
}

// ---------------------------------------------------------------------------------------------
// CHK-5: lease expiry and heartbeat renewal
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn expired_lease_fails_holder_interrupts_steps_and_next_run_acquires() {
    let pool = pool_test("lease-expired").await;
    let dir = tempfile::tempdir().expect("tempdir");
    let trace = dir.path().join("lease.txt");
    let cmd = script(
        dir.path(),
        "work.sh",
        &format!("printf 'ran:%s\\n' \"$EVENT_HUB_RUN_ID\" >> '{t}'", t = trace.display()),
    );
    seed(
        &pool,
        json!({
            "topics": {},
            "pipelines": [
                {"slug": "lease-holder", "name": "Holder", "locks": ["stack:lease"],
                 "stages": [{"name": "work", "command": cmd}]},
                {"slug": "lease-next", "name": "Next", "locks": ["stack:lease"],
                 "stages": [{"name": "work", "command": cmd}]}
            ]
        }),
    )
    .await;
    // Simulate a crashed holder: a run left `running` with an open step and an expired lease.
    let inert = inert_worker(&pool);
    let crashed = inert
        .request("lease-holder", "manual", json!({"trigger_key": "manual:crashed"}))
        .await
        .expect("crashed");
    drop(inert);
    let past = db::formatar(chrono::Utc::now() - chrono::Duration::seconds(5));
    sqlx::query("UPDATE pipeline_runs SET status = 'running', started_at = ? WHERE id = ?")
        .bind(&past)
        .bind(crashed)
        .execute(&pool)
        .await
        .expect("mark running");
    let step = db::pipelines::start_step(&pool, crashed, 0)
        .await
        .expect("open step");
    sqlx::query(
        "INSERT INTO pipeline_run_locks (resource, run_id, acquired_at, renewed_at, expires_at) \
         VALUES ('stack:lease', ?, ?, ?, ?)",
    )
    .bind(crashed)
    .bind(&past)
    .bind(&past)
    .bind(&past)
    .execute(&pool)
    .await
    .expect("expired lock");
    // A waiting run of another pipeline shares the resource and starts queued.
    let inert = inert_worker(&pool);
    let waiting = inert
        .request("lease-next", "manual", json!({"trigger_key": "manual:waiter"}))
        .await
        .expect("waiting");
    drop(inert);

    // BEFORE: holder running, step open, expired lock present, waiter queued.
    assert_eq!(status_of(&pool, crashed).await, "running");
    assert_eq!(status_of(&pool, waiting).await, "queued");
    let held = db::pipeline_queue::list_locks(&pool).await.expect("locks");
    assert_eq!(held.len(), 1);
    assert_eq!(held[0].run_id, crashed);

    let worker = PipelineWorker::spawn_with_options(
        pool.clone(),
        ctx(),
        FilaAviso::nova(),
        2,
        QueueOptions::new(20, 1_000),
    );
    wait_for!("crashed failed", status_of(&pool, crashed).await == "failed");
    let after = run_row(&pool, crashed).await;
    assert_eq!(after.1.as_deref(), Some("lock lease expired"));
    assert!(after.5.is_some(), "crashed run has finished_at");
    assert_ne!(after.0, "succeeded");
    let detail = db::pipelines::get_run_detail(&pool, crashed)
        .await
        .expect("detail")
        .expect("exists");
    let step_after = detail
        .steps
        .iter()
        .find(|s| s.id == step.id)
        .expect("step");
    assert_eq!(step_after.status, "interrupted");
    assert_eq!(step_after.error.as_deref(), Some("lock lease expired"));
    assert!(step_after.finished_at.is_some());
    // Waiter acquires the released lease and completes; crashed holder never executed.
    wait_for!("waiting succeeded", status_of(&pool, waiting).await == "succeeded");
    assert_eq!(
        std::fs::read_to_string(&trace).unwrap_or_default(),
        format!("ran:{waiting}\n")
    );
    assert!(db::pipeline_queue::list_locks(&pool).await.expect("locks").is_empty());
    worker.shutdown().await;
}

#[tokio::test]
async fn expired_lease_signals_cancel_and_kills_live_execution() {
    let pool = pool_test("lease-expired-live").await;
    let dir = tempfile::tempdir().expect("tempdir");
    let started = dir.path().join("started.txt");
    let done = dir.path().join("done.txt");
    let cmd = script(
        dir.path(),
        "long_live.sh",
        &format!(
            "echo started > '{s}'\nsleep 30\necho done > '{d}'\n",
            s = started.display(),
            d = done.display(),
        ),
    );
    seed(
        &pool,
        json!({
            "topics": {},
            "pipelines": [{
                "slug": "live-expire", "name": "Live expire", "locks": ["stack:live"],
                "stages": [{"name": "work", "command": cmd}]
            }]
        }),
    )
    .await;

    let worker = PipelineWorker::spawn_with_options(
        pool.clone(),
        ctx(),
        FilaAviso::nova(),
        1,
        QueueOptions::new(20, 30_000), // long TTL; heartbeat would keep renewing
    );
    let run = worker
        .request("live-expire", "manual", json!({"trigger_key": "manual:live-expire"}))
        .await
        .expect("run");

    wait_for!("run started script", started.exists());
    wait_for!("run running", status_of(&pool, run).await == "running");

    // Force-expire the lease in DB. renew_locks ignores expired leases, so heartbeat won't revive it.
    let past = db::formatar(chrono::Utc::now() - chrono::Duration::seconds(5));
    sqlx::query("UPDATE pipeline_run_locks SET expires_at = ?, renewed_at = ? WHERE run_id = ?")
        .bind(&past)
        .bind(&past)
        .bind(run)
        .execute(&pool)
        .await
        .expect("expire lock");

    wait_for!("run failed by expiry", status_of(&pool, run).await == "failed");
    let row = run_row(&pool, run).await;
    assert_eq!(row.0, "failed");
    assert_eq!(row.1.as_deref(), Some("lock lease expired"));
    assert!(row.5.is_some(), "expired run has finished_at");

    // The live process must be killed cooperatively (not left running for 30s).
    wait_for!("worker drained after expiry", worker.active_runs() == 0);
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        !done.exists(),
        "expired live run must not complete naturally after lease expiry"
    );

    let locks: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM pipeline_run_locks WHERE run_id = ?")
        .bind(run)
        .fetch_one(&pool)
        .await
        .expect("locks");
    assert_eq!(locks, 0, "expired holder locks must be released");

    let finished_lock_expired: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM pipeline_run_events \
         WHERE run_id = ? AND type = 'pipeline.finished' AND status = 'failed' AND code = 'lock_expired'",
    )
    .bind(run)
    .fetch_one(&pool)
    .await
    .expect("lock_expired events");
    let finished_cancelled: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM pipeline_run_events \
         WHERE run_id = ? AND type = 'pipeline.finished' AND status = 'cancelled'",
    )
    .bind(run)
    .fetch_one(&pool)
    .await
    .expect("cancelled events");
    assert_eq!(finished_lock_expired, 1, "lock expiry must emit exactly one lock_expired finished event");
    assert_eq!(finished_cancelled, 0, "lock expiry must not emit a cancelled finished event");

    worker.shutdown().await;
}

#[tokio::test]
async fn heartbeat_renews_lease_during_script_longer_than_ttl() {
    let pool = pool_test("lease-heartbeat").await;
    let dir = tempfile::tempdir().expect("tempdir");
    let cmd = script(dir.path(), "slow.sh", "sleep 0.75; echo ok");
    seed(
        &pool,
        json!({
            "topics": {},
            "pipelines": [{
                "slug": "heartbeat-p", "name": "Heartbeat", "locks": ["stack:hb"],
                "stages": [{"name": "slow", "command": cmd}]
            }]
        }),
    )
    .await;
    // TTL 180ms -> heartbeat every 60ms; script runs ~750ms (4x TTL).
    let worker = PipelineWorker::spawn_with_options(
        pool.clone(),
        ctx(),
        FilaAviso::nova(),
        1,
        QueueOptions::new(20, 180),
    );
    let run = worker
        .request("heartbeat-p", "manual", json!({"trigger_key": "manual:hb-run"}))
        .await
        .expect("run");
    wait_for!("run running", status_of(&pool, run).await == "running");
    tokio::time::sleep(Duration::from_millis(260)).await;
    assert_eq!(status_of(&pool, run).await, "running", "must outlive one TTL");
    let first = db::pipeline_queue::list_locks(&pool).await.expect("locks");
    assert_eq!(first.len(), 1, "lock must still be held after the original TTL");
    assert_eq!(first[0].run_id, run);
    let now = db::now();
    assert!(
        first[0].expires_at.as_str() > now.as_str(),
        "expiry must be renewed into the future: {} vs {}",
        first[0].expires_at,
        now
    );
    let renewed_at = first[0].renewed_at.clone();
    tokio::time::sleep(Duration::from_millis(320)).await;
    let second = db::pipeline_queue::list_locks(&pool).await.expect("locks");
    assert_eq!(second.len(), 1, "lock still held mid-script");
    assert!(
        second[0].renewed_at.as_str() > renewed_at.as_str(),
        "heartbeat renewed again: {} -> {}",
        renewed_at,
        second[0].renewed_at
    );
    wait_for!("run succeeded", status_of(&pool, run).await == "succeeded");
    assert!(db::pipeline_queue::list_locks(&pool).await.expect("locks").is_empty());
    worker.shutdown().await;
}

// ---------------------------------------------------------------------------------------------
// CHK-6: FIFO per pipeline, global max_runs and clean shutdown
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn fifo_per_pipeline_and_global_max_runs() {
    let pool = pool_test("fifo-max-runs").await;
    let dir = tempfile::tempdir().expect("tempdir");
    let fifo_trace = dir.path().join("fifo.txt");
    let fifo_cmd = script(
        dir.path(),
        "fifo.sh",
        &format!(
            "rid=\"$EVENT_HUB_RUN_ID\"\n\
             printf 'start %s %s\\n' \"$rid\" \"$(date +%s%N)\" >> '{t}'\n\
             sleep 0.25\n\
             printf 'end %s %s\\n' \"$rid\" \"$(date +%s%N)\" >> '{t}'",
            t = fifo_trace.display()
        ),
    );
    let cap_trace = dir.path().join("cap.txt");
    let cap_cmd = script(dir.path(), "cap.sh", &trace_body(&cap_trace));
    seed(
        &pool,
        json!({
            "topics": {},
            "pipelines": [
                {"slug": "fifo-p", "name": "FIFO",
                 "stages": [{"name": "one", "command": fifo_cmd}]},
                {"slug": "cap-a", "name": "Cap A", "stages": [{"name": "one", "command": cap_cmd}]},
                {"slug": "cap-b", "name": "Cap B", "stages": [{"name": "one", "command": cap_cmd}]}
            ]
        }),
    )
    .await;
    let worker = PipelineWorker::spawn_with_options(
        pool.clone(),
        ctx(),
        FilaAviso::nova(),
        2,
        QueueOptions::new(20, 5_000),
    );
    let mut runs = Vec::new();
    for i in 1..=3 {
        runs.push(
            worker
                .request("fifo-p", "manual", json!({"trigger_key": format!("manual:fifo-{i}")}))
                .await
                .expect("fifo run"),
        );
    }
    // DURING: only the head of the pipeline is running; later runs stay queued/waiting-free.
    wait_for!("head running", status_of(&pool, runs[0]).await == "running");
    assert_eq!(status_of(&pool, runs[1]).await, "queued");
    assert_eq!(status_of(&pool, runs[2]).await, "queued");
    wait_for!(
        "fifo all succeeded",
        status_of(&pool, runs[0]).await == "succeeded"
            && status_of(&pool, runs[1]).await == "succeeded"
            && status_of(&pool, runs[2]).await == "succeeded"
    );
    let iv = intervals(&fifo_trace);
    let order: Vec<i64> = iv.iter().map(|(rid, ..)| *rid).collect();
    assert_eq!(order, runs, "FIFO order by id");
    assert_no_overlap(&iv);

    worker.shutdown().await;
    assert_eq!(worker.active_runs(), 0);

    // Global max_runs=1: two pipelines never overlap even without shared locks.
    let capped = PipelineWorker::spawn_with_options(
        pool.clone(),
        ctx(),
        FilaAviso::nova(),
        1,
        QueueOptions::new(20, 5_000),
    );
    let a = capped
        .request("cap-a", "manual", json!({"trigger_key": "manual:cap-a"}))
        .await
        .expect("a");
    let b = capped
        .request("cap-b", "manual", json!({"trigger_key": "manual:cap-b"}))
        .await
        .expect("b");
    wait_for!("cap-a running", status_of(&pool, a).await == "running");
    assert_eq!(status_of(&pool, b).await, "queued", "no permit => stays queued");
    wait_for!(
        "capped both succeeded",
        status_of(&pool, a).await == "succeeded" && status_of(&pool, b).await == "succeeded"
    );
    let cap_iv = intervals(&cap_trace);
    assert_eq!(cap_iv.len(), 2);
    assert_no_overlap(&cap_iv);

    capped.shutdown().await;
    assert_eq!(capped.active_runs(), 0);
}

#[tokio::test]
async fn shutdown_joins_heartbeat_and_in_flight_run_releases_locks() {
    let pool = pool_test("shutdown-clean").await;
    let dir = tempfile::tempdir().expect("tempdir");
    let cmd = script(dir.path(), "slow.sh", "sleep 0.2; echo ok");
    seed(
        &pool,
        json!({
            "topics": {},
            "pipelines": [{
                "slug": "shut-p", "name": "Shut", "locks": ["stack:shut"],
                "stages": [{"name": "slow", "command": cmd}]
            }]
        }),
    )
    .await;
    let worker = PipelineWorker::spawn_with_options(
        pool.clone(),
        ctx(),
        FilaAviso::nova(),
        1,
        QueueOptions::new(20, 180),
    );
    let run = worker
        .request("shut-p", "manual", json!({"trigger_key": "manual:shut-1"}))
        .await
        .expect("run");
    wait_for!("run running", status_of(&pool, run).await == "running");
    worker.shutdown().await;
    assert_eq!(worker.active_runs(), 0, "shutdown drains and prunes run tasks");
    assert_eq!(status_of(&pool, run).await, "succeeded");
    assert!(db::pipeline_queue::list_locks(&pool).await.expect("locks").is_empty());
    // AFTER shutdown: the scheduler and heartbeat are stopped; a new request stays queued.
    let late = worker
        .request("shut-p", "manual", json!({"trigger_key": "manual:shut-2"}))
        .await
        .expect("late");
    tokio::time::sleep(Duration::from_millis(120)).await;
    assert_eq!(status_of(&pool, late).await, "queued");
    let steps: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM pipeline_steps WHERE run_id = ?")
        .bind(late)
        .fetch_one(&pool)
        .await
        .expect("steps");
    assert_eq!(steps, 0);
}

#[tokio::test]
async fn claimed_run_missing_is_closed_failed_and_lock_released() {
    // BEFORE: a queued head exists; claiming will make the post-claim reload return Ok(None) by
    // deleting the run row mid-claim (trigger). The run must not be left orphaned as running.
    let pool = pool_test("missing-claimed").await;
    let cfg = json!({
        "pipelines": [{
            "slug": "missing-claimed",
            "name": "Missing claimed",
            "stages": [{ "name": "run", "script": "echo ok" }],
            "locks": ["stack:anime2"]
        }]
    });
    seed(&pool, cfg).await;
    let pipeline = db::pipelines::get_pipeline(&pool, "missing-claimed")
        .await
        .expect("lookup")
        .expect("pipeline");
    let run = db::pipelines::create_run(&pool, pipeline.id, "manual", "missing-claimed:key", None, None)
        .await
        .expect("create");
    let run_id = run.id;

    // Controlled injection: let the claim record pipeline.started, then remove the run row so the
    // post-claim reload (get_run) returns Ok(None). This is the "Acquired but missing run" case.
    let trigger_sql = format!(
        "CREATE TRIGGER zap_run_after_started \
         AFTER INSERT ON pipeline_run_events \
         WHEN NEW.type = 'pipeline.started' AND NEW.run_id = {run_id} \
         BEGIN \
           DELETE FROM pipeline_run_locks WHERE run_id = NEW.run_id; \
           DELETE FROM pipeline_steps WHERE run_id = NEW.run_id; \
           DELETE FROM pipeline_runs WHERE id = NEW.run_id; \
         END"
    );
    sqlx::query(&trigger_sql).execute(&pool).await.expect("trigger");

    let worker = PipelineWorker::spawn_with_options(
        pool.clone(),
        ctx(),
        FilaAviso::nova(),
        1,
        QueueOptions {
            tick: Duration::from_millis(20),
            lock_ttl: Duration::from_secs(30),
            health_timeout: Duration::from_millis(200),
        },
    );

    // AFTER: no orphan running row and no leaked lock (worker handled the missing claimed run).
    wait_for!("missing claimed run handled", {
        let running: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM pipeline_runs WHERE status = 'running'")
                .fetch_one(&pool)
                .await
                .expect("running");
        let locks: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM pipeline_run_locks")
            .fetch_one(&pool)
            .await
            .expect("locks");
        let exists: Option<i64> = sqlx::query_scalar("SELECT id FROM pipeline_runs WHERE id = ?")
            .bind(run_id)
            .fetch_optional(&pool)
            .await
            .expect("exists");
        let finished: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM pipeline_run_events \
             WHERE run_id = ? AND type = 'pipeline.finished' AND status = 'failed' AND code = 'claimed_run_missing'",
        )
        .bind(run_id)
        .fetch_one(&pool)
        .await
        .expect("finished events");
        running == 0 && locks == 0 && exists.is_none() && finished == 1
    });
    tokio::time::sleep(Duration::from_millis(80)).await;
    let running: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM pipeline_runs WHERE status = 'running'")
            .fetch_one(&pool)
            .await
            .expect("running2");
    let locks: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM pipeline_run_locks")
        .fetch_one(&pool)
        .await
        .expect("locks2");
    assert_eq!(running, 0, "claimed-missing run must not remain running");
    assert_eq!(locks, 0, "lock must be released after missing claimed run");

    let started: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM pipeline_run_events WHERE run_id = ? AND type = 'pipeline.started'",
    )
    .bind(run_id)
    .fetch_one(&pool)
    .await
    .expect("started events");
    let finished: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM pipeline_run_events \
         WHERE run_id = ? AND type = 'pipeline.finished' AND status = 'failed' AND code = 'claimed_run_missing'",
    )
    .bind(run_id)
    .fetch_one(&pool)
    .await
    .expect("finished events");
    let finished_err: Option<String> = sqlx::query_scalar(
        "SELECT error FROM pipeline_run_events \
         WHERE run_id = ? AND type = 'pipeline.finished' AND code = 'claimed_run_missing' \
         ORDER BY id DESC LIMIT 1",
    )
    .bind(run_id)
    .fetch_one(&pool)
    .await
    .expect("finished error");
    assert_eq!(started, 1, "claim must have emitted exactly one started event");
    assert_eq!(finished, 1, "missing claimed run must emit exactly one finished event");
    assert_eq!(
        finished_err.as_deref(),
        Some("pipeline worker: claimed run missing"),
        "finished event must carry a clear error"
    );

    worker.shutdown().await;
}
