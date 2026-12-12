//! Task 3 — declared pipeline inputs reach the stage environment as `EVENT_HUB_INPUT_<NAME>`.
//!
//! The worker is driven through its real loop over a throwaway SQLite database and real shell
//! stages (`Executor::Local`): no Docker, no second pool, no network. Each test measures BEFORE
//! (nothing queued), DURING (run running) and AFTER (terminal status, secret map cleared), with
//! negative assertions for what must NOT appear (secret in SQLite, stage run without a secret,
//! `EVENT_HUB_INPUT_*` in a pipeline that declares no inputs).

use serde_json::{json, Value};
use sqlx::SqlitePool;
use std::collections::BTreeMap;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration as StdDuration, Instant};

use nervature::db;
use nervature::destinations::{DeliveryContext, Executor, ExecutorConfig};
use nervature::fila::FilaAviso;
use nervature::pipelines::PipelineWorker;
use nervature::provision;
use nervature::routes::EventsConfig;
use nervature::stream::StreamHub;

async fn pool_test(name: &str) -> SqlitePool {
    let path = std::env::temp_dir().join(format!(
        "hub-pipeline-inputs-{}-{}.db",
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
            timeout_ms: 5_000,
            env: Vec::new(),
            scripts: String::new(),
            stack_dir: String::new(),
            run_timeout_max_ms: 5_000,
            limits: std::sync::Arc::new(std::sync::RwLock::new(
                nervature::destinations::ExecutorLimits::default(),
            )),
        },
        stream: StreamHub::new(),
        group: None,
    })
}

fn script(dir: &Path, name: &str, body: &str) -> String {
    let path = dir.join(name);
    std::fs::write(&path, format!("#!/bin/sh\n{body}\n")).expect("write script");
    let mut perms = std::fs::metadata(&path).expect("metadata").permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(&path, perms).expect("chmod");
    path.to_str().expect("utf8 path").to_string()
}

async fn seed_config(pool: &SqlitePool, config: Value) {
    let cfg: EventsConfig = serde_json::from_value(config).expect("config parses");
    provision::aplicar(pool, &cfg, false, false)
        .await
        .expect("seed config");
}

/// Two declared inputs plus one secret; the two stages run linearly (default dependency).
async fn seed_input_pipeline(pool: &SqlitePool, command: &str) {
    seed_config(
        pool,
        json!({
            "topics": {},
            "pipelines": [{
                "slug": "anime-tracker",
                "name": "Anime tracker",
                "inputs": [
                    {"name": "TARGET", "label": "Target", "required": true},
                    {"name": "MODE", "label": "Mode", "kind": "select",
                     "options": ["a", "b"], "default": "a"},
                    {"name": "TOKEN", "label": "Token", "kind": "secret", "required": true}
                ],
                "stages": [
                    {"name": "capture", "command": command, "timeout_ms": 30000},
                    {"name": "deploy", "command": command, "timeout_ms": 30000}
                ]
            }]
        }),
    )
    .await;
}

async fn seed_plain_pipeline(pool: &SqlitePool, command: &str) {
    seed_config(
        pool,
        json!({
            "topics": {},
            "pipelines": [{
                "slug": "plain",
                "name": "Plain pipeline",
                "stages": [{"name": "capture", "command": command}]
            }]
        }),
    )
    .await;
}

async fn run_status(pool: &SqlitePool, run_id: i64) -> (String, Option<String>) {
    sqlx::query_as("SELECT status, error FROM pipeline_runs WHERE id = ?")
        .bind(run_id)
        .fetch_one(pool)
        .await
        .expect("run status")
}

async fn run_input(pool: &SqlitePool, run_id: i64) -> String {
    let input: Option<String> = sqlx::query_scalar("SELECT input FROM pipeline_runs WHERE id = ?")
        .bind(run_id)
        .fetch_one(pool)
        .await
        .expect("run input");
    input.unwrap_or_default()
}

async fn step_count(pool: &SqlitePool, run_id: i64) -> i64 {
    sqlx::query_scalar("SELECT COUNT(*) FROM pipeline_steps WHERE run_id = ?")
        .bind(run_id)
        .fetch_one(pool)
        .await
        .expect("step count")
}

async fn run_count(pool: &SqlitePool) -> i64 {
    sqlx::query_scalar("SELECT COUNT(*) FROM pipeline_runs")
        .fetch_one(pool)
        .await
        .expect("run count")
}

async fn step_states(pool: &SqlitePool, run_id: i64) -> Vec<(String, String)> {
    sqlx::query_as("SELECT name, status FROM pipeline_steps WHERE run_id = ? ORDER BY idx")
        .bind(run_id)
        .fetch_all(pool)
        .await
        .expect("step states")
}

fn secrets(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs
        .iter()
        .map(|(name, value)| (name.to_string(), value.to_string()))
        .collect()
}

macro_rules! wait_for {
    ($what:expr, $cond:expr) => {{
        let deadline = Instant::now() + StdDuration::from_secs(10);
        loop {
            if $cond {
                break;
            }
            assert!(Instant::now() < deadline, "timeout waiting for {}", $what);
            tokio::time::sleep(StdDuration::from_millis(20)).await;
        }
    }};
}

// ---------------------------------------------------------------------------------------------
// Injection: DURING (stage blocked, run `running`) the secret is present in the store, masked in
// SQLite and visible only to the stage; AFTER the run it is dropped.
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn declared_inputs_reach_every_stage_and_secret_never_reaches_sqlite() {
    let pool = pool_test("every-stage").await;
    let dir = tempfile::tempdir().expect("tempdir");
    let trace = dir.path().join("input.txt");
    let started = dir.path().join("started");
    let release = dir.path().join("release");
    // The first stage blocks on `release`: the test measures the intermediate `running` state
    // (stage opened, secret injected, run not finished) before letting it proceed. The same
    // script runs the second stage without blocking because `release` already exists.
    let command = script(
        dir.path(),
        "trace-input.sh",
        &format!(
            "printf '%s|%s|%s|%s\\n' \"$EVENT_HUB_STAGE\" \"$EVENT_HUB_INPUT_TARGET\" \
             \"$EVENT_HUB_INPUT_TOKEN\" \"$EVENT_HUB_INPUT_MODE\" >> '{trace}'\n\
             touch '{started}'\n\
             while [ ! -f '{release}' ]; do sleep 0.05; done",
            trace = trace.display(),
            started = started.display(),
            release = release.display(),
        ),
    );
    seed_input_pipeline(&pool, &command).await;
    let worker = PipelineWorker::spawn(pool.clone(), ctx_local(), FilaAviso::nova(), 2);

    // BEFORE: nothing queued.
    assert_eq!(run_count(&pool).await, 0);

    let run_id = worker
        .request_with_secrets(
            "anime-tracker",
            "manual",
            json!({"inputs": {"TARGET": "anime2", "MODE": "b", "TOKEN": "***"}}),
            secrets(&[("TOKEN", "hunter2")]),
        )
        .await
        .expect("enqueue run");

    wait_for!(
        "the first stage to block in the running state",
        started.exists() && run_status(&pool, run_id).await.0 == "running"
    );

    // DURING: the run is in flight and the stage already saw the injected value.
    let (status, error) = run_status(&pool, run_id).await;
    assert_eq!(status, "running", "intermediate state: {error:?}");
    let seen_during = std::fs::read_to_string(&trace).expect("trace file");
    assert_eq!(
        seen_during.lines().collect::<Vec<_>>(),
        vec!["capture|anime2|hunter2|b"],
        "the blocked stage injected the declared inputs: {seen_during}"
    );
    // The secret is volatile and not consumed by the first stage: it must still be there while
    // the run is `running` (this is the non-destructive contract).
    assert_eq!(
        worker.secret(run_id, "TOKEN").as_deref(),
        Some("hunter2"),
        "secret consumed/exposed outside the running stage"
    );
    let steps_during = step_states(&pool, run_id).await;
    assert_eq!(
        steps_during,
        vec![("capture".to_string(), "running".to_string())],
        "only the blocked stage is open"
    );
    // Negative: SQLite already holds the mask, never the real value, while the run is in flight.
    let stored = run_input(&pool, run_id).await;
    assert!(
        stored.contains("\"TOKEN\":\"***\""),
        "masked input: {stored}"
    );
    assert!(
        !stored.contains("hunter2"),
        "secret leaked to SQLite during the run: {stored}"
    );

    std::fs::write(&release, b"go").expect("release the stage");
    wait_for!(
        "the run to succeed",
        run_status(&pool, run_id).await.0 == "succeeded"
    );
    let seen = std::fs::read_to_string(&trace).expect("trace file");
    assert_eq!(
        seen.lines().collect::<Vec<_>>(),
        vec!["capture|anime2|hunter2|b", "deploy|anime2|hunter2|b"],
        "every stage sees the declared inputs and the real secret:\n{seen}"
    );

    // AFTER: `remove` runs after `finish_run`/`emit_run_event`, so wait for it instead of racing
    // the terminal status.
    wait_for!(
        "the volatile secret to be dropped",
        worker.secret(run_id, "TOKEN").is_none()
    );
    worker.shutdown().await;
}

// ---------------------------------------------------------------------------------------------
// Restart before the stage: no volatile secret, the run fails closed and no stage runs.
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn missing_secret_fails_the_run_and_never_starts_a_stage() {
    let pool = pool_test("restart").await;
    let dir = tempfile::tempdir().expect("tempdir");
    let trace = dir.path().join("ran.txt");
    let command = script(
        dir.path(),
        "trace.sh",
        &format!("printf ran > '{}'", trace.display()),
    );
    seed_input_pipeline(&pool, &command).await;
    let worker = PipelineWorker::spawn(pool.clone(), ctx_local(), FilaAviso::nova(), 2);

    // Same masked body `/nerv/run` produces, but the store is empty (restart): the real value is
    // gone on purpose.
    let run_id = worker
        .request(
            "anime-tracker",
            "manual",
            json!({"inputs": {"TARGET": "anime2", "MODE": "b", "TOKEN": "***"}}),
        )
        .await
        .expect("enqueue run");

    wait_for!(
        "the run to fail",
        run_status(&pool, run_id).await.0 == "failed"
    );
    let (status, error) = run_status(&pool, run_id).await;
    assert_eq!(status, "failed");
    let error = error.expect("failure reason");
    assert!(
        error.contains("secret_unavailable"),
        "clear failure reason: {error}"
    );
    assert!(!trace.exists(), "no stage may start without the secret");
    assert_eq!(step_count(&pool, run_id).await, 0, "no step recorded");
    worker.shutdown().await;
}

// ---------------------------------------------------------------------------------------------
// Replay: same trigger key does not re-run the pipeline nor retain a new secret.
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn replay_does_not_rerun_the_pipeline_nor_keep_a_secret() {
    let pool = pool_test("replay").await;
    let dir = tempfile::tempdir().expect("tempdir");
    let trace = dir.path().join("count.txt");
    let command = script(
        dir.path(),
        "count.sh",
        &format!("printf x >> '{}'", trace.display()),
    );
    seed_input_pipeline(&pool, &command).await;
    let worker = PipelineWorker::spawn(pool.clone(), ctx_local(), FilaAviso::nova(), 2);

    let body = json!({
        "trigger_key": "manual:fixed",
        "inputs": {"TARGET": "anime2", "MODE": "b", "TOKEN": "***"}
    });
    let run_id = worker
        .request_with_secrets(
            "anime-tracker",
            "manual",
            body.clone(),
            secrets(&[("TOKEN", "hunter2")]),
        )
        .await
        .expect("enqueue run");
    wait_for!(
        "the run to succeed",
        run_status(&pool, run_id).await.0 == "succeeded"
    );
    assert_eq!(std::fs::read_to_string(&trace).expect("trace").len(), 2);

    // A replay returns the same run and must not store a second secret for it.
    let replay_id = worker
        .request_with_secrets(
            "anime-tracker",
            "manual",
            body,
            secrets(&[("TOKEN", "other-secret")]),
        )
        .await
        .expect("replay");
    assert_eq!(replay_id, run_id, "replay keeps the run id");
    tokio::time::sleep(StdDuration::from_millis(300)).await;
    assert_eq!(
        std::fs::read_to_string(&trace).expect("trace").len(),
        2,
        "the replay did not execute the stages again"
    );
    assert!(
        worker.secret(run_id, "TOKEN").is_none(),
        "a replay must not leave a secret behind"
    );
    assert_eq!(step_count(&pool, run_id).await, 2);
    worker.shutdown().await;
}

// ---------------------------------------------------------------------------------------------
// Compatibility: a pipeline without declared inputs keeps EVENT_HUB_EVENT and injects nothing.
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn pipeline_without_inputs_keeps_the_event_payload() {
    let pool = pool_test("plain").await;
    let dir = tempfile::tempdir().expect("tempdir");
    let trace = dir.path().join("plain.txt");
    let command = script(
        dir.path(),
        "plain.sh",
        &format!(
            "printf '%s|%s' \"$EVENT_HUB_EVENT\" \"${{EVENT_HUB_INPUT_TARGET-unset}}\" > '{}'",
            trace.display()
        ),
    );
    seed_plain_pipeline(&pool, &command).await;
    let worker = PipelineWorker::spawn(pool.clone(), ctx_local(), FilaAviso::nova(), 2);

    let run_id = worker
        .request("plain", "manual", json!({"url": "episode-1"}))
        .await
        .expect("enqueue run");
    wait_for!(
        "the run to succeed",
        run_status(&pool, run_id).await.0 == "succeeded"
    );
    let seen = std::fs::read_to_string(&trace).expect("trace file");
    assert_eq!(seen, "{\"url\":\"episode-1\"}|unset");
    worker.shutdown().await;
}
