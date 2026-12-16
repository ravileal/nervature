//! M2a Task 3 — coordinator worker for declarative pipelines.
//!
//! Every test uses `Executor::Local` and throwaway shell scripts: no Docker daemon, no second
//! pool, no network. Commands are absolute paths, so the file's command regex is deliberately not
//! exercised here (boot validation owns that rule); the pipeline rows come from the same
//! `upsert_pipeline` the boot reconcile uses.
//!
//! Stateful paths are measured BEFORE (queued, no steps), DURING (running/open step) and AFTER
//! (succeeded/failed, evidence closed), always with the positive and the negative assertion.
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use nervature::cache::SubscriberCache;
use nervature::db;
use nervature::destinations::command::{self, Capture};
use nervature::destinations::{DeliveryContext, Executor, ExecutorConfig};
use nervature::fila::FilaAviso;
use nervature::outputs::OutputSink;
use nervature::pipelines::{self, PipelineWorker};
use nervature::provision;
use nervature::routes::EventsConfig;
use nervature::stream::StreamHub;
use serde_json::{json, Value};
use sqlx::SqlitePool;
use tokio::sync::watch;

async fn pool_test(name: &str) -> SqlitePool {
    let path = std::env::temp_dir().join(format!(
        "hub-pipeline-worker-{}-{}.db",
        name,
        std::process::id()
    ));
    let _ = std::fs::remove_file(&path);
    db::init(path.to_str().expect("path")).await.expect("db")
}

fn ctx(stream: StreamHub) -> Arc<DeliveryContext> {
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
        stream,
        group: None,
    })
}

/// A runnable stage command, created inside a throwaway directory that lives for the whole test.
fn script(dir: &Path, name: &str, body: &str) -> String {
    let path = dir.join(name);
    std::fs::write(&path, format!("#!/bin/sh\n{body}\n")).expect("write script");
    let mut perms = std::fs::metadata(&path).expect("metadata").permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(&path, perms).expect("chmod");
    path.to_str().expect("utf8 path").to_string()
}

/// Applies a config as-is: no `validate()` because the absolute script paths below are test-only
/// stand-ins for the named commands a real `events.json` declares.
async fn seed(pool: &SqlitePool, config: Value) {
    let cfg: EventsConfig = serde_json::from_value(config).expect("config parses");
    provision::aplicar(pool, &cfg, false, false)
        .await
        .expect("seed");
}

/// Worker that exits immediately: used where only `request`/`recover_on_boot` is under test and
/// no queued run may be picked up in the background.
fn inert_worker(pool: &SqlitePool, ctx: Arc<DeliveryContext>, fila: FilaAviso) -> PipelineWorker {
    let (_tx, rx) = watch::channel(true);
    PipelineWorker::spawn_with_shutdown(pool.clone(), ctx, fila, 1, rx)
}

macro_rules! wait_for {
    ($what:expr, $cond:expr) => {{
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            if $cond {
                break;
            }
            assert!(Instant::now() < deadline, "timeout waiting for {}", $what);
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }};
}

async fn status(
    pool: &SqlitePool,
    run_id: i64,
) -> (String, Option<String>, Option<String>, Option<String>) {
    sqlx::query_as("SELECT status, started_at, finished_at, error FROM pipeline_runs WHERE id = ?")
        .bind(run_id)
        .fetch_one(pool)
        .await
        .expect("run status")
}

async fn count(pool: &SqlitePool, sql: &str) -> i64 {
    sqlx::query_scalar(sql)
        .fetch_one(pool)
        .await
        .expect("count")
}

async fn event(pool: &SqlitePool, key: &str) -> Option<nervature::models::Event> {
    db::event_por_key(pool, key).await.expect("event by key")
}

// ---------------------------------------------------------------------------------------------
// Sequential stages
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn two_stages_run_in_order_and_record_one_step_each() {
    let pool = pool_test("ordem").await;
    let dir = tempfile::tempdir().expect("tempdir");
    let trace = dir.path().join("order.txt");
    let first = script(
        dir.path(),
        "first.sh",
        &format!(
            "printf 'first:%s\\n' \"$EVENT_HUB_STAGE_INDEX\" >> '{}'",
            trace.display()
        ),
    );
    let second = script(
        dir.path(),
        "second.sh",
        &format!(
            "printf 'second:%s\\n' \"$EVENT_HUB_STAGE_INDEX\" >> '{}'",
            trace.display()
        ),
    );
    seed(
        &pool,
        json!({
            "topics": {},
            "pipelines": [{
                "slug": "ordered",
                "name": "Ordered",
                "stages": [
                    {"name": "first", "command": first},
                    {"name": "second", "command": second}
                ]
            }]
        }),
    )
    .await;

    // BEFORE: the request only queues the run and creates no step. An inert worker creates it so
    // the background loop cannot pick it up before the BEFORE assertions run.
    let seeder = inert_worker(&pool, ctx(StreamHub::new()), FilaAviso::nova());
    let run_id = seeder
        .request("ordered", "manual", json!({"url": "u"}))
        .await
        .expect("request");
    drop(seeder);
    let (before, started, finished, error) = status(&pool, run_id).await;
    assert_eq!(before, "queued");
    assert!(started.is_none() && finished.is_none() && error.is_none());
    assert_eq!(count(&pool, "SELECT COUNT(*) FROM pipeline_steps").await, 0);

    let worker = PipelineWorker::spawn(pool.clone(), ctx(StreamHub::new()), FilaAviso::nova(), 2);
    worker.notify();
    wait_for!("run to finish", status(&pool, run_id).await.2.is_some());
    let (after, started, finished, error) = status(&pool, run_id).await;
    assert_eq!(after, "succeeded", "the run must succeed: {error:?}");
    assert!(started.is_some() && finished.is_some());
    assert!(error.is_none(), "a successful run has no error");

    let detail = db::pipelines::get_run_detail(&pool, run_id)
        .await
        .expect("detail")
        .expect("run exists");
    assert_eq!(detail.steps.len(), 2, "one step per stage");
    for (idx, step) in detail.steps.iter().enumerate() {
        assert_eq!(step.idx, idx);
        assert_eq!(step.status, "succeeded");
        assert_eq!(step.attempts, 1);
        assert_eq!(step.attempts_rows.len(), 1);
        assert_eq!(step.exit_code, Some(0));
        assert!(step.started_at.is_some() && step.finished_at.is_some());
        assert!(step.error.is_none());
    }
    assert_eq!(
        std::fs::read_to_string(&trace).expect("trace"),
        "first:0\nsecond:1\n",
        "stages must run in config order with the right index"
    );
    worker.shutdown().await;
}

// ---------------------------------------------------------------------------------------------
// Retry and terminal failure
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn failed_stage_retries_until_success_and_records_every_attempt() {
    let pool = pool_test("retry-ok").await;
    let dir = tempfile::tempdir().expect("tempdir");
    let counter = dir.path().join("counter");
    let attempts = dir.path().join("attempts.txt");
    let body = format!(
        "n=0; [ -f '{c}' ] && n=$(cat '{c}'); n=$((n+1)); echo $n > '{c}'; \
         printf '%s\\n' \"$EVENT_HUB_ATTEMPT\" >> '{t}'; \
         if [ $n -lt 3 ]; then echo 'boom' >&2; exit 1; fi; echo '{{\"ok\":true}}'",
        c = counter.display(),
        t = attempts.display()
    );
    let command = script(dir.path(), "flaky.sh", &body);
    seed(
        &pool,
        json!({
            "topics": {},
            "pipelines": [{
                "slug": "flaky",
                "name": "Flaky",
                "stages": [{
                    "name": "try", "command": command,
                    "max_attempts": 3, "backoff_ms": 20
                }]
            }]
        }),
    )
    .await;

    let seeder = inert_worker(&pool, ctx(StreamHub::new()), FilaAviso::nova());
    let run_id = seeder
        .request("flaky", "manual", json!({}))
        .await
        .expect("request");
    drop(seeder);
    assert_eq!(status(&pool, run_id).await.0, "queued", "BEFORE: queued");

    let worker = PipelineWorker::spawn(pool.clone(), ctx(StreamHub::new()), FilaAviso::nova(), 1);
    worker.notify();
    // DURING: after the first failure the step is still running and has one attempt row.
    wait_for!("first failed attempt", {
        let detail = db::pipelines::get_run_detail(&pool, run_id)
            .await
            .expect("detail")
            .expect("run");
        detail.steps.first().is_some_and(|s| s.attempts == 1)
    });
    let during = db::pipelines::get_run_detail(&pool, run_id)
        .await
        .expect("detail")
        .expect("run");
    assert_eq!(during.run.status, "running", "DURING: run still running");
    assert_eq!(
        during.steps[0].status, "running",
        "DURING: step still running"
    );
    assert!(
        during.steps[0].finished_at.is_none(),
        "DURING: not finished"
    );

    wait_for!("retry success", status(&pool, run_id).await.2.is_some());
    let detail = db::pipelines::get_run_detail(&pool, run_id)
        .await
        .expect("detail")
        .expect("run");
    assert_eq!(detail.run.status, "succeeded");
    assert_eq!(detail.steps.len(), 1);
    assert_eq!(detail.steps[0].status, "succeeded");
    assert_eq!(detail.steps[0].attempts, 3, "three attempts were executed");
    assert!(detail.steps[0].error.is_none(), "final step has no error");
    let rows = &detail.steps[0].attempts_rows;
    assert_eq!(rows.len(), 3, "every attempt is persisted");
    assert_eq!(
        rows.iter().map(|a| a.attempt).collect::<Vec<_>>(),
        vec![1, 2, 3]
    );
    assert_eq!(
        rows.iter().map(|a| a.exit_code).collect::<Vec<_>>(),
        vec![Some(1), Some(1), Some(0)]
    );
    assert!(rows[0].error.as_deref().is_some_and(|e| e.contains("boom")));
    assert!(rows[1].error.is_some(), "second attempt failed too");
    assert!(rows[2].error.is_none(), "third attempt succeeded");
    assert_eq!(
        std::fs::read_to_string(&attempts).expect("attempt env trace"),
        "1\n2\n3\n",
        "EVENT_HUB_ATTEMPT increments on every attempt"
    );
    worker.shutdown().await;
}

#[tokio::test]
async fn stage_failing_up_to_max_attempts_fails_the_run_and_stops_the_pipeline() {
    let pool = pool_test("retry-fail").await;
    let dir = tempfile::tempdir().expect("tempdir");
    let trace = dir.path().join("executed.txt");
    let failing = script(
        dir.path(),
        "fail.sh",
        &format!(
            "echo 'fatal' >> '{}'; echo 'kaboom' >&2; exit 7",
            trace.display()
        ),
    );
    let never = script(
        dir.path(),
        "never.sh",
        &format!("echo 'MUST NOT RUN' >> '{}'", trace.display()),
    );
    seed(
        &pool,
        json!({
            "topics": {},
            "pipelines": [{
                "slug": "broken",
                "name": "Broken",
                "stages": [
                    {"name": "bad", "command": failing, "max_attempts": 2, "backoff_ms": 10},
                    {"name": "later", "command": never}
                ]
            }]
        }),
    )
    .await;

    let seeder = inert_worker(&pool, ctx(StreamHub::new()), FilaAviso::nova());
    let run_id = seeder
        .request("broken", "manual", json!({}))
        .await
        .expect("request");
    drop(seeder);
    assert_eq!(status(&pool, run_id).await.0, "queued");

    let worker = PipelineWorker::spawn(pool.clone(), ctx(StreamHub::new()), FilaAviso::nova(), 2);
    worker.notify();
    wait_for!("terminal failure", status(&pool, run_id).await.2.is_some());
    let (state, _started, finished, error) = status(&pool, run_id).await;
    assert_eq!(state, "failed");
    assert!(finished.is_some());
    let error = error.expect("run error");
    assert!(error.contains("bad"), "error names the failing stage");
    assert!(error.contains("kaboom"), "error carries the stage evidence");

    let detail = db::pipelines::get_run_detail(&pool, run_id)
        .await
        .expect("detail")
        .expect("run");
    assert_eq!(detail.steps.len(), 1, "the second stage must never open");
    assert_eq!(detail.steps[0].status, "failed");
    assert_eq!(detail.steps[0].attempts, 2);
    assert_eq!(detail.steps[0].attempts_rows.len(), 2);
    assert_eq!(detail.steps[0].exit_code, Some(7));
    assert!(detail.steps[0]
        .error
        .as_deref()
        .is_some_and(|e| e.contains("kaboom")));
    assert_eq!(
        std::fs::read_to_string(&trace).expect("trace"),
        "fatal\nfatal\n",
        "stage ran exactly max_attempts times, later stage never ran"
    );
    worker.shutdown().await;
}

// ---------------------------------------------------------------------------------------------
// Outputs and observability
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn stdout_json_becomes_events_and_stream_messages_without_duplicates_on_replay() {
    let pool = pool_test("outputs").await;
    let dir = tempfile::tempdir().expect("tempdir");
    let command = script(
        dir.path(),
        "produce.sh",
        r#"printf '[{"image":"img:1"},{"image":"img:2"}]'"#,
    );
    seed(
        &pool,
        json!({
            "topics": {
                "pipeline.requested": {},
                "pipeline.deployable": {},
                "pipeline.progress": {},
                "pipeline.run.finished": {}
            },
            "pipelines": [{
                "slug": "producer",
                "name": "Producer",
                "stages": [{
                    "name": "capture",
                    "command": command,
                    "outputs": [
                        {"kind": "event", "topic": "pipeline.deployable"},
                        {"kind": "stream", "topic": "pipeline.progress"}
                    ]
                }]
            }]
        }),
    )
    .await;

    let hub = StreamHub::new();
    let mut listener = hub.connect(vec!["pipeline.progress".to_string()]);
    let seeder = inert_worker(&pool, ctx(hub.clone()), FilaAviso::nova());
    let run_id = seeder
        .request("producer", "manual", json!({"url": "u"}))
        .await
        .expect("request");
    drop(seeder);
    let worker = PipelineWorker::spawn(pool.clone(), ctx(hub), FilaAviso::nova(), 1);
    worker.notify();
    wait_for!("run to finish", status(&pool, run_id).await.2.is_some());
    assert_eq!(status(&pool, run_id).await.0, "succeeded");

    for (index, image) in ["img:1", "img:2"].iter().enumerate() {
        let key = format!("pipeline:{run_id}:0:pipeline.deployable:{index}");
        let event = event(&pool, &key).await.expect("event published");
        assert_eq!(event.payload, json!({"image": image}).to_string());
    }
    assert!(
        event(&pool, &format!("pipeline:{run_id}:0:pipeline.deployable:2"))
            .await
            .is_none(),
        "exactly one event per stdout element"
    );

    let first = tokio::time::timeout(Duration::from_secs(2), listener.rx.recv())
        .await
        .expect("stream message arrived")
        .expect("message");
    assert_eq!(first.topic, "pipeline.progress");
    assert_eq!(first.payload["image"], "img:1");
    let second = tokio::time::timeout(Duration::from_secs(2), listener.rx.recv())
        .await
        .expect("second stream message")
        .expect("message");
    assert_eq!(second.payload["image"], "img:2");

    // Replaying the very same output on the same run/stage/topic/index must not insert again.
    let cache = SubscriberCache::new();
    let outputs = vec![OutputSink {
        kind: "event".to_string(),
        topic: "pipeline.deployable".to_string(),
    }];
    let created = pipelines::publish_stage_outputs(
        &ctx(StreamHub::new()),
        &pool,
        &cache,
        &FilaAviso::nova(),
        run_id,
        0,
        "capture",
        &outputs,
        r#"[{"image":"img:1"},{"image":"img:2"}]"#,
    )
    .await
    .expect("replay");
    assert_eq!(created, 0, "replay created no new event");
    assert_eq!(
        count(
            &pool,
            "SELECT COUNT(*) FROM events WHERE idempotency_key LIKE 'pipeline:%:0:pipeline.deployable:%'"
        )
        .await,
        2,
        "replay did not duplicate the two events"
    );

    // Observability: one requested event with the input and one finished event with the status.
    let requested = event(&pool, &format!("pipeline:{run_id}:requested"))
        .await
        .expect("pipeline.requested");
    let requested_payload: Value = serde_json::from_str(&requested.payload).expect("json");
    assert_eq!(requested_payload["run_id"], run_id);
    assert_eq!(requested_payload["pipeline"], "producer");
    assert_eq!(requested_payload["input"]["url"], "u");
    let finished = event(&pool, &format!("pipeline:{run_id}:finished"))
        .await
        .expect("pipeline.run.finished");
    let finished_payload: Value = serde_json::from_str(&finished.payload).expect("json");
    assert_eq!(finished_payload["run_id"], run_id);
    assert_eq!(finished_payload["status"], "succeeded");
    assert_eq!(
        count(&pool, "SELECT COUNT(*) FROM deliveries").await,
        0,
        "observability topics have no subscribers, so no delivery was created"
    );
    worker.shutdown().await;
}

#[tokio::test]
async fn invalid_stdout_is_logged_but_does_not_fail_the_run() {
    let pool = pool_test("stdout-invalido").await;
    let dir = tempfile::tempdir().expect("tempdir");
    let command = script(dir.path(), "garbage.sh", "echo 'not json'");
    seed(
        &pool,
        json!({
            "topics": {"pipeline.deployable": {}},
            "pipelines": [{
                "slug": "garbage",
                "name": "Garbage",
                "stages": [{
                    "name": "emit", "command": command,
                    "outputs": [{"kind": "event", "topic": "pipeline.deployable"}]
                }]
            }]
        }),
    )
    .await;

    let worker = PipelineWorker::spawn(pool.clone(), ctx(StreamHub::new()), FilaAviso::nova(), 1);
    let run_id = worker
        .request("garbage", "manual", json!({}))
        .await
        .expect("request");
    worker.notify();
    wait_for!("run to finish", status(&pool, run_id).await.2.is_some());
    let (state, _, _, error) = status(&pool, run_id).await;
    assert_eq!(
        state, "succeeded",
        "bad stdout is not a stage failure: {error:?}"
    );
    assert!(error.is_none());
    let detail = db::pipelines::get_run_detail(&pool, run_id)
        .await
        .expect("detail")
        .expect("run");
    assert_eq!(detail.steps[0].status, "succeeded");
    assert!(
        detail.steps[0].error.is_none(),
        "the step is not marked failed"
    );
    assert_eq!(
        count(&pool, "SELECT COUNT(*) FROM events").await,
        0,
        "invalid stdout published nothing"
    );

    // The publisher reports the parse error to its caller instead of swallowing it silently.
    let cache = SubscriberCache::new();
    let outputs = vec![OutputSink {
        kind: "event".to_string(),
        topic: "pipeline.deployable".to_string(),
    }];
    let err = pipelines::publish_stage_outputs(
        &ctx(StreamHub::new()),
        &pool,
        &cache,
        &FilaAviso::nova(),
        run_id,
        0,
        "emit",
        &outputs,
        "not json",
    )
    .await
    .expect_err("invalid stdout is an output error");
    assert!(err.to_string().contains("stdout"), "{err}");
    worker.shutdown().await;
}

// ---------------------------------------------------------------------------------------------
// Timeout, env, locking, request and recovery
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn timeout_ends_the_attempt_and_fails_the_run() {
    let pool = pool_test("timeout").await;
    let dir = tempfile::tempdir().expect("tempdir");
    let command = script(dir.path(), "slow.sh", "sleep 5; echo done");
    seed(
        &pool,
        json!({
            "topics": {},
            "pipelines": [{
                "slug": "slow",
                "name": "Slow",
                "stages": [{
                    "name": "wait", "command": command,
                    "timeout_ms": 120, "max_attempts": 1, "backoff_ms": 10
                }]
            }]
        }),
    )
    .await;

    let started = Instant::now();
    let worker = PipelineWorker::spawn(pool.clone(), ctx(StreamHub::new()), FilaAviso::nova(), 1);
    let run_id = worker
        .request("slow", "manual", json!({}))
        .await
        .expect("request");
    worker.notify();
    wait_for!("timeout", status(&pool, run_id).await.2.is_some());
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "the timeout must kill the stage instead of waiting for sleep"
    );
    let (state, _, _, error) = status(&pool, run_id).await;
    assert_eq!(state, "failed");
    let error = error.expect("error");
    assert!(
        error.contains("timeout"),
        "error records the timeout: {error}"
    );
    let detail = db::pipelines::get_run_detail(&pool, run_id)
        .await
        .expect("detail")
        .expect("run");
    assert_eq!(detail.steps[0].status, "failed");
    assert_eq!(detail.steps[0].attempts, 1);
    assert!(detail.steps[0]
        .attempts_rows
        .first()
        .and_then(|a| a.error.as_deref())
        .is_some_and(|e| e.contains("timeout")));
    worker.shutdown().await;
}

#[tokio::test]
async fn stage_env_carries_run_context_and_named_hub_variables() {
    let pool = pool_test("env").await;
    let dir = tempfile::tempdir().expect("tempdir");
    let trace = dir.path().join("env.txt");
    let token_name = format!("EVENT_HUB_TEST_TOKEN_{}", std::process::id());
    std::env::set_var(&token_name, "from-hub");
    let command = script(
        dir.path(),
        "env.sh",
        &format!(
            "printf '%s|%s|%s|%s|%s|%s|%s\\n' \"$EVENT_HUB_PIPELINE\" \"$EVENT_HUB_RUN_ID\" \
             \"$EVENT_HUB_STAGE\" \"$EVENT_HUB_STAGE_INDEX\" \"$EVENT_HUB_ATTEMPT\" \
             \"$EVENT_HUB_EVENT\" \"${token_name}\" >> '{}'",
            trace.display()
        ),
    );
    seed(
        &pool,
        json!({
            "topics": {},
            "pipelines": [{
                "slug": "envpipeline",
                "name": "Env",
                "stages": [{
                    "name": "inspect", "command": command,
                    "env": [token_name]
                }]
            }]
        }),
    )
    .await;

    let worker = PipelineWorker::spawn(pool.clone(), ctx(StreamHub::new()), FilaAviso::nova(), 1);
    let run_id = worker
        .request("envpipeline", "manual", json!({"url": "env-test"}))
        .await
        .expect("request");
    worker.notify();
    wait_for!("run to finish", status(&pool, run_id).await.2.is_some());
    assert_eq!(status(&pool, run_id).await.0, "succeeded");

    let line = std::fs::read_to_string(&trace).expect("trace");
    let fields: Vec<&str> = line.trim_end().split('|').collect();
    assert_eq!(
        fields.len(),
        7,
        "all seven variables were forwarded: {line}"
    );
    assert_eq!(fields[0], "envpipeline");
    assert_eq!(fields[1], run_id.to_string());
    assert_eq!(fields[2], "inspect");
    assert_eq!(fields[3], "0");
    assert_eq!(fields[4], "1");
    assert_eq!(fields[5], r#"{"url":"env-test"}"#);
    assert_eq!(fields[6], "from-hub");
    std::env::remove_var(&token_name);
    worker.shutdown().await;
}

#[tokio::test]
async fn two_runs_of_one_pipeline_never_run_at_the_same_time() {
    let pool = pool_test("lock").await;
    let dir = tempfile::tempdir().expect("tempdir");
    let trace = dir.path().join("lock.txt");
    let command = script(
        dir.path(),
        "locked.sh",
        &format!(
            "printf 'start %s\\n' \"$EVENT_HUB_RUN_ID\" >> '{t}'; sleep 0.3; \
             printf 'end %s\\n' \"$EVENT_HUB_RUN_ID\" >> '{t}'",
            t = trace.display()
        ),
    );
    seed(
        &pool,
        json!({
            "topics": {},
            "pipelines": [{
                "slug": "locked", "name": "Locked",
                "stages": [{"name": "slow", "command": command}]
            }]
        }),
    )
    .await;

    let seeder = inert_worker(&pool, ctx(StreamHub::new()), FilaAviso::nova());
    let a = seeder
        .request("locked", "manual", json!({"trigger_key": "manual:a"}))
        .await
        .expect("a");
    let b = seeder
        .request("locked", "manual", json!({"trigger_key": "manual:b"}))
        .await
        .expect("b");
    drop(seeder);
    assert_ne!(a, b);
    assert_eq!(status(&pool, a).await.0, "queued", "BEFORE: a queued");
    assert_eq!(status(&pool, b).await.0, "queued", "BEFORE: b queued");

    let worker = PipelineWorker::spawn(pool.clone(), ctx(StreamHub::new()), FilaAviso::nova(), 2);
    worker.notify();
    wait_for!("first stage to start", trace.exists());
    let running = [status(&pool, a).await.0, status(&pool, b).await.0];
    assert_eq!(running.iter().filter(|s| *s == "running").count(), 1);
    assert_eq!(
        running.iter().filter(|s| *s == "queued").count(),
        1,
        "DURING: second waits"
    );

    wait_for!("both runs to finish", {
        status(&pool, a).await.2.is_some() && status(&pool, b).await.2.is_some()
    });
    assert_eq!(status(&pool, a).await.0, "succeeded");
    assert_eq!(status(&pool, b).await.0, "succeeded");
    let lines: Vec<String> = std::fs::read_to_string(&trace)
        .expect("trace")
        .lines()
        .map(str::to_string)
        .collect();
    assert_eq!(lines.len(), 4, "two starts and two ends, no overlap");
    let first_start = lines[0].split_whitespace().nth(1).expect("run id");
    assert!(
        lines[1] == format!("end {first_start}"),
        "first run ends before the second starts: {lines:?}"
    );
    assert!(
        lines[2].starts_with("start "),
        "second run starts afterwards"
    );
    assert!(lines[3].starts_with("end "));
    worker.shutdown().await;
}

#[tokio::test]
async fn global_semaphore_limits_concurrent_runs_across_pipelines() {
    let pool = pool_test("semaphore").await;
    let dir = tempfile::tempdir().expect("tempdir");
    let trace = dir.path().join("global.txt");
    let command = script(
        dir.path(),
        "global.sh",
        &format!(
            "printf 'start\\n' >> '{t}'; sleep 0.3; printf 'end\\n' >> '{t}'",
            t = trace.display()
        ),
    );
    let pipeline = |slug: &str| json!({"slug": slug, "name": slug, "stages": [{"name": "slow", "command": command.clone()}]});
    seed(
        &pool,
        json!({
            "topics": {},
            "pipelines": [pipeline("alpha"), pipeline("beta")]
        }),
    )
    .await;

    let worker = PipelineWorker::spawn(pool.clone(), ctx(StreamHub::new()), FilaAviso::nova(), 1);
    let a = worker
        .request("alpha", "manual", json!({"trigger_key": "manual:a"}))
        .await
        .expect("a");
    let b = worker
        .request("beta", "manual", json!({"trigger_key": "manual:b"}))
        .await
        .expect("b");
    worker.notify();
    wait_for!("both runs to finish", {
        status(&pool, a).await.2.is_some() && status(&pool, b).await.2.is_some()
    });
    let trace_text = std::fs::read_to_string(&trace).expect("trace");
    let lines: Vec<&str> = trace_text.lines().collect();
    assert_eq!(
        lines,
        vec!["start", "end", "start", "end"],
        "max_runs=1 serialized both pipelines"
    );
    worker.shutdown().await;
}

#[tokio::test]
async fn request_resolves_enabled_pipeline_and_honours_the_trigger_key() {
    let pool = pool_test("request").await;
    let dir = tempfile::tempdir().expect("tempdir");
    let command = script(dir.path(), "noop.sh", "true");
    seed(
        &pool,
        json!({
            "topics": {},
            "pipelines": [
                {"slug": "enabled", "name": "Enabled", "stages": [{"name": "go", "command": command.clone()}]},
                {"slug": "disabled", "name": "Disabled", "stages": [{"name": "go", "command": command}]}
            ]
        }),
    )
    .await;
    let disabled = db::pipelines::list_pipelines(&pool)
        .await
        .expect("list")
        .into_iter()
        .find(|p| p.slug == "disabled")
        .expect("disabled pipeline")
        .id;
    db::pipelines::disable_pipeline(&pool, disabled)
        .await
        .expect("disable");

    let worker = inert_worker(&pool, ctx(StreamHub::new()), FilaAviso::nova());
    let err = worker
        .request("missing", "manual", json!({}))
        .await
        .expect_err("unknown slug");
    assert!(err.to_string().contains("pipeline"), "{err}");
    let err = worker
        .request("disabled", "manual", json!({}))
        .await
        .expect_err("disabled slug");
    assert!(err.to_string().contains("pipeline"), "{err}");
    assert_eq!(count(&pool, "SELECT COUNT(*) FROM pipeline_runs").await, 0);

    let slot = json!({"scheduled_for": "2030-01-01T00:00:00.000000Z"});
    let first = worker
        .request("enabled", "activity", slot.clone())
        .await
        .expect("first");
    let replay = worker
        .request("enabled", "activity", slot)
        .await
        .expect("replay");
    assert_eq!(first, replay, "same activity slot must reuse the run");
    let manual = worker
        .request("enabled", "manual", json!({}))
        .await
        .expect("manual");
    assert_ne!(manual, first, "a manual trigger is a different run");
    assert_eq!(count(&pool, "SELECT COUNT(*) FROM pipeline_runs").await, 2);
    let run = db::pipelines::get_run_detail(&pool, first)
        .await
        .expect("detail")
        .expect("run")
        .run;
    assert_eq!(run.trigger, "activity");
    assert_eq!(
        run.trigger_key,
        "activity:enabled:2030-01-01T00:00:00.000000Z"
    );
    assert_eq!(run.status, "queued");
    let manual_run = db::pipelines::get_run_detail(&pool, manual)
        .await
        .expect("detail")
        .expect("run")
        .run;
    assert!(
        manual_run.trigger_key.starts_with("manual:"),
        "{}",
        manual_run.trigger_key
    );
}

#[tokio::test]
async fn boot_recovery_interrupts_running_runs_and_steps_but_keeps_queued() {
    let pool = pool_test("recovery").await;
    let dir = tempfile::tempdir().expect("tempdir");
    let command = script(dir.path(), "noop.sh", "true");
    seed(
        &pool,
        json!({
            "topics": {},
            "pipelines": [{
                "slug": "recover", "name": "Recover",
                "stages": [{"name": "one", "command": command}]
            }]
        }),
    )
    .await;
    let worker = inert_worker(&pool, ctx(StreamHub::new()), FilaAviso::nova());
    let stuck = worker
        .request("recover", "manual", json!({"trigger_key": "manual:stuck"}))
        .await
        .expect("stuck");
    let queued = worker
        .request("recover", "manual", json!({"trigger_key": "manual:queued"}))
        .await
        .expect("queued");
    db::pipelines::claim_next_run(&pool)
        .await
        .expect("claim")
        .expect("claimed");
    let step = db::pipelines::start_step(&pool, stuck, 0)
        .await
        .expect("start step");
    db::pipelines::add_step_attempt(
        &pool,
        step.id,
        1,
        Some(1),
        Some("partial"),
        Some("crash"),
        5,
        None,
    )
    .await
    .expect("attempt");

    assert_eq!(
        status(&pool, stuck).await.0,
        "running",
        "BEFORE: stuck run running"
    );
    assert_eq!(
        db::pipelines::get_run_detail(&pool, stuck)
            .await
            .expect("detail")
            .expect("run")
            .steps[0]
            .status,
        "running"
    );
    assert_eq!(
        status(&pool, queued).await.0,
        "queued",
        "BEFORE: queued stays queued"
    );

    let recovered = PipelineWorker::recover_on_boot(&pool).await;
    assert_eq!(recovered, 1, "only the running run is interrupted");
    let detail = db::pipelines::get_run_detail(&pool, stuck)
        .await
        .expect("detail")
        .expect("run");
    assert_eq!(detail.run.status, "interrupted");
    assert!(
        detail.run.finished_at.is_some(),
        "AFTER: interrupted run is closed"
    );
    assert_eq!(detail.steps[0].status, "interrupted");
    assert!(detail.steps[0].finished_at.is_some());
    assert_eq!(
        detail.steps[0].attempts, 1,
        "the evidence collected before the crash survives"
    );
    assert_eq!(detail.steps[0].attempts_rows.len(), 1);
    assert_eq!(
        status(&pool, queued).await.0,
        "queued",
        "AFTER: queued run was not touched"
    );
    assert_eq!(
        status(&pool, queued).await.2,
        None,
        "AFTER: queued run has no finished_at"
    );
    assert_eq!(
        count(
            &pool,
            "SELECT COUNT(*) FROM pipeline_runs WHERE status = 'running'"
        )
        .await,
        0,
        "no run remains running after recovery"
    );
    assert_eq!(
        PipelineWorker::recover_on_boot(&pool).await,
        0,
        "recovery is idempotent"
    );
}

// ---------------------------------------------------------------------------------------------
// Review fix: panic supervision, shutdown drain and retry/output pins
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn panic_in_supervised_run_closes_run_and_step_and_unblocks_the_pipeline() {
    let pool = pool_test("panic").await;
    let dir = tempfile::tempdir().expect("tempdir");
    let command = script(dir.path(), "noop.sh", "true");
    seed(
        &pool,
        json!({
            "topics": {},
            "pipelines": [{
                "slug": "panicky", "name": "Panicky",
                "stages": [{"name": "one", "command": command}]
            }]
        }),
    )
    .await;

    let worker = inert_worker(&pool, ctx(StreamHub::new()), FilaAviso::nova());
    let wedged = worker
        .request("panicky", "manual", json!({"trigger_key": "manual:wedged"}))
        .await
        .expect("wedged run");
    db::pipelines::claim_next_run(&pool)
        .await
        .expect("claim")
        .expect("claimed");
    db::pipelines::start_step(&pool, wedged, 0)
        .await
        .expect("open step");
    assert_eq!(
        status(&pool, wedged).await.0,
        "running",
        "BEFORE: run running"
    );
    assert_eq!(
        db::pipelines::get_run_detail(&pool, wedged)
            .await
            .expect("detail")
            .expect("run")
            .steps[0]
            .status,
        "running",
        "BEFORE: step running"
    );

    // The supervised future panics instead of returning Err: the supervisor must catch it.
    pipelines::supervise_run(&pool, wedged, async {
        panic!("supervised boom");
    })
    .await;

    let (state, _started, finished, error) = status(&pool, wedged).await;
    assert_eq!(state, "failed", "AFTER: panicked run is closed");
    assert!(finished.is_some(), "AFTER: finished_at stamped");
    assert!(
        error
            .as_deref()
            .is_some_and(|e| e.contains("panic") && e.contains("supervised boom")),
        "AFTER: error names the panic: {error:?}"
    );
    let detail = db::pipelines::get_run_detail(&pool, wedged)
        .await
        .expect("detail")
        .expect("run");
    assert_eq!(
        detail.steps[0].status, "interrupted",
        "AFTER: open step is closed too"
    );
    assert!(
        detail.steps[0].finished_at.is_some(),
        "AFTER: step finished_at stamped"
    );
    assert!(detail.steps[0]
        .error
        .as_deref()
        .is_some_and(|e| e.contains("panic")));
    assert_eq!(
        count(
            &pool,
            "SELECT COUNT(*) FROM pipeline_steps WHERE run_id = ? AND status = 'running'"
        )
        .await,
        0,
        "negative assertion: no step was left running"
    );
    assert_eq!(
        count(
            &pool,
            "SELECT COUNT(*) FROM pipeline_runs WHERE status = 'running'"
        )
        .await,
        0,
        "negative assertion: no run was left running"
    );

    // The partial unique index must not block the next run of the same pipeline.
    let later = worker
        .request("panicky", "manual", json!({"trigger_key": "manual:later"}))
        .await
        .expect("later run");
    let claimed = db::pipelines::claim_next_run(&pool)
        .await
        .expect("claim later")
        .expect("later run must be claimable after a panic");
    assert_eq!(claimed.id, later, "a different run was claimed");
}

#[tokio::test]
async fn shutdown_drains_the_in_flight_run() {
    let pool = pool_test("shutdown-drain").await;
    let dir = tempfile::tempdir().expect("tempdir");
    let gate = dir.path().join("gate");
    let command = script(
        dir.path(),
        "gated.sh",
        &format!(
            "while [ ! -f '{}' ]; do sleep 0.05; done; echo done",
            gate.display()
        ),
    );
    seed(
        &pool,
        json!({
            "topics": {},
            "pipelines": [{
                "slug": "gated", "name": "Gated",
                "stages": [{"name": "wait", "command": command}]
            }]
        }),
    )
    .await;

    let seeder = inert_worker(&pool, ctx(StreamHub::new()), FilaAviso::nova());
    let run_id = seeder
        .request("gated", "manual", json!({}))
        .await
        .expect("request");
    drop(seeder);
    let worker = Arc::new(PipelineWorker::spawn(
        pool.clone(),
        ctx(StreamHub::new()),
        FilaAviso::nova(),
        2,
    ));
    worker.notify();
    wait_for!(
        "gated stage running",
        status(&pool, run_id).await.0 == "running"
    );
    assert_eq!(
        worker.active_runs(),
        1,
        "DURING: one detached run handle is tracked"
    );

    let shutdown = tokio::spawn(async move { worker.shutdown().await });
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert!(
        !shutdown.is_finished(),
        "shutdown must wait for the in-flight run, not just the loop"
    );
    std::fs::write(&gate, "go").expect("release gate");
    tokio::time::timeout(Duration::from_secs(5), shutdown)
        .await
        .expect("shutdown finished within 5s")
        .expect("shutdown task joined");
    let (state, _, _, error) = status(&pool, run_id).await;
    assert_eq!(state, "succeeded", "in-flight run completed: {error:?}");
}

#[tokio::test]
async fn retry_then_success_with_an_output_sink_publishes_exactly_once() {
    let pool = pool_test("retry-output").await;
    let dir = tempfile::tempdir().expect("tempdir");
    let counter = dir.path().join("counter");
    let command = script(
        dir.path(),
        "flaky-output.sh",
        &format!(
            "n=0; [ -f '{c}' ] && n=$(cat '{c}'); n=$((n+1)); echo $n > '{c}'; \
             printf '%s' '{{\"image\":\"once\"}}'; \
             if [ $n -lt 2 ]; then echo 'boom' >&2; exit 1; fi",
            c = counter.display()
        ),
    );
    seed(
        &pool,
        json!({
            "topics": {"pipeline.deployable": {}},
            "pipelines": [{
                "slug": "retry-output", "name": "Retry output",
                "stages": [{
                    "name": "emit", "command": command,
                    "max_attempts": 2, "backoff_ms": 20,
                    "outputs": [{"kind": "event", "topic": "pipeline.deployable"}]
                }]
            }]
        }),
    )
    .await;

    let seeder = inert_worker(&pool, ctx(StreamHub::new()), FilaAviso::nova());
    let run_id = seeder
        .request("retry-output", "manual", json!({}))
        .await
        .expect("request");
    drop(seeder);
    let worker = PipelineWorker::spawn(pool.clone(), ctx(StreamHub::new()), FilaAviso::nova(), 1);
    worker.notify();
    wait_for!("run to finish", status(&pool, run_id).await.2.is_some());
    assert_eq!(status(&pool, run_id).await.0, "succeeded");
    let detail = db::pipelines::get_run_detail(&pool, run_id)
        .await
        .expect("detail")
        .expect("run");
    assert_eq!(
        detail.steps[0].attempts, 2,
        "first attempt failed, second succeeded"
    );
    assert_eq!(detail.steps[0].attempts_rows.len(), 2);

    let key = format!("pipeline:{run_id}:0:pipeline.deployable:0");
    let published = event(&pool, &key).await.expect("event published on retry");
    assert_eq!(published.payload, r#"{"image":"once"}"#);
    let by_key: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM events WHERE idempotency_key = ?")
        .bind(&key)
        .fetch_one(&pool)
        .await
        .expect("count by key");
    assert_eq!(by_key, 1, "retry did not duplicate the event");
    assert_eq!(
        count(&pool, "SELECT COUNT(*) FROM events").await,
        1,
        "negative assertion: no event from the failed attempt or a second index"
    );
    worker.shutdown().await;
}

// ---------------------------------------------------------------------------------------------
// Live rollout fix: M1 scripts require EVENT_HUB_EVENT_ID
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn stage_sees_event_hub_event_id_equal_to_the_run_id() {
    let pool = pool_test("event-id").await;
    let dir = tempfile::tempdir().expect("tempdir");
    let trace = dir.path().join("event-id.txt");
    let command = script(
        dir.path(),
        "capture.sh",
        &format!(
            "if [ -z \"$EVENT_HUB_EVENT_ID\" ]; then \
                 echo 'capture: missing PIPELINE_IMAGE, EVENT_HUB_EVENT_ID (nothing published)' >&2; \
                 exit 64; \
             fi; \
             printf '%s|%s\\n' \"$EVENT_HUB_RUN_ID\" \"$EVENT_HUB_EVENT_ID\" >> '{}'",
            trace.display()
        ),
    );

    // Negative control: the very same command without the variable exits 64, exactly as the live
    // capture stage did. Without the fix this is also what a pipeline stage would do.
    let without = command::execute(
        &Executor::Local,
        &ExecutorConfig {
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
        &command,
        &[],
        Duration::from_secs(5),
        Capture::default(),
    )
    .await;
    assert_eq!(
        without.code,
        Some(64),
        "the script really requires the variable"
    );

    seed(
        &pool,
        json!({
            "topics": {},
            "pipelines": [{
                "slug": "m1-capture", "name": "M1 capture",
                "stages": [{"name": "capture", "command": command}]
            }]
        }),
    )
    .await;
    let seeder = inert_worker(&pool, ctx(StreamHub::new()), FilaAviso::nova());
    let run_id = seeder
        .request("m1-capture", "manual", json!({}))
        .await
        .expect("request");
    drop(seeder);
    let worker = PipelineWorker::spawn(pool.clone(), ctx(StreamHub::new()), FilaAviso::nova(), 1);
    worker.notify();
    wait_for!("stage to finish", status(&pool, run_id).await.2.is_some());
    let (state, _, _, error) = status(&pool, run_id).await;
    assert_eq!(
        state, "succeeded",
        "the M1 script must work unchanged: {error:?}"
    );
    assert!(error.is_none(), "negative assertion: no stage failure");

    let detail = db::pipelines::get_run_detail(&pool, run_id)
        .await
        .expect("detail")
        .expect("run");
    assert_eq!(detail.steps[0].status, "succeeded");
    assert_eq!(detail.steps[0].exit_code, Some(0));
    assert!(
        detail.steps[0]
            .output
            .as_deref()
            .map_or(true, |out| !out.contains("exit 64")),
        "negative assertion: the stage did not take the missing-variable branch"
    );
    let printed = std::fs::read_to_string(&trace).expect("event id trace");
    assert_eq!(
        printed,
        format!("{run_id}|{run_id}\n"),
        "EVENT_HUB_EVENT_ID and EVENT_HUB_RUN_ID both carry the run id"
    );
    worker.shutdown().await;
}

#[tokio::test]
async fn depends_on_runs_independent_stages_in_parallel_and_waits_for_deps() {
    let pool = pool_test("dag").await;
    let dir = tempfile::tempdir().expect("tempdir");
    let log = dir.path().join("log.txt");
    let a = script(
        dir.path(),
        "a.sh",
        &format!(
            "printf 'a_start\\n' >> '{}' && sleep 0.2 && printf 'a_end\\n' >> '{}'",
            log.display(), log.display()
        ),
    );
    let b = script(
        dir.path(),
        "b.sh",
        &format!(
            "printf 'b_start\\n' >> '{}' && sleep 0.2 && printf 'b_end\\n' >> '{}'",
            log.display(), log.display()
        ),
    );
    let c = script(
        dir.path(),
        "c.sh",
        &format!("printf 'c\\n' >> '{}'", log.display()),
    );
    seed(
        &pool,
        json!({
            "topics": {},
            "pipelines": [{
                "slug": "dag",
                "name": "Dag",
                "stages": [
                    {"name": "a", "command": a, "depends_on": []},
                    {"name": "b", "command": b, "depends_on": []},
                    {"name": "c", "command": c, "depends_on": ["a", "b"]}
                ]
            }]
        }),
    )
    .await;

    let worker = PipelineWorker::spawn(pool.clone(), ctx(StreamHub::new()), FilaAviso::nova(), 2);
    let run_id = worker.request("dag", "manual", json!({})).await.expect("request");
    wait_for!("dag run to finish", status(&pool, run_id).await.2.is_some());
    let (run_status, _started, _finished, err) = status(&pool, run_id).await;
    assert_eq!(run_status, "succeeded", "err={err:?}");
    worker.shutdown().await;

    let text = std::fs::read_to_string(&log).expect("log");
    let lines: Vec<&str> = text.lines().collect();
    // both a and b started
    assert!(lines.contains(&"a_start"));
    assert!(lines.contains(&"b_start"));
    assert!(lines.contains(&"a_end"));
    assert!(lines.contains(&"b_end"));
    assert!(lines.contains(&"c"));
    // c must come after both a_end and b_end
    let pos = |needle: &str| lines.iter().position(|l| *l == needle).unwrap();
    assert!(pos("c") > pos("a_end"));
    assert!(pos("c") > pos("b_end"));
    // parallelism: b started before a ended (or a started before b ended)
    assert!(pos("b_start") < pos("a_end") || pos("a_start") < pos("b_end"));
}

#[tokio::test]
async fn manual_stage_waits_for_approval_then_continues() {
    let pool = pool_test("manual-gate").await;
    let dir = tempfile::tempdir().expect("tempdir");
    let out = dir.path().join("out.txt");
    let done = script(dir.path(), "done.sh", &format!("echo done > '{}'", out.display()));
    seed(
        &pool,
        json!({
            "topics": {},
            "pipelines": [{
                "slug": "gated",
                "name": "Gated",
                "stages": [
                    {"name": "gate", "command": "true", "manual": true},
                    {"name": "deploy", "command": done}
                ]
            }]
        }),
    )
    .await;

    let worker = PipelineWorker::spawn(pool.clone(), ctx(StreamHub::new()), FilaAviso::nova(), 2);
    let run_id = worker.request("gated", "manual", json!({})).await.expect("request");
    wait_for!("run to wait", {
        let (st, _, _, _) = status(&pool, run_id).await;
        st == "waiting"
    });
    let (waiting_status, _, _, _) = status(&pool, run_id).await;
    assert_eq!(waiting_status, "waiting");
    assert!(!out.exists(), "deploy must not run before approval");

    let approved = nervature::db::pipelines::approve_waiting_step(&pool, run_id).await.expect("approve");
    assert!(approved);

    wait_for!("run to finish", status(&pool, run_id).await.2.is_some());
    let (final_status, _, _, err) = status(&pool, run_id).await;
    assert_eq!(final_status, "succeeded", "err={err:?}");
    assert_eq!(std::fs::read_to_string(&out).expect("out").trim(), "done");
    worker.shutdown().await;
}

#[tokio::test]
async fn environment_selected_in_run_input_is_injected_into_stage_env() {
    let pool = pool_test("env-select").await;
    let dir = tempfile::tempdir().expect("tempdir");
    let out = dir.path().join("out.txt");
    let cmd = script(dir.path(), "env.sh", &format!("printf '%s' \"${{FOO:-none}}\" > '{}'", out.display()));
    seed(
        &pool,
        json!({
            "topics": {},
            "pipelines": [{
                "slug": "envs",
                "name": "Envs",
                "environments": {"prod": {"FOO": "bar"}, "staging": {"FOO": "baz"}},
                "stages": [{"name": "s1", "command": cmd}]
            }]
        }),
    )
    .await;

    let worker = PipelineWorker::spawn(pool.clone(), ctx(StreamHub::new()), FilaAviso::nova(), 2);
    let run_id = worker.request("envs", "manual", json!({"environment":"prod"})).await.expect("request");
    wait_for!("run to finish", status(&pool, run_id).await.2.is_some());
    let (run_status, _, _, err) = status(&pool, run_id).await;
    assert_eq!(run_status, "succeeded", "err={err:?}");
    assert_eq!(std::fs::read_to_string(&out).expect("out"), "bar");
    worker.shutdown().await;
}

// ---------------------------------------------------------------------------------------------
// `when` input condition + artifact passing
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn when_false_stage_is_skipped_and_dependents_still_run() {
    let pool = pool_test("when-skip").await;
    let dir = tempfile::tempdir().expect("tempdir");
    let trace = dir.path().join("trace.txt");
    let always = script(dir.path(), "always.sh", &format!("printf 'always\\n' >> '{}'", trace.display()));
    let gated = script(dir.path(), "gated.sh", &format!("printf 'gated\\n' >> '{}'", trace.display()));
    let last = script(dir.path(), "last.sh", &format!("printf 'last\\n' >> '{}'", trace.display()));
    seed(
        &pool,
        json!({
            "topics": {},
            "pipelines": [{
                "slug": "cond",
                "name": "Cond",
                "stages": [
                    {"name": "always", "command": always},
                    {"name": "gated", "command": gated, "when": {"mode": "gated"}},
                    {"name": "last", "command": last, "depends_on": ["always", "gated"]}
                ]
            }]
        }),
    )
    .await;

    let worker = PipelineWorker::spawn(pool.clone(), ctx(StreamHub::new()), FilaAviso::nova(), 2);
    let run_id = worker.request("cond", "manual", json!({"mode": "remote"})).await.expect("request");
    wait_for!("run to finish", status(&pool, run_id).await.2.is_some());
    let (run_status, _, _, err) = status(&pool, run_id).await;
    assert_eq!(run_status, "succeeded", "condition-skip must not fail the run: {err:?}");

    let detail = db::pipelines::get_run_detail(&pool, run_id).await.expect("detail").expect("run exists");
    let by_name: std::collections::BTreeMap<&str, &str> = detail.steps.iter().map(|s| (s.name.as_str(), s.status.as_str())).collect();
    assert_eq!(by_name["always"], "succeeded");
    assert_eq!(by_name["gated"], "skipped", "non-matching stage is recorded skipped");
    assert_eq!(by_name["last"], "succeeded", "dependent of a skipped stage still runs");
    assert_eq!(std::fs::read_to_string(&trace).expect("trace"), "always\nlast\n");
    worker.shutdown().await;
}

#[tokio::test]
async fn when_true_stage_runs_and_artifact_reaches_later_stage() {
    let pool = pool_test("when-artifact").await;
    let dir = tempfile::tempdir().expect("tempdir");
    let trace = dir.path().join("trace.txt");
    let producer = script(
        dir.path(),
        "producer.sh",
        &format!(
            "printf 'producer\\n' >> '{}'\nprintf '%s' '{{\"kind\":\"image\",\"ref\":\"img:1\"}}'\n",
            trace.display()
        ),
    );
    let consumer = script(
        dir.path(),
        "consumer.sh",
        &format!(
            "printf 'consumer:%s\\n' \"$EVENT_HUB_ARTIFACT\" >> '{}'\nprintf '%s' '{{\"kind\":\"image\",\"ref\":\"img:1\"}}'\n",
            trace.display()
        ),
    );
    seed(
        &pool,
        json!({
            "topics": {"pipeline.deployable": {"description": "artifact sink"}},
            "pipelines": [{
                "slug": "art",
                "name": "Art",
                "stages": [
                    {"name": "producer", "command": producer, "when": {"mode": "gated"},
                     "outputs": [{"kind": "event", "topic": "pipeline.deployable"}]},
                    {"name": "consumer", "command": consumer, "depends_on": ["producer"],
                     "outputs": [{"kind": "event", "topic": "pipeline.deployable"}]}
                ]
            }]
        }),
    )
    .await;

    let worker = PipelineWorker::spawn(pool.clone(), ctx(StreamHub::new()), FilaAviso::nova(), 2);
    let run_id = worker.request("art", "manual", json!({"mode": "gated"})).await.expect("request");
    wait_for!("run to finish", status(&pool, run_id).await.2.is_some());
    let (run_status, _, _, err) = status(&pool, run_id).await;
    assert_eq!(run_status, "succeeded", "err={err:?}");
    let trace_text = std::fs::read_to_string(&trace).expect("trace");
    assert!(trace_text.contains("producer\n"), "gated stage ran: {trace_text:?}");
    assert!(
        trace_text.contains("consumer:{\"kind\":\"image\",\"ref\":\"img:1\"}"),
        "later stage received the artifact env: {trace_text:?}"
    );
    worker.shutdown().await;
}
