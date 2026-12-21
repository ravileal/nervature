//! M2a Task 4 — triggers into the pipeline engine.
//!
//! Two entry points are under test: a scheduled activity with `action: run_pipeline` and
//! `POST /pipelines/{slug}/run`. The scheduler tests drive a real tick over a throwaway SQLite
//! database; the API tests drive the real axum routers. Stateful paths measure BEFORE (nothing
//! queued), DURING/AFTER (one slot run, one pipeline run) and replay (still one of each).
//!
//! Every worker here uses `Executor::Local` (or is inert when only enqueueing is tested): no
//! Docker daemon, no second pool, no network.

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use axum::Router;
use chrono::{Duration, Utc};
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
use nervature::models::{ActivitySchedule, NewActivityRequest};
use nervature::pipelines::PipelineWorker;
use nervature::provision;
use nervature::routes::EventsConfig;
use nervature::scheduler;
use nervature::stream::StreamHub;

// ---------------------------------------------------------------------------------------------
// Harness.
// ---------------------------------------------------------------------------------------------

/// Token configured in every test state; `send()` always presents it.
const TEST_TOKEN: &str = "test-token";

async fn pool_test(name: &str) -> SqlitePool {
    let path = std::env::temp_dir().join(format!(
        "hub-pipeline-trigger-{}-{}.db",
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

/// A worker whose loop has already been told to stop: `request` still enqueues, but no background
/// task can claim the run before the BEFORE assertions run.
fn inert_worker(pool: &SqlitePool) -> PipelineWorker {
    let (_tx, rx) = watch::channel(true);
    PipelineWorker::spawn_with_shutdown(pool.clone(), ctx_local(), FilaAviso::nova(), 1, rx)
}

fn script(dir: &Path, name: &str, body: &str) -> String {
    let path = dir.join(name);
    std::fs::write(&path, format!("#!/bin/sh\n{body}\n")).expect("write script");
    let mut perms = std::fs::metadata(&path).expect("metadata").permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(&path, perms).expect("chmod");
    path.to_str().expect("utf8 path").to_string()
}

/// Seeds one pipeline (and, optionally, one activity) the same way the boot reconcile does.
async fn seed_config(pool: &SqlitePool, config: Value) -> provision::Summary {
    let cfg: EventsConfig = serde_json::from_value(config).expect("config parses");
    provision::aplicar(pool, &cfg, false, false)
        .await
        .expect("seed config")
}

async fn seed_pipeline(pool: &SqlitePool, slug: &str, command: &str) {
    seed_config(
        pool,
        json!({
            "topics": {},
            "pipelines": [{
                "slug": slug,
                "name": "Anime tracker",
                "stages": [{"name": "capture", "command": command}]
            }]
        }),
    )
    .await;
}

fn once_schedule(at: &str) -> ActivitySchedule {
    ActivitySchedule {
        kind: "once".to_string(),
        once_at: Some(at.to_string()),
        ..ActivitySchedule::default()
    }
}

fn activity_request(
    action: &str,
    topic: Option<&str>,
    pipeline: Option<&str>,
    payload: Value,
    schedule: ActivitySchedule,
) -> NewActivityRequest {
    NewActivityRequest {
        slug: Some(format!("{}-poll", action)),
        name: Some(format!("{} poll", action)),
        description: None,
        action: Some(action.to_string()),
        topic: topic.map(str::to_string),
        pipeline: pipeline.map(str::to_string),
        payload: Some(Some(payload)),
        headers: None,
        schedule: Some(schedule),
        tags: None,
        pauses: None,
        starts_at: None,
        ends_at: None,
        max_runs: None,
    }
}

/// Creates the activity and forces its slot into the past, which is what "due now" means.
async fn seed_due_activity(pool: &SqlitePool, req: &NewActivityRequest, due: &str) -> i64 {
    let activity = db::create_activity(pool, req)
        .await
        .unwrap_or_else(|e| panic!("creating activity: {e}"));
    db::set_next_run(pool, activity.id, Some(due), "active")
        .await
        .expect("storing the due slot");
    activity.id
}

async fn count(pool: &SqlitePool, sql: &str) -> i64 {
    sqlx::query_scalar(sql)
        .fetch_one(pool)
        .await
        .expect("count")
}

async fn pipeline_runs(pool: &SqlitePool) -> Vec<(i64, String, String, String, Option<String>)> {
    sqlx::query_as("SELECT id, trigger, trigger_key, status, input FROM pipeline_runs ORDER BY id")
        .fetch_all(pool)
        .await
        .expect("pipeline runs")
}

async fn activity_runs(pool: &SqlitePool, id: i64) -> Vec<(String, Option<i64>, Option<String>)> {
    sqlx::query_as(
        "SELECT status, event_id, detail FROM activity_runs WHERE activity_id = ? ORDER BY id",
    )
    .bind(id)
    .fetch_all(pool)
    .await
    .expect("activity runs")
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

fn app_state(pool: SqlitePool, worker: Option<Arc<PipelineWorker>>) -> AppState {
    let (recarga, _rx) = tokio::sync::watch::channel(0u64);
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
    // Production wiring on purpose: `POST /pipelines/{slug}/run` is fail-closed behind the
    // configured `x-mesh-token`, and `send()` always sends that header.
    nervature::api::router(app_state(pool, worker))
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
    let response = app
        .clone()
        .oneshot(builder.body(body).expect("request"))
        .await
        .expect("response");
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body");
    let value = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).unwrap_or_else(|e| {
            panic!(
                "body of {uri} is not JSON ({e}): {:?}",
                String::from_utf8_lossy(&bytes)
            )
        })
    };
    (status, value)
}

async fn post(app: &Router, uri: &str, body: Option<Value>) -> (StatusCode, Value) {
    send(app, Method::POST, uri, body).await
}

// ---------------------------------------------------------------------------------------------
// Scheduler: run_pipeline slot.
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn run_pipeline_slot_creates_one_run_and_slot_replay_does_not_duplicate_it() {
    let pool = pool_test("slot").await;
    seed_pipeline(&pool, "anime-tracker", "/bin/true").await;

    let due = db::formatar(Utc::now() - Duration::seconds(1));
    let req = activity_request(
        "run_pipeline",
        None,
        Some("anime-tracker"),
        json!({"url": "episode-1"}),
        once_schedule(&due),
    );
    let activity_id = seed_due_activity(&pool, &req, &due).await;
    let worker = inert_worker(&pool);

    // BEFORE: no pipeline run, no activity run, no event.
    assert_eq!(count(&pool, "SELECT COUNT(*) FROM pipeline_runs").await, 0);
    assert!(activity_runs(&pool, activity_id).await.is_empty());
    assert_eq!(count(&pool, "SELECT COUNT(*) FROM events").await, 0);

    let fired = scheduler::tick_once_with(&pool, Some(&worker))
        .await
        .expect("first tick");
    assert_eq!(fired, 1, "the due activity was claimed");

    // AFTER: one queued run with the slot's deterministic key, carrying the activity payload.
    let runs = pipeline_runs(&pool).await;
    assert_eq!(runs.len(), 1, "exactly one pipeline run: {runs:?}");
    let (run_id, trigger, key, status, input) = runs[0].clone();
    assert_eq!(trigger, "activity");
    assert_eq!(key, format!("activity:anime-tracker:{due}"));
    assert_eq!(status, "queued", "an inert worker must not claim it");
    let input: Value = serde_json::from_str(&input.expect("run input")).expect("input JSON");
    assert_eq!(
        input["url"],
        json!("episode-1"),
        "activity payload is the input"
    );
    assert_eq!(input["scheduled_for"], json!(due));

    // The activity slot is closed as before, but nothing was published to a topic.
    let slot = activity_runs(&pool, activity_id).await;
    assert_eq!(slot.len(), 1, "one activity run: {slot:?}");
    assert_eq!(slot[0].0, "published", "detail: {:?}", slot[0].2);
    assert_eq!(slot[0].1, None, "run_pipeline creates no event");
    assert!(
        slot[0]
            .2
            .as_deref()
            .unwrap_or_default()
            .contains(&run_id.to_string()),
        "the activity run points at the pipeline run"
    );
    assert_eq!(count(&pool, "SELECT COUNT(*) FROM events").await, 0);

    // REPLAY: the consumed slot is not due again and no second pipeline run appears.
    let second = scheduler::tick_once_with(&pool, Some(&worker))
        .await
        .expect("second tick");
    assert_eq!(second, 0, "a `once` activity has no second slot");
    assert_eq!(
        pipeline_runs(&pool).await.len(),
        1,
        "no duplicate pipeline run"
    );
    assert_eq!(activity_runs(&pool, activity_id).await.len(), 1);

    // Direct replay of the same trigger key returns the SAME run id (worker-owned guard).
    let replay = worker
        .request("anime-tracker", "activity", input)
        .await
        .expect("replayed request");
    assert_eq!(replay, run_id, "trigger_key returns the existing run");
    assert_eq!(pipeline_runs(&pool).await.len(), 1, "still one run");
}

#[tokio::test]
async fn hostile_payload_trigger_key_cannot_hijack_the_slot_identity() {
    let pool = pool_test("hostile-key").await;
    seed_pipeline(&pool, "anime-tracker", "/bin/true").await;

    // Two different slots carry the SAME hostile payload. If the payload's `trigger_key` reached
    // the worker, both slots would collapse into a single run (or replay would pick a different
    // identity), so the derived key must come only from the schedule.
    let hostile = json!({"trigger_key": "attacker-key", "url": "same-payload"});
    let mut dues = Vec::new();
    for (index, slug) in ["hostile-one", "hostile-two"].into_iter().enumerate() {
        let due = db::formatar(Utc::now() - Duration::seconds(20 - index as i64));
        let req = NewActivityRequest {
            slug: Some(slug.to_string()),
            name: Some(slug.to_string()),
            action: Some("run_pipeline".to_string()),
            topic: None,
            pipeline: Some("anime-tracker".to_string()),
            payload: Some(Some(hostile.clone())),
            schedule: Some(once_schedule(&due)),
            ..Default::default()
        };
        seed_due_activity(&pool, &req, &due).await;
        dues.push(due);
    }

    let worker = inert_worker(&pool);
    let fired = scheduler::tick_once_with(&pool, Some(&worker))
        .await
        .expect("tick");
    assert_eq!(fired, 2, "both hostile slots fired");

    let runs = pipeline_runs(&pool).await;
    assert_eq!(runs.len(), 2, "two slots must create two runs: {runs:?}");
    let keys: Vec<&str> = runs.iter().map(|run| run.2.as_str()).collect();
    for due in &dues {
        let derived = format!("activity:anime-tracker:{due}");
        assert!(
            keys.contains(&derived.as_str()),
            "missing derived key {derived}: {keys:?}"
        );
    }
    assert!(
        keys.iter().all(|key| *key != "attacker-key"),
        "payload must not own the trigger key: {keys:?}"
    );
    for run in &runs {
        let input: Value =
            serde_json::from_str(run.4.as_deref().expect("run input")).expect("input JSON");
        assert!(
            input.get("trigger_key").is_none(),
            "hostile key stripped from the input: {input}"
        );
        assert_eq!(
            input["url"],
            json!("same-payload"),
            "rest of payload survives"
        );
    }
}

#[tokio::test]
async fn run_pipeline_passes_the_activity_payload_to_the_stage() {
    let pool = pool_test("input").await;
    let dir = tempfile::tempdir().expect("tempdir");
    let trace = dir.path().join("event.txt");
    let command = script(
        dir.path(),
        "capture.sh",
        &format!("printf '%s' \"$EVENT_HUB_EVENT\" > '{}'", trace.display()),
    );
    seed_pipeline(&pool, "anime-tracker", &command).await;

    let due = db::formatar(Utc::now() - Duration::seconds(1));
    let req = activity_request(
        "run_pipeline",
        None,
        Some("anime-tracker"),
        json!({"url": "magnet:?xt=abc"}),
        once_schedule(&due),
    );
    seed_due_activity(&pool, &req, &due).await;

    let worker = PipelineWorker::spawn(pool.clone(), ctx_local(), FilaAviso::nova(), 2);
    let fired = scheduler::tick_once_with(&pool, Some(&worker))
        .await
        .expect("tick");
    assert_eq!(fired, 1);
    // The shell creates the file before `printf` writes it: wait for the content, not existence.
    wait_for!(
        "stage to write the event",
        std::fs::read_to_string(&trace)
            .map(|text| text.contains("magnet"))
            .unwrap_or(false)
    );
    let seen: Value =
        serde_json::from_str(&std::fs::read_to_string(&trace).expect("trace")).expect("stage JSON");
    assert_eq!(seen["url"], json!("magnet:?xt=abc"));

    // The stage writes the trace before the worker closes the run: wait for the terminal
    // status instead of racing it (a busy machine can otherwise observe `running` here).
    wait_for!(
        "run to reach a terminal status",
        pipeline_runs(&pool)
            .await
            .first()
            .map(|run| run.3 == "succeeded")
            .unwrap_or(false)
    );
    let runs = pipeline_runs(&pool).await;
    assert_eq!(runs[0].3, "succeeded", "the stage ran to completion");
    worker.shutdown().await;
}

// ---------------------------------------------------------------------------------------------
// Scheduler: publish_event stays exactly as it was.
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn publish_event_activity_still_publishes_and_does_not_start_a_pipeline() {
    let pool = pool_test("publish").await;
    seed_pipeline(&pool, "anime-tracker", "/bin/true").await;
    let topic = db::create_topic(&pool, "anime.scan", None)
        .await
        .expect("topic");

    let due = db::formatar(Utc::now() - Duration::seconds(1));
    let req = activity_request(
        "publish_event",
        Some("anime.scan"),
        None,
        json!({"scope": "all"}),
        once_schedule(&due),
    );
    let activity_id = seed_due_activity(&pool, &req, &due).await;
    let worker = inert_worker(&pool);

    let fired = scheduler::tick_once_with(&pool, Some(&worker))
        .await
        .expect("tick");
    assert_eq!(fired, 1);

    let slot = activity_runs(&pool, activity_id).await;
    assert_eq!(slot.len(), 1);
    assert_eq!(slot[0].0, "published");
    let event_id = slot[0].1.expect("published event id");
    let (stored_topic, payload): (i64, String) =
        sqlx::query_as("SELECT topic_id, payload FROM events WHERE id = ?")
            .bind(event_id)
            .fetch_one(&pool)
            .await
            .expect("event row");
    assert_eq!(
        stored_topic, topic.id,
        "the event went to the activity topic"
    );
    let payload: Value = serde_json::from_str(&payload).expect("payload JSON");
    assert_eq!(payload, json!({"scope": "all"}));
    assert_eq!(
        count(&pool, "SELECT COUNT(*) FROM pipeline_runs").await,
        0,
        "publish_event never enters the pipeline engine"
    );
}

// ---------------------------------------------------------------------------------------------
// Activity API: topic-less is a run_pipeline-only privilege.
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn topicless_activity_is_accepted_only_with_action_run_pipeline() {
    let pool = pool_test("validation").await;
    seed_pipeline(&pool, "anime-tracker", "/bin/true").await;
    let router = app(pool.clone(), None);

    let (created, body) = post(
        &router,
        "/activities",
        Some(json!({
            "slug": "pipeline-poll",
            "name": "Pipeline poll",
            "action": "run_pipeline",
            "pipeline": "anime-tracker",
            "schedule": {"kind": "interval", "interval_minutes": 15}
        })),
    )
    .await;
    assert_eq!(created, StatusCode::CREATED, "body: {body}");
    assert_eq!(body["action"], json!("run_pipeline"));
    assert_eq!(body["pipeline"], json!("anime-tracker"));
    assert_eq!(
        body["topic"],
        json!(""),
        "no topic is stored for run_pipeline"
    );

    let (missing_pipeline, body) = post(
        &router,
        "/activities",
        Some(json!({
            "name": "Broken poll",
            "action": "run_pipeline",
            "schedule": {"kind": "interval", "interval_minutes": 15}
        })),
    )
    .await;
    assert_eq!(missing_pipeline, StatusCode::BAD_REQUEST, "body: {body}");
    assert_eq!(body["error"], json!("missing_field_pipeline"));

    let (unknown_pipeline, body) = post(
        &router,
        "/activities",
        Some(json!({
            "name": "Ghost poll",
            "action": "run_pipeline",
            "pipeline": "does-not-exist",
            "schedule": {"kind": "interval", "interval_minutes": 15}
        })),
    )
    .await;
    assert_eq!(unknown_pipeline, StatusCode::NOT_FOUND, "body: {body}");
    assert_eq!(body["error"], json!("pipeline_not_found"));

    let (missing_topic, body) = post(
        &router,
        "/activities",
        Some(json!({
            "name": "No topic",
            "action": "publish_event",
            "schedule": {"kind": "interval", "interval_minutes": 15}
        })),
    )
    .await;
    assert_eq!(missing_topic, StatusCode::BAD_REQUEST, "body: {body}");
    assert_eq!(body["error"], json!("missing_field_topic"));

    let (unknown_topic, body) = post(
        &router,
        "/activities",
        Some(json!({
            "name": "Ghost topic",
            "action": "publish_event",
            "topic": "ghost.topic",
            "schedule": {"kind": "interval", "interval_minutes": 15}
        })),
    )
    .await;
    assert_eq!(unknown_topic, StatusCode::NOT_FOUND, "body: {body}");
    assert_eq!(body["error"], json!("topic_not_found"));

    // PATCH cannot smuggle a topic-less switch back into publish_event.
    let (bad_patch, body) = send(
        &router,
        Method::PATCH,
        "/activities/pipeline-poll",
        Some(json!({"action": "publish_event"})),
    )
    .await;
    assert_eq!(bad_patch, StatusCode::BAD_REQUEST, "body: {body}");
    assert_eq!(body["error"], json!("missing_field_topic"));

    assert_eq!(count(&pool, "SELECT COUNT(*) FROM activities").await, 1);
}

// ---------------------------------------------------------------------------------------------
// Manual API.
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn manual_post_creates_a_run_and_rejects_unknown_disabled_and_non_object_bodies() {
    let pool = pool_test("manual").await;
    // Both slugs must come from ONE config: a second `aplicar` with only `retired` would disable
    // `anime-tracker` as a pipeline that left the file.
    seed_config(
        &pool,
        json!({
            "topics": {},
            "pipelines": [
                {"slug": "anime-tracker", "name": "Anime tracker",
                 "stages": [{"name": "capture", "command": "/bin/true"}]},
                {"slug": "retired", "name": "Retired",
                 "stages": [{"name": "capture", "command": "/bin/true"}]}
            ]
        }),
    )
    .await;
    let disabled = sqlx::query_scalar::<_, i64>("SELECT id FROM pipelines WHERE slug = 'retired'")
        .fetch_one(&pool)
        .await
        .expect("pipeline id");
    db::pipelines::disable_pipeline(&pool, disabled)
        .await
        .expect("disable pipeline");

    let worker = Arc::new(inert_worker(&pool));
    let router = app(pool.clone(), Some(worker.clone()));

    let (accepted, body) = post(
        &router,
        "/pipelines/anime-tracker/run",
        Some(json!({"url": "manual-1"})),
    )
    .await;
    assert_eq!(accepted, StatusCode::ACCEPTED, "body: {body}");
    let run_id = body["run_id"].as_i64().expect("run_id");
    let runs = pipeline_runs(&pool).await;
    assert_eq!(runs.len(), 1, "one manual run: {runs:?}");
    assert_eq!(runs[0].0, run_id);
    assert_eq!(runs[0].1, "manual");
    assert!(
        runs[0].2.starts_with("manual:"),
        "manual trigger key: {}",
        runs[0].2
    );
    let input: Value =
        serde_json::from_str(runs[0].4.as_deref().expect("input")).expect("input JSON");
    assert_eq!(input, json!({"url": "manual-1"}));

    // Empty body is a valid input (NULL in the bank).
    let (empty, body) = post(&router, "/pipelines/anime-tracker/run", None).await;
    assert_eq!(empty, StatusCode::ACCEPTED, "body: {body}");
    let runs = pipeline_runs(&pool).await;
    assert_eq!(runs.len(), 2);
    assert_eq!(runs[1].4, None, "no body means no input");

    for bad in [json!([]), json!("text"), json!(42), json!(null)] {
        let (status, body) = post(&router, "/pipelines/anime-tracker/run", Some(bad.clone())).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "body {bad}: {body}");
        assert_eq!(body["error"], json!("invalid_input"));
    }

    for slug in ["does-not-exist", "retired"] {
        let uri = format!("/pipelines/{slug}/run");
        let (status, body) = post(&router, &uri, None).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "body: {body}");
        assert_eq!(body["error"], json!("pipeline_not_found"));
    }

    assert_eq!(count(&pool, "SELECT COUNT(*) FROM pipeline_runs").await, 2);
}

// ---------------------------------------------------------------------------------------------
// Reconcile: a run_pipeline activity without topic is stable across boots.
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn reconcile_keeps_a_topicless_run_pipeline_activity_unchanged() {
    let pool = pool_test("reconcile").await;
    let config = json!({
        "topics": {},
        "pipelines": [{
            "slug": "anime-tracker",
            "name": "Anime tracker",
            "stages": [{"name": "capture", "command": "pipeline-capture"}]
        }],
        "activities": [{
            "slug": "pipeline-poll",
            "name": "Pipeline poll",
            "action": "run_pipeline",
            "pipeline": "anime-tracker",
            "schedule": {"kind": "interval", "interval_minutes": 15}
        }]
    });
    let cfg: EventsConfig = serde_json::from_value(config.clone()).expect("config parses");
    assert!(
        cfg.validate().is_ok(),
        "topic-less run_pipeline is valid config"
    );

    let first = seed_config(&pool, config.clone()).await;
    assert_eq!(first.activities_created, 1);
    assert_eq!(first.pipelines_created, 1);

    let second = seed_config(&pool, config).await;
    assert_eq!(
        second.activities_updated, 0,
        "second boot must not rewrite the activity"
    );
    assert_eq!(
        second.pipelines_updated, 0,
        "second boot must not rewrite the pipeline"
    );

    let activity = db::get_activity(&pool, "pipeline-poll")
        .await
        .expect("load activity")
        .expect("activity exists");
    assert_eq!(activity.action, "run_pipeline");
    assert_eq!(activity.pipeline.as_deref(), Some("anime-tracker"));
    assert_eq!(
        activity.topic, "",
        "topic-less is stored as an empty string"
    );
}

#[tokio::test]
async fn reconcile_clears_a_stale_topic_from_a_run_pipeline_activity() {
    let pool = pool_test("reconcile-stale-topic").await;

    // BEFORE: the live M1 row still carries the old topic, while the M2 file declares no topic.
    let mut stale = activity_request(
        "run_pipeline",
        Some("pipeline.requested"),
        Some("anime-tracker"),
        json!({}),
        ActivitySchedule {
            kind: "interval".to_string(),
            interval_minutes: Some(15),
            ..ActivitySchedule::default()
        },
    );
    stale.slug = Some("pipeline-poll".to_string());
    stale.name = Some("Pipeline poll".to_string());
    let before = db::create_activity(&pool, &stale)
        .await
        .expect("seed stale activity");
    assert_eq!(before.topic, "pipeline.requested");

    let config = json!({
        "topics": {},
        "pipelines": [{
            "slug": "anime-tracker",
            "name": "Anime tracker",
            "stages": [{"name": "capture", "command": "pipeline-capture"}]
        }],
        "activities": [{
            "slug": "pipeline-poll",
            "name": "Pipeline poll",
            "action": "run_pipeline",
            "pipeline": "anime-tracker",
            "schedule": {"kind": "interval", "interval_minutes": 15}
        }]
    });
    let cfg: EventsConfig = serde_json::from_value(config.clone()).expect("config parses");
    assert!(cfg.validate().is_ok(), "topic-less run_pipeline is valid");

    // DURING: reconcile notices the stale topic and clears it once.
    let first = seed_config(&pool, config.clone()).await;
    assert_eq!(
        first.activities_updated, 1,
        "the stale topic must be rewritten exactly once: {first:?}"
    );
    let after = db::get_activity(&pool, "pipeline-poll")
        .await
        .expect("load activity")
        .expect("activity exists");
    assert_eq!(after.action, "run_pipeline");
    assert_eq!(after.pipeline.as_deref(), Some("anime-tracker"));
    assert_eq!(after.topic, "", "stale M1 topic must be cleared");

    // AFTER: a second reconcile sees no divergence at all — no "updated" summary, no write.
    // A sentinel timestamp makes an unnoticed rewrite observable even within the same second.
    sqlx::query("UPDATE activities SET updated_at = 'SENTINEL' WHERE slug = 'pipeline-poll'")
        .execute(&pool)
        .await
        .expect("set sentinel");
    let second = seed_config(&pool, config).await;
    assert_eq!(
        second.activities_updated, 0,
        "second boot must not report an update: {second:?}"
    );
    assert!(!second.mudou(), "second boot must not diverge: {second:?}");
    let settled = db::get_activity(&pool, "pipeline-poll")
        .await
        .expect("load activity")
        .expect("activity exists");
    assert_eq!(settled.topic, "", "topic stays empty");
    assert_eq!(
        settled.updated_at, "SENTINEL",
        "row was not rewritten on the second boot"
    );

    // Negative: clearing a topic is a `run_pipeline`-only privilege. `publish_event` with an
    // empty topic is refused by config validation and by the reconcile, leaving the row alone.
    let bad = json!({
        "topics": {},
        "pipelines": [{
            "slug": "anime-tracker",
            "name": "Anime tracker",
            "stages": [{"name": "capture", "command": "pipeline-capture"}]
        }],
        "activities": [{
            "slug": "pipeline-poll",
            "name": "Pipeline poll",
            "action": "publish_event",
            "topic": "",
            "schedule": {"kind": "interval", "interval_minutes": 15}
        }]
    });
    let bad_cfg: EventsConfig = serde_json::from_value(bad).expect("config parses");
    assert!(
        bad_cfg.validate().is_err(),
        "publish_event without a topic must fail validation"
    );
    let err = provision::aplicar(&pool, &bad_cfg, false, false)
        .await
        .expect_err("publish_event without a topic must be refused");
    assert!(
        err.to_string().contains("topic required for publish_event"),
        "unexpected error: {err}"
    );
    let unchanged = db::get_activity(&pool, "pipeline-poll")
        .await
        .expect("load activity")
        .expect("activity exists");
    assert_eq!(unchanged.topic, "", "rejected config changed nothing");
    assert_eq!(unchanged.updated_at, "SENTINEL");
}
