//! M2a Task 5 — read-only API over the pipeline engine.
//!
//! All four GET routes are driven through the real axum router over a throwaway SQLite database.
//! No worker is spawned: runs, steps and attempts are seeded with the same DB helpers the worker
//! uses, so ordering and serialization are measured without Docker or a second pool.
//!
//! Response shapes are pinned here because M2b will consume them: a fixed key set per object,
//! `enabled` as a boolean, runs newest-first without `steps`, steps ordered by `idx`, attempts
//! ordered by their attempt number.

use axum::body::Body;
use axum::http::{Request, StatusCode};
use axum::Router;
use chrono::Utc;
use serde_json::{json, Value};
use sqlx::SqlitePool;
use std::sync::Arc;
use tokio::sync::watch;
use tower::ServiceExt;

use nervature::api::AppState;
use nervature::api_pipelines::router as pipelines_router;
use nervature::cache::SubscriberCache;
use nervature::db;
use nervature::fila::FilaAviso;
use nervature::provision;
use nervature::routes::EventsConfig;
use nervature::stream::StreamHub;

// ---------------------------------------------------------------------------------------------
// Harness.
// ---------------------------------------------------------------------------------------------

async fn pool_test(name: &str) -> SqlitePool {
    let path = std::env::temp_dir().join(format!(
        "hub-pipeline-api-{}-{}.db",
        name,
        std::process::id()
    ));
    let _ = std::fs::remove_file(&path);
    db::init(path.to_str().expect("path")).await.expect("db")
}

fn app(pool: SqlitePool) -> Router {
    let (recarga, _rx) = watch::channel(0u64);
    let state = AppState {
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
        mesh: nervature::mesh::MeshConfig::default(),
        group_gate: None,
        ephemeral: None,
        mdns: Arc::new(std::sync::RwLock::new(None)),
        mdns_config: Arc::new(std::sync::RwLock::new(Default::default())),
        legacy_mdns: Arc::new(std::sync::RwLock::new(None)),
        pipeline_worker: None,
        pipeline_events: std::sync::Arc::new(nervature::pipeline_events::PipelineEventHub::default()),
        nginx: None,
        config_path: std::path::PathBuf::new(),
        executor_scripts: std::path::PathBuf::new(),
        reload_lock: Arc::new(tokio::sync::Mutex::new(())),
    };
    Router::new().merge(pipelines_router()).with_state(state)
}

async fn get(router: &Router, uri: &str) -> (StatusCode, Value) {
    let response = router
        .clone()
        .oneshot(
            Request::builder()
                .uri(uri)
                .body(Body::empty())
                .expect("request"),
        )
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

async fn seed_config(pool: &SqlitePool, config: Value) {
    let cfg: EventsConfig = serde_json::from_value(config).expect("config parses");
    provision::aplicar(pool, &cfg, false, false)
        .await
        .expect("seed config");
}

async fn seed_pipeline(pool: &SqlitePool, slug: &str, stages: Value) {
    seed_config(
        pool,
        json!({
            "topics": {},
            "pipelines": [{
                "slug": slug,
                "name": format!("{slug} pipeline"),
                "stages": stages
            }]
        }),
    )
    .await;
}

async fn pipeline_id(pool: &SqlitePool, slug: &str) -> i64 {
    sqlx::query_scalar("SELECT id FROM pipelines WHERE slug = ?")
        .bind(slug)
        .fetch_one(pool)
        .await
        .expect("pipeline id")
}

fn sorted_keys(value: &Value) -> Vec<&str> {
    let mut keys: Vec<&str> = value
        .as_object()
        .expect("JSON object")
        .keys()
        .map(String::as_str)
        .collect();
    keys.sort_unstable();
    keys
}

// ---------------------------------------------------------------------------------------------
// GET /pipelines and GET /pipelines/{slug}.
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn pipelines_are_empty_then_listed_in_config_order_with_stable_shape() {
    let pool = pool_test("list").await;
    let router = app(pool.clone());

    // BEFORE: an empty config yields an empty array, not 404 and not an object.
    let (status, body) = get(&router, "/pipelines").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, json!([]), "no pipelines declared");

    // Slugs are deliberately NOT alphabetical: the declared order must survive.
    seed_config(
        &pool,
        json!({
            "topics": {},
            "pipelines": [
                {"slug": "zeta-pipeline", "name": "Zeta", "description": "second",
                 "stages": [{"name": "capture", "command": "/bin/true"}]},
                {"slug": "alpha-pipeline", "name": "Alpha",
                 "stages": [{"name": "deploy", "command": "/bin/false", "docker": true,
                             "env": ["DEPLOY_SERVICE"], "max_attempts": 3, "backoff_ms": 1000}]}
            ]
        }),
    )
    .await;
    let zeta = pipeline_id(&pool, "zeta-pipeline").await;
    db::pipelines::disable_pipeline(&pool, zeta)
        .await
        .expect("disable zeta");

    let (status, body) = get(&router, "/pipelines").await;
    assert_eq!(status, StatusCode::OK);
    let list = body.as_array().expect("array of pipelines");
    assert_eq!(list.len(), 2, "both entries survive the disable");
    assert_eq!(list[0]["slug"], json!("zeta-pipeline"));
    assert_eq!(
        list[1]["slug"],
        json!("alpha-pipeline"),
        "config order, not slug order"
    );

    assert_eq!(
        sorted_keys(&list[0]),
        ["description", "enabled", "name", "slug", "stages"],
        "fixed key set for M2b"
    );
    assert_eq!(list[0]["name"], json!("Zeta"));
    assert_eq!(list[0]["description"], json!("second"));
    assert_eq!(
        list[0]["enabled"],
        json!(false),
        "disabled pipeline is flagged, not hidden"
    );
    assert_eq!(list[1]["name"], json!("Alpha"));
    assert_eq!(list[1]["description"], Value::Null);
    assert_eq!(list[1]["enabled"], json!(true));

    let stages = list[0]["stages"].as_array().expect("stages array");
    assert_eq!(stages.len(), 1);
    assert_eq!(stages[0]["name"], json!("capture"));
    assert_eq!(stages[0]["command"], json!("/bin/true"));
    assert_eq!(stages[0]["docker"], json!(false));
    assert_eq!(stages[0]["env"], json!([]));

    let stages = list[1]["stages"].as_array().expect("stages array");
    assert_eq!(stages[0]["name"], json!("deploy"));
    assert_eq!(stages[0]["docker"], json!(true));
    assert_eq!(stages[0]["env"], json!(["DEPLOY_SERVICE"]));
    assert_eq!(stages[0]["max_attempts"], json!(3));
    assert_eq!(stages[0]["backoff_ms"], json!(1000));
}

#[tokio::test]
async fn get_pipeline_returns_one_object_and_404_for_an_unknown_slug() {
    let pool = pool_test("show").await;
    seed_config(
        &pool,
        json!({
            "topics": {},
            "pipelines": [
                {"slug": "anime-tracker", "name": "Anime tracker",
                 "description": "capture then deploy",
                 "stages": [{"name": "capture", "command": "/bin/true"}]},
                {"slug": "retired", "name": "Retired",
                 "stages": [{"name": "capture", "command": "/bin/true"}]}
            ]
        }),
    )
    .await;
    let retired = pipeline_id(&pool, "retired").await;
    db::pipelines::disable_pipeline(&pool, retired)
        .await
        .expect("disable retired");
    let router = app(pool.clone());

    let (status, body) = get(&router, "/pipelines/anime-tracker").await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert_eq!(
        sorted_keys(&body),
        ["description", "enabled", "name", "slug", "stages"]
    );
    assert_eq!(body["slug"], json!("anime-tracker"));
    assert_eq!(body["name"], json!("Anime tracker"));
    assert_eq!(body["description"], json!("capture then deploy"));
    assert_eq!(body["enabled"], json!(true));
    assert_eq!(body["stages"][0]["name"], json!("capture"));

    // A disabled pipeline is still readable: it keeps its history and its `enabled` flag.
    let (status, body) = get(&router, "/pipelines/retired").await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert_eq!(body["enabled"], json!(false));

    let (status, body) = get(&router, "/pipelines/does-not-exist").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(body, json!({"error": "pipeline_not_found"}));
}

// ---------------------------------------------------------------------------------------------
// GET /pipelines/{slug}/runs.
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn runs_are_newest_first_without_steps_and_the_limit_is_validated() {
    let pool = pool_test("runs").await;
    seed_config(
        &pool,
        json!({
            "topics": {},
            "pipelines": [
                {"slug": "anime-tracker", "name": "Anime tracker",
                 "stages": [{"name": "capture", "command": "/bin/true"}]},
                {"slug": "empty-pipeline", "name": "Empty",
                 "stages": [{"name": "capture", "command": "/bin/true"}]}
            ]
        }),
    )
    .await;
    let anime_id = pipeline_id(&pool, "anime-tracker").await;
    for i in 1..=52 {
        db::pipelines::create_run(
            &pool,
            anime_id,
            "manual",
            &format!("manual:run-{i}"),
            Some(&format!(r#"{{"i":{i}}}"#)),
            None,
        )
        .await
        .expect("create run");
    }
    let router = app(pool.clone());

    // BEFORE/AFTER: a declared pipeline with no runs has an empty history.
    let (status, body) = get(&router, "/pipelines/empty-pipeline/runs").await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert_eq!(body, json!([]));

    // Default limit is 50; the newest run (id 52) comes first.
    let (status, body) = get(&router, "/pipelines/anime-tracker/runs").await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    let runs = body.as_array().expect("array of runs");
    assert_eq!(runs.len(), 50, "default limit");
    assert_eq!(runs[0]["id"], json!(52));
    assert_eq!(runs[49]["id"], json!(3));
    // Spec 45 extends run shape with queue fields; summary still has no steps/pipeline_id.
    assert_eq!(
        sorted_keys(&runs[0]),
        [
            "blocked_on",
            "cancel_requested",
            "commit",
            "created_at",
            "environment",
            "error",
            "finished_at",
            "id",
            "input",
            "pipeline_slug",
            "started_at",
            "status",
            "trigger",
            "trigger_key",
            "waiting_reason"
        ],
        "run summary has no steps and no internal pipeline_id"
    );
    assert_eq!(runs[0]["pipeline_slug"], json!("anime-tracker"));
    assert_eq!(runs[0]["trigger"], json!("manual"));
    assert_eq!(runs[0]["trigger_key"], json!("manual:run-52"));
    assert_eq!(runs[0]["status"], json!("queued"));
    assert_eq!(runs[0]["input"], json!({"i": 52}));
    assert_eq!(runs[0]["error"], Value::Null);

    let (_, body) = get(&router, "/pipelines/anime-tracker/runs?limite=2").await;
    let runs = body.as_array().expect("array");
    assert_eq!(
        runs.iter().map(|r| r["id"].as_i64()).collect::<Vec<_>>(),
        [Some(52), Some(51)],
        "newest first"
    );

    // Out-of-range numbers are clamped; junk is rejected in the standard error shape.
    for (query, expected) in [("?limite=0", 1), ("?limite=-5", 1), ("?limite=99999", 52)] {
        let (status, body) = get(&router, &format!("/pipelines/anime-tracker/runs{query}")).await;
        assert_eq!(status, StatusCode::OK, "query {query}: {body}");
        assert_eq!(
            body.as_array().expect("array").len(),
            expected,
            "query {query}"
        );
    }
    for query in ["?limite=abc", "?limite="] {
        let (status, body) = get(&router, &format!("/pipelines/anime-tracker/runs{query}")).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "query {query}: {body}");
        assert_eq!(body, json!({"error": "invalid_limit"}));
    }

    let (status, body) = get(&router, "/pipelines/does-not-exist/runs").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(body, json!({"error": "pipeline_not_found"}));
}

// ---------------------------------------------------------------------------------------------
// GET /pipeline-runs/{id}.
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn run_detail_orders_steps_by_idx_and_attempts_by_attempt_number() {
    let pool = pool_test("detail").await;
    seed_pipeline(
        &pool,
        "anime-tracker",
        json!([
            {"name": "capture", "command": "/bin/true"},
            {"name": "deploy", "command": "/bin/false"}
        ]),
    )
    .await;
    let pipeline = db::pipelines::list_pipelines(&pool)
        .await
        .expect("list")
        .into_iter()
        .next()
        .expect("one pipeline");
    let run = db::pipelines::create_run(
        &pool,
        pipeline.id,
        "manual",
        "manual:detail",
        Some(r#"{"url":"episode-1"}"#),
        None,
    )
    .await
    .expect("create run");
    let claimed = db::pipelines::claim_next_run(&pool)
        .await
        .expect("claim")
        .expect("claimable run");
    assert_eq!(claimed.id, run.id);

    let capture = db::pipelines::start_step(&pool, run.id, 0)
        .await
        .expect("start capture");
    // Insert attempt 2 first: the API must sort by the attempt number, not by insertion order.
    db::pipelines::add_step_attempt(
        &pool,
        capture.id,
        2,
        Some(1),
        Some("second"),
        Some("boom"),
        20,
        None,
    )
    .await
    .expect("attempt 2");
    db::pipelines::add_step_attempt(&pool, capture.id, 1, None, Some("first"), None, 10, None)
        .await
        .expect("attempt 1");
    db::pipelines::finish_step(
        &pool,
        capture.id,
        "succeeded",
        Some(0),
        Some(r#"{"ok":true}"#),
        None,
        None,
        None,
    )
    .await
    .expect("finish capture");

    let deploy = db::pipelines::start_step(&pool, run.id, 1)
        .await
        .expect("start deploy");
    db::pipelines::add_step_attempt(
        &pool,
        deploy.id,
        1,
        Some(1),
        Some("deployed"),
        None,
        30,
        None,
    )
    .await
    .expect("attempt 1");
    db::pipelines::finish_step(
        &pool,
        deploy.id,
        "failed",
        Some(1),
        Some("plain output"),
        Some("boom"),
        None,
        None,
    )
    .await
    .expect("finish deploy");
    db::pipelines::finish_run(&pool, run.id, "failed", Some("deploy failed"))
        .await
        .expect("finish run");

    // A queued run with no steps is the empty case for the same endpoint.
    let empty = db::pipelines::create_run(&pool, pipeline.id, "manual", "manual:no-steps", None, None)
        .await
        .expect("create empty run");
    let router = app(pool.clone());

    let (status, body) = get(&router, &format!("/pipeline-runs/{}", run.id)).await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert_eq!(sorted_keys(&body), ["run", "steps"]);
    assert_eq!(body["run"]["id"], json!(run.id));
    assert_eq!(body["run"]["pipeline_slug"], json!("anime-tracker"));
    assert_eq!(body["run"]["status"], json!("failed"));
    assert_eq!(body["run"]["input"], json!({"url": "episode-1"}));
    assert_eq!(body["run"]["error"], json!("deploy failed"));
    assert!(!body["run"]["started_at"].is_null());
    assert!(!body["run"]["finished_at"].is_null());
    assert!(
        body["run"].get("steps").is_none(),
        "steps belong at the top level"
    );

    let steps = body["steps"].as_array().expect("steps array");
    assert_eq!(steps.len(), 2);
    assert_eq!(steps[0]["idx"], json!(0));
    assert_eq!(steps[0]["name"], json!("capture"));
    assert_eq!(steps[0]["status"], json!("succeeded"));
    assert_eq!(steps[1]["idx"], json!(1));
    assert_eq!(steps[1]["name"], json!("deploy"));
    assert_eq!(steps[1]["status"], json!("failed"));

    let attempts = steps[0]["attempts"].as_array().expect("attempts array");
    assert_eq!(steps[0]["attempt_count"], json!(2));
    assert_eq!(attempts.len(), 2, "every recorded attempt is exposed");
    assert_eq!(attempts[0]["attempt"], json!(1));
    assert_eq!(attempts[0]["output"], json!("first"));
    assert_eq!(attempts[1]["attempt"], json!(2));
    assert_eq!(attempts[1]["output"], json!("second"));
    assert_eq!(
        sorted_keys(&attempts[0]),
        [
            "attempt",
            "created_at",
            "error",
            "exit_code",
            "id",
            "ms",
            "output",
            "step_id",
            "telemetry"
        ],
        "fixed attempt shape"
    );
    assert_eq!(steps[0]["attempts"][1]["error"], json!("boom"));
    assert_eq!(
        steps[0]["output"],
        json!({"ok": true}),
        "JSON stdout stays JSON"
    );
    assert_eq!(
        steps[1]["output"],
        json!("plain output"),
        "plain stdout stays text"
    );
    assert_eq!(steps[1]["attempts"][0]["attempt"], json!(1));
    assert_eq!(steps[1]["attempt_count"], json!(1));

    let (status, body) = get(&router, &format!("/pipeline-runs/{}", empty.id)).await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert_eq!(body["steps"], json!([]));
    assert_eq!(body["run"]["input"], Value::Null);

    let (status, body) = get(&router, "/pipeline-runs/999999").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(body, json!({"error": "pipeline_run_not_found"}));

    let (status, body) = get(&router, "/pipeline-runs/not-a-number").await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(body, json!({"error": "invalid_run_id"}));
}

// ---------------------------------------------------------------------------------------------
// GET /pipeline-runs/{id} — TEL-1 telemetry field.
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn run_detail_exposes_telemetry_as_parsed_json_and_legacy_null() {
    let pool = pool_test("detail-telemetry").await;
    seed_pipeline(
        &pool,
        "anime-tracker",
        json!([
            {"name": "provision", "command": "/bin/true"},
            {"name": "verify", "command": "/bin/true"}
        ]),
    )
    .await;
    let pipeline = db::pipelines::list_pipelines(&pool)
        .await
        .expect("list")
        .into_iter()
        .next()
        .expect("one pipeline");
    let run = db::pipelines::create_run(&pool, pipeline.id, "manual", "manual:tel1-detail", None, None)
        .await
        .expect("create run");
    db::pipelines::claim_next_run(&pool)
        .await
        .expect("claim")
        .expect("claimable run");

    let events = json!([{
        "kind": "healthy",
        "source": "wait:vpn-health",
        "service": "vpn",
        "container": "media-stack-42-vpn-1",
        "container_id": "vpn-id",
        "before_container_id": null,
        "before_restart_count": null,
        "healthy_at": "2026-12-16T03:00:01.000Z",
        "started_at": "2026-12-16T03:00:00.000Z",
        "restart_count": 0,
        "running": true,
        "health_status": "healthy",
        "observed_at": "2026-12-16T03:00:01.000Z",
        "networks": {"media-network": {"ip_address": "10.99.0.2", "ipv6_address": null, "gateway": "10.99.0.1", "ipv6_gateway": null}}
    }]);
    let telemetry_text = events.to_string();

    let provision = db::pipelines::start_step(&pool, run.id, 0)
        .await
        .expect("start provision");
    db::pipelines::add_step_attempt(
        &pool,
        provision.id,
        1,
        Some(0),
        Some("plain output"),
        None,
        10,
        Some(&telemetry_text),
    )
    .await
    .expect("attempt");
    db::pipelines::finish_step(
        &pool,
        provision.id,
        "succeeded",
        Some(0),
        Some("plain output"),
        None,
        Some(&telemetry_text),
        None,
    )
    .await
    .expect("finish provision");

    // Step legado: nenhum payload de telemetria gravado.
    let verify = db::pipelines::start_step(&pool, run.id, 1)
        .await
        .expect("start verify");
    db::pipelines::add_step_attempt(&pool, verify.id, 1, Some(0), Some("ok"), None, 5, None)
        .await
        .expect("legacy attempt");
    db::pipelines::finish_step(
        &pool,
        verify.id,
        "succeeded",
        Some(0),
        Some("ok"),
        None,
        None,
        None,
    )
    .await
    .expect("finish verify");

    let router = app(pool.clone());
    let (status, body) = get(&router, &format!("/pipeline-runs/{}", run.id)).await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    let steps = body["steps"].as_array().expect("steps array");

    // Positive: telemetria exposta como JSON parseado (array de eventos).
    assert_eq!(steps[0]["telemetry"], events);
    assert_eq!(steps[0]["attempts"][0]["telemetry"], events);
    // Negative: output continua string pura — nao virou objeto (contrato).
    assert_eq!(steps[0]["output"], json!("plain output"));
    assert!(steps[0]["output"].is_string());
    // Negative: legado sem telemetria le null explicito, nao campo ausente.
    assert!(steps[1].get("telemetry").is_some());
    assert_eq!(steps[1]["telemetry"], Value::Null);
    assert_eq!(steps[1]["attempts"][0]["telemetry"], Value::Null);
}

// ---------------------------------------------------------------------------------------------
// GET /pipeline-runs/{id} — FB-1 structured progress field.
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn run_detail_exposes_progress_while_running_and_after_finish_with_legacy_null() {
    let pool = pool_test("detail-progress").await;
    seed_pipeline(
        &pool,
        "anime-tracker",
        json!([
            {"name": "provision", "command": "provision_stack"},
            {"name": "verify", "command": "/bin/true"}
        ]),
    )
    .await;
    let pipeline = db::pipelines::list_pipelines(&pool)
        .await
        .expect("list")
        .into_iter()
        .next()
        .expect("one pipeline");
    let run = db::pipelines::create_run(&pool, pipeline.id, "manual", "manual:fb1-detail", None, None)
        .await
        .expect("create run");
    db::pipelines::claim_next_run(&pool)
        .await
        .expect("claim")
        .expect("claimable run");
    let provision = db::pipelines::start_step(&pool, run.id, 0)
        .await
        .expect("start provision");

    let live = json!({
        "total": 9,
        "completed": 4,
        "percent": 44,
        "current": {"name": "vpn healthy", "waiting": true, "timeout_secs": 600},
        "last_completed": "vpn up",
        "failed": null,
        "done": false
    });
    db::pipelines::update_step_progress(&pool, provision.id, &live.to_string())
        .await
        .expect("live progress");

    let router = app(pool.clone());
    let (status, body) = get(&router, &format!("/pipeline-runs/{}", run.id)).await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    let steps = body["steps"].as_array().expect("steps array");
    // DURANTE: objeto JSON estruturado exposto enquanto o step roda.
    assert_eq!(steps[0]["status"], json!("running"));
    assert_eq!(steps[0]["progress"], live);
    assert!(steps[0]["progress"].is_object(), "progress e objeto JSON");
    // Negativo: output textual continua null (nao virou progresso).
    assert_eq!(steps[0]["output"], Value::Null);
    assert_eq!(steps[0]["name"], json!("provision"));

    let final_progress = json!({
        "total": 9,
        "completed": 9,
        "percent": 100,
        "current": null,
        "last_completed": "nginx healthy",
        "failed": null,
        "done": true
    });
    db::pipelines::finish_step(
        &pool,
        provision.id,
        "succeeded",
        Some(0),
        Some("plain output"),
        None,
        None,
        Some(&final_progress.to_string()),
    )
    .await
    .expect("finish provision");

    // Step legado: sem progresso declarado.
    let verify = db::pipelines::start_step(&pool, run.id, 1)
        .await
        .expect("start verify");
    db::pipelines::finish_step(
        &pool,
        verify.id,
        "succeeded",
        Some(0),
        Some("ok"),
        None,
        None,
        None,
    )
    .await
    .expect("finish verify");

    let (status, body) = get(&router, &format!("/pipeline-runs/{}", run.id)).await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    let steps = body["steps"].as_array().expect("steps array");
    // DEPOIS: snapshot final congelado exposto; demais campos intactos.
    assert_eq!(steps[0]["status"], json!("succeeded"));
    assert_eq!(steps[0]["progress"], final_progress);
    assert_eq!(steps[0]["output"], json!("plain output"));
    // Negativo: legado expõe a chave com null explícito, não ausente.
    assert!(steps[1].get("progress").is_some());
    assert_eq!(steps[1]["progress"], Value::Null);
    assert_eq!(steps[1]["output"], json!("ok"));
}
