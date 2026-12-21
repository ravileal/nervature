//! Integration tests of the scheduled-activities HTTP API.
//!
//! Every route of §2.5 of `docs/plans/activities-scheduler.md` is driven through the real axum
//! router with `tower::ServiceExt::oneshot`, over a temporary SQLite database built by `db::init`
//! (same helper pattern as `tests/integration.rs`). Nothing is stubbed: the handlers, the
//! `schedule` engine, `db::activities` and `service::ingest_event` are the production ones.
//!
//! The router under test is `api_activities::router()` with the state applied, which is exactly
//! the router `api::router` mounts (T8 merges it); mounting it here directly keeps this file
//! independent of whether that merge has happened yet.

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use axum::Router;
use chrono::{DateTime, Timelike, Utc};
use serde_json::{json, Value};
use sqlx::SqlitePool;
use std::sync::Arc;
use tower::ServiceExt;

use nervature::api::AppState;
use nervature::api_activities::router as activities_router;
use nervature::cache::SubscriberCache;
use nervature::db;
use nervature::models::NewSubscriberRequest;

// ---------------------------------------------------------------------------------------------
// Harness.
// ---------------------------------------------------------------------------------------------

fn app_state(pool: SqlitePool) -> AppState {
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
        started: Utc::now(),
        stream: nervature::stream::StreamHub::new(),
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
    }
}

async fn pool_temporario() -> (SqlitePool, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("creating temp dir");
    let path = dir.path().join("test.db");
    let pool = db::init(path.to_str().unwrap())
        .await
        .expect("opening temp sqlite");
    (pool, dir)
}

fn app(pool: SqlitePool) -> Router {
    activities_router().with_state(app_state(pool))
}

/// One request through the real router; returns the status and the parsed JSON body
/// (`Value::Null` when the body is empty, e.g. a `204`).
async fn send(app: &Router, method: Method, uri: &str, body: Option<Value>) -> (StatusCode, Value) {
    let mut builder = Request::builder().method(method).uri(uri);
    let body = match body {
        Some(value) => {
            builder = builder.header("content-type", "application/json");
            Body::from(value.to_string())
        }
        None => Body::empty(),
    };
    let request = builder.body(body).expect("request");
    let response = app.clone().oneshot(request).await.expect("response");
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

async fn post(app: &Router, uri: &str, body: Value) -> (StatusCode, Value) {
    send(app, Method::POST, uri, Some(body)).await
}

async fn get(app: &Router, uri: &str) -> (StatusCode, Value) {
    send(app, Method::GET, uri, None).await
}

async fn patch(app: &Router, uri: &str, body: Value) -> (StatusCode, Value) {
    send(app, Method::PATCH, uri, Some(body)).await
}

async fn delete(app: &Router, uri: &str) -> (StatusCode, Value) {
    send(app, Method::DELETE, uri, None).await
}

/// The `next_run_at` string of an activity body, parsed.
fn next_run(body: &Value) -> DateTime<Utc> {
    let raw = body
        .get("next_run_at")
        .and_then(Value::as_str)
        .unwrap_or_else(|| panic!("activity has no next_run_at: {body}"));
    DateTime::parse_from_rfc3339(raw)
        .unwrap_or_else(|e| panic!("next_run_at {raw:?} is not RFC3339: {e}"))
        .with_timezone(&Utc)
}

async fn topic(pool: &SqlitePool, name: &str) -> i64 {
    db::create_topic(pool, name, None)
        .await
        .unwrap_or_else(|e| panic!("creating topic {name}: {e}"))
        .id
}

fn interval_body(name: &str, topic: &str, minutes: i64) -> Value {
    json!({
        "name": name,
        "topic": topic,
        "payload": {"scope": "all"},
        "headers": {"x-source": "test"},
        "schedule": {"kind": "interval", "interval_minutes": minutes},
        "tags": ["Anime", " scan ", "anime"],
    })
}

// ---------------------------------------------------------------------------------------------
// Create.
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn create_returns_201_with_the_complete_object() {
    let (pool, _dir) = pool_temporario().await;
    topic(&pool, "anime.scan").await;
    let app = app(pool.clone());

    let (status, body) = post(
        &app,
        "/activities",
        json!({
            "name": "Anime episode scan",
            "description": "scans new episodes",
            "topic": "anime.scan",
            "payload": {"scope": "all"},
            "headers": {"x-source": "scheduler"},
            "schedule": {"kind": "interval", "interval_minutes": 30},
            "tags": ["Anime", " scan ", "anime"],
            "max_runs": 100,
        }),
    )
    .await;

    assert_eq!(status, StatusCode::CREATED, "body: {body}");
    assert_eq!(
        body["slug"],
        json!("anime-episode-scan"),
        "slug derived from name"
    );
    assert_eq!(body["name"], json!("Anime episode scan"));
    assert_eq!(body["description"], json!("scans new episodes"));
    assert_eq!(
        body["action"],
        json!("publish_event"),
        "the only action type"
    );
    assert_eq!(body["topic"], json!("anime.scan"));
    assert_eq!(
        body["payload"],
        json!({"scope": "all"}),
        "payload is JSON in, JSON out"
    );
    assert_eq!(body["headers"], json!({"x-source": "scheduler"}));
    assert_eq!(body["schedule"]["kind"], json!("interval"));
    assert_eq!(body["schedule"]["interval_minutes"], json!(30));
    assert_eq!(
        body["tags"],
        json!(["anime", "scan"]),
        "tags trimmed, lowercased, deduped"
    );
    assert_eq!(body["pauses"], json!([]));
    assert_eq!(body["starts_at"], Value::Null);
    assert_eq!(body["ends_at"], Value::Null);
    assert_eq!(body["max_runs"], json!(100));
    assert_eq!(body["runs_count"], json!(0));
    assert_eq!(body["status"], json!("active"));
    assert_eq!(body["last_run_at"], Value::Null);
    assert!(body["id"].as_i64().unwrap_or(0) > 0, "id assigned: {body}");
    assert!(
        next_run(&body) > Utc::now(),
        "an interval activity must be scheduled in the future, got {}",
        body["next_run_at"]
    );
}

#[tokio::test]
async fn create_rejects_invalid_bodies_with_stable_codes() {
    let (pool, _dir) = pool_temporario().await;
    topic(&pool, "anime.scan").await;
    let app = app(pool.clone());

    let cases = vec![
        (
            "missing name",
            json!({"topic": "anime.scan", "schedule": {"kind": "interval", "interval_minutes": 30}}),
            "missing_field_name",
        ),
        (
            "missing topic",
            json!({"name": "x", "schedule": {"kind": "interval", "interval_minutes": 30}}),
            "missing_field_topic",
        ),
        (
            "missing schedule",
            json!({"name": "x", "topic": "anime.scan"}),
            "missing_field_schedule",
        ),
        (
            "unknown kind",
            json!({"name": "x", "topic": "anime.scan", "schedule": {"kind": "hourly"}}),
            "invalid_kind",
        ),
        (
            "field of another kind",
            json!({"name": "x", "topic": "anime.scan",
                   "schedule": {"kind": "interval", "interval_minutes": 30, "once_at": "2026-01-01T00:00:00Z"}}),
            "unsupported_schedule_field",
        ),
        (
            "interval out of range",
            json!({"name": "x", "topic": "anime.scan",
                   "schedule": {"kind": "interval", "interval_minutes": 0}}),
            "invalid_interval_minutes",
        ),
        (
            "bad at_time",
            json!({"name": "x", "topic": "anime.scan",
                   "schedule": {"kind": "daily", "at_time": "25:00"}}),
            "invalid_at_time",
        ),
        (
            "window inverted",
            json!({"name": "x", "topic": "anime.scan",
                   "schedule": {"kind": "interval", "interval_minutes": 30},
                   "starts_at": "2026-02-01T00:00:00Z", "ends_at": "2026-01-01T00:00:00Z"}),
            "invalid_window",
        ),
        (
            "max_runs zero",
            json!({"name": "x", "topic": "anime.scan",
                   "schedule": {"kind": "interval", "interval_minutes": 30}, "max_runs": 0}),
            "invalid_max_runs",
        ),
        (
            "action not implemented",
            json!({"name": "x", "topic": "anime.scan", "action": "run_container",
                   "schedule": {"kind": "interval", "interval_minutes": 30}}),
            "unsupported_action",
        ),
        (
            "headers with a non-string value",
            json!({"name": "x", "topic": "anime.scan",
                   "schedule": {"kind": "interval", "interval_minutes": 30},
                   "headers": {"x-count": 1}}),
            "invalid_headers",
        ),
        (
            "invalid explicit slug",
            json!({"name": "x", "slug": "Upper Case", "topic": "anime.scan",
                   "schedule": {"kind": "interval", "interval_minutes": 30}}),
            "invalid_slug",
        ),
    ];

    for (label, body, expected) in cases {
        let (status, response) = post(&app, "/activities", body.clone()).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{label}: {response}");
        assert_eq!(response["error"], json!(expected), "{label}: {response}");
    }

    let total = db::count(&pool, "SELECT COUNT(*) FROM activities")
        .await
        .expect("counting activities");
    assert_eq!(total, 0, "no rejected body may create a row");
}

#[tokio::test]
async fn create_with_unknown_topic_is_404_and_duplicate_slug_is_409() {
    let (pool, _dir) = pool_temporario().await;
    topic(&pool, "anime.scan").await;
    let app = app(pool.clone());

    let (status, body) = post(
        &app,
        "/activities",
        json!({"name": "ghost", "topic": "does.not.exist",
               "schedule": {"kind": "interval", "interval_minutes": 30}}),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "body: {body}");
    assert_eq!(body["error"], json!("topic_not_found"));

    let mut body = interval_body("Anime episode scan", "anime.scan", 30);
    body["slug"] = json!("anime-episode-scan");
    let (status, created) = post(&app, "/activities", body.clone()).await;
    assert_eq!(status, StatusCode::CREATED, "body: {created}");
    assert_eq!(
        created["slug"],
        json!("anime-episode-scan"),
        "explicit slug kept"
    );

    let (status, conflict) = post(&app, "/activities", body).await;
    assert_eq!(status, StatusCode::CONFLICT, "body: {conflict}");
    assert_eq!(conflict["error"], json!("slug_taken"));
}

#[tokio::test]
async fn derived_slug_collision_gets_a_suffix_instead_of_a_conflict() {
    let (pool, _dir) = pool_temporario().await;
    topic(&pool, "anime.scan").await;
    let app = app(pool.clone());

    let (first_status, first) = post(
        &app,
        "/activities",
        interval_body("Anime episode scan", "anime.scan", 30),
    )
    .await;
    let (second_status, second) = post(
        &app,
        "/activities",
        interval_body("Anime episode scan", "anime.scan", 60),
    )
    .await;

    assert_eq!(first_status, StatusCode::CREATED, "body: {first}");
    assert_eq!(second_status, StatusCode::CREATED, "body: {second}");
    assert_eq!(first["slug"], json!("anime-episode-scan"));
    assert_eq!(second["slug"], json!("anime-episode-scan-2"));
}

// ---------------------------------------------------------------------------------------------
// Read.
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn get_by_id_and_by_slug_and_missing_is_404() {
    let (pool, _dir) = pool_temporario().await;
    topic(&pool, "anime.scan").await;
    let app = app(pool.clone());

    let (status, created) = post(
        &app,
        "/activities",
        interval_body("Anime episode scan", "anime.scan", 30),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "body: {created}");
    let id = created["id"].as_i64().expect("id");

    let (by_id, by_id_body) = get(&app, &format!("/activities/{id}")).await;
    let (by_slug, by_slug_body) = get(&app, "/activities/anime-episode-scan").await;
    assert_eq!(by_id, StatusCode::OK, "body: {by_id_body}");
    assert_eq!(by_slug, StatusCode::OK, "body: {by_slug_body}");
    assert_eq!(
        by_id_body, created,
        "GET by id returns the create response verbatim"
    );
    assert_eq!(by_slug_body, created, "GET by slug returns the same object");

    let (status, body) = get(&app, "/activities/999").await;
    assert_eq!(status, StatusCode::NOT_FOUND, "body: {body}");
    assert_eq!(body["error"], json!("activity_not_found"));

    let (status, body) = get(&app, "/activities/no-such-slug").await;
    assert_eq!(status, StatusCode::NOT_FOUND, "body: {body}");
    assert_eq!(body["error"], json!("activity_not_found"));
}

#[tokio::test]
async fn list_filters_by_tag_and_q_with_total_under_the_filter() {
    let (pool, _dir) = pool_temporario().await;
    topic(&pool, "anime.scan").await;
    let app = app(pool.clone());

    // One activity with both tags, one with a single tag, one with neither.
    let (_, both) = post(
        &app,
        "/activities",
        json!({"name": "Anime episode scan", "description": "scans new episodes",
               "topic": "anime.scan", "schedule": {"kind": "interval", "interval_minutes": 30},
               "tags": ["anime", "scan"]}),
    )
    .await;
    let (_, anime_only) = post(
        &app,
        "/activities",
        json!({"name": "Anime backlog", "description": "older releases",
               "topic": "anime.scan", "schedule": {"kind": "interval", "interval_minutes": 60},
               "tags": ["anime"]}),
    )
    .await;
    let (_, other) = post(
        &app,
        "/activities",
        json!({"name": "Weekly roundup", "description": "weekly summary of the instance",
               "topic": "anime.scan", "schedule": {"kind": "weekly", "weekday": 0, "at_time": "09:00"},
               "tags": ["digest"]}),
    )
    .await;
    assert_eq!(both["slug"], json!("anime-episode-scan"));
    assert_eq!(anime_only["slug"], json!("anime-backlog"));
    assert_eq!(other["slug"], json!("weekly-roundup"));

    let (status, all) = get(&app, "/activities").await;
    assert_eq!(status, StatusCode::OK, "body: {all}");
    assert_eq!(all["total"], json!(3));
    assert_eq!(all["activities"].as_array().map(Vec::len), Some(3));

    let (status, single) = get(&app, "/activities?tag=anime").await;
    assert_eq!(status, StatusCode::OK, "body: {single}");
    assert_eq!(single["total"], json!(2), "tag=anime matches two");
    let slugs: Vec<&str> = single["activities"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|a| a["slug"].as_str())
        .collect();
    assert!(slugs.contains(&"anime-episode-scan") && slugs.contains(&"anime-backlog"));

    let (status, anded) = get(&app, "/activities?tag=anime&tag=scan").await;
    assert_eq!(status, StatusCode::OK, "body: {anded}");
    assert_eq!(anded["total"], json!(1), "repeated tags are AND, not OR");
    assert_eq!(anded["activities"][0]["slug"], json!("anime-episode-scan"));

    let (status, by_name) = get(&app, "/activities?q=roundup").await;
    assert_eq!(status, StatusCode::OK, "body: {by_name}");
    assert_eq!(by_name["total"], json!(1), "q matches the name");
    assert_eq!(by_name["activities"][0]["slug"], json!("weekly-roundup"));

    let (status, by_description) = get(&app, "/activities?q=older%20releases").await;
    assert_eq!(status, StatusCode::OK, "body: {by_description}");
    assert_eq!(
        by_description["total"],
        json!(1),
        "q matches the description"
    );
    assert_eq!(
        by_description["activities"][0]["slug"],
        json!("anime-backlog")
    );

    let (status, status_filter) = get(&app, "/activities?status=paused").await;
    assert_eq!(status, StatusCode::OK, "body: {status_filter}");
    assert_eq!(status_filter["total"], json!(0), "nothing paused yet");

    let (status, body) = get(&app, "/activities?limit=1&offset=1").await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert_eq!(
        body["activities"].as_array().map(Vec::len),
        Some(1),
        "limit applies"
    );
    assert_eq!(body["total"], json!(3), "total ignores limit/offset");

    let (status, body) = get(&app, "/activities?status=nope").await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "body: {body}");
    assert_eq!(body["error"], json!("invalid_status"));
}

// ---------------------------------------------------------------------------------------------
// PATCH.
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn patch_is_partial_swaps_the_schedule_and_replaces_sets() {
    let (pool, _dir) = pool_temporario().await;
    topic(&pool, "anime.scan").await;
    let app = app(pool.clone());

    let (_, created) = post(
        &app,
        "/activities",
        json!({
            "name": "Anime episode scan",
            "description": "keep me",
            "topic": "anime.scan",
            "payload": {"scope": "all"},
            "headers": {"x-source": "test"},
            "schedule": {"kind": "interval", "interval_minutes": 30},
            "tags": ["anime", "scan"],
            "pauses": [{"starts_at": "2030-01-01T00:00:00Z", "ends_at": "2030-01-01T06:00:00Z",
                        "reason": "maintenance"}],
        }),
    )
    .await;
    let id = created["id"].as_i64().expect("id");
    let uri = format!("/activities/{id}");
    assert_eq!(created["schedule"]["kind"], json!("interval"));

    // Absent fields are preserved; the schedule is swapped, not merged.
    let (status, body) = patch(
        &app,
        &uri,
        json!({"schedule": {"kind": "daily", "at_time": "03:00"}}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert_eq!(
        body["description"],
        json!("keep me"),
        "absent description preserved"
    );
    assert_eq!(body["topic"], json!("anime.scan"));
    assert_eq!(body["payload"], json!({"scope": "all"}));
    assert_eq!(body["headers"], json!({"x-source": "test"}));
    assert_eq!(
        body["tags"],
        json!(["anime", "scan"]),
        "absent tags preserved"
    );
    assert_eq!(
        body["schedule"]["kind"],
        json!("daily"),
        "schedule replaced"
    );
    assert_eq!(body["schedule"]["at_time"], json!("03:00"));
    assert_eq!(
        body["schedule"]["interval_minutes"],
        Value::Null,
        "old kind's field is gone"
    );
    let next = next_run(&body);
    assert_eq!(
        (next.hour(), next.minute()),
        (3, 0),
        "next_run_at recomputed for the new schedule"
    );
    assert!(next > Utc::now(), "next slot must be ahead of now");

    // Present `tags`/`pauses` replace the whole set: sending an empty list clears it.
    let (status, body) = patch(&app, &uri, json!({"tags": [], "pauses": []})).await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert_eq!(body["tags"], json!([]), "tags replaced by the empty set");
    assert_eq!(
        body["pauses"],
        json!([]),
        "pauses replaced by the empty set"
    );
    assert_eq!(body["name"], json!("Anime episode scan"), "name untouched");
    assert_eq!(body["slug"], json!("anime-episode-scan"), "slug untouched");

    // A name change keeps the slug: the slug is identity, not a derived mirror.
    let (status, body) = patch(&app, &uri, json!({"name": "Renamed scan"})).await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert_eq!(body["name"], json!("Renamed scan"));
    assert_eq!(body["slug"], json!("anime-episode-scan"));

    let (status, body) = patch(&app, "/activities/999", json!({"name": "nope"})).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "body: {body}");
    assert_eq!(body["error"], json!("activity_not_found"));
}

/// Contract §2.3 says "`null` in a nullable field clears it", while an absent key means "no
/// opinion". The six clearable fields are `Option<Option<T>>` exactly for this: `null` arrives as
/// `Some(None)` and must not be confused with an absent key (`None`).
#[tokio::test]
async fn patch_with_null_clears_nullable_fields_and_absent_keeps_them() {
    let (pool, _dir) = pool_temporario().await;
    topic(&pool, "anime.scan").await;
    let app = app(pool.clone());

    let (_, created) = post(
        &app,
        "/activities",
        json!({"name": "Anime episode scan", "description": "limpar depois",
               "topic": "anime.scan", "payload": {"scope": "all"},
               "headers": {"x-source": "test"}, "max_runs": 10,
               "schedule": {"kind": "interval", "interval_minutes": 30}}),
    )
    .await;
    let id = created["id"].as_i64().expect("id");
    let uri = format!("/activities/{id}");

    // Every clearable column named as `null` is cleared; the absent payload is untouched.
    let (status, body) = patch(
        &app,
        &uri,
        json!({"description": null, "headers": null, "max_runs": null}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert_eq!(body["description"], Value::Null, "null clears description");
    assert_eq!(body["headers"], Value::Null, "null clears headers");
    assert_eq!(body["max_runs"], Value::Null, "null clears the run cap");
    assert_eq!(
        body["payload"],
        json!({"scope": "all"}),
        "absent payload keeps the stored value"
    );

    // A present value replaces.
    let (status, body) = patch(&app, &uri, json!({"description": "novo"})).await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert_eq!(body["description"], json!("novo"));

    // An omitted key keeps the stored value.
    let (status, body) = patch(&app, &uri, json!({"name": "Anime episode scan"})).await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert_eq!(
        body["description"],
        json!("novo"),
        "absent description is no opinion"
    );

    // A cleared payload is the empty object: `payload` is `NOT NULL DEFAULT '{}'`.
    let (status, body) = patch(&app, &uri, json!({"payload": null})).await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert_eq!(body["payload"], json!({}), "null clears payload to {{}}");
    assert_eq!(body["description"], json!("novo"), "other fields untouched");
}

// ---------------------------------------------------------------------------------------------
// DELETE.
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn delete_is_204_and_the_activity_is_gone() {
    let (pool, _dir) = pool_temporario().await;
    topic(&pool, "anime.scan").await;
    let app = app(pool.clone());

    let (_, created) = post(
        &app,
        "/activities",
        interval_body("Anime episode scan", "anime.scan", 30),
    )
    .await;
    let id = created["id"].as_i64().expect("id");

    let (status, body) = delete(&app, &format!("/activities/{id}")).await;
    assert_eq!(status, StatusCode::NO_CONTENT, "body: {body}");
    assert_eq!(body, Value::Null, "204 carries no body");

    let (status, body) = get(&app, &format!("/activities/{id}")).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "body: {body}");
    assert_eq!(body["error"], json!("activity_not_found"));

    let (status, body) = delete(&app, "/activities/anime-episode-scan").await;
    assert_eq!(status, StatusCode::NOT_FOUND, "second delete: {body}");

    let remaining = db::count(&pool, "SELECT COUNT(*) FROM activities")
        .await
        .expect("counting activities");
    assert_eq!(remaining, 0);
}

// ---------------------------------------------------------------------------------------------
// Pause / resume.
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn pause_clears_next_run_and_resume_computes_it_again() {
    let (pool, _dir) = pool_temporario().await;
    topic(&pool, "anime.scan").await;
    let app = app(pool.clone());

    let (_, created) = post(
        &app,
        "/activities",
        interval_body("Anime episode scan", "anime.scan", 30),
    )
    .await;
    let id = created["id"].as_i64().expect("id");
    let uri = format!("/activities/{id}");
    assert!(
        created["next_run_at"].is_string(),
        "active activity has a slot"
    );

    let (status, paused) = post(&app, &format!("{uri}/pause"), json!({})).await;
    assert_eq!(status, StatusCode::OK, "body: {paused}");
    assert_eq!(paused["status"], json!("paused"));
    assert_eq!(paused["next_run_at"], Value::Null, "pause clears the slot");

    // A paused activity is invisible to the scheduler (it filters on status='active').
    let due = db::due_activities(
        &pool,
        &db::formatar(Utc::now() + chrono::Duration::days(30)),
        20,
    )
    .await
    .expect("listing due");
    assert!(due.is_empty(), "paused activity must not be due");

    let (status, body) = get(&app, "/activities?status=paused").await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert_eq!(body["total"], json!(1), "status filter sees the paused one");

    let (status, resumed) = post(&app, &format!("{uri}/resume"), json!({})).await;
    assert_eq!(status, StatusCode::OK, "body: {resumed}");
    assert_eq!(resumed["status"], json!("active"));
    assert!(
        next_run(&resumed) > Utc::now(),
        "resume recomputes next_run_at"
    );
}

#[tokio::test]
async fn resume_of_a_finished_activity_is_400_activity_finished() {
    let (pool, _dir) = pool_temporario().await;
    let topic_id = topic(&pool, "anime.scan").await;
    db::create_subscriber(
        &pool,
        topic_id,
        &NewSubscriberRequest {
            name: "consumer".to_string(),
            url: Some("http://127.0.0.1:9/".to_string()),
            secret: None,
            max_attempts: None,
            backoff_ms: None,
            kind: "webhook".to_string(),
            command: None,
            timeout_ms: None,
            output_kind: None,
            output_topic: None,
            outputs: None,
        
            docker: None,
        env: Vec::new(),
        data_dir: None,
},
    )
    .await
    .expect("creating subscriber");
    let app = app(pool.clone());

    // `once` in the past with a run ceiling of 1: the manual run spends the budget and the
    // activity finishes (terminal).
    let (status, created) = post(
        &app,
        "/activities",
        json!({"name": "One shot", "topic": "anime.scan",
               "schedule": {"kind": "once", "once_at": "2026-01-01T00:00:00Z"},
               "max_runs": 1}),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "body: {created}");
    let id = created["id"].as_i64().expect("id");
    let uri = format!("/activities/{id}");

    let (status, run) = post(&app, &format!("{uri}/run"), json!({})).await;
    assert_eq!(status, StatusCode::ACCEPTED, "body: {run}");

    let (status, finished) = get(&app, &uri).await;
    assert_eq!(status, StatusCode::OK, "body: {finished}");
    assert_eq!(
        finished["status"],
        json!("finished"),
        "run budget spent: {finished}"
    );
    assert_eq!(finished["next_run_at"], Value::Null);

    let (status, body) = post(&app, &format!("{uri}/resume"), json!({})).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "body: {body}");
    assert_eq!(
        body["error"],
        json!("activity_finished"),
        "finished is terminal"
    );
}

// ---------------------------------------------------------------------------------------------
// Manual run and history.
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn manual_run_publishes_an_event_and_runs_are_paginated() {
    let (pool, _dir) = pool_temporario().await;
    let topic_id = topic(&pool, "anime.scan").await;
    db::create_subscriber(
        &pool,
        topic_id,
        &NewSubscriberRequest {
            name: "consumer".to_string(),
            url: Some("http://127.0.0.1:9/".to_string()),
            secret: None,
            max_attempts: None,
            backoff_ms: None,
            kind: "webhook".to_string(),
            command: None,
            timeout_ms: None,
            output_kind: None,
            output_topic: None,
            outputs: None,
            docker: None,
        env: Vec::new(),
        data_dir: None,
        },
    )
    .await
    .expect("creating subscriber");
    let app = app(pool.clone());

    let (status, created) = post(
        &app,
        "/activities",
        json!({"name": "Anime episode scan", "topic": "anime.scan",
               "payload": {"scope": "all"}, "headers": {"x-source": "test"},
               "schedule": {"kind": "interval", "interval_minutes": 30}}),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "body: {created}");
    let id = created["id"].as_i64().expect("id");
    let uri = format!("/activities/{id}");

    let (status, first) = post(&app, &format!("{uri}/run"), json!({})).await;
    assert_eq!(status, StatusCode::ACCEPTED, "body: {first}");
    assert_eq!(first["run"]["status"], json!("published"));
    assert_eq!(first["run"]["activity_id"], json!(id));
    let event_id = first["event_id"].as_i64().expect("event_id");
    assert_eq!(
        first["run"]["event_id"],
        json!(event_id),
        "the run points at the event"
    );
    assert_eq!(
        first["deliveries_created"],
        json!(1),
        "the ingest path created one delivery per active subscriber"
    );
    assert!(
        first["run"]["scheduled_for"].is_string(),
        "manual run records its slot"
    );

    // The event really is in `events`, on that topic, with the activity payload and headers.
    let (payload, headers): (String, Option<String>) =
        sqlx::query_as("SELECT payload, headers FROM events WHERE id = ? AND topic_id = ?")
            .bind(event_id)
            .bind(topic_id)
            .fetch_one(&pool)
            .await
            .expect("event row");
    let payload: Value = serde_json::from_str(&payload).expect("payload json");
    assert_eq!(payload, json!({"scope": "all"}));
    assert!(
        headers.unwrap_or_default().contains("x-source"),
        "activity headers travel with the event"
    );

    // Second manual run, so pagination has something to split. The slot key is the timestamp in
    // microseconds, so a few milliseconds apart is enough to get a distinct one.
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    let (status, second) = post(&app, &format!("{uri}/run"), json!({})).await;
    assert_eq!(status, StatusCode::ACCEPTED, "body: {second}");
    assert_ne!(
        second["event_id"],
        json!(event_id),
        "each run publishes its own event"
    );

    let (status, page_one) = get(&app, &format!("{uri}/runs?limit=1")).await;
    assert_eq!(status, StatusCode::OK, "body: {page_one}");
    assert_eq!(page_one["total"], json!(2), "total counts every run");
    assert_eq!(
        page_one["runs"].as_array().map(Vec::len),
        Some(1),
        "limit=1"
    );
    assert_eq!(
        page_one["runs"][0]["id"], second["run"]["id"],
        "newest run first (started_at DESC)"
    );

    let (status, page_two) = get(&app, &format!("{uri}/runs?limit=1&offset=1")).await;
    assert_eq!(status, StatusCode::OK, "body: {page_two}");
    assert_eq!(
        page_two["runs"][0]["id"], first["run"]["id"],
        "offset=1 returns the older run"
    );

    // The manual run counts as a run and moves the schedule forward.
    let (_, after) = get(&app, &uri).await;
    assert_eq!(after["runs_count"], json!(2));
    assert!(
        after["last_run_at"].is_string(),
        "manual runs update last_run_at"
    );
    assert!(
        next_run(&after) > Utc::now(),
        "next_run_at recomputed after the manual runs"
    );

    let (status, body) = get(&app, "/activities/999/runs").await;
    assert_eq!(status, StatusCode::NOT_FOUND, "body: {body}");
    assert_eq!(body["error"], json!("activity_not_found"));
}
