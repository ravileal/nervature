//! Contagens de runs por status no `GET /status` (gate de idle do hub-deploy).
//!
//! Antes desta mudanca as chaves `pipelines`/`activity_runs` nao existiam no payload: o
//! teste falha por chave ausente. Depois, os valores abaixo sao exatos (GROUP BY sobre a
//! tabela inteira, nao a lista paginada LIMIT 50 do dashboard). A chave `activities`
//! continua sendo a lista de agendamentos — as contagens de activity runs vivem em
//! `activity_runs` para nao sobrescrever a lista que o front consome.

use axum::body::Body;
use axum::http::{Request, StatusCode};
use axum::Router;
use serde_json::{json, Value};
use sqlx::SqlitePool;
use std::sync::Arc;
use tower::ServiceExt;

use nervature::api::{router, AppState};
use nervature::cache::SubscriberCache;
use nervature::db;
use nervature::models::{ActivitySchedule, NewActivityRequest};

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
        http: nervature::dashboard::probe_client().expect("cliente de probe"),
        started: chrono::Utc::now(),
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

async fn get(app: Router, uri: &str) -> (StatusCode, Value) {
    let request = Request::builder()
        .method("GET")
        .uri(uri)
        .body(Body::empty())
        .expect("request");
    let response = app.oneshot(request).await.expect("response");
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body");
    let value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, value)
}

/// Semeia 1 pipeline run `running` + 1 `queued` e 1 activity run `running` + 1 `published`,
/// devolvendo o slug da activity criada.
async fn semear(pool: &SqlitePool) -> String {
    let agora = db::now();
    let pipeline_id: i64 = sqlx::query_scalar(
        "INSERT INTO pipelines (slug, name, created_at, updated_at) \
         VALUES ('gate-pipe', 'Gate pipe', ?, ?) RETURNING id",
    )
    .bind(&agora)
    .bind(&agora)
    .fetch_one(pool)
    .await
    .expect("semeando pipeline");
    for (trigger_key, status) in [
        ("manual:running-1", "running"),
        ("manual:queued-1", "queued"),
    ] {
        sqlx::query(
            "INSERT INTO pipeline_runs (pipeline_id, trigger, trigger_key, status, created_at) \
             VALUES (?, 'manual:test', ?, ?, ?)",
        )
        .bind(pipeline_id)
        .bind(trigger_key)
        .bind(status)
        .bind(&agora)
        .execute(pool)
        .await
        .expect("semeando pipeline run");
    }

    let activity = db::create_activity(
        pool,
        &NewActivityRequest {
            name: Some("Gate activity".to_string()),
            topic: Some("anime.scan".to_string()),
            schedule: Some(ActivitySchedule {
                kind: "interval".to_string(),
                interval_minutes: Some(30),
                ..Default::default()
            }),
            ..Default::default()
        },
    )
    .await
    .expect("criando activity");
    db::insert_run(pool, activity.id, "2026-01-01T00:00:00Z", &agora, "running")
        .await
        .expect("activity run running");
    db::insert_run(
        pool,
        activity.id,
        "2026-01-01T00:30:00Z",
        &agora,
        "published",
    )
    .await
    .expect("activity run published");
    activity.slug
}

#[tokio::test]
async fn status_publishes_exact_pipeline_and_activity_run_counts() {
    let dir = tempfile::tempdir().expect("criando diretorio temporario");
    let pool = db::init(dir.path().join("status.db").to_str().unwrap())
        .await
        .expect("abrindo sqlite temporario");
    let slug = semear(&pool).await;

    let (status, body) = get(router(app_state(pool)), "/status").await;
    assert_eq!(status, StatusCode::OK, "body: {body}");

    // Positivas: as contagens semeadas aparecem exatas nas chaves novas.
    assert_eq!(body["pipelines"]["running"], json!(1));
    assert_eq!(body["pipelines"]["queued"], json!(1));
    assert_eq!(body["activity_runs"]["running"], json!(1));
    assert_eq!(body["activity_runs"]["published"], json!(1));

    // Negativas: os demais status reais existem com zero; `canceled` nao existe no schema.
    for status in ["waiting", "succeeded", "failed", "interrupted"] {
        assert_eq!(body["pipelines"][status], json!(0), "pipelines.{status}");
    }
    assert!(
        body["pipelines"].get("canceled").is_none(),
        "sem status de cancelamento no schema: {}",
        body["pipelines"]
    );
    for status in ["error", "interrupted"] {
        assert_eq!(
            body["activity_runs"][status],
            json!(0),
            "activity_runs.{status}"
        );
    }

    // Chaves antigas intactas: `activities` segue a lista do dashboard, nao o mapa de
    // contagens; `stats`/`topics` continuam presentes com os tipos de antes.
    assert!(
        body["stats"].is_object(),
        "stats continua objeto: {}",
        body["stats"]
    );
    assert!(body["topics"].is_array(), "topics continua lista");
    let activities = body["activities"]
        .as_array()
        .expect("activities continua a lista de agendamentos");
    assert_eq!(activities.len(), 1);
    assert_eq!(activities[0]["slug"], json!(slug));
}
