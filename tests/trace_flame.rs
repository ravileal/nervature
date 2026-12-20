//! F2 — `GET /trace/flame`: árvore agregada service+name+rota sobre o
//! spanstore, com a mesma auth dos endpoints de trace. Janela por tempo ou
//! limite de traces recentes; janela vazia devolve raiz zero.

use axum::body::Body;
use axum::http::{Request, StatusCode};
use serde_json::{json, Value};
use sqlx::SqlitePool;
use std::sync::Arc;
use tower::ServiceExt;

use nervature::api::{router, AppState};
use nervature::cache::SubscriberCache;
use nervature::db;
use nervature::mesh::MeshConfig;
use nervature::spanstore::{SpanRow, SpanStore};

const TOKEN: &str = "segredo-teste-flame";
const RECENT_TRACE: &str = "11111111111111111111111111111111";
const OLD_TRACE: &str = "22222222222222222222222222222222";

fn state(pool: SqlitePool) -> AppState {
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
        mesh: MeshConfig {
            token: Some(TOKEN.to_string()),
            ..MeshConfig::default()
        },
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

fn row(trace: &str, span_id: &str, service: &str, name: &str, duration_ns: i64, attrs: &str, created_at: &str) -> SpanRow {
    SpanRow {
        trace_id: trace.to_string(),
        span_id: span_id.to_string(),
        parent_span_id: None,
        name: name.to_string(),
        start_ns: 0,
        duration_ns,
        status: "ok".to_string(),
        attributes_json: attrs.to_string(),
        service: service.to_string(),
        created_at: created_at.to_string(),
    }
}

async fn get_flame(app: &axum::Router, query: &str, token: Option<&str>) -> (StatusCode, Value) {
    let mut builder = Request::builder()
        .method("GET")
        .uri(format!("/trace/flame?{query}"));
    if let Some(token) = token {
        builder = builder.header("x-mesh-token", token);
    }
    let response = app
        .clone()
        .oneshot(builder.body(Body::empty()).expect("request"))
        .await
        .expect("response");
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024).await.expect("body");
    (status, serde_json::from_slice(&bytes).unwrap_or(Value::Null))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn flame_agrega_janela_com_auth_e_respeita_o_cap_de_janela() {
    let dir = tempfile::tempdir().expect("tmpdir");
    let pool = db::init(dir.path().join("flame.db").to_str().unwrap()).await.expect("pool");
    let store = SpanStore::new(pool.clone());
    let now = db::now();
    store
        .insert_batch(vec![
            row(RECENT_TRACE, "aa01000000000001", "nervature-hub", "hub.ingest", 100, r#"{"http.route":"/run"}"#, &now),
            row(RECENT_TRACE, "aa02000000000002", "nervature-hub", "hub.ingest", 50, r#"{"http.route":"/run"}"#, &now),
            row(RECENT_TRACE, "aa03000000000003", "nervature-hub-gateway", "gateway.hop", 200, r#"{"original_dst":"172.23.0.9:8481"}"#, &now),
            row(OLD_TRACE, "bb01000000000001", "nervature-hub", "hub.ingest", 999, r#"{"http.route":"/old"}"#, "2020-01-01T00:00:00.000000Z"),
        ])
        .await
        .expect("insert");
    let app = router(state(pool));

    // Sem token: 401 e nenhum dado.
    let (status, _) = get_flame(&app, "window=1h", None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    // Janela invalida: 400.
    let (status, body) = get_flame(&app, "window=banana", Some(TOKEN)).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "body: {body}");

    // Janela de 1h com token: so as 3 linhas recentes, agregadas.
    let (status, tree) = get_flame(&app, "window=1h", Some(TOKEN)).await;
    assert_eq!(status, StatusCode::OK, "body: {tree}");
    assert_eq!(tree["name"], "all");
    assert_eq!(tree["value_ns"], 350);
    assert_eq!(tree["count"], 3);
    assert_eq!(tree["children"][0]["name"], "nervature-hub-gateway");
    assert_eq!(tree["children"][0]["value_ns"], 200);
    let hub = &tree["children"][1];
    assert_eq!(hub["name"], "nervature-hub");
    assert_eq!(hub["value_ns"], 150);
    assert_eq!(hub["count"], 2);
    assert_eq!(hub["children"][0]["name"], "hub.ingest");
    assert_eq!(hub["children"][0]["children"][0]["name"], "/run");
    assert_eq!(hub["children"][0]["children"][0]["value_ns"], 150);
    assert_eq!(hub["children"][0]["children"][0]["count"], 2);

    // Limit de 1 trace recente: o trace antigo nao entra (MAX(created_at) maior no recente).
    let (status, tree) = get_flame(&app, "limit=1", Some(TOKEN)).await;
    assert_eq!(status, StatusCode::OK, "body: {tree}");
    assert_eq!(tree["count"], 3);
    assert_eq!(tree["value_ns"], 350);
    assert_eq!(json!(tree["children"].as_array().map(|c| c.len())), json!(2));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn flame_sem_spans_devolve_arvore_vazia_zero() {
    let dir = tempfile::tempdir().expect("tmpdir");
    let pool = db::init(dir.path().join("flame-empty.db").to_str().unwrap()).await.expect("pool");
    let app = router(state(pool));
    let (status, tree) = get_flame(&app, "window=1h", Some(TOKEN)).await;
    assert_eq!(status, StatusCode::OK, "body: {tree}");
    assert_eq!(tree["name"], "all");
    assert_eq!(tree["value_ns"], 0);
    assert_eq!(tree["count"], 0);
    assert_eq!(tree["children"], json!([]));
}
