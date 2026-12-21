//! Visao de sequencia (`GET /flow`): um EVENT com o fan-out dele, nao uma linha por entrega.
//!
//! O que estes testes provam, em ordem de importancia:
//! 1. a janela e' POR TOPICO (num hub com sampler, um LIMIT global devolveria so' ticks) e vem do
//!    mais antigo para o mais novo, porque a tela desenha o tempo de cima para baixo;
//! 2. a origem sai da idempotency key (`activity:<slug>`) e das headers do sink
//!    (`{"origin":"command","subscriber":..,"source_event_id":..}`), com o `cause` de volta;
//! 3. event SEM subscriber aparece com `deliveries: []` — e' o buraco de topologia que a tela
//!    precisa mostrar, e desapareceria numa consulta que parte de `deliveries`;
//! 4. `ms` e' o da ULTIMA tentativa medida pelo executor, nao uma duracao derivada de carimbo.

use std::sync::Arc;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use axum::Router;
use chrono::Utc;
use serde_json::{json, Value};
use sqlx::SqlitePool;
use tower::ServiceExt;

use nervature::api::{router, AppState};
use nervature::cache::SubscriberCache;
use nervature::db;
use nervature::fila::FilaAviso;
use nervature::stream::StreamHub;

async fn pool_temporario() -> (SqlitePool, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("criando diretorio temporario");
    let pool = db::init(dir.path().join("flow.db").to_str().unwrap())
        .await
        .expect("abrindo sqlite temporario");
    (pool, dir)
}

fn estado(pool: SqlitePool) -> AppState {
    let (recarga, _rx) = tokio::sync::watch::channel(0u64);
    AppState {
        logs: Default::default(),
        pool,
        cache: Arc::new(SubscriberCache::new()),
        recarga,
        hmac_secret: None,
        routes: Arc::new(std::sync::RwLock::new(None)),
        fila: FilaAviso::nova(),
        http: nervature::dashboard::probe_client().expect("cliente de probe"),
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
    let bytes = axum::body::to_bytes(response.into_body(), 256 * 1024)
        .await
        .expect("body");
    let value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, value)
}

async fn post(app: Router, uri: &str, corpo: &str, headers: &[(&str, &str)]) -> (StatusCode, Value) {
    let mut builder = Request::builder()
        .method("POST")
        .uri(uri)
        .header("content-type", "application/json");
    for (nome, valor) in headers {
        builder = builder.header(*nome, *valor);
    }
    let request = builder
        .body(Body::from(corpo.to_string()))
        .expect("request");
    let response = app.oneshot(request).await.expect("response");
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), 256 * 1024)
        .await
        .expect("body");
    let value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, value)
}

async fn criar_topic(app: &Router, nome: &str) -> i64 {
    let (status, corpo) = post(
        app.clone(),
        "/topics",
        &json!({"name": nome}).to_string(),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "criando topic {nome}: {corpo}");
    corpo["id"].as_i64().expect("id do topic")
}

async fn criar_subscriber(app: &Router, topic: &str, nome: &str, kind: &str) {
    let corpo = if kind == "command" {
        json!({"name": nome, "kind": "command", "command": nome})
    } else {
        json!({"name": nome, "kind": "webhook", "url": "http://127.0.0.1:9/never"})
    };
    let (status, resp) = post(
        app.clone(),
        &format!("/topics/{topic}/subscribers"),
        &corpo.to_string(),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "criando subscriber {nome}: {resp}");
}

/// Grava um event direto no banco (as headers cruas, como o sink as grava) e devolve o id.
async fn semear_event(
    pool: &SqlitePool,
    topic_id: i64,
    headers: Option<&str>,
    key: Option<&str>,
) -> i64 {
    let event = db::inserir_event(pool, topic_id, r#"{"ok":true}"#, headers, key)
        .await
        .expect("inserindo event");
    db::create_deliveries_para_event(pool, event.id, topic_id)
        .await
        .expect("criando deliveries");
    event.id
}

/// Fecha a entrega de um event no subscriber indicado, com `n` tentativas medidas.
async fn fechar_entrega(pool: &SqlitePool, event_id: i64, subscriber: &str, duracoes: &[i64]) {
    let delivery: i64 = sqlx::query_scalar(
        "SELECT d.id FROM deliveries d JOIN subscribers a ON a.id = d.subscriber_id \
         WHERE d.event_id = ? AND a.name = ?",
    )
    .bind(event_id)
    .bind(subscriber)
    .fetch_one(pool)
    .await
    .expect("id da delivery");

    sqlx::query("UPDATE deliveries SET status = 'delivered', attempts = ?, updated_at = ? WHERE id = ?")
        .bind(duracoes.len() as i64)
        .bind(db::now())
        .bind(delivery)
        .execute(pool)
        .await
        .expect("fechando delivery");

    for (i, ms) in duracoes.iter().enumerate() {
        sqlx::query(
            "INSERT INTO attempts (delivery_id, attempt_number, exit_code, output, ms, created_at) \
             VALUES (?, ?, 0, 'ok', ?, ?)",
        )
        .bind(delivery)
        .bind(i as i64 + 1)
        .bind(ms)
        .bind(db::now())
        .execute(pool)
        .await
        .expect("inserindo attempt");
    }
}

/// A janela e' por topico: 4 events no topico ruidoso nao podem empurrar o unico event do outro
/// topico para fora da tela, e a ordem e' do mais antigo para o mais novo.
#[tokio::test]
async fn flow_janela_por_topic_e_ordem_do_mais_antigo() {
    let (pool, _dir) = pool_temporario().await;
    let app = router(estado(pool.clone()));

    let ruidoso = criar_topic(&app, "download.progress.tick").await;
    let raro = criar_topic(&app, "media.added").await;

    let mut ids_ruidoso = Vec::new();
    for i in 0..4 {
        ids_ruidoso.push(
            semear_event(
                &pool,
                ruidoso,
                None,
                Some(&format!("activity:sampler:{i}")),
            )
            .await,
        );
    }
    let id_raro = semear_event(&pool, raro, None, None).await;

    let (status, corpo) = get(app.clone(), "/flow?per_topic=2").await;
    assert_eq!(status, StatusCode::OK, "{corpo}");

    let events = corpo["events"].as_array().expect("lista de events");
    assert_eq!(corpo["per_topic"], json!(2));
    assert_eq!(
        corpo["events_total"],
        json!(3),
        "2 do topico ruidoso + 1 do raro: {corpo}"
    );
    assert_eq!(
        events.len(),
        3,
        "o topico raro nao pode ser empurrado para fora: {corpo}"
    );

    let topics: Vec<&str> = events
        .iter()
        .map(|e| e["topic"].as_str().unwrap_or_default())
        .collect();
    assert_eq!(
        topics.iter().filter(|t| **t == "media.added").count(),
        1,
        "o event do topico raro tem de estar na janela: {topics:?}"
    );
    assert_eq!(
        topics.iter().filter(|t| **t == "download.progress.tick").count(),
        2,
        "o topico ruidoso contribui com exatamente per_topic: {topics:?}"
    );
    assert!(
        events.iter().any(|e| e["id"] == json!(id_raro)),
        "o event semeado fora do topico ruidoso: {corpo}"
    );
    assert!(!events.iter().any(|e| e["id"] == json!(ids_ruidoso[0])), "o mais antigo do topico ruidoso sai da janela");

    let ordenados: Vec<i64> = events.iter().filter_map(|e| e["id"].as_i64()).collect();
    let mut esperado = ordenados.clone();
    esperado.sort_unstable();
    assert_eq!(ordenados, esperado, "a tela desenha o tempo de cima para baixo");

    // per_topic=1 corta para 1 event por topico.
    let (_, corpo) = get(app.clone(), "/flow?per_topic=1").await;
    assert_eq!(corpo["events"].as_array().map(|a| a.len()), Some(2), "{corpo}");

    // Filtro por topico.
    let (_, corpo) = get(app, "/flow?per_topic=4&topic=media.added").await;
    let events = corpo["events"].as_array().expect("lista");
    assert_eq!(events.len(), 1, "{corpo}");
    assert_eq!(events[0]["id"], json!(id_raro));
}

/// Origem do event: `activity` pela chave de idempotencia, `command` + `cause` pelas headers do
/// sink, `http` para quem entra pela borda.
#[tokio::test]
async fn flow_origem_sai_da_chave_e_das_headers() {
    let (pool, _dir) = pool_temporario().await;
    let app = router(estado(pool.clone()));
    let topic = criar_topic(&app, "media.imported").await;

    let da_atividade = semear_event(
        &pool,
        topic,
        None,
        Some("activity:download-progress-tick:2026-11-07T22:44:15Z"),
    )
    .await;

    let do_command = semear_event(
        &pool,
        topic,
        Some(
            r#"{"origin":"command","subscriber":"translator","source_event_id":4242}"#,
        ),
        Some("cmd:7:4242:media.imported:0"),
    )
    .await;

    let da_borda = semear_event(&pool, topic, None, None).await;

    let (status, corpo) = get(app, "/flow").await;
    assert_eq!(status, StatusCode::OK, "{corpo}");
    let events = corpo["events"].as_array().expect("lista de events");
    let por_id = |id: i64| -> &Value {
        events
            .iter()
            .find(|e| e["id"] == json!(id))
            .unwrap_or_else(|| panic!("event {id} na janela: {corpo}"))
    };

    let atividade = por_id(da_atividade);
    assert_eq!(atividade["source"]["kind"], json!("activity"), "{corpo}");
    assert_eq!(
        atividade["source"]["name"],
        json!("download-progress-tick"),
        "{corpo}"
    );
    assert!(atividade["cause"].is_null(), "atividade nao tem causa: {corpo}");

    let command = por_id(do_command);
    assert_eq!(command["source"]["kind"], json!("command"), "{corpo}");
    assert_eq!(command["source"]["name"], json!("translator"), "{corpo}");
    assert_eq!(command["cause"]["event_id"], json!(4242), "{corpo}");
    assert_eq!(
        command["cause"]["subscriber"],
        json!("translator"),
        "{corpo}"
    );

    let borda = por_id(da_borda);
    assert_eq!(borda["source"]["kind"], json!("http"), "{corpo}");
    assert!(borda["source"]["name"].is_null(), "sem nome: {corpo}");
}

/// Buraco de topologia aparece (`deliveries: []`) e `ms` e' o da ULTIMA tentativa medida.
#[tokio::test]
async fn flow_sem_subscriber_aparece_e_ms_e_da_ultima_tentativa() {
    let (pool, _dir) = pool_temporario().await;
    let app = router(estado(pool.clone()));

    let orfao = criar_topic(&app, "episode.grabbed").await;
    let com_destino = criar_topic(&app, "download.queued").await;
    criar_subscriber(&app, "download.queued", "transmission-add", "command").await;

    let sem_entrega = semear_event(&pool, orfao, None, None).await;
    let com_entrega = semear_event(&pool, com_destino, None, None).await;
    fechar_entrega(&pool, com_entrega, "transmission-add", &[100, 540]).await;

    let (status, corpo) = get(app, "/flow").await;
    assert_eq!(status, StatusCode::OK, "{corpo}");
    let events = corpo["events"].as_array().expect("lista de events");

    let orfao_json = events
        .iter()
        .find(|e| e["id"] == json!(sem_entrega))
        .expect("event sem subscriber na janela");
    assert_eq!(
        orfao_json["deliveries"],
        json!([]),
        "event sem destino tem de aparecer com a lista vazia: {corpo}"
    );

    let entregue = events
        .iter()
        .find(|e| e["id"] == json!(com_entrega))
        .expect("event com entrega");
    let deliveries = entregue["deliveries"].as_array().expect("deliveries");
    assert_eq!(deliveries.len(), 1, "fan-out de 1: {corpo}");
    assert_eq!(deliveries[0]["subscriber"], json!("transmission-add"));
    assert_eq!(deliveries[0]["kind"], json!("command"));
    assert_eq!(deliveries[0]["status"], json!("delivered"));
    assert_eq!(deliveries[0]["attempts"], json!(2));
    assert_eq!(
        deliveries[0]["ms"],
        json!(540),
        "a duracao e' a da ultima tentativa, nao a primeira: {corpo}"
    );
    assert_eq!(deliveries[0]["exit_code"], json!(0));
}
