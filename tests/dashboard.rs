//! `GET /status` e `GET /`: o dashboard de conexoes do hub.
//!
//! O teste prova o que a pagina promete: o estado vem de um probe REAL (HTTP agora), nao do
//! historico. Por isso sobe um servidor de verdade, com resposta 404 na raiz — 404 tem que contar
//! como ONLINE (o servico esta' escutando; o endpoint e' que nao aceita GET), e uma porta fechada
//! tem que contar como OFFLINE.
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
use nervature::models::NewSubscriberRequest;

async fn pool_temporario() -> (SqlitePool, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("criando diretorio temporario");
    let pool = db::init(dir.path().join("dashboard.db").to_str().unwrap())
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

fn sub(name: &str, kind: &str, url: Option<String>, command: Option<&str>) -> NewSubscriberRequest {
    NewSubscriberRequest {
        name: name.to_string(),
        url,
        secret: None,
        max_attempts: None,
        backoff_ms: None,
        kind: kind.to_string(),
        command: command.map(str::to_string),
        timeout_ms: None,
        output_kind: None,
        output_topic: None,
        outputs: None,
    
        docker: None,
        env: Vec::new(),
        data_dir: None,
}
}

async fn obter(app: Router, uri: &str) -> (StatusCode, String) {
    let resposta = app
        .oneshot(Request::builder().uri(uri).body(Body::empty()).expect("request"))
        .await
        .expect("response");
    let status = resposta.status();
    let bytes = axum::body::to_bytes(resposta.into_body(), usize::MAX)
        .await
        .expect("body");
    (status, String::from_utf8_lossy(&bytes).to_string())
}

async fn semear_entrega(pool: &SqlitePool, topic_id: i64, subscriber_id: i64, status: &str) {
    let agora = db::now();
    let event_id: i64 = sqlx::query_scalar(
        "INSERT INTO events (topic_id, payload, received_em) VALUES (?, '{}', ?) RETURNING id",
    )
    .bind(topic_id)
    .bind(&agora)
    .fetch_one(pool)
    .await
    .expect("event");

    sqlx::query(
        "INSERT INTO deliveries (event_id, subscriber_id, status, attempts, created_at, updated_at) \
         VALUES (?, ?, ?, 1, ?, ?)",
    )
    .bind(event_id)
    .bind(subscriber_id)
    .bind(status)
    .bind(&agora)
    .bind(&agora)
    .execute(pool)
    .await
    .expect("delivery");
}

fn assinantes(status: &Value, topic: &str) -> Vec<Value> {
    status["topics"]
        .as_array()
        .expect("topics")
        .iter()
        .find(|t| t["name"] == topic)
        .expect("topic no /status")["subscribers"]
        .as_array()
        .expect("subscribers")
        .clone()
}

#[tokio::test]
async fn status_sonda_os_destinos_agora_e_nao_pelo_historico() {
    // Servidor vivo: qualquer path responde 404. Prova que 404 conta como online.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr_vivo = listener.local_addr().expect("addr");
    let servidor = Router::new().fallback(|| async { StatusCode::NOT_FOUND });
    tokio::spawn(async move {
        let _ = axum::serve(listener, servidor).await;
    });

    // Porta fechada: reserva uma porta e libera em seguida.
    let reserva = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr_morto = reserva.local_addr().expect("addr");
    drop(reserva);

    let (pool, _dir) = pool_temporario().await;
    let topic = db::create_topic(&pool, "probe.test", Some("connection points"))
        .await
        .expect("topic");

    let vivo = db::create_subscriber(
        &pool,
        topic.id,
        &sub(
            "translator-fake",
            "webhook",
            Some(format!("http://{addr_vivo}/events")),
            None,
        ),
    )
    .await
    .expect("subscriber vivo");

    db::create_subscriber(
        &pool,
        topic.id,
        &sub(
            "down-fake",
            "webhook",
            Some(format!("http://{addr_morto}/events")),
            None,
        ),
    )
    .await
    .expect("subscriber morto");

    db::create_subscriber(
        &pool,
        topic.id,
        &sub("command-fake", "command", None, Some("jellyfin-refresh")),
    )
    .await
    .expect("subscriber command");

    semear_entrega(&pool, topic.id, vivo.id, "delivered").await;

    let (status_code, corpo) = obter(router(estado(pool)), "/status").await;
    assert_eq!(status_code, StatusCode::OK);
    let corpo: Value = serde_json::from_str(&corpo).expect("json do /status");

    let assinantes = assinantes(&corpo, "probe.test");
    let por_nome = |nome: &str| {
        assinantes
            .iter()
            .find(|s| s["name"] == nome)
            .cloned()
            .unwrap_or_else(|| panic!("subscriber {nome} no /status"))
    };

    let online = por_nome("translator-fake");
    assert_eq!(online["probe"]["online"], json!(true), "404 do servidor = online");
    assert_eq!(online["probe"]["detail"], json!("HTTP 404"));
    assert_eq!(online["last"]["status"], json!("delivered"));

    let offline = por_nome("down-fake");
    assert_eq!(offline["probe"]["online"], json!(false), "porta fechada = offline");
    assert!(offline["probe"]["detail"].is_string());
    assert_eq!(offline["last"], Value::Null, "sem entrega = sem last");

    let comando = por_nome("command-fake");
    assert_eq!(comando["probe"], Value::Null, "command nao tem destino de rede");
    assert_eq!(comando["target"], json!("jellyfin-refresh"));
    assert_eq!(comando["last"], Value::Null);

    assert_eq!(corpo["stats"]["events_total"], json!(1));
    assert_eq!(corpo["stats"]["deliveries"]["delivered"], json!(1));
    assert_eq!(corpo["hub"]["ok"], json!(true));

    let topic_no_status = corpo["topics"]
        .as_array()
        .expect("topics")
        .iter()
        .find(|t| t["name"] == "probe.test")
        .expect("topic");
    assert!(
        topic_no_status["last_event_at"].is_string(),
        "o topic mostra quando entrou o ultimo event"
    );
    assert_eq!(
        topic_no_status["events"], json!(1),
        "o topic publica o total de events: a pagina conta os novos entre dois /status"
    );
}

#[tokio::test]
async fn subscriber_aposentado_nao_e_sondado() {
    let (pool, _dir) = pool_temporario().await;
    let topic = db::create_topic(&pool, "probe.test", None).await.expect("topic");
    let aposentado = db::create_subscriber(
        &pool,
        topic.id,
        &sub("velho", "webhook", Some("http://127.0.0.1:1/events".into()), None),
    )
    .await
    .expect("subscriber");
    db::deactivate_subscriber(&pool, aposentado.id).await.expect("deactivate");

    let (_, corpo) = obter(router(estado(pool)), "/status").await;
    let corpo: Value = serde_json::from_str(&corpo).expect("json");
    let assinante = &assinantes(&corpo, "probe.test")[0];
    assert_eq!(assinante["active"], json!(false));
    assert_eq!(assinante["probe"], Value::Null, "aposentado nao gasta probe");
}

#[tokio::test]
async fn raiz_serve_a_pagina_do_dashboard() {
    let (pool, _dir) = pool_temporario().await;
    let (status_code, corpo) = obter(router(estado(pool)), "/").await;
    assert_eq!(status_code, StatusCode::OK);
    assert!(corpo.contains("Nervature"), "titulo da pagina");
    assert!(corpo.contains("Connection points"), "secao dos pontos de conexao");
    assert!(corpo.contains("hub-pipeline-row"), "a aba Pipelines esta presente no bundle");
    assert!(corpo.contains("hub-pipeline-diagram"), "o diagrama da pipeline esta presente no bundle");
    assert!(corpo.contains("/status") || corpo.contains("status"), "a pagina se alimenta do status");
}

/// Uma transacao do proxy com a chave que o extrator achou — e' o que o seletor de ancora mostra.
async fn semear_transacao_ancorada(pool: &SqlitePool, kind: &str, valor: &str, quando: &str) {
    sqlx::query(
        "INSERT INTO proxied_requests \
             (source, destination, method, path, status_http, request_bytes, response_bytes, created_at, \
              request_truncated, response_truncated, correlation_key, correlation_kind) \
         VALUES ('sonarr', 'seerr:5055', 'GET', '/api/v1/tv/1', 200, 0, 64, ?, 0, 0, ?, ?)",
    )
    .bind(quando)
    .bind(valor)
    .bind(kind)
    .execute(pool)
    .await
    .expect("transacao ancorada");
}

/// O `/status` tem que publicar as ancoras que o proxy REALMENTE extraiu: e' o unico jeito de a
/// pagina saber sobre o que montar o rastro, sem pedir para o operador digitar um hash no celular.
#[tokio::test]
async fn status_publica_as_ancoras_extraidas_pelo_proxy() {
    let (pool, _dir) = pool_temporario().await;
    let agora = db::now();
    semear_transacao_ancorada(&pool, "tvdb", "371310", &agora).await;
    semear_transacao_ancorada(&pool, "tvdb", "371310", &agora).await;
    semear_transacao_ancorada(&pool, "torrent", "FA27479E6A77DB25748BF7DA62108D9506F931E5", &agora).await;
    // Fora da janela de dois dias: nao pode aparecer no seletor.
    semear_transacao_ancorada(&pool, "tvdb", "999", "2020-01-01T00:00:00.000000Z").await;

    let (status_code, corpo) = obter(router(estado(pool)), "/status").await;
    assert_eq!(status_code, StatusCode::OK);
    let corpo: Value = serde_json::from_str(&corpo).expect("json do /status");
    let ancoras = corpo["anchors"].as_array().expect("chave anchors");

    let tvdb = ancoras
        .iter()
        .find(|a| a["kind"] == "tvdb")
        .expect("ancora tvdb no /status");
    assert_eq!(tvdb["value"], json!("371310"));
    assert_eq!(tvdb["requests"], json!(2), "conta as transacoes da mesma chave");
    assert!(tvdb["last_seen"].is_string(), "diz quando a ancora foi vista");

    assert!(
        ancoras.iter().any(|a| a["kind"] == "torrent"),
        "o hash do torrent tambem e' ancora: {ancoras:?}"
    );
    assert!(
        !ancoras.iter().any(|a| a["value"] == json!("999")),
        "ancora fora da janela nao entra: {ancoras:?}"
    );
}
