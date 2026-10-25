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

use event_hub::api::{router, AppState};
use event_hub::cache::SubscriberCache;
use event_hub::db;
use event_hub::models::NewSubscriberRequest;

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
        pool,
        cache: Arc::new(SubscriberCache::new()),
        recarga,
        hmac_secret: None,
        routes: None,
        fila: event_hub::fila::FilaAviso::nova(),
        http: event_hub::dashboard::probe_client().expect("cliente de probe"),
        started: chrono::Utc::now(),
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
    assert!(corpo.contains("Event Hub"), "titulo da pagina");
    assert!(corpo.contains("Connection points"), "secao dos pontos de conexao");
    assert!(corpo.contains("fetch(\"status\""), "a pagina se alimenta do /status");
}
