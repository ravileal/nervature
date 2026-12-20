//! Stream (SSE): produto separado das deliveries — sem banco, sem retry, sem replay.
//!
//! O que estes testes provam, em ordem de importância:
//! 1. publicar sem ninguém conectado é sucesso (202) e conta como descartado;
//! 2. uma conexão real recebe a mensagem ao vivo e o produtor vê a contagem de quem recebeu;
//! 3. o stdout de um `command` com `output_kind=stream` chega no tópico declarado, sem que a
//!    entrega deixe de ser `delivered` (o stream nunca muda o resultado da entrega).

use std::sync::Arc;
use std::time::Duration as StdDuration;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use axum::Router;
use chrono::Utc;
use futures_util::StreamExt;
use serde_json::Value;
use sqlx::SqlitePool;
use tower::ServiceExt;

use nervature::api::{router, AppState};
use nervature::cache::SubscriberCache;
use nervature::db;
use nervature::destinations::{DeliveryContext, Executor, ExecutorConfig};
use nervature::dispatcher;
use nervature::fila::FilaAviso;
use nervature::models::NewSubscriberRequest;
use nervature::stream::StreamHub;

async fn pool_temporario() -> (SqlitePool, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("criando diretorio temporario");
    let pool = db::init(dir.path().join("stream.db").to_str().unwrap())
        .await
        .expect("abrindo sqlite temporario");
    (pool, dir)
}

fn estado(pool: SqlitePool, stream: StreamHub) -> AppState {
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
        stream,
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

async fn post(app: Router, uri: &str, body: &str) -> (StatusCode, Value) {
    let request = Request::builder()
        .method("POST")
        .uri(uri)
        .header("content-type", "application/json")
        .body(Body::from(body.to_string()))
        .expect("request");
    let response = app.oneshot(request).await.expect("response");
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), 64 * 1024)
        .await
        .expect("body");
    let value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, value)
}

/// Sobe o router numa porta efêmera: SSE precisa de uma conexão de verdade, `oneshot` não serve.
async fn servidor(app: Router) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let endereco = listener.local_addr().expect("addr");
    tokio::spawn(async move {
        axum::serve(listener, app).await.expect("servindo");
    });
    format!("http://{endereco}")
}

/// Lê do SSE até o texto acumulado conter `needle` (ou estourar o prazo).
async fn ler_ate<S>(stream: &mut S, acumulado: &mut String, needle: &str) -> bool
where
    S: futures_util::Stream<Item = reqwest::Result<axum::body::Bytes>> + Unpin,
{
    let prazo = tokio::time::Instant::now() + StdDuration::from_secs(10);
    loop {
        if acumulado.contains(needle) {
            return true;
        }
        match tokio::time::timeout_at(prazo, stream.next()).await {
            Ok(Some(Ok(pedaço))) => acumulado.push_str(&String::from_utf8_lossy(&pedaço)),
            Ok(Some(Err(_))) | Ok(None) | Err(_) => return false,
        }
    }
}

#[tokio::test]
async fn publicar_sem_ninguem_escutando_e_sucesso_e_conta_como_descartado() {
    let (pool, _dir) = pool_temporario().await;
    let stream = StreamHub::new();
    let app = router(estado(pool, stream.clone()));

    let (status, body) = post(
        app,
        "/stream/anime.progress",
        r#"[{"ep":1,"stage":"download"},{"ep":1,"stage":"import"}]"#,
    )
    .await;

    assert_eq!(status, StatusCode::ACCEPTED);
    assert_eq!(body["published"], 2);
    assert_eq!(body["receivers"], 0);
    assert_eq!(body["dropped"], 2);

    let presenca = stream.presence();
    assert_eq!(presenca.published, 2);
    assert_eq!(presenca.dropped, 2);
    assert_eq!(presenca.connections, 0);
}

#[tokio::test]
async fn corpo_invalido_e_recusado_sem_publicar() {
    let (pool, _dir) = pool_temporario().await;
    let stream = StreamHub::new();
    let app = router(estado(pool, stream.clone()));

    for corpo in ["download ok", "42", "[null]", ""] {
        let (status, body) = post(app.clone(), "/stream/anime.progress", corpo).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "corpo {corpo:?}");
        assert!(body["error"].is_string(), "corpo {corpo:?}");
    }

    let (status, _) = post(app.clone(), "/stream/nao/vale", "{}").await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    assert_eq!(stream.presence().published, 0, "nada pode ter sido publicado");
}

#[tokio::test]
async fn conexao_real_recebe_a_mensagem_e_o_produtor_ve_quem_recebeu() {
    let (pool, _dir) = pool_temporario().await;
    let stream = StreamHub::new();
    let base = servidor(router(estado(pool, stream.clone()))).await;
    let cliente = reqwest::Client::new();

    let resposta = cliente
        .get(format!("{base}/stream?topic=anime.progress"))
        .send()
        .await
        .expect("abrindo o SSE");
    assert_eq!(resposta.status(), 200);
    assert_eq!(stream.presence().connections, 1);

    let mut corpo = String::new();
    let mut fluxo = resposta.bytes_stream();
    assert!(
        ler_ate(&mut fluxo, &mut corpo, "event: ready").await,
        "sem evento ready: {corpo}"
    );

    let (status, body) = post(
        router(estado(pool_temporario().await.0, StreamHub::new())),
        "/stream/anime%20progress",
        "{}",
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(
        body["error"].as_str().unwrap_or_default().contains("invalid topic"),
        "{body}"
    );

    let publicacao = cliente
        .post(format!("{base}/stream/anime.outro"))
        .header("content-type", "application/json")
        .body(r#"{"ep":7,"stage":"ignorar"}"#)
        .send()
        .await
        .expect("publicando fora do filtro");
    assert_eq!(publicacao.status(), 202);
    let fora: Value = publicacao.json().await.expect("json");
    assert_eq!(fora["receivers"], 0, "o filtro por tópico tem de valer");
    assert_eq!(fora["dropped"], 1);

    let publicacao = cliente
        .post(format!("{base}/stream/anime.progress"))
        .header("content-type", "application/json")
        .body(r#"{"ep":7,"stage":"download"}"#)
        .send()
        .await
        .expect("publicando");
    assert_eq!(publicacao.status(), 202);
    let json_publicacao: Value = publicacao.json().await.expect("json");
    assert_eq!(json_publicacao["receivers"], 1, "a conexão aberta tem de contar");
    assert_eq!(json_publicacao["dropped"], 0);

    assert!(
        ler_ate(&mut fluxo, &mut corpo, "event: message").await,
        "sem evento message: {corpo}"
    );
    assert!(corpo.contains("\"ep\":7"), "payload ausente: {corpo}");
    assert!(corpo.contains("\"topic\":\"anime.progress\""), "{corpo}");
}

#[tokio::test]
async fn stdout_de_command_com_output_stream_chega_ao_topico_declarado() {
    let (pool, dir) = pool_temporario().await;

    let script = dir.path().join("emit.sh");
    std::fs::write(
        &script,
        "#!/bin/sh\nprintf '[{\"ep\":1,\"stage\":\"download\"},{\"ep\":1,\"stage\":\"import\"}]'\n",
    )
    .expect("escrevendo script");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755))
            .expect("chmod");
    }

    let topic = db::create_topic(&pool, "anime.added", None)
        .await
        .expect("criando topic");
    db::create_subscriber(
        &pool,
        topic.id,
        &NewSubscriberRequest {
            name: "progress".to_string(),
            url: None,
            secret: None,
            max_attempts: Some(1),
            backoff_ms: None,
            kind: "command".to_string(),
            command: Some(script.to_string_lossy().to_string()),
            timeout_ms: Some(10_000),
            output_kind: Some("stream".to_string()),
            output_topic: Some("anime.progress".to_string()),
            outputs: None,
        
            docker: None,
        env: Vec::new(),
        data_dir: None,
},
    )
    .await
    .expect("criando subscriber");

    let stream = StreamHub::new();
    let mut assinante = stream.connect(vec!["anime.progress".to_string()]);

    let ctx = Arc::new(DeliveryContext {
        http: reqwest::Client::new(),
        executor: Executor::Local,
        config: ExecutorConfig {
            socket: String::new(),
            image: String::new(),
            network: String::new(),
            timeout_ms: 10_000,
            env: Vec::new(),
            peer_routes: String::new(),
            scripts: String::new(),
            bootstrap_dir: String::new(),
            stack_dir: String::new(),
            writable_root: String::new(),
            run_timeout_max_ms: 60_000,
            limits: std::sync::Arc::new(std::sync::RwLock::new(
                nervature::destinations::ExecutorLimits::default(),
            )),
        },
        stream: stream.clone(),
        group: None,
    });

    let (recarga_tx, recarga_rx) = tokio::sync::watch::channel(0u64);
    let (encerrar_tx, encerrar_rx) = tokio::sync::watch::channel(false);
    let pool_dispatcher = pool.clone();
    let cache = Arc::new(SubscriberCache::new());
    let cache_dispatcher = cache.clone();
    tokio::spawn(async move {
        let _keep_alive = (recarga_tx, encerrar_tx);
        dispatcher::run(
            pool_dispatcher,
            cache_dispatcher,
            ctx,
            recarga_rx,
            encerrar_rx,
            FilaAviso::nova(),
            1,
        )
        .await;
    });

    nervature::service::ingest_event(
        &pool,
        &cache,
        None,
        "anime.added",
        br#"{"title":"Test"}"#,
        None,
        None,
        "",
    )
    .await
    .expect("ingerindo event");

    let primeira = tokio::time::timeout(StdDuration::from_secs(20), assinante.rx.recv())
        .await
        .expect("primeira mensagem no prazo")
        .expect("mensagem");
    assert_eq!(primeira.topic, "anime.progress");
    assert_eq!(primeira.payload["stage"], "download");

    let segunda = tokio::time::timeout(StdDuration::from_secs(5), assinante.rx.recv())
        .await
        .expect("segunda mensagem no prazo")
        .expect("mensagem");
    assert_eq!(segunda.payload["stage"], "import");

    // A entrega continua sendo dela: o stream é efeito colateral, não resultado.
    let status: String = sqlx::query_scalar("SELECT status FROM deliveries")
        .fetch_one(&pool)
        .await
        .expect("status da delivery");
    assert_eq!(status, "delivered");
}
