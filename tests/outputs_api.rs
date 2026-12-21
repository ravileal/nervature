//! Outputs declarativos de um subscriber `kind=command`.
//!
//! O que estes testes provam, em ordem de importância:
//! 1. `outputs` com `event` + `stream` publica os DOIS: um event durável por item do stdout no
//!    tópico declarado e a mensagem ao vivo no stream;
//! 2. o event carrega o payload do item, os headers de origem e a idempotency key estável;
//! 3. o par legado `output_kind`/`output_topic` continua funcionando e é normalizado para `outputs`;
//! 4. um array de dois elementos gera DOIS events (não um event cujo payload é a lista);
//! 5. a validação do create recusa kind inválido, tópico inválido, duplicata, as duas formas
//!    juntas e `event` para tópico inexistente — e aceita lista vazia.

use std::sync::Arc;
use std::time::Duration as StdDuration;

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
use nervature::destinations::{DeliveryContext, Executor, ExecutorConfig};
use nervature::dispatcher;
use nervature::fila::FilaAviso;
use nervature::stream::StreamHub;

async fn pool_temporario() -> (SqlitePool, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("criando diretorio temporario");
    let pool = db::init(dir.path().join("outputs.db").to_str().unwrap())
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

async fn obter(app: Router, uri: &str) -> (StatusCode, Value) {
    let request = Request::builder()
        .method("GET")
        .uri(uri)
        .body(Body::empty())
        .expect("request");
    let response = app.oneshot(request).await.expect("response");
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), 64 * 1024)
        .await
        .expect("body");
    let value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, value)
}

/// Escreve um script executável que imprime `saida` no stdout.
fn script(dir: &tempfile::TempDir, saida: &str) -> String {
    let path = dir.path().join("emit.sh");
    std::fs::write(
        &path,
        format!("#!/bin/sh\nprintf '%s' '{saida}'\n"),
    )
    .expect("escrevendo script");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755))
            .expect("chmod");
    }
    path.to_string_lossy().to_string()
}

fn ctx(stream: &StreamHub) -> Arc<DeliveryContext> {
    Arc::new(DeliveryContext {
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
    })
}

async fn subir_dispatcher(
    pool: SqlitePool,
    cache: Arc<SubscriberCache>,
    ctx: Arc<DeliveryContext>,
) {
    let (recarga_tx, recarga_rx) = tokio::sync::watch::channel(0u64);
    let (encerrar_tx, encerrar_rx) = tokio::sync::watch::channel(false);
    tokio::spawn(async move {
        let _keep_alive = (recarga_tx, encerrar_tx);
        dispatcher::run(
            pool,
            cache,
            ctx,
            recarga_rx,
            encerrar_rx,
            FilaAviso::nova(),
            1,
        )
        .await;
    });
}

/// Um event como o teste precisa vê-lo.
#[derive(Debug, Clone, sqlx::FromRow)]
struct EventoGravado {
    payload: String,
    headers: Option<String>,
    idempotency_key: Option<String>,
}

/// Espera até haver `minimo` events no tópico (o dispatcher publica depois do `delivered`).
async fn esperar_events(pool: &SqlitePool, topic: &str, minimo: usize) -> Vec<EventoGravado> {
    let prazo = tokio::time::Instant::now() + StdDuration::from_secs(20);
    loop {
        let eventos = sqlx::query_as::<_, EventoGravado>(
            "SELECT e.payload, e.headers, e.idempotency_key \
               FROM events e JOIN topics t ON t.id = e.topic_id \
              WHERE t.name = ? ORDER BY e.id",
        )
        .bind(topic)
        .fetch_all(pool)
        .await
        .expect("consultando events");
        if eventos.len() >= minimo || tokio::time::Instant::now() >= prazo {
            return eventos;
        }
        tokio::time::sleep(StdDuration::from_millis(100)).await;
    }
}

/// Ingesta um event de origem no tópico A e devolve o id aceito.
async fn ingerir(
    pool: &SqlitePool,
    cache: &SubscriberCache,
    topic: &str,
    body: &str,
) -> i64 {
    nervature::service::ingest_event(pool, cache, None, topic, body.as_bytes(), None, None, "")
        .await
        .expect("ingerindo event de origem")
        .id
}

async fn criar_topic(pool: &SqlitePool, name: &str) -> i64 {
    db::create_topic(pool, name, None)
        .await
        .expect("criando topic")
        .id
}

/// Corpo de create de um subscriber `command` com a lista `outputs`.
fn corpo_com_outputs(name: &str, command: &str, outputs: Value) -> String {
    json!({
        "name": name,
        "kind": "command",
        "command": command,
        "timeout_ms": 10_000,
        "outputs": outputs,
    })
    .to_string()
}

#[tokio::test]
async fn outputs_event_e_stream_publicam_os_dois() {
    let (pool, dir) = pool_temporario().await;
    let stream = StreamHub::new();
    let app = router(estado(pool.clone(), stream.clone()));

    criar_topic(&pool, "origem").await;
    criar_topic(&pool, "duravel").await;

    let comando = script(&dir, r#"{"ep":1,"stage":"download"}"#);
    let (status, body) = post(
        app,
        "/topics/origem/subscribers",
        &corpo_com_outputs(
            "publisher",
            &comando,
            json!([
                {"kind": "event", "topic": "duravel"},
                {"kind": "stream", "topic": "anime.progress"}
            ]),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    assert_eq!(body["outputs"].as_array().map(Vec::len), Some(2), "{body}");
    assert!(body["output_kind"].is_null(), "normalizado: {body}");
    let subscriber_id = body["id"].as_i64().expect("id");

    let mut assinante = stream.connect(vec!["anime.progress".to_string()]);
    subir_dispatcher(pool.clone(), Arc::new(SubscriberCache::new()), ctx(&stream)).await;

    let cache = SubscriberCache::new();
    let origem = ingerir(&pool, &cache, "origem", r#"{"title":"Test"}"#).await;

    let mensagem = tokio::time::timeout(StdDuration::from_secs(20), assinante.rx.recv())
        .await
        .expect("mensagem no prazo")
        .expect("mensagem");
    assert_eq!(mensagem.topic, "anime.progress");
    assert_eq!(mensagem.payload["stage"], "download");

    let eventos = esperar_events(&pool, "duravel", 1).await;
    assert_eq!(eventos.len(), 1, "um objeto = um event: {eventos:?}");
    let evento = &eventos[0];
    assert_eq!(
        serde_json::from_str::<Value>(&evento.payload).expect("payload json"),
        json!({"ep": 1, "stage": "download"}),
        "o payload é o ITEM, não a lista"
    );
    assert_eq!(
        evento.idempotency_key.as_deref(),
        Some(format!("cmd:{subscriber_id}:{origem}:duravel:0").as_str())
    );

    let headers: Value =
        serde_json::from_str(evento.headers.as_deref().expect("headers")).expect("headers json");
    assert_eq!(headers["origin"], "command");
    assert_eq!(headers["subscriber"], "publisher");
    assert_eq!(headers["source_event_id"], origem);

    // A entrega original segue `delivered`: output é efeito colateral, não resultado.
    let status_delivery: String = sqlx::query_scalar("SELECT status FROM deliveries")
        .fetch_one(&pool)
        .await
        .expect("status da delivery");
    assert_eq!(status_delivery, "delivered");
}

/// Dois sinks `event` no MESMO subscriber: cada tópico recebe o event. A chave carrega o tópico de
/// destino justamente para que o segundo sink não seja confundido com replay do primeiro.
#[tokio::test]
async fn dois_sinks_event_publicam_nos_dois_topicos() {
    let (pool, dir) = pool_temporario().await;
    let stream = StreamHub::new();
    let app = router(estado(pool.clone(), stream.clone()));

    criar_topic(&pool, "origem").await;
    criar_topic(&pool, "duravel_a").await;
    criar_topic(&pool, "duravel_b").await;

    let comando = script(&dir, r#"{"ep":1}"#);
    let (status, body) = post(
        app,
        "/topics/origem/subscribers",
        &corpo_com_outputs(
            "fanout",
            &comando,
            json!([
                {"kind": "event", "topic": "duravel_a"},
                {"kind": "event", "topic": "duravel_b"}
            ]),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let subscriber_id = body["id"].as_i64().expect("id");

    subir_dispatcher(pool.clone(), Arc::new(SubscriberCache::new()), ctx(&stream)).await;
    let origem = ingerir(&pool, &SubscriberCache::new(), "origem", r#"{"x":9}"#).await;

    for topico in ["duravel_a", "duravel_b"] {
        let eventos = esperar_events(&pool, topico, 1).await;
        assert_eq!(
            eventos.len(),
            1,
            "tópico {topico} devia receber o event: {eventos:?}"
        );
        assert_eq!(
            serde_json::from_str::<Value>(&eventos[0].payload).expect("payload json"),
            json!({"ep": 1})
        );
        assert_eq!(
            eventos[0].idempotency_key.as_deref(),
            Some(format!("cmd:{subscriber_id}:{origem}:{topico}:0").as_str())
        );
    }
}

#[tokio::test]
async fn array_de_dois_gera_dois_events_e_duas_mensagens() {
    let (pool, dir) = pool_temporario().await;
    let stream = StreamHub::new();
    let app = router(estado(pool.clone(), stream.clone()));

    criar_topic(&pool, "origem").await;
    criar_topic(&pool, "duravel").await;

    let comando = script(&dir, r#"[{"ep":1},{"ep":2}]"#);
    let (status, body) = post(
        app,
        "/topics/origem/subscribers",
        &corpo_com_outputs(
            "publisher",
            &comando,
            json!([
                {"kind": "stream", "topic": "anime.progress"},
                {"kind": "event", "topic": "duravel"}
            ]),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");

    let mut assinante = stream.connect(vec!["anime.progress".to_string()]);
    subir_dispatcher(pool.clone(), Arc::new(SubscriberCache::new()), ctx(&stream)).await;
    ingerir(&pool, &SubscriberCache::new(), "origem", r#"{"title":"Test"}"#).await;

    let primeira = tokio::time::timeout(StdDuration::from_secs(20), assinante.rx.recv())
        .await
        .expect("1a mensagem no prazo")
        .expect("mensagem");
    let segunda = tokio::time::timeout(StdDuration::from_secs(5), assinante.rx.recv())
        .await
        .expect("2a mensagem no prazo")
        .expect("mensagem");
    assert_eq!(primeira.payload["ep"], 1);
    assert_eq!(segunda.payload["ep"], 2);

    let eventos = esperar_events(&pool, "duravel", 2).await;
    assert_eq!(eventos.len(), 2, "um event por elemento: {eventos:?}");
    let payloads: Vec<Value> = eventos
        .iter()
        .map(|e| serde_json::from_str(&e.payload).expect("payload json"))
        .collect();
    assert_eq!(payloads, vec![json!({"ep": 1}), json!({"ep": 2})]);
    let chaves: Vec<&str> = eventos
        .iter()
        .map(|e| e.idempotency_key.as_deref().unwrap_or_default())
        .collect();
    assert!(chaves[0].ends_with(":0"), "{chaves:?}");
    assert!(chaves[1].ends_with(":1"), "{chaves:?}");
}

#[tokio::test]
async fn par_legado_continua_funcionando_e_e_normalizado() {
    let (pool, dir) = pool_temporario().await;
    let stream = StreamHub::new();
    let app = router(estado(pool.clone(), stream.clone()));

    criar_topic(&pool, "origem").await;
    let comando = script(&dir, r#"{"ep":7,"stage":"download"}"#);
    let corpo = json!({
        "name": "legado",
        "kind": "command",
        "command": comando,
        "timeout_ms": 10_000,
        "output_kind": "stream",
        "output_topic": "anime.progress",
    })
    .to_string();
    let (status, body) = post(app, "/topics/origem/subscribers", &corpo).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    assert_eq!(
        body["outputs"],
        json!([{"kind": "stream", "topic": "anime.progress"}]),
        "o par legado tem de aparecer normalizado: {body}"
    );

    let mut assinante = stream.connect(vec!["anime.progress".to_string()]);
    subir_dispatcher(pool.clone(), Arc::new(SubscriberCache::new()), ctx(&stream)).await;
    ingerir(&pool, &SubscriberCache::new(), "origem", r#"{"title":"Test"}"#).await;

    let mensagem = tokio::time::timeout(StdDuration::from_secs(20), assinante.rx.recv())
        .await
        .expect("mensagem no prazo")
        .expect("mensagem");
    assert_eq!(mensagem.payload["ep"], 7);

    let outputs: Option<String> = sqlx::query_scalar("SELECT outputs FROM subscribers")
        .fetch_one(&pool)
        .await
        .expect("outputs gravado");
    assert_eq!(
        outputs.as_deref(),
        Some(r#"[{"kind":"stream","topic":"anime.progress"}]"#)
    );
}

#[tokio::test]
async fn create_recusa_outputs_invalidos() {
    let (pool, _dir) = pool_temporario().await;
    let app = router(estado(pool.clone(), StreamHub::new()));

    criar_topic(&pool, "origem").await;
    criar_topic(&pool, "duravel").await;

    let casos = [
        (
            corpo_com_outputs("a", "x", json!([{"kind": "queue", "topic": "duravel"}])),
            "kind invalid",
        ),
        (
            corpo_com_outputs("a", "x", json!([{"kind": "stream", "topic": "com barra/"}])),
            "topic invalid",
        ),
        (
            corpo_com_outputs(
                "a",
                "x",
                json!([
                    {"kind": "event", "topic": "duravel"},
                    {"kind": "event", "topic": "duravel"}
                ]),
            ),
            "duplicated",
        ),
        (
            json!({
                "name": "a", "kind": "command", "command": "x",
                "outputs": [{"kind": "stream", "topic": "s"}],
                "output_kind": "stream", "output_topic": "s",
            })
            .to_string(),
            "cannot be declared together",
        ),
        (
            corpo_com_outputs("a", "x", json!([{"kind": "event", "topic": "nao_existe"}])),
            "does not exist",
        ),
    ];

    for (corpo, esperado) in casos {
        let (status, body) = post(app.clone(), "/topics/origem/subscribers", &corpo).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{corpo} -> {body}");
        let erro = body["error"].as_str().unwrap_or_default();
        assert!(erro.contains(esperado), "{corpo} -> {erro}");
    }

    // Lista vazia = ausente, não é erro.
    let (status, body) = post(
        app,
        "/topics/origem/subscribers",
        &corpo_com_outputs("vazio", "x", json!([])),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let outputs: Option<String> = sqlx::query_scalar("SELECT outputs FROM subscribers")
        .fetch_one(&pool)
        .await
        .expect("outputs");
    assert!(outputs.is_none(), "lista vazia tem de gravar NULL: {outputs:?}");
}

/// Replay: a mesma entrega processada duas vezes não duplica o event publicado.
#[tokio::test]
async fn idempotency_key_impede_duplicata_no_replay() {
    let (pool, dir) = pool_temporario().await;
    let stream = StreamHub::new();
    let app = router(estado(pool.clone(), stream.clone()));

    criar_topic(&pool, "origem").await;
    criar_topic(&pool, "duravel").await;
    let comando = script(&dir, r#"{"a":1}"#);
    let (status, body) = post(
        app,
        "/topics/origem/subscribers",
        &corpo_com_outputs(
            "publisher",
            &comando,
            json!([{"kind": "event", "topic": "duravel"}]),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let subscriber_id = body["id"].as_i64().expect("id");

    subir_dispatcher(pool.clone(), Arc::new(SubscriberCache::new()), ctx(&stream)).await;
    let origem = ingerir(&pool, &SubscriberCache::new(), "origem", r#"{"x":9}"#).await;

    let eventos = esperar_events(&pool, "duravel", 1).await;
    assert_eq!(eventos.len(), 1, "{eventos:?}");
    let chave = eventos[0].idempotency_key.clone().expect("chave");
    assert_eq!(chave, format!("cmd:{subscriber_id}:{origem}:duravel:0"));

    // Mesmo event de origem e mesmo índice: a chave é a mesma, então um segundo ingest com ela
    // (o que um retry da entrega faria) devolve `duplicado` e não cria linha nova.
    let aceito = nervature::service::ingest_event(
        &pool,
        &SubscriberCache::new(),
        None,
        "duravel",
        &serde_json::to_vec(&json!({"a": 1})).unwrap(),
        None,
        Some(&chave),
        "",
    )
    .await
    .expect("replay");
    assert!(aceito.duplicado, "replay não pode criar event novo");
    let total: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM events e JOIN topics t ON t.id = e.topic_id WHERE t.name='duravel'",
    )
    .fetch_one(&pool)
    .await
    .expect("count");
    assert_eq!(total, 1);
}

#[tokio::test]
async fn subscriber_com_data_dir_faz_round_trip_e_relativo_e_400() {
    let (pool, _dir) = pool_temporario().await;
    let app = router(estado(pool.clone(), StreamHub::new()));
    criar_topic(&pool, "origem").await;

    let (status, body) = post(
        app.clone(),
        "/topics/origem/subscribers",
        &json!({
            "name": "stateful",
            "kind": "command",
            "command": "stateful.sh",
            "data_dir": "/srv/hub-data",
        })
        .to_string(),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    assert_eq!(body["data_dir"], json!("/srv/hub-data"), "{body}");

    let (status, topics) = obter(app.clone(), "/topics").await;
    assert_eq!(status, StatusCode::OK, "{topics}");
    let subscriber = &topics.as_array().expect("topics")[0]["subscribers"][0];
    assert_eq!(subscriber["data_dir"], json!("/srv/hub-data"), "{topics}");

    let (status, body) = post(
        app,
        "/topics/origem/subscribers",
        &json!({
            "name": "relativo",
            "kind": "command",
            "command": "stateful.sh",
            "data_dir": "relative/path",
        })
        .to_string(),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert!(body["error"].as_str().expect("error").contains("data_dir"), "{body}");
}
