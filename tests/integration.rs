use axum::body::Body;
use axum::http::{Request, StatusCode};
use axum::Router;
use chrono::{Duration, Utc};
use serde_json::{json, Value};
use sqlx::SqlitePool;
use std::sync::Arc;
use tower::ServiceExt;

use nervature::api::{router, AppState};
use nervature::cache::SubscriberCache;
use nervature::db;
use nervature::dispatcher::backoff_ms;
use nervature::models::NewSubscriberRequest;
use nervature::service;

const HOUR: u64 = 3_600_000;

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

async fn post_event(
    app: Router,
    uri: &str,
    header: &str,
    value: &str,
    body: &str,
) -> (StatusCode, Value) {
    let request = Request::builder()
        .method("POST")
        .uri(uri)
        .header("content-type", "application/json")
        .header(header, value)
        .body(Body::from(body.to_string()))
        .expect("request");
    let response = app.oneshot(request).await.expect("response");
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body");
    let value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, value)
}

async fn pool_temporario() -> (SqlitePool, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("criando diretorio temporario");
    let path = dir.path().join("test.db");
    let pool = db::init(path.to_str().unwrap())
        .await
        .expect("abrindo sqlite temporario");
    (pool, dir)
}

fn new_subscriber(name: &str, url: &str) -> NewSubscriberRequest {
    NewSubscriberRequest {
        name: name.to_string(),
        url: Some(url.to_string()),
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
}
}

async fn semear_topic_com_event(pool: &SqlitePool, topic: &str) -> i64 {
    let topic = db::create_topic(pool, topic, None)
        .await
        .expect("criando topic");
    db::create_subscriber(
        pool,
        topic.id,
        &new_subscriber("consumidor", "http://127.0.0.1:9001/"),
    )
    .await
    .expect("criando subscriber");
    let event = db::inserir_event(pool, topic.id, "{}", None, None)
        .await
        .expect("inserindo event");
    db::create_deliveries_para_event(pool, event.id, topic.id)
        .await
        .expect("criando deliveries");
    event.id
}

#[tokio::test]
async fn ingest_creates_uma_delivery_por_subscriber_active() {
    let (pool, _dir) = pool_temporario().await;
    db::create_topic(&pool, "onAddMedia", None)
        .await
        .expect("criando topic");
    db::create_subscriber(&pool, 1, &new_subscriber("ok", "http://127.0.0.1:9001/"))
        .await
        .expect("subscriber 1");
    db::create_subscriber(&pool, 1, &new_subscriber("also-ok", "http://127.0.0.1:9002/"))
        .await
        .expect("subscriber 2");
    db::create_subscriber(&pool, 1, &new_subscriber("inativo", "http://127.0.0.1:9003/"))
        .await
        .expect("subscriber 3");
    sqlx::query("UPDATE subscribers SET active = 0 WHERE name = 'inativo'")
        .execute(&pool)
        .await
        .expect("desativando subscriber");

    let cache = SubscriberCache::new();
    let accepted = service::ingest_event(
        &pool,
        &cache,
        None,
        "onAddMedia",
        br#"{"title":"oi"}"#,
        None,
        None,
        "",
    )
    .await
    .expect("ingerindo event");

    assert_eq!(accepted.deliveries_created, 2);
    assert!(!accepted.duplicado);

    let total = db::count(&pool, "SELECT COUNT(*) FROM deliveries")
        .await
        .expect("contando deliveries");
    assert_eq!(total, 2);
}

#[tokio::test]
async fn fetch_lote_fetches_o_vencido_e_leaves_delivering() {
    let (pool, _dir) = pool_temporario().await;
    semear_topic_com_event(&pool, "t").await;

    let lote = db::fetch_lote_deliveries(&pool).await.expect("pegando lote");
    assert_eq!(lote.len(), 1);
    assert_eq!(lote[0].status, "delivering");

    let repetido = db::fetch_lote_deliveries(&pool)
        .await
        .expect("segunda chamada");
    assert!(repetido.is_empty(), "delivery in voo not pode be fetches of new");
}

#[tokio::test]
async fn recover_delivering_returns_para_pending() {
    let (pool, _dir) = pool_temporario().await;
    semear_topic_com_event(&pool, "t").await;

    db::fetch_lote_deliveries(&pool).await.expect("pegando lote");
    let recovered = db::recover_delivering(&pool)
        .await
        .expect("recuperando deliveries");
    assert_eq!(recovered, 1);

    let deliveries = db::list_deliveries(&pool, None, None, 10)
        .await
        .expect("listando deliveries");
    assert_eq!(deliveries.len(), 1);
    assert_eq!(deliveries[0].status, "pending");
}

fn contar_backups(dir: &std::path::Path) -> usize {
    std::fs::read_dir(dir)
        .expect("lendo diretorio of backup")
        .filter_map(|e| e.ok())
        .filter(|e| {
            let name = e.file_name();
            let name = name.to_string_lossy();
            name.starts_with(nervature::backup::PREFIXO) && name.ends_with(".db")
        })
        .count()
}

#[tokio::test]
async fn backup_gera_file_readable_e_rotaciona() {
    let (pool, _dir) = pool_temporario().await;
    semear_topic_com_event(&pool, "t").await;

    let destination = tempfile::tempdir().expect("criando dir of backup");
    let (path, removed) = nervature::backup::backup_uma_vez(&pool, destination.path(), 3)
        .await
        .expect("gerando backup");
    assert!(path.exists(), "backup deve existir in {}", path.display());
    assert_eq!(removed, 0, "nada a rotacionar in primeiro backup");
    assert_eq!(contar_backups(destination.path()), 1);

    let copy = db::init(path.to_str().unwrap())
        .await
        .expect("abrindo o backup como sqlite");
    let topics = db::count(&copy, "SELECT COUNT(*) FROM topics")
        .await
        .expect("contando topics in backup");
    assert_eq!(topics, 1, "o backup deve conter os dados");

    for _ in 0..4 {
        tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
        nervature::backup::backup_uma_vez(&pool, destination.path(), 3)
            .await
            .expect("gerando backup");
    }

    assert_eq!(
        contar_backups(destination.path()),
        3,
        "a rotacao deve keep only as N copias mais recentes"
    );
}

#[test]
fn backup_e_retention_nao_disparam_no_mesmo_instante() {
    let backup = nervature::backup::ATRASO_INICIAL;
    let retention = nervature::retention::ATRASO_INICIAL;

    assert!(
        backup > std::time::Duration::ZERO,
        "o backup precisa defasar o primeiro tick para nao cair no boot"
    );
    assert!(
        retention > std::time::Duration::ZERO,
        "a retention precisa defasar o primeiro tick para nao cair no boot"
    );
    assert_ne!(
        backup, retention,
        "backup e retention nao podem coincidir nem no boot nem a cada 6 h"
    );
    let defasagem = backup.abs_diff(retention);
    assert!(
        defasagem >= std::time::Duration::from_secs(60),
        "a defasagem entre os loops precisa ser >= 60 s, veio {defasagem:?}"
    );
}

/// Tamanho do arquivo `-wal`; ausente conta como 0 (WAL truncado/removido).
fn tamanho_wal(path: &std::path::Path) -> u64 {
    std::fs::metadata(path).map(|m| m.len()).unwrap_or(0)
}

#[tokio::test]
async fn limpar_retention_so_faz_checkpoint_quando_remove() {
    let (pool, dir) = pool_temporario().await;
    let db_path = dir.path().join("test.db");
    let wal = std::path::PathBuf::from(format!("{}-wal", db_path.display()));

    // (a) INSERTs reais deixam frames no WAL. O pool fica ABERTO o teste inteiro: fechar o
    // ultimo pool faz o SQLite checkpointar sozinho no shutdown e falsearia a medicao.
    semear_topic_com_event(&pool, "t").await;
    let inicial = tamanho_wal(&wal);
    assert!(inicial > 0, "os INSERTs deveriam gerar conteudo no WAL");

    // (b) corte no passado distante: ha' deliveries novas, entao nada e' removido e o
    // checkpoint NAO pode rodar — o WAL tem' de continuar com o mesmo tamanho.
    let passado = db::formatar(Utc::now() - Duration::days(3650));
    let removidos = db::limpar_retention(&pool, &passado)
        .await
        .expect("retention no passado");
    assert_eq!(removidos, (0, 0, 0), "corte no passado nao remove nada");
    assert_eq!(
        tamanho_wal(&wal),
        inicial,
        "sem remocao o checkpoint nao pode truncar o WAL"
    );

    // (c) corte no futuro: remove deliveries, attempts e events orfaos. Como removeu, o
    // checkpoint roda e o TRUNCATE zera o arquivo `-wal`.
    let futuro = db::formatar(Utc::now() + Duration::days(3650));
    let (deliveries, attempts, events) = db::limpar_retention(&pool, &futuro)
        .await
        .expect("retention no futuro");
    assert!(
        deliveries + attempts + events > 0,
        "corte no futuro remove tudo"
    );
    assert_eq!(
        tamanho_wal(&wal),
        0,
        "com remocao o checkpoint TRUNCATE zera o WAL"
    );
}

#[tokio::test]
async fn x_idempotency_header_dedupes_via_english_spelling() {
    let (pool, _dir) = pool_temporario().await;
    db::create_topic(&pool, "orders", None)
        .await
        .expect("criando topic");
    let app = router(app_state(pool));

    let (s1, b1) = post_event(
        app.clone(),
        "/events/orders",
        "X-Idempotency",
        "key-1",
        r#"{"n":1}"#,
    )
    .await;
    let (s2, b2) = post_event(
        app,
        "/events/orders",
        "X-Idempotency",
        "key-1",
        r#"{"n":1}"#,
    )
    .await;

    assert_eq!(s1, StatusCode::ACCEPTED);
    assert_eq!(b1["duplicado"], json!(false));
    assert_eq!(s2, StatusCode::OK);
    assert_eq!(b2["duplicado"], json!(true));
}

#[test]
fn backoff_grows_e_respects_o_cap() {
    assert_eq!(backoff_ms(1_000, 1), 1_000);
    assert_eq!(backoff_ms(1_000, 2), 2_000);
    assert_eq!(backoff_ms(1_000, 3), 4_000);
    assert!(backoff_ms(1_000, 20) <= HOUR);
    assert_eq!(backoff_ms(30_000, 8), HOUR);
    assert_eq!(backoff_ms(30_000, 50), HOUR);
}
