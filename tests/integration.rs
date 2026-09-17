use sqlx::SqlitePool;

use webhook_bus::cache::SubscriberCache;
use webhook_bus::db;
use webhook_bus::dispatcher::backoff_ms;
use webhook_bus::models::NewSubscriberRequest;
use webhook_bus::service;

const HORA: u64 = 3_600_000;

async fn pool_temporario() -> (SqlitePool, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("criando diretorio temporario");
    let path = dir.path().join("test.db");
    let pool = db::init(path.to_str().unwrap())
        .await
        .expect("abrindo sqlite temporario");
    (pool, dir)
}

fn novo_subscriber(name: &str, url: &str) -> NewSubscriberRequest {
    NewSubscriberRequest {
        name: name.to_string(),
        url: Some(url.to_string()),
        secret: None,
        max_attempts: None,
        backoff_ms: None,
        kind: "webhook".to_string(),
        command: None,
        timeout_ms: None,
    }
}

async fn semear_topic_com_event(pool: &SqlitePool, topic: &str) -> i64 {
    let topic = db::create_topic(pool, topic, None)
        .await
        .expect("criando topic");
    db::create_subscriber(
        pool,
        topic.id,
        &novo_subscriber("consumidor", "http://127.0.0.1:9001/"),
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
async fn ingest_cria_uma_delivery_por_subscriber_active() {
    let (pool, _dir) = pool_temporario().await;
    db::create_topic(&pool, "onAddMedia", None)
        .await
        .expect("criando topic");
    db::create_subscriber(&pool, 1, &novo_subscriber("ok", "http://127.0.0.1:9001/"))
        .await
        .expect("subscriber 1");
    db::create_subscriber(&pool, 1, &novo_subscriber("tambem-ok", "http://127.0.0.1:9002/"))
        .await
        .expect("subscriber 2");
    db::create_subscriber(&pool, 1, &novo_subscriber("inativo", "http://127.0.0.1:9003/"))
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
        br#"{"titulo":"oi"}"#,
        None,
        None,
        "",
    )
    .await
    .expect("ingerindo event");

    assert_eq!(accepted.deliveries_created, 2);
    assert!(!accepted.duplicado);

    let total = db::contar(&pool, "SELECT COUNT(*) FROM deliveries")
        .await
        .expect("contando deliveries");
    assert_eq!(total, 2);
}

#[tokio::test]
async fn pegar_lote_pega_o_vencido_e_deixa_delivering() {
    let (pool, _dir) = pool_temporario().await;
    semear_topic_com_event(&pool, "t").await;

    let lote = db::pegar_lote_deliveries(&pool).await.expect("pegando lote");
    assert_eq!(lote.len(), 1);
    assert_eq!(lote[0].status, "delivering");

    let repetido = db::pegar_lote_deliveries(&pool)
        .await
        .expect("segunda chamada");
    assert!(repetido.is_empty(), "delivery em voo nao pode ser pega de new");
}

#[tokio::test]
async fn recover_delivering_devolve_para_pending() {
    let (pool, _dir) = pool_temporario().await;
    semear_topic_com_event(&pool, "t").await;

    db::pegar_lote_deliveries(&pool).await.expect("pegando lote");
    let recuperadas = db::recover_delivering(&pool)
        .await
        .expect("recuperando deliveries");
    assert_eq!(recuperadas, 1);

    let deliveries = db::list_deliveries(&pool, None, None, 10)
        .await
        .expect("listando deliveries");
    assert_eq!(deliveries.len(), 1);
    assert_eq!(deliveries[0].status, "pending");
}

fn contar_backups(dir: &std::path::Path) -> usize {
    std::fs::read_dir(dir)
        .expect("lendo diretorio de backup")
        .filter_map(|e| e.ok())
        .filter(|e| {
            let name = e.file_name();
            let name = name.to_string_lossy();
            name.starts_with("bus-") && name.ends_with(".db")
        })
        .count()
}

#[tokio::test]
async fn backup_gera_file_legivel_e_rotaciona() {
    let (pool, _dir) = pool_temporario().await;
    semear_topic_com_event(&pool, "t").await;

    let destination = tempfile::tempdir().expect("criando dir de backup");
    let (path, removidos) = webhook_bus::backup::backup_uma_vez(&pool, destination.path(), 3)
        .await
        .expect("gerando backup");
    assert!(path.exists(), "backup deve existir em {}", path.display());
    assert_eq!(removidos, 0, "nada a rotacionar no primeiro backup");
    assert_eq!(contar_backups(destination.path()), 1);

    let copia = db::init(path.to_str().unwrap())
        .await
        .expect("abrindo o backup como sqlite");
    let topics = db::contar(&copia, "SELECT COUNT(*) FROM topics")
        .await
        .expect("contando topics no backup");
    assert_eq!(topics, 1, "o backup deve conter os dados");

    for _ in 0..4 {
        tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
        webhook_bus::backup::backup_uma_vez(&pool, destination.path(), 3)
            .await
            .expect("gerando backup");
    }

    assert_eq!(
        contar_backups(destination.path()),
        3,
        "a rotacao deve keep apenas as N copias mais recentes"
    );
}

#[test]
fn backoff_cresce_e_respeita_o_teto() {
    assert_eq!(backoff_ms(1_000, 1), 1_000);
    assert_eq!(backoff_ms(1_000, 2), 2_000);
    assert_eq!(backoff_ms(1_000, 3), 4_000);
    assert!(backoff_ms(1_000, 20) <= HORA);
    assert_eq!(backoff_ms(30_000, 8), HORA);
    assert_eq!(backoff_ms(30_000, 50), HORA);
}
