use axum::body::Body;
use axum::http::{Request, StatusCode};
use axum::Router;
use serde_json::{json, Value};
use sqlx::SqlitePool;
use std::sync::Arc;
use tower::ServiceExt;

use webhook_bus::api::{router, AppState};
use webhook_bus::cache::SubscriberCache;
use webhook_bus::db;
use webhook_bus::routes::ConfigRotas;

/// Table of routes of_the tests: paths conferidos contra the webhook real of_the Sonarr
/// v4 (`episodeFile` not tem `seasonNumber`; season/episode vem of `episodes`).
const ROTAS: &str = r#"{
  "produtores": {
    "sonarr": {
      "seletor": "/eventType",
      "routes": {
        "Download":          ["media.imported"],
        "Grab":              ["episode.priority"],
        "SeriesAdd":         ["media.added"],
        "SeriesDelete":      ["series.removed", "cleanup"],
        "EpisodeFileDelete": ["file.removed"],
        "Rename":            ["file.renamed"]
      },
      "campos": {
        "event":      "/eventType",
        "title":      "/series/title",
        "series_id":   "/series/id",
        "tvdb_id":     "/series/tvdbId",
        "path":     "/episodeFile/path",
        "season":   "/episodes/0/seasonNumber",
        "episodes":   "/episodes/0/episodeNumber",
        "download_id": "/downloadId"
      }
    }
  },
  "default_topic": "not.classified"
}"#;

const PAYLOAD_DOWNLOAD: &str = r#"{
  "eventType": "Download",
  "series": {"id": 42, "title": "Test Hub", "tvdbId": 12345},
  "episodes": [{"seasonNumber": 1, "episodeNumber": 3}],
  "episodeFile": {"path": "/animes/Test Hub/S01And03.mkv"},
  "downloadId": "ABC123",
  "isUpgrade": false
}"#;

async fn pool_temporario() -> (SqlitePool, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("criando diretorio temporario");
    let pool = db::init(dir.path().join("ingest.db").to_str().unwrap())
        .await
        .expect("abrindo sqlite temporario");
    (pool, dir)
}

fn estado(pool: SqlitePool, routes: Option<&str>) -> AppState {
    let (recarga, _rx) = tokio::sync::watch::channel(0u64);
    AppState {
        pool,
        cache: Arc::new(SubscriberCache::new()),
        recarga,
        hmac_secret: None,
        routes: routes.map(|texto| Arc::new(serde_json::from_str::<ConfigRotas>(texto).expect("routes"))),
    }
}

async fn post_json(app: Router, uri: &str, body: &str) -> (StatusCode, Value) {
    let requisicao = Request::builder()
        .method("POST")
        .uri(uri)
        .header("content-type", "application/json")
        .body(Body::from(body.to_string()))
        .expect("requisicao");
    let resposta = app.oneshot(requisicao).await.expect("resposta");
    let status = resposta.status();
    let bytes = axum::body::to_bytes(resposta.into_body(), usize::MAX)
        .await
        .expect("body");
    let valor = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, valor)
}

async fn payloads(pool: &SqlitePool) -> Vec<Value> {
    let brutos: Vec<String> = sqlx::query_scalar("SELECT payload FROM events ORDER BY id")
        .fetch_all(pool)
        .await
        .expect("lendo events");
    brutos
        .into_iter()
        .map(|p| serde_json::from_str(&p).expect("payload json"))
        .collect()
}

#[tokio::test]
async fn payload_do_sonarr_vira_event_com_campos_mapeados() {
    let (pool, _dir) = pool_temporario().await;
    db::create_topic(&pool, "media.imported", None).await.unwrap();
    db::create_topic(&pool, "not.classified", None).await.unwrap();

    let app = router(estado(pool.clone(), Some(ROTAS)));
    let (status, resposta) = post_json(app, "/ingest", PAYLOAD_DOWNLOAD).await;

    assert_eq!(status, StatusCode::ACCEPTED);
    assert_eq!(resposta["topics"], json!(["media.imported"]));
    assert_eq!(resposta["event_ids"].as_array().unwrap().len(), 1);

    let events = payloads(&pool).await;
    assert_eq!(events.len(), 1, "a event by topic");
    let event = &events[0];
    assert_eq!(event["source"], json!("sonarr"));
    assert_eq!(event["event"], json!("Download"));
    assert_eq!(event["title"], json!("Test Hub"));
    assert_eq!(event["series_id"], json!(42));
    assert_eq!(event["tvdb_id"], json!(12345));
    assert_eq!(event["path"], json!("/animes/Test Hub/S01And03.mkv"));
    assert_eq!(event["season"], json!(1));
    assert_eq!(event["episodes"], json!(3));
    assert_eq!(event["download_id"], json!("ABC123"));
    // the body cru inteiro vai in_the event for dry_run the paths in producao
    assert_eq!(event["raw"]["eventType"], json!("Download"));
    assert_eq!(event["raw"]["series"]["title"], json!("Test Hub"));
}

#[tokio::test]
async fn uma_route_publica_um_event_por_topic_com_o_same_conteudo() {
    let (pool, _dir) = pool_temporario().await;
    db::create_topic(&pool, "series.removed", None).await.unwrap();
    db::create_topic(&pool, "cleanup", None).await.unwrap();

    let app = router(estado(pool.clone(), Some(ROTAS)));
    let (status, resposta) = post_json(
        app,
        "/ingest",
        r#"{"eventType":"SeriesDelete","series":{"id":7,"title":"Some Show","tvdbId":9}}"#,
    )
    .await;

    assert_eq!(status, StatusCode::ACCEPTED);
    assert_eq!(resposta["topics"], json!(["series.removed", "cleanup"]));
    assert_eq!(resposta["event_ids"].as_array().unwrap().len(), 2);

    let events = payloads(&pool).await;
    assert_eq!(events.len(), 2, "N topics -> N events");
    assert_eq!(events[0], events[1], "same conteudo nos two topics");
    assert_eq!(events[0]["event"], json!("SeriesDelete"));
    assert_eq!(events[0]["path"], json!(""), "campo missing vira string vazia");
}

#[tokio::test]
async fn event_desconhecido_cai_no_default_topic() {
    let (pool, _dir) = pool_temporario().await;
    db::create_topic(&pool, "not.classified", None).await.unwrap();

    let app = router(estado(pool.clone(), Some(ROTAS)));
    let (status, resposta) = post_json(app, "/ingest", r#"{"eventType":"Test"}"#).await;

    assert_eq!(status, StatusCode::ACCEPTED);
    assert_eq!(resposta["topics"], json!(["not.classified"]));
    assert_eq!(payloads(&pool).await.len(), 1);
}

#[tokio::test]
async fn sem_flag_de_routes_o_ingest_responde_404() {
    let (pool, _dir) = pool_temporario().await;
    let app = router(estado(pool, None));
    let (status, resposta) = post_json(app, "/ingest", PAYLOAD_DOWNLOAD).await;

    assert_eq!(status, StatusCode::NOT_FOUND);
    assert!(resposta["error"].as_str().unwrap().contains("--config"));
}

#[tokio::test]
async fn topic_not_found_nao_publica_parcial() {
    let (pool, _dir) = pool_temporario().await;
    db::create_topic(&pool, "series.removed", None).await.unwrap();
    // "cleanup" not exists: nada must ser publicado.

    let app = router(estado(pool.clone(), Some(ROTAS)));
    let (status, _) = post_json(app, "/ingest", r#"{"eventType":"SeriesDelete"}"#).await;

    assert_eq!(status, StatusCode::NOT_FOUND);
    assert!(payloads(&pool).await.is_empty());
}
