use axum::body::Body;
use axum::http::{Request, StatusCode};
use axum::Router;
use serde_json::{json, Value};
use sqlx::SqlitePool;
use std::sync::Arc;
use tower::ServiceExt;

use webhook_bus::api::{router, AppState};
use webhook_bus::cache::CacheAssinantes;
use webhook_bus::db;
use webhook_bus::rotas::ConfigRotas;

/// Tabela de rotas dos testes: paths conferidos contra o webhook real do Sonarr
/// v4 (`episodeFile` nao tem `seasonNumber`; temporada/episodio vem de `episodes`).
const ROTAS: &str = r#"{
  "produtores": {
    "sonarr": {
      "seletor": "/eventType",
      "rotas": {
        "Download":          ["midia.importada"],
        "Grab":              ["episodio.prioridade"],
        "SeriesAdd":         ["midia.adicionada"],
        "SeriesDelete":      ["serie.removida", "limpeza"],
        "EpisodeFileDelete": ["arquivo.removido"],
        "Rename":            ["arquivo.renomeado"]
      },
      "campos": {
        "evento":      "/eventType",
        "titulo":      "/series/title",
        "series_id":   "/series/id",
        "tvdb_id":     "/series/tvdbId",
        "caminho":     "/episodeFile/path",
        "temporada":   "/episodes/0/seasonNumber",
        "episodios":   "/episodes/0/episodeNumber",
        "download_id": "/downloadId"
      }
    }
  },
  "topico_padrao": "nao.classificado"
}"#;

const PAYLOAD_DOWNLOAD: &str = r#"{
  "eventType": "Download",
  "series": {"id": 42, "title": "Teste Hub", "tvdbId": 12345},
  "episodes": [{"seasonNumber": 1, "episodeNumber": 3}],
  "episodeFile": {"path": "/animes/Teste Hub/S01E03.mkv"},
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

fn estado(pool: SqlitePool, rotas: Option<&str>) -> AppState {
    let (recarga, _rx) = tokio::sync::watch::channel(0u64);
    AppState {
        pool,
        cache: Arc::new(CacheAssinantes::novo()),
        recarga,
        hmac_segredo: None,
        rotas: rotas.map(|texto| Arc::new(serde_json::from_str::<ConfigRotas>(texto).expect("rotas"))),
    }
}

async fn post_json(app: Router, uri: &str, corpo: &str) -> (StatusCode, Value) {
    let requisicao = Request::builder()
        .method("POST")
        .uri(uri)
        .header("content-type", "application/json")
        .body(Body::from(corpo.to_string()))
        .expect("requisicao");
    let resposta = app.oneshot(requisicao).await.expect("resposta");
    let status = resposta.status();
    let bytes = axum::body::to_bytes(resposta.into_body(), usize::MAX)
        .await
        .expect("corpo");
    let valor = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, valor)
}

async fn payloads(pool: &SqlitePool) -> Vec<Value> {
    let brutos: Vec<String> = sqlx::query_scalar("SELECT payload FROM eventos ORDER BY id")
        .fetch_all(pool)
        .await
        .expect("lendo eventos");
    brutos
        .into_iter()
        .map(|p| serde_json::from_str(&p).expect("payload json"))
        .collect()
}

#[tokio::test]
async fn payload_do_sonarr_vira_evento_com_campos_mapeados() {
    let (pool, _dir) = pool_temporario().await;
    db::criar_topico(&pool, "midia.importada", None).await.unwrap();
    db::criar_topico(&pool, "nao.classificado", None).await.unwrap();

    let app = router(estado(pool.clone(), Some(ROTAS)));
    let (status, resposta) = post_json(app, "/ingest", PAYLOAD_DOWNLOAD).await;

    assert_eq!(status, StatusCode::ACCEPTED);
    assert_eq!(resposta["topicos"], json!(["midia.importada"]));
    assert_eq!(resposta["evento_ids"].as_array().unwrap().len(), 1);

    let eventos = payloads(&pool).await;
    assert_eq!(eventos.len(), 1, "um evento por topico");
    let evento = &eventos[0];
    assert_eq!(evento["fonte"], json!("sonarr"));
    assert_eq!(evento["evento"], json!("Download"));
    assert_eq!(evento["titulo"], json!("Teste Hub"));
    assert_eq!(evento["series_id"], json!(42));
    assert_eq!(evento["tvdb_id"], json!(12345));
    assert_eq!(evento["caminho"], json!("/animes/Teste Hub/S01E03.mkv"));
    assert_eq!(evento["temporada"], json!(1));
    assert_eq!(evento["episodios"], json!(3));
    assert_eq!(evento["download_id"], json!("ABC123"));
    // o corpo cru inteiro vai no evento para conferir os paths em producao
    assert_eq!(evento["bruto"]["eventType"], json!("Download"));
    assert_eq!(evento["bruto"]["series"]["title"], json!("Teste Hub"));
}

#[tokio::test]
async fn uma_rota_publica_um_evento_por_topico_com_o_mesmo_conteudo() {
    let (pool, _dir) = pool_temporario().await;
    db::criar_topico(&pool, "serie.removida", None).await.unwrap();
    db::criar_topico(&pool, "limpeza", None).await.unwrap();

    let app = router(estado(pool.clone(), Some(ROTAS)));
    let (status, resposta) = post_json(
        app,
        "/ingest",
        r#"{"eventType":"SeriesDelete","series":{"id":7,"title":"Some Show","tvdbId":9}}"#,
    )
    .await;

    assert_eq!(status, StatusCode::ACCEPTED);
    assert_eq!(resposta["topicos"], json!(["serie.removida", "limpeza"]));
    assert_eq!(resposta["evento_ids"].as_array().unwrap().len(), 2);

    let eventos = payloads(&pool).await;
    assert_eq!(eventos.len(), 2, "N topicos -> N eventos");
    assert_eq!(eventos[0], eventos[1], "mesmo conteudo nos dois topicos");
    assert_eq!(eventos[0]["evento"], json!("SeriesDelete"));
    assert_eq!(eventos[0]["caminho"], json!(""), "campo ausente vira string vazia");
}

#[tokio::test]
async fn evento_desconhecido_cai_no_topico_padrao() {
    let (pool, _dir) = pool_temporario().await;
    db::criar_topico(&pool, "nao.classificado", None).await.unwrap();

    let app = router(estado(pool.clone(), Some(ROTAS)));
    let (status, resposta) = post_json(app, "/ingest", r#"{"eventType":"Test"}"#).await;

    assert_eq!(status, StatusCode::ACCEPTED);
    assert_eq!(resposta["topicos"], json!(["nao.classificado"]));
    assert_eq!(payloads(&pool).await.len(), 1);
}

#[tokio::test]
async fn sem_flag_de_rotas_o_ingest_responde_404() {
    let (pool, _dir) = pool_temporario().await;
    let app = router(estado(pool, None));
    let (status, resposta) = post_json(app, "/ingest", PAYLOAD_DOWNLOAD).await;

    assert_eq!(status, StatusCode::NOT_FOUND);
    assert!(resposta["erro"].as_str().unwrap().contains("--config"));
}

#[tokio::test]
async fn topico_inexistente_nao_publica_parcial() {
    let (pool, _dir) = pool_temporario().await;
    db::criar_topico(&pool, "serie.removida", None).await.unwrap();
    // "limpeza" nao existe: nada deve ser publicado.

    let app = router(estado(pool.clone(), Some(ROTAS)));
    let (status, _) = post_json(app, "/ingest", r#"{"eventType":"SeriesDelete"}"#).await;

    assert_eq!(status, StatusCode::NOT_FOUND);
    assert!(payloads(&pool).await.is_empty());
}
