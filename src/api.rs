use axum::body::Bytes;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{Html, IntoResponse};
use axum::routing::{get, post};
use axum::{Json, Router};
use chrono::{DateTime, Utc};
use serde::Deserialize;
use serde::Serialize;
use crate::trace;
use serde_json::{json, Map, Value};
use sqlx::SqlitePool;
use std::sync::Arc;
use tokio::sync::watch;
use tracing::error;

use crate::cache::SubscriberCache;
use crate::db;
use crate::ingest::{self, ErrorIngest};
use crate::models::{NewSubscriberRequest, NewTipoRequest};
use crate::routes::EventsConfig;
use crate::service::{self, ErrorIngestao};

#[derive(Clone)]
pub struct AppState {
    pub pool: SqlitePool,
    pub cache: Arc<SubscriberCache>,
    pub recarga: watch::Sender<u64>,
    pub hmac_secret: Option<Arc<String>>,
    pub routes: Option<Arc<EventsConfig>>,
    /// Fila em memória: o `/ingest` avisa por aqui que entrou trabalho, e o dispatcher acorda na
    /// hora em vez de esperar o próximo tick de polling. Ver `src/fila.rs` para o desenho.
    pub fila: crate::fila::FilaAviso,
    /// Cliente dos probes do dashboard (`GET /status`). Timeout curto, sem redirect: ver
    /// `src/dashboard.rs`.
    pub http: reqwest::Client,
    /// Quando este processo subiu — o dashboard mostra o uptime.
    pub started: DateTime<Utc>,
}

impl AppState {
    fn sinalizar_recarga(&self) {
        let atual = *self.recarga.borrow();
        let _ = self.recarga.send(atual.wrapping_add(1));
    }
}

pub fn router(state: AppState) -> Router {
    Router::new()
        .route("/", get(dashboard))
        .route("/status", get(status))
        .route("/health", get(health))
        .route("/metrics", get(metrics))
        .route("/topics", post(create_topic).get(list_topics))
        .route("/topics/{topic}/subscribers", post(create_subscriber))
        .route("/events/{topic}", post(receber_event))
        .route("/ingest", post(ingest))
        .route("/deliveries", get(list_deliveries))
        .route("/deliveries/{id}/retry", post(retry_delivery))
        .route("/deliveries/retry-falhas", post(post_retry_falhas))
        .route("/proxied", get(list_proxied))
        .route("/trace", get(get_trace))
        // Atividades agendadas: o router delas tem o mesmo `AppState`, entao o merge acontece
        // antes do `with_state` (que fecha o estado de todos os routers de uma vez).
        .merge(crate::api_activities::router())
        .with_state(state)
}

fn error_internal(error: &dyn std::fmt::Display) -> (StatusCode, Json<Value>) {
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        Json(json!({ "error": error.to_string() })),
    )
}

fn json_status<T: Serialize>(status: StatusCode, value: &T) -> (StatusCode, Json<Value>) {
    match serde_json::to_value(value) {
        Ok(value) => (status, Json(value)),
        Err(e) => {
            error!("failure to serializar response: {}", e);
            error_internal(&e)
        }
    }
}

async fn health() -> impl IntoResponse {
    Json(json!({ "ok": true, "version": env!("CARGO_PKG_VERSION") }))
}

/// A pagina do dashboard (HTML unico, sem build de front). O JS dela chama `/status`.
async fn dashboard() -> impl IntoResponse {
    (
        [(axum::http::header::CACHE_CONTROL, "no-store")],
        Html(crate::dashboard::HTML),
    )
}

/// Estado dos pontos de conexao do hub: topics/subscribers + probe de cada destino AGORA.
async fn status(State(state): State<AppState>) -> impl IntoResponse {
    match crate::dashboard::status(
        &state.pool,
        &state.http,
        state.started,
        env!("CARGO_PKG_VERSION"),
    )
    .await
    {
        Ok(value) => (StatusCode::OK, Json(value)),
        Err(e) => {
            error!("falha ao montar /status: {e}");
            error_internal(&e)
        }
    }
}

async fn metrics(State(state): State<AppState>) -> impl IntoResponse {
    match coletar_metrics(&state.pool).await {
        Ok(value) => (StatusCode::OK, Json(value)),
        Err(e) => {
            error!("failure to coletar metrics: {}", e);
            error_internal(&e)
        }
    }
}

async fn coletar_metrics(pool: &SqlitePool) -> anyhow::Result<Value> {
    let events_total = db::count(pool, "SELECT COUNT(*) FROM events").await?;
    let attempts_total = db::count(pool, "SELECT COUNT(*) FROM attempts").await?;
    let topics = db::count(pool, "SELECT COUNT(*) FROM topics").await?;
    let subscribers = db::count(pool, "SELECT COUNT(*) FROM subscribers").await?;

    let mut deliveries = Map::new();
    for (status, total) in db::deliveries_por_status(pool).await? {
        deliveries.insert(status, json!(total));
    }

    let mut proxied = Map::new();
    for (destino, total) in db::proxied_por_destino(pool).await? {
        proxied.insert(destino, json!(total));
    }
    let proxied_total = db::count(pool, "SELECT COUNT(*) FROM proxied_requests").await?;

    Ok(json!({
        "events_total": events_total,
        "deliveries": Value::Object(deliveries),
        "attempts_total": attempts_total,
        "topics": topics,
        "subscribers": subscribers,
        "proxied_total": proxied_total,
        "proxied": Value::Object(proxied),
    }))
}

async fn create_topic(
    State(state): State<AppState>,
    Json(req): Json<NewTipoRequest>,
) -> impl IntoResponse {
    let name = req.name.trim().to_string();
    if name.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "name obrigatorio" })),
        );
    }

    match db::create_topic(&state.pool, &name, req.description.as_deref()).await {
        Ok(topic) => {
            state.sinalizar_recarga();
            json_status(StatusCode::CREATED, &topic)
        }
        Err(e) => error_internal(&e),
    }
}

async fn list_topics(State(state): State<AppState>) -> impl IntoResponse {
    match db::list_topics(&state.pool).await {
        Ok(topics) => json_status(StatusCode::OK, &topics),
        Err(e) => error_internal(&e),
    }
}

async fn create_subscriber(
    State(state): State<AppState>,
    Path(topic): Path<String>,
    Json(req): Json<NewSubscriberRequest>,
) -> impl IntoResponse {
    let topic = match db::find_topic_por_name(&state.pool, &topic).await {
        Ok(Some(t)) => t,
        Ok(None) => {
            return (
                StatusCode::NOT_FOUND,
                Json(json!({ "error": "topic not_found" })),
            )
        }
        Err(e) => return error_internal(&e),
    };

    if let Err(mensagem) = validar_destination(&req) {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": mensagem })),
        );
    }

    match db::create_subscriber(&state.pool, topic.id, &req).await {
        Ok(subscriber) => {
            state.sinalizar_recarga();
            (
                StatusCode::CREATED,
                Json(json!({
                    "id": subscriber.id,
                    "topic_id": subscriber.topic_id,
                    "name": subscriber.name,
                    "url": subscriber.url,
                    "active": subscriber.active,
                    "max_attempts": subscriber.max_attempts,
                    "backoff_ms": subscriber.backoff_ms,
                    "kind": subscriber.kind,
                    "command": subscriber.command,
                    "timeout_ms": subscriber.timeout_ms,
                })),
            )
        }
        Err(e) => error_internal(&e),
    }
}

fn validar_destination(req: &NewSubscriberRequest) -> Result<(), String> {
    match req.kind.trim() {
        "webhook" => {
            let url = req.url.as_deref().map(str::trim).unwrap_or_default();
            if url.is_empty() {
                Err("url obrigatoria para kind=webhook".to_string())
            } else {
                Ok(())
            }
        }
        "command" => {
            let command = req.command.as_deref().map(str::trim).unwrap_or_default();
            if command.is_empty() {
                Err("command obrigatorio para kind=command".to_string())
            } else {
                Ok(())
            }
        }
        _ => Err("kind invalid: use 'webhook' or 'command'".to_string()),
    }
}

async fn receber_event(
    State(state): State<AppState>,
    Path(topic): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> impl IntoResponse {
    let signature = headers
        .get("X-Signature")
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default()
        .to_string();
    let key = idempotency_key(&headers);
    let headers = serializar_headers(&headers);

    let result = service::ingest_event(
        &state.pool,
        &state.cache,
        state.hmac_secret.as_deref().map(|s| s.as_str()),
        &topic,
        &body,
        headers.as_deref(),
        key.as_deref(),
        &signature,
    )
    .await;

    match result {
        Ok(accepted) if accepted.duplicado => json_status(StatusCode::OK, &accepted),
        Ok(accepted) => {
            // FILA EM MEMÓRIA: avisa o dispatcher que entrou trabalho, para ele entregar JÁ em vez
            // de esperar o próximo tick de polling. O evento já está gravado no SQLite (durável);
            // este aviso é só latência.
            //
            // O aviso vem DEPOIS do commit de propósito: avisar antes seria anunciar trabalho que
            // ainda não existe no banco, e o worker acordaria para não achar nada.
            state.fila.acordar();
            json_status(StatusCode::ACCEPTED, &accepted)
        }
        Err(ErrorIngestao::InvalidSignature) => (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "error": "signature invalid" })),
        ),
        Err(ErrorIngestao::TopicNotFound) => (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": "topic not_found" })),
        ),
        Err(ErrorIngestao::Internal(e)) => {
            error!("failure to ingest event: {}", e);
            error_internal(&e)
        }
    }
}

#[derive(Debug, Deserialize)]
struct ParamsIngest {
    origem: Option<String>,
}

async fn ingest(
    State(state): State<AppState>,
    Query(params): Query<ParamsIngest>,
    body: Bytes,
) -> impl IntoResponse {
    match ingest::process(
        &state.pool,
        &state.cache,
        state.routes.as_deref(),
        params.origem.as_deref(),
        &body,
    )
    .await
    {
        Ok(response) => json_status(StatusCode::ACCEPTED, &response),
        Err(ErrorIngest::Disabled) => (
            StatusCode::NOT_FOUND,
            Json(json!({
                "error": "routing disabled: suba o hub with --config <file.json>"
            })),
        ),
        Err(ErrorIngest::JsonInvalido(e)) => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": format!("body not and JSON valido: {e}") })),
        ),
        Err(ErrorIngest::SemProdutores) => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "table of routes without producers" })),
        ),
        Err(ErrorIngest::ProdutorDesconhecido(name)) => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": format!("producer unknown: {name}") })),
        ),
        Err(ErrorIngest::ProdutorAmbiguo) => (
            StatusCode::BAD_REQUEST,
            Json(json!({
                "error": "table with varios producers: informe ?origem=<name>"
            })),
        ),
        Err(ErrorIngest::SemTopicoPadrao) => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "nada casou and default_topic empty in config" })),
        ),
        Err(ErrorIngest::TopicNotFound(topic)) => (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": format!("topic not_found: {topic}") })),
        ),
        Err(ErrorIngest::Internal(e)) => {
            error!("failure in /ingest: {}", e);
            error_internal(&e)
        }
    }
}

/// Reads the idempotency key from the request headers, preferring the English
/// spelling (`X-Idempotency`) and falling back to the legacy Portuguese alias
/// (`X-Idempotencia`). Values are trimmed; empty or missing candidates yield `None`.
fn idempotency_key(headers: &HeaderMap) -> Option<String> {
    ["X-Idempotency", "X-Idempotencia"]
        .iter()
        .find_map(|name| {
            headers
                .get(*name)
                .and_then(|v| v.to_str().ok())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(|s| s.to_string())
        })
}

fn serializar_headers(headers: &HeaderMap) -> Option<String> {
    if headers.is_empty() {
        return None;
    }
    let mut mapa = Map::new();
    for (name, value) in headers.iter() {
        if let Ok(text) = value.to_str() {
            mapa.insert(name.as_str().to_string(), json!(text));
        }
    }
    serde_json::to_string(&mapa).ok()
}

#[derive(Debug, Deserialize)]
struct FiltroEntregas {
    status: Option<String>,
    topic: Option<String>,
    limite: Option<i64>,
}

async fn list_deliveries(
    State(state): State<AppState>,
    Query(filtro): Query<FiltroEntregas>,
) -> impl IntoResponse {
    let limite = filtro.limite.unwrap_or(50).clamp(1, 1000);
    match db::list_deliveries(
        &state.pool,
        filtro.status.as_deref(),
        filtro.topic.as_deref(),
        limite,
    )
    .await
    {
        Ok(deliveries) => json_status(StatusCode::OK, &deliveries),
        Err(e) => error_internal(&e),
    }
}

#[derive(Debug, Deserialize)]
struct FiltroProxied {
    source: Option<String>,
    destination: Option<String>,
    limite: Option<i64>,
}

/// E4 — a visao "de onde veio e para onde vai": as transacoes interceptadas, mais recentes
/// primeiro, com filtro por origem e destino. So' metadados.
async fn list_proxied(
    State(state): State<AppState>,
    Query(filtro): Query<FiltroProxied>,
) -> impl IntoResponse {
    let limite = filtro.limite.unwrap_or(100).clamp(1, 1000);
    match db::list_proxied(
        &state.pool,
        filtro.source.as_deref(),
        filtro.destination.as_deref(),
        limite,
    )
    .await
    {
        Ok(itens) => json_status(StatusCode::OK, &itens),
        Err(e) => error_internal(&e),
    }
}

/// E13 etapa 4 — a consulta do trace.
///
/// `GET /trace?tvdb=371310` ou `GET /trace?torrent=<hash>`. O parametro e' o TIPO da ancora
/// (`tvdb`, `tmdb`, `imdb`, `torrent`, `path`), e o valor vem junto — assim nao ha' ambiguidade
/// entre "o numero 1 como tvdbId" e "o numero 1 como id interno", que a medicao do E12 mostrou
/// serem coisas diferentes.
#[derive(Debug, Deserialize)]
struct FiltroTrace {
    tvdb: Option<String>,
    tmdb: Option<String>,
    imdb: Option<String>,
    torrent: Option<String>,
    path: Option<String>,
}

async fn get_trace(
    State(state): State<AppState>,
    Query(f): Query<FiltroTrace>,
) -> impl IntoResponse {
    // Exatamente UMA ancora por consulta: aceitar varias misturaria traces de titulos
    // diferentes numa resposta so', e o usuario nao saberia qual linha veio de qual.
    let escolhida = [
        ("tvdb", f.tvdb),
        ("tmdb", f.tmdb),
        ("imdb", f.imdb),
        ("torrent", f.torrent),
        ("path", f.path),
    ]
    .into_iter()
    .filter_map(|(k, v)| v.map(|v| (k, v)))
    .collect::<Vec<_>>();

    match escolhida.len() {
        1 => {
            let (kind, valor) = &escolhida[0];
            match trace::trace(&state.pool, kind, valor).await {
                Ok(t) => json_status(StatusCode::OK, &t),
                Err(e) => error_internal(&e),
            }
        }
        0 => json_status(
            StatusCode::BAD_REQUEST,
            &json!({
                "error": "informe uma ancora: ?tvdb=, ?tmdb=, ?imdb=, ?torrent= ou ?path=",
                "exemplo": "/trace?tvdb=371310",
            }),
        ),
        _ => json_status(
            StatusCode::BAD_REQUEST,
            &json!({"error": "informe apenas UMA ancora por consulta"}),
        ),
    }
}

/// E14 — reprocessa em LOTE as deliveries com falha permanente.
///
/// `POST /deliveries/retry-falhas` — sem corpo, devolve QUANTAS seriam reprocessadas (nao
/// reprocessa nada). E' o "dry-run", para o operador ver o tamanho antes de agir.
///
/// `POST /deliveries/retry-falhas?confirmar=1` — reprocessa de fato. Exige a confirmacao
/// explicita porque a operacao mexe em muitas linhas de uma vez: um `curl` distraido no
/// endpoint errado nao pode recolocar centenas de entregas falhas na fila.
///
/// Filtros opcionais: `?subscriber=nome` e `?topic=nome`. `?limite=N` (padrao 100, max 1000).
///
/// Por que existe: a falha de configuracao do e2e (chave ausente) deixou 37 `permanent_failure`
/// que continuam listados e fazem o trace parecer quebrado. O retry por id funciona, mas 37
/// chamadas manuais nao e' caminho operacional.
#[derive(Debug, Deserialize)]
struct FiltroRetryFalhas {
    subscriber: Option<String>,
    topic: Option<String>,
    limite: Option<i64>,
    confirmar: Option<String>,
}

async fn post_retry_falhas(
    State(state): State<AppState>,
    Query(f): Query<FiltroRetryFalhas>,
) -> impl IntoResponse {
    let limite = f.limite.unwrap_or(100).clamp(1, 1000);
    let sub = f.subscriber.as_deref();
    let top = f.topic.as_deref();

    // Sempre conta primeiro: o numero e' a informacao principal da resposta, tanto no dry-run
    // quanto na execucao (o operador precisa saber o tamanho do que mexeu).
    let quantas = match db::contar_falhas(&state.pool, sub, top).await {
        Ok(n) => n,
        Err(e) => return error_internal(&e),
    };

    let confirmado = f.confirmar.as_deref() == Some("1") || f.confirmar.as_deref() == Some("true");
    if !confirmado {
        return json_status(
            StatusCode::OK,
            &json!({
                "modo": "dry-run",
                "falhas_no_escopo": quantas,
                "seriam_reprocessadas": quantas.min(limite),
                "limite": limite,
                "filtros": { "subscriber": sub, "topic": top },
                "para_executar": format!(
                    "/deliveries/retry-falhas?confirmar=1&limite={limite}{}{}",
                    sub.map(|s| format!("&subscriber={s}")).unwrap_or_default(),
                    top.map(|t| format!("&topic={t}")).unwrap_or_default(),
                ),
            }),
        );
    }

    match db::retry_falhas(&state.pool, sub, top, limite).await {
        Ok(n) => json_status(
            StatusCode::ACCEPTED,
            &json!({
                "modo": "executado",
                "recolocadas_na_fila": n,
                "falhas_no_escopo_antes": quantas,
                "restantes": (quantas - n).max(0),
                "filtros": { "subscriber": sub, "topic": top },
            }),
        ),
        Err(e) => error_internal(&e),
    }
}

async fn retry_delivery(
    State(state): State<AppState>,
    Path(id): Path<i64>,
) -> impl IntoResponse {
    match db::retry_delivery(&state.pool, id).await {
        Ok(true) => (
            StatusCode::ACCEPTED,
            Json(json!({ "id": id, "status": "pending" })),
        ),
        Ok(false) => (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": "delivery not_found" })),
        ),
        Err(e) => error_internal(&e),
    }
}

#[cfg(test)]
mod tests {
    use super::idempotency_key;
    use axum::http::{HeaderMap, HeaderValue};

    fn headers(pairs: &[(&'static str, &str)]) -> HeaderMap {
        let mut map = HeaderMap::new();
        for (name, value) in pairs {
            map.insert(*name, HeaderValue::from_str(value).expect("header value"));
        }
        map
    }

    #[test]
    fn reads_english_header() {
        let map = headers(&[("X-Idempotency", "abc")]);
        assert_eq!(idempotency_key(&map), Some("abc".to_string()));
    }

    #[test]
    fn reads_legacy_portuguese_header() {
        let map = headers(&[("X-Idempotencia", "abc")]);
        assert_eq!(idempotency_key(&map), Some("abc".to_string()));
    }

    #[test]
    fn english_header_wins_over_legacy() {
        let map = headers(&[("X-Idempotency", "english"), ("X-Idempotencia", "legacy")]);
        assert_eq!(idempotency_key(&map), Some("english".to_string()));
    }

    #[test]
    fn missing_or_empty_header_is_none() {
        assert_eq!(idempotency_key(&HeaderMap::new()), None);
        let vazio = headers(&[("X-Idempotency", "")]);
        assert_eq!(idempotency_key(&vazio), None);
        let espacos = headers(&[("X-Idempotency", "   ")]);
        assert_eq!(idempotency_key(&espacos), None);
    }

    #[test]
    fn value_is_trimmed() {
        let map = headers(&[("X-Idempotency", "  abc  ")]);
        assert_eq!(idempotency_key(&map), Some("abc".to_string()));
    }
}
