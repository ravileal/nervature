use axum::body::Bytes;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::Deserialize;
use serde::Serialize;
use serde_json::{json, Map, Value};
use sqlx::SqlitePool;
use std::sync::Arc;
use tokio::sync::watch;
use tracing::error;

use crate::cache::CacheAssinantes;
use crate::db;
use crate::ingest::{self, ErroIngest};
use crate::modelos::{NovoAssinanteRequest, NovoTipoRequest};
use crate::rotas::ConfigRotas;
use crate::servico::{self, ErroIngestao};

#[derive(Clone)]
pub struct AppState {
    pub pool: SqlitePool,
    pub cache: Arc<CacheAssinantes>,
    pub recarga: watch::Sender<u64>,
    pub hmac_segredo: Option<Arc<String>>,
    pub rotas: Option<Arc<ConfigRotas>>,
}

impl AppState {
    fn sinalizar_recarga(&self) {
        let atual = *self.recarga.borrow();
        let _ = self.recarga.send(atual.wrapping_add(1));
    }
}

pub fn router(state: AppState) -> Router {
    Router::new()
        .route("/saude", get(saude))
        .route("/metricas", get(metricas))
        .route("/topicos", post(criar_topico).get(listar_topicos))
        .route("/topicos/{topico}/assinantes", post(criar_assinante))
        .route("/eventos/{topico}", post(receber_evento))
        .route("/ingest", post(ingerir))
        .route("/entregas", get(listar_entregas))
        .route("/entregas/{id}/reenviar", post(reenviar_entrega))
        .with_state(state)
}

fn erro_interno(erro: &dyn std::fmt::Display) -> (StatusCode, Json<Value>) {
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        Json(json!({ "erro": erro.to_string() })),
    )
}

fn json_status<T: Serialize>(status: StatusCode, valor: &T) -> (StatusCode, Json<Value>) {
    match serde_json::to_value(valor) {
        Ok(valor) => (status, Json(valor)),
        Err(e) => {
            error!("falha ao serializar resposta: {}", e);
            erro_interno(&e)
        }
    }
}

async fn saude() -> impl IntoResponse {
    Json(json!({ "ok": true, "versao": env!("CARGO_PKG_VERSION") }))
}

async fn metricas(State(state): State<AppState>) -> impl IntoResponse {
    match coletar_metricas(&state.pool).await {
        Ok(valor) => (StatusCode::OK, Json(valor)),
        Err(e) => {
            error!("falha ao coletar metricas: {}", e);
            erro_interno(&e)
        }
    }
}

async fn coletar_metricas(pool: &SqlitePool) -> anyhow::Result<Value> {
    let eventos_total = db::contar(pool, "SELECT COUNT(*) FROM eventos").await?;
    let tentativas_total = db::contar(pool, "SELECT COUNT(*) FROM tentativas").await?;
    let topicos = db::contar(pool, "SELECT COUNT(*) FROM topicos").await?;
    let assinantes = db::contar(pool, "SELECT COUNT(*) FROM assinantes").await?;

    let mut entregas = Map::new();
    for (status, total) in db::entregas_por_status(pool).await? {
        entregas.insert(status, json!(total));
    }

    Ok(json!({
        "eventos_total": eventos_total,
        "entregas": Value::Object(entregas),
        "tentativas_total": tentativas_total,
        "topicos": topicos,
        "assinantes": assinantes,
    }))
}

async fn criar_topico(
    State(state): State<AppState>,
    Json(req): Json<NovoTipoRequest>,
) -> impl IntoResponse {
    let nome = req.nome.trim().to_string();
    if nome.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "erro": "nome obrigatorio" })),
        );
    }

    match db::criar_topico(&state.pool, &nome, req.descricao.as_deref()).await {
        Ok(topico) => {
            state.sinalizar_recarga();
            json_status(StatusCode::CREATED, &topico)
        }
        Err(e) => erro_interno(&e),
    }
}

async fn listar_topicos(State(state): State<AppState>) -> impl IntoResponse {
    match db::listar_topicos(&state.pool).await {
        Ok(topicos) => json_status(StatusCode::OK, &topicos),
        Err(e) => erro_interno(&e),
    }
}

async fn criar_assinante(
    State(state): State<AppState>,
    Path(topico): Path<String>,
    Json(req): Json<NovoAssinanteRequest>,
) -> impl IntoResponse {
    let topico = match db::buscar_topico_por_nome(&state.pool, &topico).await {
        Ok(Some(t)) => t,
        Ok(None) => {
            return (
                StatusCode::NOT_FOUND,
                Json(json!({ "erro": "topico inexistente" })),
            )
        }
        Err(e) => return erro_interno(&e),
    };

    if let Err(mensagem) = validar_destino(&req) {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "erro": mensagem })),
        );
    }

    match db::criar_assinante(&state.pool, topico.id, &req).await {
        Ok(assinante) => {
            state.sinalizar_recarga();
            (
                StatusCode::CREATED,
                Json(json!({
                    "id": assinante.id,
                    "topico_id": assinante.topico_id,
                    "nome": assinante.nome,
                    "url": assinante.url,
                    "ativo": assinante.ativo,
                    "max_tentativas": assinante.max_tentativas,
                    "backoff_ms": assinante.backoff_ms,
                    "tipo": assinante.tipo,
                    "comando": assinante.comando,
                    "timeout_ms": assinante.timeout_ms,
                })),
            )
        }
        Err(e) => erro_interno(&e),
    }
}

fn validar_destino(req: &NovoAssinanteRequest) -> Result<(), String> {
    match req.tipo.trim() {
        "webhook" => {
            let url = req.url.as_deref().map(str::trim).unwrap_or_default();
            if url.is_empty() {
                Err("url obrigatoria para tipo=webhook".to_string())
            } else {
                Ok(())
            }
        }
        "comando" => {
            let comando = req.comando.as_deref().map(str::trim).unwrap_or_default();
            if comando.is_empty() {
                Err("comando obrigatorio para tipo=comando".to_string())
            } else {
                Ok(())
            }
        }
        _ => Err("tipo invalido: use 'webhook' ou 'comando'".to_string()),
    }
}

async fn receber_evento(
    State(state): State<AppState>,
    Path(topico): Path<String>,
    headers: HeaderMap,
    corpo: Bytes,
) -> impl IntoResponse {
    let assinatura = headers
        .get("X-Assinatura")
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default()
        .to_string();
    let chave = headers
        .get("X-Idempotencia")
        .and_then(|v| v.to_str().ok())
        .map(|s| s.to_string());
    let cabecalhos = serializar_cabecalhos(&headers);

    let resultado = servico::ingerir_evento(
        &state.pool,
        &state.cache,
        state.hmac_segredo.as_deref().map(|s| s.as_str()),
        &topico,
        &corpo,
        cabecalhos.as_deref(),
        chave.as_deref(),
        &assinatura,
    )
    .await;

    match resultado {
        Ok(aceito) if aceito.duplicado => json_status(StatusCode::OK, &aceito),
        Ok(aceito) => json_status(StatusCode::ACCEPTED, &aceito),
        Err(ErroIngestao::AssinaturaInvalida) => (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "erro": "assinatura invalida" })),
        ),
        Err(ErroIngestao::TopicoInexistente) => (
            StatusCode::NOT_FOUND,
            Json(json!({ "erro": "topico inexistente" })),
        ),
        Err(ErroIngestao::Interno(e)) => {
            error!("falha ao ingerir evento: {}", e);
            erro_interno(&e)
        }
    }
}

#[derive(Debug, Deserialize)]
struct ParamsIngest {
    origem: Option<String>,
}

async fn ingerir(
    State(state): State<AppState>,
    Query(params): Query<ParamsIngest>,
    corpo: Bytes,
) -> impl IntoResponse {
    match ingest::processar(
        &state.pool,
        &state.cache,
        state.rotas.as_deref(),
        params.origem.as_deref(),
        &corpo,
    )
    .await
    {
        Ok(resposta) => json_status(StatusCode::ACCEPTED, &resposta),
        Err(ErroIngest::Desligado) => (
            StatusCode::NOT_FOUND,
            Json(json!({
                "erro": "roteamento desligado: suba o hub com --config <arquivo.json>"
            })),
        ),
        Err(ErroIngest::JsonInvalido(e)) => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "erro": format!("corpo nao e JSON valido: {e}") })),
        ),
        Err(ErroIngest::SemProdutores) => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "erro": "tabela de rotas sem produtores" })),
        ),
        Err(ErroIngest::ProdutorDesconhecido(nome)) => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "erro": format!("produtor desconhecido: {nome}") })),
        ),
        Err(ErroIngest::ProdutorAmbiguo) => (
            StatusCode::BAD_REQUEST,
            Json(json!({
                "erro": "tabela com varios produtores: informe ?origem=<nome>"
            })),
        ),
        Err(ErroIngest::SemTopicoPadrao) => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "erro": "nada casou e topico_padrao vazio na config" })),
        ),
        Err(ErroIngest::TopicoInexistente(topico)) => (
            StatusCode::NOT_FOUND,
            Json(json!({ "erro": format!("topico inexistente: {topico}") })),
        ),
        Err(ErroIngest::Interno(e)) => {
            error!("falha no /ingest: {}", e);
            erro_interno(&e)
        }
    }
}

fn serializar_cabecalhos(headers: &HeaderMap) -> Option<String> {
    if headers.is_empty() {
        return None;
    }
    let mut mapa = Map::new();
    for (nome, valor) in headers.iter() {
        if let Ok(texto) = valor.to_str() {
            mapa.insert(nome.as_str().to_string(), json!(texto));
        }
    }
    serde_json::to_string(&mapa).ok()
}

#[derive(Debug, Deserialize)]
struct FiltroEntregas {
    status: Option<String>,
    topico: Option<String>,
    limite: Option<i64>,
}

async fn listar_entregas(
    State(state): State<AppState>,
    Query(filtro): Query<FiltroEntregas>,
) -> impl IntoResponse {
    let limite = filtro.limite.unwrap_or(50).clamp(1, 1000);
    match db::listar_entregas(
        &state.pool,
        filtro.status.as_deref(),
        filtro.topico.as_deref(),
        limite,
    )
    .await
    {
        Ok(entregas) => json_status(StatusCode::OK, &entregas),
        Err(e) => erro_interno(&e),
    }
}

async fn reenviar_entrega(
    State(state): State<AppState>,
    Path(id): Path<i64>,
) -> impl IntoResponse {
    match db::reenviar_entrega(&state.pool, id).await {
        Ok(true) => (
            StatusCode::ACCEPTED,
            Json(json!({ "id": id, "status": "pendente" })),
        ),
        Ok(false) => (
            StatusCode::NOT_FOUND,
            Json(json!({ "erro": "entrega inexistente" })),
        ),
        Err(e) => erro_interno(&e),
    }
}
