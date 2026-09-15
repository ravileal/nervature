use axum::body::Bytes;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::Deserialize;
use serde_json::{json, Map, Value};
use sqlx::SqlitePool;
use std::sync::Arc;
use tokio::sync::watch;

use crate::cache::CacheAssinantes;
use crate::db;
use crate::dispatcher::verificar_assinatura;
use crate::modelos::{EventoAceito, NovoAssinanteRequest, NovoTipoRequest};

#[derive(Clone)]
pub struct AppState {
    pub pool: SqlitePool,
    pub cache: Arc<CacheAssinantes>,
    pub recarga: watch::Sender<u64>,
    pub hmac_segredo: Option<Arc<String>>,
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
        .route("/entregas", get(listar_entregas))
        .route("/entregas/{id}/reenviar", post(reenviar_entrega))
        .with_state(state)
}

async fn saude() -> impl IntoResponse {
    Json(json!({ "ok": true, "versao": env!("CARGO_PKG_VERSION") }))
}

async fn metricas(State(state): State<AppState>) -> impl IntoResponse {
    let pool = &state.pool;

    let eventos_total = db::contar(pool, "SELECT COUNT(*) FROM eventos").await.unwrap_or(0);
    let tentativas_total = db::contar(pool, "SELECT COUNT(*) FROM tentativas")
        .await
        .unwrap_or(0);
    let topicos = db::contar(pool, "SELECT COUNT(*) FROM topicos").await.unwrap_or(0);
    let assinantes = db::contar(pool, "SELECT COUNT(*) FROM assinantes")
        .await
        .unwrap_or(0);

    let mut entregas = Map::new();
    match db::entregas_por_status(pool).await {
        Ok(linhas) => {
            for (status, total) in linhas {
                entregas.insert(status, json!(total));
            }
        }
        Err(_) => {}
    }

    Json(json!({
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
            (StatusCode::CREATED, Json(serde_json::to_value(topico).unwrap()))
        }
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "erro": e.to_string() })),
        ),
    }
}

async fn listar_topicos(State(state): State<AppState>) -> impl IntoResponse {
    match db::listar_topicos(&state.pool).await {
        Ok(topicos) => (StatusCode::OK, Json(serde_json::to_value(topicos).unwrap())),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "erro": e.to_string() })),
        ),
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
        Err(e) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "erro": e.to_string() })),
            )
        }
    };

    if req.url.trim().is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "erro": "url obrigatoria" })),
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
                })),
            )
        }
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "erro": e.to_string() })),
        ),
    }
}

async fn receber_evento(
    State(state): State<AppState>,
    Path(topico): Path<String>,
    headers: HeaderMap,
    corpo: Bytes,
) -> impl IntoResponse {
    if let Some(segredo) = state.hmac_segredo.as_deref() {
        let cabecalho = headers
            .get("X-Assinatura")
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default();
        if !verificar_assinatura(segredo.as_bytes(), &corpo, cabecalho) {
            return (
                StatusCode::UNAUTHORIZED,
                Json(json!({ "erro": "assinatura invalida" })),
            );
        }
    }

    let topico = match db::buscar_topico_por_nome(&state.pool, &topico).await {
        Ok(Some(t)) => t,
        Ok(None) => {
            return (
                StatusCode::NOT_FOUND,
                Json(json!({ "erro": "topico inexistente" })),
            )
        }
        Err(e) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "erro": e.to_string() })),
            )
        }
    };

    let payload = String::from_utf8_lossy(&corpo).to_string();
    let chave = headers
        .get("X-Idempotencia")
        .and_then(|v| v.to_str().ok())
        .map(|s| s.to_string());

    if let Some(chave) = chave.as_deref() {
        match db::evento_por_chave(&state.pool, chave).await {
            Ok(Some(evento)) => {
                return (
                    StatusCode::OK,
                    Json(serde_json::to_value(EventoAceito {
                        id: evento.id,
                        entregas_criadas: 0,
                        duplicado: true,
                    })
                    .unwrap()),
                )
            }
            Ok(None) => {}
            Err(e) => {
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(json!({ "erro": e.to_string() })),
                )
            }
        }
    }

    let cabecalhos = serializar_cabecalhos(&headers);

    let evento = match db::inserir_evento(
        &state.pool,
        topico.id,
        &payload,
        cabecalhos.as_deref(),
        chave.as_deref(),
    )
    .await
    {
        Ok(e) => e,
        Err(e) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "erro": e.to_string() })),
            )
        }
    };

    let entregas_criadas = match db::criar_entregas_para_evento(&state.pool, evento.id, topico.id)
        .await
    {
        Ok(n) => n,
        Err(e) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "erro": e.to_string() })),
            )
        }
    };

    (
        StatusCode::ACCEPTED,
        Json(
            serde_json::to_value(EventoAceito {
                id: evento.id,
                entregas_criadas,
                duplicado: false,
            })
            .unwrap(),
        ),
    )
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
        Ok(entregas) => (StatusCode::OK, Json(serde_json::to_value(entregas).unwrap())),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "erro": e.to_string() })),
        ),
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
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "erro": e.to_string() })),
        ),
    }
}
