//! Rotas HTTP do chat nativo: POST msg e GET history.
//! Auth por `x-mesh-token` via header, reaproveitando `api::require_mesh_token`.
//! Logs apenas com canal/id/tipo/remetente — nunca texto, query ou token.

use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::Deserialize;
use serde_json::{json, Value};
use tracing::info;

use crate::agent_chat::{validate_channel, AgentChatHub, ChatError};
use crate::api::{require_mesh_token, AppState};
use crate::db::agent_chat::AgentChatStore;

const MAX_CONNECTIONS: usize = 20;

#[derive(Debug, Deserialize)]
struct NameQuery {
    name: Option<String>,
}

#[derive(Debug, Deserialize)]
struct PostMsgBody {
    text: String,
}

#[derive(Debug, Deserialize)]
struct HistoryQuery {
    before: Option<i64>,
    limit: Option<i64>,
}

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/agent-chat/{channel}/msg", post(post_msg))
        .route("/agent-chat/{channel}/history", get(get_history))
}

fn error(code: &'static str, message: impl Into<String>) -> (StatusCode, Json<Value>) {
    (
        StatusCode::BAD_REQUEST,
        Json(json!({ "error": code, "message": message.into() })),
    )
}

fn chat_error(err: ChatError) -> (StatusCode, Json<Value>) {
    let status = match err.code {
        "unauthorized" => StatusCode::UNAUTHORIZED,
        "limit_exceeded" => StatusCode::TOO_MANY_REQUESTS,
        _ => StatusCode::BAD_REQUEST,
    };
    (
        status,
        Json(json!({ "error": err.code, "message": err.message })),
    )
}

fn name_from(headers: &HeaderMap, query: Option<String>) -> Option<String> {
    headers
        .get("x-agent-chat-name")
        .and_then(|value| value.to_str().ok())
        .map(str::to_string)
        .or(query)
        .filter(|name| !name.is_empty())
}

async fn post_msg(
    State(state): State<AppState>,
    Path(channel): Path<String>,
    Query(query): Query<NameQuery>,
    headers: HeaderMap,
    Json(body): Json<PostMsgBody>,
) -> impl IntoResponse {
    if let Some(unauthorized) = require_mesh_token(&state, &headers) {
        return unauthorized;
    }
    if let Err(err) = validate_channel(&channel) {
        return chat_error(err);
    }
    let name = match name_from(&headers, query.name) {
        Some(name) => name,
        None => return error("invalid_name", "name é obrigatório (header ou query)"),
    };
    let hub = AgentChatHub::new(AgentChatStore::new(state.pool.clone()), MAX_CONNECTIONS);
    match hub.publish(&channel, &name, &body.text).await {
        Ok(message) => {
            info!(
                channel = %message.channel,
                id = message.id,
                type = %message.kind,
                from = %message.from,
                "agent_chat_publish"
            );
            (
                StatusCode::OK,
                Json(serde_json::to_value(&message).unwrap_or_default()),
            )
        }
        Err(err) => chat_error(err),
    }
}

async fn get_history(
    State(state): State<AppState>,
    Path(channel): Path<String>,
    Query(query): Query<HistoryQuery>,
    headers: HeaderMap,
) -> impl IntoResponse {
    if let Some(unauthorized) = require_mesh_token(&state, &headers) {
        return unauthorized;
    }
    if let Err(err) = validate_channel(&channel) {
        return chat_error(err);
    }
    let limit = query.limit.unwrap_or(50).clamp(1, 200);
    let store = AgentChatStore::new(state.pool.clone());
    match store.history(&channel, query.before, limit).await {
        Ok(messages) => {
            info!(channel = %channel, count = messages.len(), "agent_chat_history");
            // Mesmo contrato do POST/WS/SSE: payload vira objeto, from/type sem nomes internos.
            let rows: Vec<Value> = messages
                .into_iter()
                .map(|message| {
                    let payload = serde_json::from_str::<Value>(&message.payload)
                        .unwrap_or_else(|_| Value::String(message.payload.clone()));
                    json!({
                        "id": message.id,
                        "channel": message.channel,
                        "from": message.from_name,
                        "ts": message.ts,
                        "type": message.kind,
                        "payload": payload,
                    })
                })
                .collect();
            (StatusCode::OK, Json(Value::Array(rows)))
        }
        Err(err) => error("internal", err.to_string()),
    }
}
