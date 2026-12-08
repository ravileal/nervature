//! Chat nativo WS-only (spec v4). Único transporte: `/agent-chat/:channel/ws`.
//! Auth por `x-mesh-token` via header no upgrade; token em query é rejeitado.
//! Todas as mensagens WS seguem o contrato de seis chaves.

use axum::extract::ws::{Message, WebSocketUpgrade};
use axum::extract::{FromRef, FromRequestParts, Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use futures_util::{SinkExt, StreamExt};
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, OnceLock};
use std::time::Duration;
use tracing::info;

use crate::agent_chat::{validate_channel, AgentChatHub, ChatError};
use crate::agent_chat_config::AgentChatConfig;
use crate::api::{require_mesh_token, AppState};
use crate::db::agent_chat::AgentChatStore;

const DEFAULT_LIMIT: i64 = 50;
const MAX_LIMIT: i64 = 200;

/// Atraso injetado ONLY no canal `lagtest` para provar o ramo `Lagged` em teste.
static LAG_DELAY_MS: AtomicU64 = AtomicU64::new(0);

pub fn set_lag_delay_for_tests(milliseconds: u64) {
    LAG_DELAY_MS.store(milliseconds, Ordering::SeqCst);
}

/// Um hub por banco, compartilhado entre os sockets do mesmo canal.
static HUBS: OnceLock<Mutex<HashMap<String, AgentChatHub>>> = OnceLock::new();

fn hub(state: &AppState) -> AgentChatHub {
    let key = state
        .pool
        .connect_options()
        .get_filename()
        .to_string_lossy()
        .to_string();
    let hubs = HUBS.get_or_init(|| Mutex::new(HashMap::new()));
    let mut hubs = hubs.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    hubs.entry(key)
        .or_insert_with(|| {
            AgentChatHub::new_with_config(
                AgentChatStore::new(state.pool.clone()),
                *AgentChatConfig::current(),
            )
        })
        .clone()
}

fn percent_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%' && index + 2 < bytes.len() {
            if let Ok(decoded) = u8::from_str_radix(&input[index + 1..index + 3], 16) {
                out.push(decoded);
                index += 3;
                continue;
            }
        }
        out.push(bytes[index]);
        index += 1;
    }
    String::from_utf8_lossy(&out).to_string()
}

/// Extrator anterior ao `WebSocketUpgrade`: roda antes da tentativa de upgrade.
struct WsAuth;

impl<S> FromRequestParts<S> for WsAuth
where
    S: Send + Sync,
    AppState: FromRef<S>,
{
    type Rejection = (StatusCode, Json<Value>);

    async fn from_request_parts(
        parts: &mut axum::http::request::Parts,
        state: &S,
    ) -> Result<Self, Self::Rejection> {
        let has_query_token = parts.uri.query().is_some_and(|query| {
            query
                .split('&')
                .any(|pair| percent_decode(pair.split('=').next().unwrap_or("")) == "token")
        });
        if has_query_token {
            return Err((
                StatusCode::UNAUTHORIZED,
                Json(json!({ "error": "unauthorized", "message": "token por query não é permitido" })),
            ));
        }
        let state = AppState::from_ref(state);
        if let Some(unauthorized) = require_mesh_token(&state, &parts.headers) {
            return Err(unauthorized);
        }
        Ok(Self)
    }
}

#[derive(Debug, Deserialize)]
struct WsQuery {
    name: Option<String>,
    limit: Option<i64>,
}

pub fn router() -> Router<AppState> {
    Router::new().route("/agent-chat/{channel}/ws", get(get_ws))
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
    let message = if err.code == "internal" {
        "erro interno".to_string()
    } else {
        err.message
    };
    (status, Json(json!({ "error": err.code, "message": message })))
}

fn name_from(headers: &HeaderMap, query: Option<String>) -> Option<String> {
    headers
        .get("x-agent-chat-name")
        .and_then(|value| value.to_str().ok())
        .map(str::to_string)
        .or(query)
        .filter(|name| !name.is_empty())
}

/// Forma persistida -> contrato de seis chaves.
fn stored_value(message: crate::db::agent_chat::ChatMessage) -> Value {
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
}

/// Mensagens de transporte (hello/pong/error) também têm as seis chaves.
fn transport_message(channel: &str, from: &str, kind: &str, id: i64, payload: Value) -> Value {
    json!({
        "id": id,
        "channel": channel,
        "from": from,
        "ts": crate::db::now(),
        "type": kind,
        "payload": payload,
    })
}

async fn get_ws(
    State(state): State<AppState>,
    Path(channel): Path<String>,
    Query(query): Query<WsQuery>,
    _auth: WsAuth,
    headers: HeaderMap,
    ws: WebSocketUpgrade,
) -> Response {
    if let Err(err) = validate_channel(&channel) {
        return chat_error(err).into_response();
    }
    let name = match name_from(&headers, query.name) {
        Some(name) => name,
        None => return error("invalid_name", "name é obrigatório").into_response(),
    };
    let limit = query.limit.unwrap_or(DEFAULT_LIMIT).clamp(1, MAX_LIMIT);
    let hub = hub(&state);
    let mut connection = match hub.connect(&channel, &name).await {
        Ok(connection) => connection,
        Err(err) => return chat_error(err).into_response(),
    };
    let mut rx = connection.receiver();
    // A falha de DB vira mensagem `error` dentro do WS, nunca detalhe cru do sqlx.
    let history = AgentChatStore::new(state.pool.clone())
        .history(&channel, None, limit)
        .await;
    ws.on_upgrade(move |socket| async move {
        let _connection = connection;
        let (mut sink, mut source) = socket.split();
        let history = match history {
            Ok(rows) => Value::Array(rows.into_iter().map(stored_value).collect()),
            Err(_) => {
                let message = transport_message(
                    &channel,
                    &name,
                    "error",
                    0,
                    json!({ "error": "internal", "message": "falha ao consultar histórico" }),
                );
                let _ = sink.send(Message::Text(message.to_string().into())).await;
                return;
            }
        };
        let last_id = history
            .as_array()
            .and_then(|rows| rows.last())
            .and_then(|row| row["id"].as_i64())
            .unwrap_or(0);
        let hello = transport_message(&channel, &name, "hello", last_id, json!({ "last_id": last_id }));
        for value in [&hello, &history] {
            let _ = sink
                .send(Message::Text(value.to_string().into()))
                .await;
        }
        let lag_delay_ms = if channel == "lagtest" {
            LAG_DELAY_MS.load(Ordering::SeqCst)
        } else {
            0
        };
        loop {
            tokio::select! {
                incoming = source.next() => match incoming {
                    Some(Ok(Message::Text(text))) => {
                        let request: Value = match serde_json::from_str(text.as_str()) {
                            Ok(request) => request,
                            Err(_) => continue,
                        };
                        match request.get("type").and_then(Value::as_str) {
                            Some("ping") => {
                                let pong = transport_message(
                                    &channel, &name, "pong", last_id, json!({ "ok": true }),
                                );
                                let _ = sink.send(Message::Text(pong.to_string().into())).await;
                            }
                            Some("msg") => {
                                if let Some(text) = request.get("text").and_then(Value::as_str) {
                                    if let Err(err) = hub.publish(&channel, &name, text).await {
                                        let message = transport_message(
                                            &channel, &name, "error", 0,
                                            json!({ "error": err.code, "message": "falha ao publicar" }),
                                        );
                                        let _ = sink.send(Message::Text(message.to_string().into())).await;
                                    }
                                }
                            }
                            _ => {}
                        }
                    }
                    Some(Ok(Message::Close(_))) | None => break,
                    _ => {}
                },
                incoming = async {
                    if lag_delay_ms > 0 {
                        tokio::time::sleep(Duration::from_millis(lag_delay_ms)).await;
                    }
                    rx.recv().await
                } => match incoming {
                    Ok(message) => {
                        let value = serde_json::to_value(&message).unwrap_or_default();
                        info!(
                            channel = %message.channel,
                            id = message.id,
                            type = %message.kind,
                            from = %message.from,
                            "agent_chat_ws"
                        );
                        let _ = sink.send(Message::Text(value.to_string().into())).await;
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
                        let message = transport_message(
                            &channel,
                            &name,
                            "error",
                            0,
                            json!({ "error": "limit_exceeded", "message": "assinante atrasado" }),
                        );
                        let _ = sink.send(Message::Text(message.to_string().into())).await;
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                },
            }
        }
    })
}
