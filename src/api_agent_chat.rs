//! Rotas do chat nativo: HTTP, SSE (fallback) e WS (opcional).
//! Auth por `x-mesh-token` via header em todos os caminhos, inclusive upgrade WS.
//! Logs apenas com canal/id/tipo/remetente — nunca texto, query ou token.

use axum::body::Bytes;
use axum::extract::ws::{Message, WebSocketUpgrade};
use axum::extract::{FromRef, FromRequestParts, Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use futures_util::{SinkExt, StreamExt};
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::convert::Infallible;
use std::sync::{Mutex, OnceLock};
use std::time::Duration;
use tokio::sync::broadcast;
use tracing::info;

use crate::agent_chat::{validate_channel, AgentChatHub, ChatError};
use crate::api::{require_mesh_token, AppState};
use crate::db::agent_chat::{AgentChatStore, ChatMessage};

const MAX_CONNECTIONS: usize = 20;
const DEFAULT_LIMIT: i64 = 50;
const MAX_LIMIT: i64 = 200;

/// Um hub por banco, compartilhado entre HTTP/SSE/WS para que o broadcast chegue
/// a todas as conexões do mesmo canal sem alterar a firma de `AppState`.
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
        .or_insert_with(|| AgentChatHub::new(AgentChatStore::new(state.pool.clone()), MAX_CONNECTIONS))
        .clone()
}

#[derive(Debug, Deserialize)]
struct NameQuery {
    name: Option<String>,
}

#[derive(Debug, Deserialize)]
struct HistoryQuery {
    before: Option<i64>,
    limit: Option<i64>,
}

/// M4: decodifica `%74oken` para `token` antes de aplicar a proibição.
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

/// Extrator anterior ao `WebSocketUpgrade`: garante que auth e a proibição de
/// token em query rodem antes da tentativa de upgrade.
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
            query.split('&').any(|pair| {
                percent_decode(pair.split('=').next().unwrap_or("")) == "token"
            })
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
    Router::new()
        .route("/agent-chat/{channel}/msg", post(post_msg))
        .route("/agent-chat/{channel}/history", get(get_history))
        .route("/agent-chat/{channel}/stream", get(get_stream))
        .route("/agent-chat/{channel}/ws", get(get_ws))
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
    // B1: mesmo que algum chamador construa ChatError com detalhe cru, o cliente
    // nunca recebe a mensagem interna.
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

/// Forma persistida -> mesmo contrato do POST/WS/SSE, sem nomes internos.
fn stored_value(message: ChatMessage) -> Value {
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

/// M5: `hello` também obeys o contrato único de mensagem.
fn hello_value(channel: &str, from: &str, last_id: i64) -> Value {
    json!({
        "id": last_id,
        "channel": channel,
        "from": from,
        "ts": crate::db::now(),
        "type": "hello",
        "payload": { "last_id": last_id },
    })
}

fn sse_event(name: &str, value: &Value) -> Event {
    Event::default()
        .event(name)
        .data(serde_json::to_string(value).unwrap_or_default())
}

async fn post_msg(
    State(state): State<AppState>,
    Path(channel): Path<String>,
    Query(query): Query<NameQuery>,
    headers: HeaderMap,
    body: Bytes,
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
    // R1: parse manual — corpo malformado/sem text vira invalid_message estruturado.
    let body: Value = match serde_json::from_slice(&body) {
        Ok(value) => value,
        Err(_) => return error("invalid_message", "corpo JSON inválido"),
    };
    let text = match body.get("text").and_then(Value::as_str) {
        Some(text) => text,
        None => return error("invalid_message", "campo text é obrigatório"),
    };
    match hub(&state).publish(&channel, &name, text).await {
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
    let limit = query.limit.unwrap_or(DEFAULT_LIMIT).clamp(1, MAX_LIMIT);
    let store = AgentChatStore::new(state.pool.clone());
    match store.history(&channel, query.before, limit).await {
        Ok(messages) => {
            // R2: log restrito a canal/id/tipo/remetente — sem count e sem conteúdo.
            info!(channel = %channel, "agent_chat_history");
            let rows: Vec<Value> = messages.into_iter().map(stored_value).collect();
            (StatusCode::OK, Json(Value::Array(rows)))
        }
        // R3: erro interno não devolve detalhe cru (evita vazar token/detalhe do DB).
        Err(_) => error("internal", "falha ao consultar histórico"),
    }
}

async fn get_stream(
    State(state): State<AppState>,
    Path(channel): Path<String>,
    Query(query): Query<NameQuery>,
    headers: HeaderMap,
) -> Result<Sse<impl futures_util::Stream<Item = Result<Event, Infallible>>>, (StatusCode, Json<Value>)> {
    if let Some(unauthorized) = require_mesh_token(&state, &headers) {
        return Err(unauthorized);
    }
    if let Err(err) = validate_channel(&channel) {
        return Err(chat_error(err));
    }
    let name = match name_from(&headers, query.name) {
        Some(name) => name,
        None => return Err(error("invalid_name", "name é obrigatório")),
    };
    let hub = hub(&state);
    let mut connection = match hub.connect(&channel, &name).await {
        Ok(connection) => connection,
        Err(err) => return Err(chat_error(err)),
    };
    let rx = connection.receiver();
    let history = match AgentChatStore::new(state.pool.clone())
        .history(&channel, None, DEFAULT_LIMIT)
        .await
    {
        Ok(rows) => Value::Array(rows.into_iter().map(stored_value).collect()),
        Err(_) => return Err(error("internal", "falha ao consultar histórico")),
    };
    let last_id = history
        .as_array()
        .and_then(|rows| rows.last())
        .and_then(|row| row["id"].as_i64())
        .unwrap_or(0);
    let hello = hello_value(&channel, &name, last_id);
    let ready = futures_util::stream::iter(vec![
        Ok::<Event, Infallible>(sse_event("ready", &json!({}))),
        Ok(sse_event("hello", &hello)),
        Ok(sse_event("history", &history)),
    ]);
    let tail = futures_util::stream::unfold((connection, rx), |(connection, mut rx)| async move {
        match rx.recv().await {
            Ok(message) => {
                let value = serde_json::to_value(&message).unwrap_or_default();
                info!(
                    channel = %message.channel,
                    id = message.id,
                    type = %message.kind,
                    from = %message.from,
                    "agent_chat_sse"
                );
                Some((
                    Ok::<Event, Infallible>(sse_event("msg", &value)),
                    (connection, rx),
                ))
            }
            // B2: atraso do assinante vira evento nomeado, não fim silencioso.
            Err(broadcast::error::RecvError::Lagged(_)) => Some((
                Ok::<Event, Infallible>(sse_event(
                    "error",
                    &json!({ "error": "limit_exceeded", "message": "assinante atrasado" }),
                )),
                (connection, rx),
            )),
            Err(broadcast::error::RecvError::Closed) => None,
        }
    });
    Ok(Sse::new(ready.chain(tail))
        .keep_alive(KeepAlive::new().interval(Duration::from_secs(15))))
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
    let history = match AgentChatStore::new(state.pool.clone())
        .history(&channel, None, limit)
        .await
    {
        Ok(rows) => Value::Array(rows.into_iter().map(stored_value).collect()),
        // M5: falha de DB no WS é erro estruturado, não history vazia silenciosa.
        Err(_) => {
            return error("internal", "falha ao consultar histórico").into_response()
        }
    };
    ws.on_upgrade(move |socket| async move {
        let _connection = connection;
        let (mut sink, mut source) = socket.split();
        let last_id = history
            .as_array()
            .and_then(|rows| rows.last())
            .and_then(|row| row["id"].as_i64())
            .unwrap_or(0);
        let hello = hello_value(&channel, &name, last_id);
        for event in [&hello, &history] {
            let _ = sink
                .send(Message::Text(serde_json::to_string(event).unwrap_or_default().into()))
                .await;
        }
        loop {
            tokio::select! {
                incoming = source.next() => match incoming {
                    Some(Ok(Message::Text(text))) => {
                        // M3: parse JSON — `{"type": "ping"}` com espaço também responde.
                        let is_ping = serde_json::from_str::<Value>(text.as_str())
                            .ok()
                            .and_then(|value| value.get("type").and_then(Value::as_str).map(str::to_string))
                            .as_deref()
                            == Some("ping");
                        if is_ping {
                            let _ = sink.send(Message::Text(r#"{"type":"pong"}"#.into())).await;
                        }
                    }
                    Some(Ok(Message::Close(_))) | None => break,
                    _ => {}
                },
                incoming = rx.recv() => match incoming {
                    Ok(message) => {
                        let value = serde_json::to_value(&message).unwrap_or_default();
                        let _ = sink
                            .send(Message::Text(value.to_string().into()))
                            .await;
                    }
                    Err(_) => break,
                },
            }
        }
    })
}
