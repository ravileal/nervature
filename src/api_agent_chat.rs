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
    /// `proto=2` ativa o handshake estendido; ausente/qualquer outro valor = v1.
    proto: Option<u8>,
    /// Cursor explícito do proto2; ausente resolve para o ack gravado.
    since: Option<i64>,
}

/// Atraso injetado ONLY no canal `racesync` para provar a janela TOCTOU entre
/// as leituras do snapshot e a query de replay no handshake proto2.
static PROTO2_HANDSHAKE_DELAY_MS: AtomicU64 = AtomicU64::new(0);

pub fn set_proto2_handshake_delay_for_tests(milliseconds: u64) {
    PROTO2_HANDSHAKE_DELAY_MS.store(milliseconds, Ordering::SeqCst);
}

/// Snapshot do handshake proto2: o que o replay precisa e o que o `hello` reporta.
struct Proto2Handshake {
    last_id: i64,
    /// Posição efetiva: id imediatamente anterior ao primeiro frame do replay;
    /// sem replay, o próprio snapshot (`last_id`). Nunca ecoa um ack adiantado.
    since: i64,
    oldest_id: i64,
    truncated: bool,
    replay: Vec<crate::db::agent_chat::ChatMessage>,
}

enum Proto2Outcome {
    Ready(Proto2Handshake),
    /// `since` explícito além do high-water: `error/gap` e close, sem hello.
    Gap,
}

/// Lê o snapshot e monta o replay `since < id <= last_id`, em ordem crescente.
/// A inscrição no broadcast acontece antes desta função (em `get_ws`), então o
/// que for publicado durante o replay chega pelo caminho live e é filtrado.
async fn proto2_handshake(
    store: &AgentChatStore,
    channel: &str,
    name: &str,
    since: Option<i64>,
) -> anyhow::Result<Proto2Outcome> {
    let last_id = store.last_id(channel).await?;
    let oldest_id = store.oldest_id(channel).await?;
    let requested = match since {
        Some(id) => id.max(0),
        None => store.get_ack(channel, name).await?.max(0),
    };
    // `since` explícito além do high-water é gap. Ack gravado adiantado (sem
    // `since`) nunca vira loop: replay do retido mais antigo, truncado.
    if since.is_some() && requested > last_id {
        return Ok(Proto2Outcome::Gap);
    }
    let (replay_start, boundary_truncated) = if requested > last_id {
        (oldest_id.saturating_sub(1), true)
    } else if oldest_id == 0 {
        // Sentinela: canal esvaziado pela retenção (high-water preservado).
        // `since` atrás do high-water perdeu mensagens, mesmo sem linha retida.
        (requested, last_id > 0 && requested < last_id)
    } else if requested.saturating_add(1) < oldest_id {
        (oldest_id - 1, true)
    } else {
        (requested, false)
    };
    if channel == "racesync" {
        let delay = PROTO2_HANDSHAKE_DELAY_MS.load(Ordering::SeqCst);
        if delay > 0 {
            tokio::time::sleep(Duration::from_millis(delay)).await;
        }
    }
    let replay = if last_id > replay_start {
        store.replay_after(channel, replay_start, last_id).await?
    } else {
        Vec::new()
    };
    // A retenção pode podar linhas ENTRE as leituras acima (`delete_excess` em
    // todo publish). O truncamento então vem do próprio replay: se o primeiro
    // frame enviado pula além de `requested + 1` (ou não sobrou nada até o
    // snapshot), houve perda — declarar `truncated` evita o cliente avançar o
    // ack sobre um buraco silencioso.
    let truncated = boundary_truncated
        || (requested < last_id
            && replay
                .first()
                .map_or(true, |row| row.id > requested.saturating_add(1)));
    // Posição efetiva do replay, não o valor pedido/ack: o cliente retoma do
    // último id que realmente recebeu.
    let effective_since = replay.first().map_or(last_id, |row| row.id - 1);
    Ok(Proto2Outcome::Ready(Proto2Handshake {
        last_id,
        since: effective_since,
        oldest_id,
        truncated,
        replay,
    }))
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
    // Inscrição no broadcast acontece ANTES de montar o replay: o que for
    // publicado nesse meio-tempo chega pelo caminho live e é filtrado por
    // posição da conexão, sem buraco entre replay e live.
    let store = AgentChatStore::new(state.pool.clone());
    let proto2 = query.proto == Some(2);
    let proto2_outcome = if proto2 {
        Some(proto2_handshake(&store, &channel, &name, query.since).await)
    } else {
        None
    };
    // A falha de DB vira mensagem `error` dentro do WS, nunca detalhe cru do sqlx.
    let history = if proto2 {
        None
    } else {
        Some(store.history(&channel, None, limit).await)
    };
    ws.on_upgrade(move |socket| async move {
        let _connection = connection;
        let (mut sink, mut source) = socket.split();
        // Maior id já enviado nesta conexão: snapshot do handshake no proto2.
        let mut sent: i64 = 0;
        let mut v1_last_id: i64 = 0;
        if let Some(outcome) = proto2_outcome {
            match outcome {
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
                Ok(Proto2Outcome::Gap) => {
                    let message = transport_message(
                        &channel,
                        &name,
                        "error",
                        0,
                        json!({ "error": "gap", "message": "since maior que o last_id do canal" }),
                    );
                    let _ = sink.send(Message::Text(message.to_string().into())).await;
                    let _ = sink.send(Message::Close(None)).await;
                    return;
                }
                Ok(Proto2Outcome::Ready(handshake)) => {
                    sent = handshake.last_id;
                    let hello = transport_message(
                        &channel,
                        &name,
                        "hello",
                        handshake.last_id,
                        json!({
                            "proto": 2,
                            "last_id": handshake.last_id,
                            "since": handshake.since,
                            "oldest_id": handshake.oldest_id,
                            "truncated": handshake.truncated,
                        }),
                    );
                    let _ = sink.send(Message::Text(hello.to_string().into())).await;
                    for row in handshake.replay {
                        let value = stored_value(row);
                        let _ = sink.send(Message::Text(value.to_string().into())).await;
                    }
                    let synced = transport_message(
                        &channel,
                        "server",
                        "synced",
                        handshake.last_id,
                        json!({ "last_id": handshake.last_id, "truncated": handshake.truncated }),
                    );
                    let _ = sink.send(Message::Text(synced.to_string().into())).await;
                }
            }
        } else {
            let history = match history {
                Some(Ok(rows)) => Value::Array(rows.into_iter().map(stored_value).collect()),
                _ => {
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
            v1_last_id = history
                .as_array()
                .and_then(|rows| rows.last())
                .and_then(|row| row["id"].as_i64())
                .unwrap_or(0);
            let hello = transport_message(&channel, &name, "hello", v1_last_id, json!({ "last_id": v1_last_id }));
            for value in [&hello, &history] {
                let _ = sink
                    .send(Message::Text(value.to_string().into()))
                    .await;
            }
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
                                // proto2: pong usa o `last_id` do canal no momento
                                // do ping; v1 mantém o snapshot do history.
                                let pong_id = if proto2 {
                                    store.last_id(&channel).await.unwrap_or(sent)
                                } else {
                                    v1_last_id
                                };
                                let pong = transport_message(
                                    &channel, &name, "pong", pong_id, json!({ "ok": true }),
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
                        // proto2: o replay já cobriu todo id <= snapshot; descarta
                        // duplicata antes de atualizar a posição da conexão.
                        if proto2 && message.id <= sent {
                            continue;
                        }
                        if proto2 {
                            sent = message.id;
                        }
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
