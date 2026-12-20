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
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;
use tracing::info;

use crate::agent_chat::{
    control_frame, validate_channel, AgentChatHub, ChatError, Control, PresenceState,
    Proto2Controls,
};
use crate::agent_chat_config::AgentChatConfig;
use crate::api::{require_mesh_token, AppState};
use crate::db::agent_chat::AgentChatStore;

const DEFAULT_LIMIT: i64 = 50;
const MAX_LIMIT: i64 = 200;
/// Teto de frames por passo de catch-up pós-lag no proto2. O backlog é drenado
/// em lotes ao longo do `select!` (um lote por passo), então memória, socket e
/// o próprio loop ficam limitados mesmo sob publicação contínua; o excedente é
/// lido na rodada seguinte, nunca de uma vez.
pub const CATCH_UP_BATCH_LIMIT: i64 = 64;

/// Atraso injetado ONLY no canal `lagtest` para provar o ramo `Lagged` em teste.
static LAG_DELAY_MS: AtomicU64 = AtomicU64::new(0);

pub fn set_lag_delay_for_tests(milliseconds: u64) {
    LAG_DELAY_MS.store(milliseconds, Ordering::SeqCst);
}

/// Atraso injetado ONLY no canal `lagtest` entre lotes do catch-up, para provar
/// que ping/control continuam servidos enquanto o backlog ainda existe.
static CATCH_UP_BATCH_DELAY_MS: AtomicU64 = AtomicU64::new(0);

pub fn set_catch_up_batch_delay_for_tests(milliseconds: u64) {
    CATCH_UP_BATCH_DELAY_MS.store(milliseconds, Ordering::SeqCst);
}

/// Um hub por banco, compartilhado entre os sockets do mesmo canal.
static HUBS: OnceLock<Mutex<HashMap<String, AgentChatHub>>> = OnceLock::new();

/// Shared hub for a pool (used by pipeline delivery and tests).
pub fn hub_for_state_pool(pool: &sqlx::SqlitePool) -> AgentChatHub {
    let key = pool
        .connect_options()
        .get_filename()
        .to_string_lossy()
        .to_string();
    let hubs = HUBS.get_or_init(|| Mutex::new(HashMap::new()));
    let mut hubs = hubs.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    hubs.entry(key)
        .or_insert_with(|| {
            AgentChatHub::new_with_config(
                AgentChatStore::new(pool.clone()),
                *AgentChatConfig::current(),
            )
        })
        .clone()
}

fn hub(state: &AppState) -> AgentChatHub {
    hub_for_state_pool(&state.pool)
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

/// A retenção cortou o trecho `(position, last_id]` quando o primeiro id ainda
/// retido salta além de `position + 1`, ou quando o canal foi esvaziado e ainda
/// havia mensagens a entregar. Fonte única da regra: handshake e catch-up pós-lag
/// precisam declarar a mesma perda.
fn retention_gap(position: i64, oldest_id: i64, last_id: i64) -> bool {
    if oldest_id == 0 {
        last_id > 0 && position < last_id
    } else {
        position.saturating_add(1) < oldest_id
    }
}

/// A query de replay só cobre `(position, last_id]` sem buraco quando o
/// primeiro frame é exatamente `position + 1` (vazio só é seguro se não havia
/// nada a entregar). Detecta a poda que acontece ENTRE o snapshot e a query.
fn replay_skips_gap(first_id: Option<i64>, position: i64, last_id: i64) -> bool {
    position < last_id && first_id.map_or(true, |id| id > position.saturating_add(1))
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
    // Truncamento por retenção pela mesma regra do catch-up pós-lag; ack
    // gravado adiantado também perdeu o trecho do retido mais antigo.
    let boundary_truncated =
        requested > last_id || retention_gap(requested, oldest_id, last_id);
    let replay_start = if requested > last_id {
        oldest_id.saturating_sub(1)
    } else if oldest_id > 0 && boundary_truncated {
        oldest_id - 1
    } else {
        requested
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
        || replay_skips_gap(replay.first().map(|row| row.id), requested, last_id);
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

/// Mensagens de transporte (hello/pong/error/presence) também têm as seis
/// chaves. A convenção fica em `agent_chat::control_frame` (fonte única).
fn transport_message(channel: &str, from: &str, kind: &str, id: i64, payload: Value) -> Value {
    control_frame(channel, from, kind, id, payload)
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
    let proto2 = query.proto == Some(2);
    let hub = hub(&state);
    // A substituição da mesma identidade proto2 precisa acontecer NA admissão,
    // antes da checagem de capacidade — senão `max=1` barra a reconexão.
    let mut connection = match if proto2 {
        hub.connect_for_proto2(&channel, &name).await
    } else {
        hub.connect(&channel, &name).await
    } {
        Ok(connection) => connection,
        Err(err) => return chat_error(err).into_response(),
    };
    let mut rx = connection.receiver();
    // Inscrição no broadcast acontece ANTES de montar o replay: o que for
    // publicado nesse meio-tempo chega pelo caminho live e é filtrado por
    // posição da conexão, sem buraco entre replay e live.
    let store = AgentChatStore::new(state.pool.clone());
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
        // Perda declarada nesta conexão (handshake + rodadas de catch-up): o
        // cliente nunca avança o ack sobre um buraco silencioso.
        let mut connection_truncated = false;
        // proto2: backlog pendente de catch-up. Drenado um lote por passo do
        // `select!`, para kick/ping/incoming nunca ficarem presos atrás dele.
        let mut catch_up_pending = false;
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
                    connection_truncated = handshake.truncated;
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
        // Registry proto2: só depois do replay + `synced`, então um handshake
        // que morre (gap/internal) nunca anuncia online/offline. O snapshot de
        // presence sai daqui, pós-`synced` e sem o próprio nome.
        // Receivers separados: cada ramo do `select!` empresta só o seu,
        // sem disputar o mesmo `Proto2Controls` mutável.
        let mut kick_rx: Option<tokio::sync::mpsc::Receiver<()>> = None;
        let mut presence_rx: Option<tokio::sync::mpsc::Receiver<Control>> = None;
        let mut presence_pending: Option<Arc<Mutex<Option<String>>>> = None;
        let mut presence_token: Option<u64> = None;
        if proto2 {
            let registration = hub.register_proto2(&channel, &name).await;
            let Proto2Controls {
                token,
                pending,
                presence_rx: pres_rx,
                kick_rx: kick,
            } = registration;
            presence_token = Some(token);
            presence_pending = Some(pending);
            presence_rx = Some(pres_rx);
            kick_rx = Some(kick);
            let snapshot_id = store.last_id(&channel).await.unwrap_or(sent);
            for (peer, state) in hub.presence_snapshot(&channel, &name) {
                let frame = transport_message(
                    &channel,
                    &peer,
                    "presence",
                    snapshot_id,
                    json!({ "name": peer, "state": state.as_str() }),
                );
                let _ = sink.send(Message::Text(frame.to_string().into())).await;
            }
        }
        let lag_delay_ms = if channel == "lagtest" {
            LAG_DELAY_MS.load(Ordering::SeqCst)
        } else {
            0
        };
        loop {
            tokio::select! {
                // Prioridade explícita: controles do cliente (e, depois, o kick)
                // são servidos ANTES de um lote de catch-up. Com a fila do
                // broadcast desligada durante o catch-up, o backlog não
                // compete com ping/presence/kick nem pode estrechar o loop.
                biased;
                // Kick tem canal exclusivo e prioridade máxima: a conexão
                // anterior recebe `duplicate_connection` mesmo com presence,
                // ping ou catch-up ocupando o socket.
                kick = async {
                    match kick_rx.as_mut() {
                        Some(rx) => rx.recv().await,
                        None => std::future::pending::<Option<()>>().await,
                    }
                } => match kick {
                    Some(()) => {
                        let message = transport_message(
                            &channel, &name, "error", 0,
                            json!({ "error": "duplicate_connection", "message": "outra conexão proto2 assumiu este nome" }),
                        );
                        let _ = sink.send(Message::Text(message.to_string().into())).await;
                        let _ = sink.send(Message::Close(None)).await;
                        break;
                    }
                    None => break,
                },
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
                                // `to` é anotação; tipo errado não vira texto nem
                                // persiste nada, então responde invalid_message.
                                let to = match request.get("to") {
                                    None => None,
                                    Some(Value::String(value)) => Some(value.as_str()),
                                    Some(_) => {
                                        let message = transport_message(
                                            &channel, &name, "error", 0,
                                            json!({ "error": "invalid_message", "message": "to deve ser string [a-z0-9._-]" }),
                                        );
                                        let _ = sink.send(Message::Text(message.to_string().into())).await;
                                        continue;
                                    }
                                };
                                if let Some(text) = request.get("text").and_then(Value::as_str) {
                                    if let Err(err) = hub.publish(&channel, &name, text, to).await {
                                        let message = transport_message(
                                            &channel, &name, "error", 0,
                                            json!({ "error": err.code, "message": "falha ao publicar" }),
                                        );
                                        let _ = sink.send(Message::Text(message.to_string().into())).await;
                                    }
                                }
                            }
                            // `ack` e `presence` só existem no proto2: v1 ignora
                            // em silêncio como qualquer tipo desconhecido.
                            Some("ack") if proto2 => {
                                if let Some(ack_id) = request.get("id").and_then(Value::as_i64) {
                                    if let Err(err) = hub.ack(&channel, &name, ack_id).await {
                                        let detail = if err.code == "invalid_ack" {
                                            err.message
                                        } else {
                                            "falha ao gravar ack".to_string()
                                        };
                                        let message = transport_message(
                                            &channel, &name, "error", 0,
                                            json!({ "error": err.code, "message": detail }),
                                        );
                                        let _ = sink.send(Message::Text(message.to_string().into())).await;
                                    }
                                }
                            }
                            Some("presence") if proto2 => {
                                let state = request
                                    .get("state")
                                    .and_then(Value::as_str)
                                    .and_then(PresenceState::from_client);
                                match (state, presence_token) {
                                    (Some(state), Some(token)) => {
                                        hub.set_presence(&channel, &name, token, state).await;
                                    }
                                    _ => {
                                        let message = transport_message(
                                            &channel, &name, "error", 0,
                                            json!({ "error": "invalid_message", "message": "state deve ser online|idle|busy" }),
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
                    // Com backlog pendente o DB é a fonte autoritativa: o
                    // broadcast fica fora do `select!` para não competir com
                    // controles; o catch-up relê até o high-water corrente.
                    if catch_up_pending {
                        std::future::pending::<()>().await;
                    }
                    if lag_delay_ms > 0 {
                        tokio::time::sleep(Duration::from_millis(lag_delay_ms)).await;
                    }
                    rx.recv().await
                } => match incoming {
                    Ok(message) => {
                        // proto2: o replay/catch-up já cobriu todo id <= `sent`;
                        // além disso, só entrega contígua (id == sent+1). Um id
                        // salta à frente = buraco (poda ou lag): não avança a
                        // posição sobre ele, o catch-up do DB cobre o trecho.
                        if proto2 {
                            if message.id <= sent {
                                continue;
                            }
                            if catch_up_pending || message.id > sent.saturating_add(1) {
                                catch_up_pending = true;
                                continue;
                            }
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
                        if !proto2 {
                            // v1 mantém o contrato antigo: erro explícito, sem
                            // catch-up (o replay da reconexão cobre o buraco).
                            let message = transport_message(
                                &channel,
                                &name,
                                "error",
                                0,
                                json!({ "error": "limit_exceeded", "message": "assinante atrasado" }),
                            );
                            let _ = sink.send(Message::Text(message.to_string().into())).await;
                        } else {
                            // proto2: nada de `limit_exceeded`. O backlog vira
                            // um catch-up do DB, drenado em lotes pelo ramo
                            // dedicado abaixo (nunca em um bloqueio longo aqui).
                            catch_up_pending = true;
                        }
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                },
                // Presence fora-da-banda: o sinal só acorda o loop; o frame
                // final vem do slot do peer (coalescendo estados intermediários).
                control = async {
                    match presence_rx.as_mut() {
                        Some(rx) => rx.recv().await,
                        None => std::future::pending::<Option<Control>>().await,
                    }
                } => match control {
                    Some(Control::Presence) => {
                        let frame = presence_pending.as_ref().and_then(|slot| {
                            slot.lock()
                                .unwrap_or_else(|poisoned| poisoned.into_inner())
                                .take()
                        });
                        // O guard do mutex precisa morrer antes do `await`.
                        if let Some(frame) = frame {
                            let _ = sink.send(Message::Text(frame.into())).await;
                        }
                    }
                    // Kick viaja no canal exclusivo acima; nunca neste.
                    Some(Control::Kick) => unreachable!("kick tem canal próprio"),
                    None => break,
                },
                // Catch-up pós-lag do proto2, um lote por passo do `select!`:
                // o loop segue servindo incoming/control entre lotes, então um
                // backlog grande não prende kick, ping nem publish, e só um
                // lote (limitado) fica em memória por vez. `synced` marca o fim
                // do backlog — nunca um checkpoint por lote (o contrato diz
                // "backlog drenado"); lotes intermediários só avançam `sent`.
                _ = async {
                    if !catch_up_pending {
                        std::future::pending::<()>().await;
                    }
                } => {
                    // `catch_up_pending` só nasce no caminho proto2. O atraso
                    // injetado fica ANTES de cada lote (inclusive o primeiro)
                    // para abrir a janela em que publicações novas entram no
                    // high-water lido pelo lote seguinte.
                    let batch_delay_ms = if channel == "lagtest" {
                        CATCH_UP_BATCH_DELAY_MS.load(Ordering::SeqCst)
                    } else {
                        0
                    };
                    if batch_delay_ms > 0 {
                        tokio::time::sleep(Duration::from_millis(batch_delay_ms)).await;
                    }
                    let step = async {
                        let target = store.last_id(&channel).await?;
                        let oldest = store.oldest_id(&channel).await?;
                        let batch = store
                            .replay_after_batch(&channel, sent, target, CATCH_UP_BATCH_LIMIT)
                            .await?;
                        Ok::<_, anyhow::Error>((target, oldest, batch))
                    }
                    .await;
                    let (target, oldest, batch) = match step {
                        Ok(step) => step,
                        Err(_) => {
                            // Sem releitura não há reconciliação: o trecho
                            // vira perda declarada no próximo `synced`, nunca
                            // avanço silencioso do `sent`.
                            connection_truncated = true;
                            catch_up_pending = false;
                            let message = transport_message(
                                &channel,
                                &name,
                                "error",
                                0,
                                json!({ "error": "internal", "message": "falha ao reler o canal" }),
                            );
                            let _ = sink.send(Message::Text(message.to_string().into())).await;
                            continue;
                        }
                    };
                    if target <= sent {
                        // Nada novo desde a posição da conexão: o backlog
                        // terminou (pode ter sido fechado pelo próprio live).
                        catch_up_pending = false;
                        let synced = transport_message(
                            &channel,
                            "server",
                            "synced",
                            sent,
                            json!({ "last_id": sent, "truncated": connection_truncated }),
                        );
                        let _ = sink.send(Message::Text(synced.to_string().into())).await;
                        continue;
                    }
                    if retention_gap(sent, oldest, target) {
                        connection_truncated = true;
                    }
                    // Mesma derivação do handshake: a poda acontece ENTRE as
                    // leituras, então o buraco é detectado pelo primeiro id do
                    // próprio lote — inclusive quando nada sobrou.
                    if replay_skips_gap(batch.first().map(|row| row.id), sent, target) {
                        connection_truncated = true;
                    }
                    let batch_len = batch.len() as i64;
                    let mut last_sent = None;
                    let mut sink_broken = false;
                    for row in batch {
                        last_sent = Some(row.id);
                        let value = stored_value(row);
                        if sink
                            .send(Message::Text(value.to_string().into()))
                            .await
                            .is_err()
                        {
                            sink_broken = true;
                            break;
                        }
                    }
                    if sink_broken {
                        break;
                    }
                    // Lote cheio e ainda longe do high-water: há excedente,
                    // que fica para o próximo passo do `select!` — sem
                    // `synced` falso e sem bloquear os controles do socket.
                    let batch_full = batch_len >= CATCH_UP_BATCH_LIMIT;
                    sent = last_sent.unwrap_or(target);
                    let done = !batch_full || sent >= target;
                    catch_up_pending = !done;
                    if done {
                        let synced = transport_message(
                            &channel,
                            "server",
                            "synced",
                            sent,
                            json!({ "last_id": sent, "truncated": connection_truncated }),
                        );
                        let _ = sink.send(Message::Text(synced.to_string().into())).await;
                    }
                },
            }
        }
        // Remoção condicionada ao token: uma conexão expulsa pela duplicada não
        // pode apagar o registro do novo dono nem anunciar offline dele.
        if let Some(token) = presence_token {
            hub.unregister_proto2(&channel, &name, token).await;
        }
    })
}
