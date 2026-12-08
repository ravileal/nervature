use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::get;
use axum::{Json, Router};
use futures_util::{SinkExt, StreamExt};
use serde::Deserialize;
use serde_json::json;
use tokio::sync::broadcast;

use crate::agent_chat::{validate_name, ClientMsg, MsgOut, ServerMsg};
use crate::api::AppState;
use crate::db;

#[derive(Debug, Deserialize)]
struct WsQuery {
    name: Option<String>,
    limit: Option<i64>,
}

pub fn router() -> Router<AppState> {
    Router::new().route("/agent-chat/{channel}/ws", get(ws_handler))
}

fn bad_request(msg: &str) -> (StatusCode, Json<serde_json::Value>) {
    (StatusCode::BAD_REQUEST, Json(json!({"error": msg})))
}

fn clamp_limit(limit: Option<i64>, default: i64) -> i64 {
    let v = limit.unwrap_or(default);
    v.clamp(1, 200)
}

async fn ws_handler(
    ws: WebSocketUpgrade,
    Path(channel): Path<String>,
    Query(q): Query<WsQuery>,
    State(state): State<AppState>,
) -> impl IntoResponse {
    if let Err(e) = validate_name(&channel) {
        return bad_request(&format!("invalid channel: {e}")).into_response();
    }

    let Some(name) = q.name.as_deref() else {
        return bad_request("missing name").into_response();
    };
    if let Err(e) = validate_name(name) {
        return bad_request(&format!("invalid name: {e}")).into_response();
    }

    let limit = clamp_limit(q.limit, 50);
    let channel_owned = channel;
    let name_owned = name.to_string();

    ws.on_upgrade(move |socket| async move {
        if let Err(e) = handle_socket(socket, state, channel_owned, name_owned, limit).await {
            tracing::warn!(error = %e, "agent_chat ws ended with error");
        }
    })
    .into_response()
}

async fn send_json(socket: &mut WebSocket, msg: &ServerMsg) -> anyhow::Result<()> {
    let text = serde_json::to_string(msg)?;
    socket.send(Message::Text(text.into())).await?;
    Ok(())
}

async fn handle_socket(
    mut socket: WebSocket,
    state: AppState,
    channel: String,
    name: String,
    limit: i64,
) -> anyhow::Result<()> {
    // Subscribe before loading history to reduce missed messages.
    let mut rx: broadcast::Receiver<db::agent_chat::AgentChatMessage> =
        state.agent_chat.subscribe(&channel);

    let history_rows = db::agent_chat::list_messages(&state.pool, &channel, None, limit).await?;
    let last_id = history_rows.last().map(|m| m.id);
    let hello = ServerMsg::Hello {
        channel: channel.clone(),
        name: name.clone(),
        last_id,
    };
    send_json(&mut socket, &hello).await?;

    let history = ServerMsg::History {
        messages: history_rows.into_iter().map(MsgOut::from).collect(),
    };
    send_json(&mut socket, &history).await?;

    loop {
        tokio::select! {
            maybe_ws = socket.recv() => {
                let Some(msg) = maybe_ws else {
                    break;
                };
                let msg = match msg {
                    Ok(m) => m,
                    Err(_) => break,
                };
                match msg {
                    Message::Text(text) => {
                        let parsed: Result<ClientMsg, _> = serde_json::from_str(&text);
                        match parsed {
                            Err(_) => {
                                let err = ServerMsg::Error {
                                    code: "invalid_json".to_string(),
                                    message: "invalid json".to_string(),
                                };
                                send_json(&mut socket, &err).await?;
                            }
                            Ok(ClientMsg::Ping) => {
                                send_json(&mut socket, &ServerMsg::Pong).await?;
                            }
                            Ok(ClientMsg::History { before, limit }) => {
                                let lim = clamp_limit(limit, 50);
                                let rows = db::agent_chat::list_messages(
                                    &state.pool,
                                    &channel,
                                    before,
                                    lim,
                                )
                                .await?;
                                let resp = ServerMsg::History {
                                    messages: rows.into_iter().map(MsgOut::from).collect(),
                                };
                                send_json(&mut socket, &resp).await?;
                            }
                            Ok(ClientMsg::Msg { text }) => {
                                if text.is_empty() || text.len() > 8192 {
                                    let err = ServerMsg::Error {
                                        code: "invalid_message".to_string(),
                                        message: "message must be 1..=8192 bytes".to_string(),
                                    };
                                    send_json(&mut socket, &err).await?;
                                    continue;
                                }
                                let saved = db::agent_chat::insert_message(
                                    &state.pool,
                                    &channel,
                                    &name,
                                    "msg",
                                    &text,
                                )
                                .await?;
                                state.agent_chat.publish(saved);
                            }
                        }
                    }
                    Message::Close(_) => break,
                    Message::Ping(payload) => {
                        // respond to ws-level ping to be polite
                        let _ = socket.send(Message::Pong(payload)).await;
                    }
                    Message::Pong(_) => {}
                    Message::Binary(_) => {
                        let err = ServerMsg::Error {
                            code: "invalid_message".to_string(),
                            message: "binary messages are not supported".to_string(),
                        };
                        send_json(&mut socket, &err).await?;
                    }
                }
            }
            recv = rx.recv() => {
                match recv {
                    Ok(msg) => {
                        let out = ServerMsg::Msg(MsgOut::from(msg));
                        send_json(&mut socket, &out).await?;
                    }
                    Err(broadcast::error::RecvError::Lagged(_)) => {
                        // skip lagged messages; client can request history
                        continue;
                    }
                    Err(broadcast::error::RecvError::Closed) => break,
                }
            }
        }
    }

    Ok(())
}
