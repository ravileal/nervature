//! Hub de canais do chat nativo: validação centralizada, conexões por canal e
//! broadcast via `tokio::sync::broadcast`. A persistência é de `db::agent_chat`.

use crate::agent_chat_config::AgentChatConfig;
use crate::db::agent_chat::AgentChatStore;
use serde::Serialize;
use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, Mutex, MutexGuard};
use tokio::sync::broadcast;

const MAX_TOKEN_BYTES: usize = 120;
const MAX_TEXT_BYTES: usize = 8192;

#[derive(Debug, Clone, Serialize)]
pub struct AgentChatMessage {
    pub id: i64,
    pub channel: String,
    pub from: String,
    pub ts: String,
    #[serde(rename = "type")]
    pub kind: String,
    pub payload: serde_json::Value,
}

#[derive(Debug)]
pub struct ChatError {
    pub code: &'static str,
    pub message: String,
}

impl fmt::Display for ChatError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.code, self.message)
    }
}

impl std::error::Error for ChatError {}

fn invalid(code: &'static str, message: impl Into<String>) -> ChatError {
    ChatError {
        code,
        message: message.into(),
    }
}

fn valid_token(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= MAX_TOKEN_BYTES
        && value
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'.' | b'_' | b'-'))
}

fn validate_name(name: &str) -> Result<(), ChatError> {
    if valid_token(name) {
        Ok(())
    } else {
        Err(invalid(
            "invalid_name",
            "name deve ser [a-z0-9._-] com 1 a 120 caracteres",
        ))
    }
}

pub fn validate_channel(channel: &str) -> Result<(), ChatError> {
    if !valid_token(channel) {
        return Err(invalid(
            "invalid_channel",
            "canal deve ser [a-z0-9._-] com 1 a 120 caracteres",
        ));
    }
    // Namespace reservado pela skill v1.0: chat nativo nunca reutiliza esses tópicos.
    if channel.starts_with("agent.req.") || channel.starts_with("agent.reply.") {
        return Err(invalid(
            "invalid_channel",
            "agent.req.* e agent.reply.* pertencem à skill v1.0",
        ));
    }
    Ok(())
}

struct ChannelState {
    connections: usize,
    tx: broadcast::Sender<AgentChatMessage>,
}

struct HubInner {
    store: AgentChatStore,
    max_connections: usize,
    max_msgs_per_channel: i64,
    channels: Mutex<HashMap<String, ChannelState>>,
}

#[derive(Clone)]
pub struct AgentChatHub {
    inner: Arc<HubInner>,
}

impl AgentChatHub {
    pub fn new_with_config(store: AgentChatStore, config: AgentChatConfig) -> Self {
        Self {
            inner: Arc::new(HubInner {
                store,
                max_connections: config.max_connections_per_channel,
                max_msgs_per_channel: config.max_msgs_per_channel,
                channels: Mutex::new(HashMap::new()),
            }),
        }
    }

    pub fn new(store: AgentChatStore, max_connections: usize) -> Self {
        Self::new_with_config(
            store,
            AgentChatConfig {
                max_connections_per_channel: max_connections,
                ..AgentChatConfig::default()
            },
        )
    }

    fn lock(&self) -> MutexGuard<'_, HashMap<String, ChannelState>> {
        self.inner
            .channels
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub async fn connect(&self, channel: &str, name: &str) -> Result<Connection, ChatError> {
        validate_channel(channel)?;
        validate_name(name)?;
        let mut channels = self.lock();
        let state = channels
            .entry(channel.to_string())
            .or_insert_with(|| ChannelState {
                connections: 0,
                tx: broadcast::channel(256).0,
            });
        if state.connections >= self.inner.max_connections {
            return Err(invalid(
                "limit_exceeded",
                format!("canal {channel} atingiu {} conexões", self.inner.max_connections),
            ));
        }
        state.connections += 1;
        let rx = state.tx.subscribe();
        drop(channels);
        Ok(Connection {
            hub: self.clone(),
            channel: channel.to_string(),
            name: name.to_string(),
            rx,
        })
    }

    /// Persiste, faz broadcast APÓS o commit e devolve a mensagem com id/ts/from do servidor.
    pub async fn publish(
        &self,
        channel: &str,
        from: &str,
        text: &str,
    ) -> Result<AgentChatMessage, ChatError> {
        validate_channel(channel)?;
        validate_name(from)?;
        if text.len() > MAX_TEXT_BYTES {
            return Err(invalid(
                "invalid_message",
                format!("texto de {} bytes passa o limite de {MAX_TEXT_BYTES}", text.len()),
            ));
        }
        // DELETE por canal ANTES de inserir quando o teto estourar; outros canais intactos.
        self.inner
            .store
            .delete_excess(channel, self.inner.max_msgs_per_channel.saturating_sub(1))
            .await
            .map_err(|_| invalid("internal", "falha ao aplicar retenção"))?;
        let ts = crate::db::now();
        let payload = serde_json::json!({ "text": text });
        let id = self
            .inner
            .store
            .insert_message(channel, from, "msg", &payload.to_string(), &ts)
            .await
            // B1: detalhe do sqlx nunca entra em ChatError nem na resposta HTTP.
            .map_err(|_| invalid("internal", "falha ao persistir mensagem"))?;
        let message = AgentChatMessage {
            id,
            channel: channel.to_string(),
            from: from.to_string(),
            ts,
            kind: "msg".to_string(),
            payload,
        };
        let tx = self
            .lock()
            .entry(channel.to_string())
            .or_insert_with(|| ChannelState {
                connections: 0,
                tx: broadcast::channel(256).0,
            })
            .tx
            .clone();
        let _ = tx.send(message.clone());
        Ok(message)
    }
}

pub struct Connection {
    hub: AgentChatHub,
    channel: String,
    #[allow(dead_code)]
    name: String,
    rx: broadcast::Receiver<AgentChatMessage>,
}

impl fmt::Debug for Connection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Connection")
            .field("channel", &self.channel)
            .field("name", &self.name)
            .finish()
    }
}

impl Connection {
    /// Novo receiver para SSE/WS sem encerrar a conexão (e sem derrubar o contador).
    pub fn receiver(&mut self) -> broadcast::Receiver<AgentChatMessage> {
        self.rx.resubscribe()
    }

    pub async fn recv(&mut self) -> Option<AgentChatMessage> {
        self.rx.recv().await.ok()
    }

    pub fn name(&self) -> &str {
        &self.name
    }
}

impl Drop for Connection {
    fn drop(&mut self) {
        let mut channels = self.hub.lock();
        if let Some(state) = channels.get_mut(&self.channel) {
            state.connections = state.connections.saturating_sub(1);
        }
    }
}
