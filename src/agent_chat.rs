//! Hub de canais do chat nativo: validação centralizada, conexões por canal e
//! broadcast via `tokio::sync::broadcast`. A persistência é de `db::agent_chat`.

use crate::agent_chat_config::AgentChatConfig;
use crate::db::agent_chat::AgentChatStore;
use serde::Serialize;
use serde_json::json;
use std::collections::HashMap;
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;
use tokio::sync::{broadcast, mpsc};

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

/// Estado declarado de um peer proto2. `Offline` só nasce no disconnect; o
/// cliente declara apenas online/idle/busy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PresenceState {
    Online,
    Idle,
    Busy,
    Offline,
}

impl PresenceState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Online => "online",
            Self::Idle => "idle",
            Self::Busy => "busy",
            Self::Offline => "offline",
        }
    }

    /// Estados aceitos do cliente; `offline` é exclusivo do servidor.
    pub fn from_client(state: &str) -> Option<Self> {
        match state {
            "online" => Some(Self::Online),
            "idle" => Some(Self::Idle),
            "busy" => Some(Self::Busy),
            _ => None,
        }
    }
}

/// Comando fora-da-banda do loop de um peer proto2.
#[derive(Debug)]
pub enum Control {
    /// Outra conexão assumiu `(channel, name)`; o loop emite
    /// `error/duplicate_connection` e encerra.
    Kick,
    /// Frame de presence já serializado para repassar ao socket.
    Frame(String),
}

struct Proto2Peer {
    state: PresenceState,
    tx: mpsc::Sender<Control>,
    token: u64,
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
    /// Dono único do registry proto2 (nunca `get_ws`): `(channel, name)` vivo.
    presence: Mutex<HashMap<(String, String), Proto2Peer>>,
    /// Serializa commit→broadcast por canal: dois publishes concorrentes não
    /// podem emitir o id maior antes do menor.
    publish_locks: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    next_token: AtomicU64,
}

/// Atraso injetado ONLY no canal `sendrace`, UMA vez, entre o commit e o
/// broadcast do próximo publish. Simula deterministicamente a janela em que o
/// primeiro publicador já commitou mas ainda não publicou, e outro publicador
/// pode ultrapassá-lo.
static PUBLISH_SEND_DELAY_MS: AtomicU64 = AtomicU64::new(0);
static PUBLISH_SEND_DELAY_ARMED: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

pub fn set_publish_send_delay_once_for_tests(milliseconds: u64) {
    PUBLISH_SEND_DELAY_MS.store(milliseconds, Ordering::SeqCst);
    PUBLISH_SEND_DELAY_ARMED.store(milliseconds > 0, Ordering::SeqCst);
}

/// Frame de controle server→client no envelope de seis chaves. Fonte única da
/// convenção `id`/`from` usada pelo hub (presence) e pelo endpoint WS.
pub fn control_frame(
    channel: &str,
    from: &str,
    kind: &str,
    id: i64,
    payload: serde_json::Value,
) -> serde_json::Value {
    json!({
        "id": id,
        "channel": channel,
        "from": from,
        "ts": crate::db::now(),
        "type": kind,
        "payload": payload,
    })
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
                presence: Mutex::new(HashMap::new()),
                publish_locks: Mutex::new(HashMap::new()),
                next_token: AtomicU64::new(1),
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

    fn presence_lock(&self) -> MutexGuard<'_, HashMap<(String, String), Proto2Peer>> {
        self.inner
            .presence
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Lock de publicação do canal, mantido do commit até o broadcast.
    fn publish_lock(&self, channel: &str) -> Arc<tokio::sync::Mutex<()>> {
        let mut locks = self
            .inner
            .publish_locks
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        locks.entry(channel.to_string()).or_default().clone()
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

    /// Persiste, faz broadcast APÓS o commit e devolve a mensagem com id/ts/from
    /// do servidor. `to` é anotação (nunca filtro de entrega): validado como
    /// token e gravado como `{"text":..., "to":...}`.
    pub async fn publish(
        &self,
        channel: &str,
        from: &str,
        text: &str,
        to: Option<&str>,
    ) -> Result<AgentChatMessage, ChatError> {
        validate_channel(channel)?;
        validate_name(from)?;
        if text.len() > MAX_TEXT_BYTES {
            return Err(invalid(
                "invalid_message",
                format!("texto de {} bytes passa o limite de {MAX_TEXT_BYTES}", text.len()),
            ));
        }
        // `to` inválido nada persiste: valida antes da retenção e do INSERT.
        if let Some(to) = to {
            if !valid_token(to) {
                return Err(invalid(
                    "invalid_message",
                    "to deve ser [a-z0-9._-] com 1 a 120 caracteres",
                ));
            }
        }
        // Commit e broadcast no mesmo lock por canal: o id N publicado é menor
        // que qualquer id do próximo publicador, então o filtro live `id <= sent`
        // nunca descarta uma mensagem que ainda vai chegar. O lock cobre também
        // a retenção para manter a janela do insert fechada.
        let publish_lock = self.publish_lock(channel);
        let _publish_guard = publish_lock.lock().await;
        // DELETE por canal ANTES de inserir quando o teto estourar; outros canais intactos.
        self.inner
            .store
            .delete_excess(channel, self.inner.max_msgs_per_channel.saturating_sub(1))
            .await
            .map_err(|_| invalid("internal", "falha ao aplicar retenção"))?;
        let ts = crate::db::now();
        let payload = match to {
            Some(to) => json!({ "text": text, "to": to }),
            None => json!({ "text": text }),
        };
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
        if channel == "sendrace" && PUBLISH_SEND_DELAY_ARMED.swap(false, Ordering::SeqCst) {
            let delay = PUBLISH_SEND_DELAY_MS.load(Ordering::SeqCst);
            if delay > 0 {
                tokio::time::sleep(Duration::from_millis(delay)).await;
            }
        }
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

    /// Registra o peer proto2 como dono de `(channel, name)`. Se já houver um
    /// dono, ele recebe `Kick` e o novo token assume; a remoção do antigo só
    /// acontece se o token ainda for o dele.
    pub async fn register_proto2(
        &self,
        channel: &str,
        name: &str,
        tx: mpsc::Sender<Control>,
    ) -> u64 {
        let token = self.inner.next_token.fetch_add(1, Ordering::Relaxed);
        let previous = {
            let mut registry = self.presence_lock();
            registry.insert(
                (channel.to_string(), name.to_string()),
                Proto2Peer {
                    state: PresenceState::Online,
                    tx,
                    token,
                },
            )
        };
        if let Some(previous) = previous {
            // Capacidade 1: não pode ficar preso atrás de um peer com o socket
            // travado, mas dá tempo do loop dele drenar uma presence pendente.
            let _ =
                tokio::time::timeout(Duration::from_millis(500), previous.tx.send(Control::Kick))
                    .await;
        }
        self.broadcast_presence(channel, name, PresenceState::Online)
            .await;
        token
    }

    /// Atualiza o estado do peer se o token ainda for o dono. Devolve se mudou.
    pub async fn set_presence(
        &self,
        channel: &str,
        name: &str,
        token: u64,
        state: PresenceState,
    ) -> bool {
        let changed = {
            let mut registry = self.presence_lock();
            match registry.get_mut(&(channel.to_string(), name.to_string())) {
                Some(peer) if peer.token == token && peer.state != state => {
                    peer.state = state;
                    true
                }
                _ => false,
            }
        };
        if changed {
            self.broadcast_presence(channel, name, state).await;
        }
        changed
    }

    /// Remove o peer somente se o token ainda for o dele; se removeu, anuncia
    /// `offline` aos demais. O kick da duplicada não remove o novo dono.
    pub async fn unregister_proto2(&self, channel: &str, name: &str, token: u64) {
        let removed = {
            let mut registry = self.presence_lock();
            let key = (channel.to_string(), name.to_string());
            if registry.get(&key).is_some_and(|peer| peer.token == token) {
                registry.remove(&key);
                true
            } else {
                false
            }
        };
        if removed {
            self.broadcast_presence(channel, name, PresenceState::Offline)
                .await;
        }
    }

    /// Snapshot pós-`synced`: peers proto2 do canal, exceto o próprio, em ordem
    /// estável de nome.
    pub fn presence_snapshot(&self, channel: &str, exclude: &str) -> Vec<(String, PresenceState)> {
        let registry = self.presence_lock();
        let mut peers: Vec<(String, PresenceState)> = registry
            .iter()
            .filter(|((peer_channel, peer_name), _)| {
                peer_channel == channel && peer_name != exclude
            })
            .map(|((_, peer_name), peer)| (peer_name.clone(), peer.state))
            .collect();
        peers.sort_by(|left, right| left.0.cmp(&right.0));
        peers
    }

    /// Persiste o ack com monotonicidade: `id <=` o já gravado é ignorado e
    /// `id > last_id` é `invalid_ack` sem gravar nada.
    pub async fn ack(&self, channel: &str, name: &str, ack_id: i64) -> Result<(), ChatError> {
        validate_channel(channel)?;
        validate_name(name)?;
        let last_id = self
            .inner
            .store
            .last_id(channel)
            .await
            .map_err(|_| invalid("internal", "falha ao ler last_id"))?;
        if ack_id > last_id {
            return Err(invalid(
                "invalid_ack",
                format!("ack {ack_id} passa o last_id {last_id} do canal"),
            ));
        }
        let stored = self
            .inner
            .store
            .get_ack(channel, name)
            .await
            .map_err(|_| invalid("internal", "falha ao ler ack"))?;
        if ack_id <= stored {
            return Ok(());
        }
        self.inner
            .store
            .set_ack(channel, name, ack_id)
            .await
            .map_err(|_| invalid("internal", "falha ao gravar ack"))?;
        Ok(())
    }

    /// Presence só vai para sockets proto2 registrados (nunca para o próprio
    /// sujeito). Capacidade 1 por peer: presença é estado declarado, best-effort,
    /// e jamais pode travar o loop de outro peer.
    async fn broadcast_presence(&self, channel: &str, subject: &str, state: PresenceState) {
        let id = self.inner.store.last_id(channel).await.unwrap_or(0);
        let frame = control_frame(
            channel,
            subject,
            "presence",
            id,
            json!({ "name": subject, "state": state.as_str() }),
        )
        .to_string();
        let targets: Vec<mpsc::Sender<Control>> = {
            let registry = self.presence_lock();
            registry
                .iter()
                .filter(|((peer_channel, peer_name), _)| {
                    peer_channel == channel && peer_name != subject
                })
                .map(|(_, peer)| peer.tx.clone())
                .collect()
        };
        for tx in targets {
            let _ = tx.try_send(Control::Frame(frame.clone()));
        }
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
