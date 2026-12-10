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
use tracing::warn;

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
    /// Acorda o loop para ler o último frame de presença pendente no slot do
    /// peer. O frame em si não viaja na fila: isso permite coalescer estados
    /// rápidos sem perder o final e sem travar o loop de outro peer.
    Presence,
}

/// Canais de controle entregues ao socket proto2. `pending` é o slot coalescido
/// de presença; `kick_rx` é exclusivo da duplicada e tem prioridade no loop.
pub struct Proto2Controls {
    pub token: u64,
    pub(crate) pending: Arc<Mutex<Option<String>>>,
    pub(crate) presence_rx: mpsc::Receiver<Control>,
    pub(crate) kick_rx: mpsc::Receiver<()>,
}

impl Proto2Controls {
    /// Drena o estado mais recente publicado para este peer (se houver).
    pub fn take_presence(&self) -> Option<String> {
        self.pending
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take()
    }
}

struct Proto2Peer {
    state: PresenceState,
    pending: Arc<Mutex<Option<String>>>,
    presence_tx: mpsc::Sender<Control>,
    kick_tx: mpsc::Sender<()>,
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

    /// Admissão proto2: a substituição da MESMA identidade acontece antes do
    /// limite, sob os dois locks, para que uma reconexão com `max=1` não seja
    /// rejeitada enquanto o socket antigo ainda está vivo. A vaga do antigo é
    /// devolvida pelo `Drop` dele; até lá o canal pode ficar uma conexão acima
    /// do limite — nunca com nome distinto, que segue sendo rejeitado.
    pub async fn connect_for_proto2(
        &self,
        channel: &str,
        name: &str,
    ) -> Result<Connection, ChatError> {
        validate_channel(channel)?;
        validate_name(name)?;
        let mut channels = self.lock();
        let mut registry = self.presence_lock();
        let state = channels
            .entry(channel.to_string())
            .or_insert_with(|| ChannelState {
                connections: 0,
                tx: broadcast::channel(256).0,
            });
        let previous = if state.connections >= self.inner.max_connections {
            let key = (channel.to_string(), name.to_string());
            match registry.remove(&key) {
                Some(previous) => Some(previous),
                None => {
                    return Err(invalid(
                        "limit_exceeded",
                        format!(
                            "canal {channel} atingiu {} conexões",
                            self.inner.max_connections
                        ),
                    ));
                }
            }
        } else {
            None
        };
        state.connections += 1;
        let rx = state.tx.subscribe();
        drop(registry);
        drop(channels);
        if let Some(previous) = previous {
            self.kick_peer(channel, name, &previous);
        }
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
    /// dono, ele recebe `Kick` pelo canal exclusivo (nunca compete com
    /// presence); a remoção do antigo só acontece se o token ainda for o dele.
    pub async fn register_proto2(&self, channel: &str, name: &str) -> Proto2Controls {
        let (presence_tx, presence_rx) = mpsc::channel::<Control>(1);
        let (kick_tx, kick_rx) = mpsc::channel::<()>(1);
        let pending = Arc::new(Mutex::new(None));
        let token = self.inner.next_token.fetch_add(1, Ordering::Relaxed);
        let previous = {
            let mut registry = self.presence_lock();
            registry.insert(
                (channel.to_string(), name.to_string()),
                Proto2Peer {
                    state: PresenceState::Online,
                    pending: pending.clone(),
                    presence_tx,
                    kick_tx,
                    token,
                },
            )
        };
        if let Some(previous) = previous {
            self.kick_peer(channel, name, &previous);
        }
        self.broadcast_presence(channel, name, PresenceState::Online)
            .await;
        Proto2Controls {
            token,
            pending,
            presence_rx,
            kick_rx,
        }
    }

    /// Kick tem canal próprio e capacidade 1: nunca fica atrás de um frame de
    /// presence pendente nem depende de timeout para ser entregue. Falha de
    /// entrega é explicitamente registrada (log estruturado), nunca silenciada.
    fn kick_peer(&self, channel: &str, name: &str, previous: &Proto2Peer) {
        match previous.kick_tx.try_send(()) {
            Ok(()) => {}
            Err(mpsc::error::TrySendError::Full(())) => {
                warn!(
                    channel = %channel,
                    name = %name,
                    token = previous.token,
                    "kick já pendente para a conexão anterior"
                );
            }
            Err(mpsc::error::TrySendError::Closed(())) => {
                warn!(
                    channel = %channel,
                    name = %name,
                    token = previous.token,
                    "canal de kick da conexão anterior fechado"
                );
            }
        }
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
        // Upsert atômico no store: duas conexões sobrepostas não podem gravar
        // um ack menor depois de um maior (get-then-set não era atômico).
        self.inner
            .store
            .advance_ack(channel, name, ack_id)
            .await
            .map_err(|_| invalid("internal", "falha ao gravar ack"))?;
        Ok(())
    }

    /// Presence só vai para sockets proto2 registrados (nunca para o próprio
    /// sujeito). Cada peer tem um slot com o último frame: estados rápidos são
    /// coalescidos e o final nunca é perdido quando a fila de sinal está cheia.
    /// Nenhum `send` bloqueante: presença jamais trava o loop de outro peer.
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
        let targets: Vec<(Arc<Mutex<Option<String>>>, mpsc::Sender<Control>)> = {
            let registry = self.presence_lock();
            registry
                .iter()
                .filter(|((peer_channel, peer_name), _)| {
                    peer_channel == channel && peer_name != subject
                })
                .map(|(_, peer)| (peer.pending.clone(), peer.presence_tx.clone()))
                .collect()
        };
        for (pending, tx) in targets {
            // Escreve no slot ANTES de sinalizar: se a fila estiver cheia, o
            // sinal já enfileirado acorda o loop e ele lê o estado final.
            *pending
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(frame.clone());
            match tx.try_send(Control::Presence) {
                Ok(()) | Err(mpsc::error::TrySendError::Full(_)) => {}
                Err(mpsc::error::TrySendError::Closed(_)) => {
                    warn!(
                        channel = %channel,
                        subject = %subject,
                        "socket proto2 saiu antes de receber presence"
                    );
                }
            }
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::init;
    use std::time::Instant;

    async fn hub_with_limit(limit: usize) -> (tempfile::TempDir, AgentChatHub, AgentChatStore) {
        let dir = tempfile::tempdir().expect("tmpdir");
        let pool = init(dir.path().join("hub.sqlite").to_str().expect("path"))
            .await
            .expect("init db");
        let store = AgentChatStore::new(pool);
        let config = AgentChatConfig {
            max_connections_per_channel: limit,
            ..AgentChatConfig::default()
        };
        let hub = AgentChatHub::new_with_config(store.clone(), config);
        (dir, hub, store)
    }

    /// Finding 2: com a fila de controle cheia, o estado final de presença não
    /// pode ser descartado — o último estado precisa chegar ao peer.
    #[tokio::test]
    async fn rapid_presence_changes_coalesce_to_final_state() {
        let (_dir, hub, _store) = hub_with_limit(10).await;
        let mut w1 = hub.register_proto2("geral", "w1").await;
        let w2 = hub.register_proto2("geral", "w2").await;

        // `online(w2)` acorda w1; sem drenar, dois estados novos são publicados
        // em sequência. O sinal é coalescido e o slot guarda o estado final.
        assert!(matches!(w1.presence_rx.try_recv(), Ok(Control::Presence)));
        assert!(w1.take_presence().expect("online").contains("\"online\""));
        assert!(
            hub.set_presence("geral", "w2", w2.token, PresenceState::Busy)
                .await
        );
        assert!(
            hub.set_presence("geral", "w2", w2.token, PresenceState::Idle)
                .await
        );

        assert!(matches!(w1.presence_rx.try_recv(), Ok(Control::Presence)));
        assert!(
            w1.presence_rx.try_recv().is_err(),
            "estados rápidos precisam ser coalescidos em um sinal"
        );
        let final_frame = w1.take_presence().expect("estado final");
        assert!(
            final_frame.contains("\"idle\""),
            "estado final idle precisa chegar ao peer: {final_frame}"
        );
        assert!(
            !final_frame.contains("\"busy\""),
            "estado intermediário não pode ser o final: {final_frame}"
        );
    }

    /// Finding 3: a duplicada precisa entregar o kick mesmo com a fila de
    /// controle da conexão anterior cheia, sem travar no timeout de 500 ms.
    #[tokio::test]
    async fn duplicate_registration_kicks_previous_peer_with_full_queue() {
        let (_dir, hub, _store) = hub_with_limit(10).await;
        let mut first = hub.register_proto2("geral", "agent").await;
        // Dois peers novos enchem a fila de sinal de presence da conexão
        // anterior; o kick não pode ficar preso atrás dela.
        let _w2 = hub.register_proto2("geral", "w2").await;
        let _w3 = hub.register_proto2("geral", "w3").await;
        assert_eq!(
            first.presence_rx.len(),
            1,
            "fila de presence da conexão anterior precisa estar cheia"
        );

        let started = Instant::now();
        let mut second = hub.register_proto2("geral", "agent").await;
        assert!(
            started.elapsed() < Duration::from_millis(200),
            "registro não pode travar no kick da anterior: {:?}",
            started.elapsed()
        );

        assert!(
            matches!(first.kick_rx.try_recv(), Ok(())),
            "kick precisava ser entregue apesar da fila de presence cheia"
        );
        assert!(
            matches!(second.kick_rx.try_recv(), Err(_)),
            "a nova conexão não pode ser expulsa"
        );
    }

    /// Finding 4: dois acks concorrentes não podem regredir o watermark — a
    /// atualização atômica precisa preservar o maior id gravado.
    #[tokio::test]
    async fn ack_upsert_never_regresses_watermark() {
        let (_dir, _hub, store) = hub_with_limit(10).await;
        store.advance_ack("geral", "w1", 7).await.expect("ack 7");
        store.advance_ack("geral", "w1", 5).await.expect("ack 5");
        assert_eq!(
            store.get_ack("geral", "w1").await.expect("get"),
            7,
            "um ack menor não pode sobrescrever o maior"
        );
    }

    /// Finding 5: com limite 1, a reconexão da MESMA identidade precisa
    /// substituir a anterior antes da checagem de capacidade; nome distinto
    /// continua rejeitado com o canal cheio.
    #[tokio::test]
    async fn same_identity_replaces_connection_before_limit() {
        let (_dir, hub, _store) = hub_with_limit(1).await;
        let _first = hub
            .connect("geral", "agent")
            .await
            .expect("primeira conexão");
        let mut registration = hub.register_proto2("geral", "agent").await;

        let second = hub.connect_for_proto2("geral", "agent").await;
        assert!(
            second.is_ok(),
            "reconexão da mesma identidade deve substituir: {second:?}"
        );
        assert!(
            matches!(registration.kick_rx.try_recv(), Ok(())),
            "a conexão anterior precisa receber o kick da substituição"
        );
        let distinct = hub.connect_for_proto2("geral", "outro").await;
        assert_eq!(
            distinct.expect_err("nome distinto com canal cheio").code,
            "limit_exceeded"
        );
    }
}
