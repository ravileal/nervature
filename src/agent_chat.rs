use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use serde::{Deserialize, Serialize};
use tokio::sync::broadcast;

use crate::db::agent_chat::AgentChatMessage;

pub fn validate_name(s: &str) -> Result<(), &'static str> {
    let len = s.len();
    if len == 0 || len > 120 {
        return Err("name must be 1..=120 chars");
    }
    if s.bytes()
        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'.' || b == b'_' || b == b'-')
    {
        Ok(())
    } else {
        Err("name must match [a-z0-9._-]")
    }
}

#[derive(Clone, Debug)]
pub struct ChatHub {
    channels: Arc<Mutex<HashMap<String, broadcast::Sender<AgentChatMessage>>>>,
}

impl ChatHub {
    pub fn new() -> Self {
        Self {
            channels: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub fn subscribe(&self, channel: &str) -> broadcast::Receiver<AgentChatMessage> {
        let mut channels = self.channels.lock().expect("chat hub lock poisoned");
        let sender = channels
            .entry(channel.to_string())
            .or_insert_with(|| broadcast::channel(256).0);
        sender.subscribe()
    }

    pub fn publish(&self, msg: AgentChatMessage) {
        let channels = self.channels.lock().expect("chat hub lock poisoned");
        if let Some(sender) = channels.get(&msg.channel) {
            // No-op when there are no subscribers; send error is ignored.
            let _ = sender.send(msg);
        }
    }
}

impl Default for ChatHub {
    fn default() -> Self {
        Self::new()
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ClientMsg {
    Msg { text: String },
    History { before: Option<i64>, limit: Option<i64> },
    Ping,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MsgOut {
    pub id: i64,
    pub channel: String,
    #[serde(rename = "from")]
    pub from: String,
    pub text: String,
    pub ts: String,
    pub kind: String,
}

impl From<AgentChatMessage> for MsgOut {
    fn from(m: AgentChatMessage) -> Self {
        Self {
            id: m.id,
            channel: m.channel,
            from: m.from_name,
            text: m.text,
            ts: m.ts,
            kind: m.kind,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ServerMsg {
    Hello {
        channel: String,
        name: String,
        last_id: Option<i64>,
    },
    History {
        messages: Vec<MsgOut>,
    },
    Msg(MsgOut),
    Error {
        code: String,
        message: String,
    },
    Pong,
}
