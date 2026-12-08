use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use sqlx::SqlitePool;

use super::now;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, sqlx::FromRow)]
pub struct AgentChatMessage {
    pub id: i64,
    pub channel: String,
    pub from_name: String,
    pub kind: String,
    pub text: String,
    pub ts: String,
}

pub async fn insert_message(
    pool: &SqlitePool,
    channel: &str,
    from_name: &str,
    kind: &str,
    text: &str,
) -> Result<AgentChatMessage> {
    let ts = now();
    let row = sqlx::query_as::<_, AgentChatMessage>(
        "INSERT INTO agent_chat_messages (channel, from_name, kind, text, ts) \
         VALUES (?, ?, ?, ?, ?) RETURNING *",
    )
    .bind(channel)
    .bind(from_name)
    .bind(kind)
    .bind(text)
    .bind(ts)
    .fetch_one(pool)
    .await
    .context("inserindo mensagem de agent_chat")?;

    Ok(row)
}

pub async fn list_messages(
    pool: &SqlitePool,
    channel: &str,
    before: Option<i64>,
    limit: i64,
) -> Result<Vec<AgentChatMessage>> {
    if limit <= 0 {
        return Ok(Vec::new());
    }

    let mut rows = match before {
        Some(before_id) => {
            sqlx::query_as::<_, AgentChatMessage>(
                "SELECT id, channel, from_name, kind, text, ts \
                 FROM agent_chat_messages \
                 WHERE channel = ? AND id < ? \
                 ORDER BY id DESC \
                 LIMIT ?",
            )
            .bind(channel)
            .bind(before_id)
            .bind(limit)
            .fetch_all(pool)
            .await
            .context("listando mensagens de agent_chat (before)")?
        }
        None => {
            sqlx::query_as::<_, AgentChatMessage>(
                "SELECT id, channel, from_name, kind, text, ts \
                 FROM agent_chat_messages \
                 WHERE channel = ? \
                 ORDER BY id DESC \
                 LIMIT ?",
            )
            .bind(channel)
            .bind(limit)
            .fetch_all(pool)
            .await
            .context("listando mensagens de agent_chat")?
        }
    };

    rows.reverse();
    Ok(rows)
}
