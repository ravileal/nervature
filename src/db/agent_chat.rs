//! Persistência do chat nativo: id atômico por canal e histórico paginado.
//! Nenhum campo de identidade/tempo vem do cliente — tudo é atribuído aqui ou pelo hub.

use anyhow::{Context, Result};
use sqlx::SqlitePool;
use std::sync::Arc;
use tokio::sync::Mutex;

#[derive(Debug, Clone, sqlx::FromRow)]
pub struct ChatMessage {
    pub id: i64,
    pub channel: String,
    pub from_name: String,
    #[sqlx(rename = "type")]
    pub kind: String,
    pub payload: String,
    pub ts: String,
}

#[derive(Clone)]
pub struct AgentChatStore {
    pool: SqlitePool,
    /// Serializa a atribuição de id; o INSERT também roda em transação.
    insert_lock: Arc<Mutex<()>>,
}

impl AgentChatStore {
    pub fn new(pool: SqlitePool) -> Self {
        Self {
            pool,
            insert_lock: Arc::new(Mutex::new(())),
        }
    }

    /// Insere uma mensagem e devolve o id crescente dentro do canal.
    /// O mutex + transação garantem que publicadores concorrentes não deixem buraco.
    pub async fn insert_message(
        &self,
        channel: &str,
        from_name: &str,
        kind: &str,
        payload: &str,
        ts: &str,
    ) -> Result<i64> {
        let _guard = self.insert_lock.lock().await;
        let mut tx = self.pool.begin().await.context("iniciando transação de chat")?;
        // Proto2: o próximo id vem do high-water persistente do canal, nunca de
        // MAX(id) — a retenção pode ter apagado todas as linhas e o id não pode
        // reiniciar. Incremento e INSERT commitam juntos.
        sqlx::query(
            "INSERT INTO agent_chat_seq (channel, high_water) VALUES (?, 1)
             ON CONFLICT(channel) DO UPDATE SET high_water = agent_chat_seq.high_water + 1",
        )
        .bind(channel)
        .execute(&mut *tx)
        .await
        .context("incrementando sequência do canal")?;
        let next: i64 =
            sqlx::query_scalar("SELECT high_water FROM agent_chat_seq WHERE channel = ?")
                .bind(channel)
                .fetch_one(&mut *tx)
                .await
                .context("lendo próximo id do canal")?;

        sqlx::query(
            "INSERT INTO agent_chat_messages (id, channel, from_name, type, payload, ts)
             VALUES (?, ?, ?, ?, ?, ?)",
        )
        .bind(next)
        .bind(channel)
        .bind(from_name)
        .bind(kind)
        .bind(payload)
        .bind(ts)
        .execute(&mut *tx)
        .await
        .context("inserindo mensagem de chat")?;

        // Confirma que a linha foi escrita antes do commit; o id canônico é o per-canal.
        let rowid: i64 = sqlx::query_scalar("SELECT last_insert_rowid()")
            .fetch_one(&mut *tx)
            .await
            .context("lendo last_insert_rowid")?;
        debug_assert!(rowid > 0, "insert não produziu rowid");

        tx.commit().await.context("fazendo commit da mensagem")?;
        Ok(next)
    }

    /// Histórico em ordem crescente. `before` é exclusivo; `limit` é teto por canal.
    pub async fn history(
        &self,
        channel: &str,
        before: Option<i64>,
        limit: i64,
    ) -> Result<Vec<ChatMessage>> {
        let limit = limit.clamp(1, 200);
        let mut rows: Vec<ChatMessage> = match before {
            Some(before) => {
                sqlx::query_as(
                    "SELECT id, channel, from_name, type, payload, ts
                       FROM agent_chat_messages
                      WHERE channel = ? AND id < ?
                      ORDER BY id DESC LIMIT ?",
                )
                .bind(channel)
                .bind(before)
                .bind(limit)
                .fetch_all(&self.pool)
                .await?
            }
            None => {
                sqlx::query_as(
                    "SELECT id, channel, from_name, type, payload, ts
                       FROM agent_chat_messages
                      WHERE channel = ?
                      ORDER BY id DESC LIMIT ?",
                )
                .bind(channel)
                .bind(limit)
                .fetch_all(&self.pool)
                .await?
            }
        };
        rows.reverse();
        Ok(rows)
    }

    /// Proto2: mensagens retidas com `after < id <= up_to`, em ordem crescente.
    /// Diferente de `history`, não aplica o teto de 200 — o replay do handshake
    /// precisa entregar todo o backlog até o snapshot.
    pub async fn replay_after(
        &self,
        channel: &str,
        after: i64,
        up_to: i64,
    ) -> Result<Vec<ChatMessage>> {
        let rows: Vec<ChatMessage> = sqlx::query_as(
            "SELECT id, channel, from_name, type, payload, ts
               FROM agent_chat_messages
              WHERE channel = ? AND id > ? AND id <= ?
              ORDER BY id ASC",
        )
        .bind(channel)
        .bind(after)
        .bind(up_to)
        .fetch_all(&self.pool)
        .await?;
        Ok(rows)
    }

    /// Proto2 catch-up: como `replay_after`, mas com teto por lote. O
    /// excedente fica para o passo seguinte, mantendo um único lote em memória
    /// por vez mesmo com o high-water avançando durante o drenar.
    pub async fn replay_after_batch(
        &self,
        channel: &str,
        after: i64,
        up_to: i64,
        limit: i64,
    ) -> Result<Vec<ChatMessage>> {
        let rows: Vec<ChatMessage> = sqlx::query_as(
            "SELECT id, channel, from_name, type, payload, ts
               FROM agent_chat_messages
              WHERE channel = ? AND id > ? AND id <= ?
              ORDER BY id ASC LIMIT ?",
        )
        .bind(channel)
        .bind(after)
        .bind(up_to)
        .bind(limit.max(1))
        .fetch_all(&self.pool)
        .await?;
        Ok(rows)
    }

    /// Total de mensagens do canal.
    pub async fn count_messages(&self, channel: &str) -> Result<i64> {
        let total: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM agent_chat_messages WHERE channel = ?",
        )
        .bind(channel)
        .fetch_one(&self.pool)
        .await?;
        Ok(total)
    }

    /// Canais com histórico, em ordem estável (usado pela retenção).
    pub async fn channels(&self) -> Result<Vec<String>> {
        let channels: Vec<String> = sqlx::query_scalar(
            "SELECT DISTINCT channel FROM agent_chat_messages ORDER BY channel",
        )
        .fetch_all(&self.pool)
        .await?;
        Ok(channels)
    }

    /// Remove mensagens do canal mais antigas que `before_ts` (RFC3339 UTC).
    pub async fn delete_before(&self, channel: &str, before_ts: &str) -> Result<u64> {
        let result = sqlx::query(
            "DELETE FROM agent_chat_messages WHERE channel = ? AND ts < ?",
        )
        .bind(channel)
        .bind(before_ts)
        .execute(&self.pool)
        .await?;
        Ok(result.rows_affected())
    }

    /// Remove canais inteiros cuja última mensagem é anterior a `before_ts`
    /// (RFC3339 UTC): apaga mensagens e cursores do canal, mas PRESERVA a
    /// linha em `agent_chat_seq` — o high-water continua, então reutilizar o
    /// nome do canal depois não reinicia os ids (invariante do proto2).
    /// Devolve os nomes removidos, em ordem estável.
    pub async fn delete_idle_channels(&self, before_ts: &str) -> Result<Vec<String>> {
        let idle: Vec<String> = sqlx::query_scalar(
            "SELECT channel FROM agent_chat_messages
              GROUP BY channel HAVING MAX(ts) < ? ORDER BY channel",
        )
        .bind(before_ts)
        .fetch_all(&self.pool)
        .await?;
        for channel in &idle {
            let mut tx = self
                .pool
                .begin()
                .await
                .context("iniciando transação de limpeza de canal ocioso")?;
            sqlx::query("DELETE FROM agent_chat_messages WHERE channel = ?")
                .bind(channel)
                .execute(&mut *tx)
                .await
                .context("removendo mensagens de canal ocioso")?;
            sqlx::query("DELETE FROM agent_chat_cursors WHERE channel = ?")
                .bind(channel)
                .execute(&mut *tx)
                .await
                .context("removendo cursores de canal ocioso")?;
            tx.commit()
                .await
                .context("commit da limpeza de canal ocioso")?;
        }
        Ok(idle)
    }

    /// Mantém no máximo `max` mensagens recentes do canal; outros canais intactos.
    pub async fn delete_excess(&self, channel: &str, max: i64) -> Result<u64> {
        let max = max.max(0);
        let result = sqlx::query(
            "DELETE FROM agent_chat_messages
              WHERE channel = ?
                AND id NOT IN (
                    SELECT id FROM agent_chat_messages
                     WHERE channel = ? ORDER BY id DESC LIMIT ?
                )",
        )
        .bind(channel)
        .bind(channel)
        .bind(max)
        .execute(&self.pool)
        .await?;
        Ok(result.rows_affected())
    }

    /// Proto2: maior id já atribuído ao canal, mesmo que a retenção o tenha
    /// esvaziado. 0 quando o canal nunca teve mensagem.
    pub async fn last_id(&self, channel: &str) -> Result<i64> {
        let id: i64 = sqlx::query_scalar(
            "SELECT COALESCE(
                 (SELECT high_water FROM agent_chat_seq WHERE channel = ?), 0)",
        )
        .bind(channel)
        .fetch_one(&self.pool)
        .await?;
        Ok(id)
    }

    /// Proto2: menor id ainda retido no canal. 0 quando não há linhas.
    pub async fn oldest_id(&self, channel: &str) -> Result<i64> {
        let id: i64 = sqlx::query_scalar(
            "SELECT COALESCE(MIN(id), 0) FROM agent_chat_messages WHERE channel = ?",
        )
        .bind(channel)
        .fetch_one(&self.pool)
        .await?;
        Ok(id)
    }

    /// Proto2: ack watermark de `(channel, name)`; 0 quando nunca gravado.
    pub async fn get_ack(&self, channel: &str, name: &str) -> Result<i64> {
        let ack: i64 = sqlx::query_scalar(
            "SELECT COALESCE(
                 (SELECT ack_id FROM agent_chat_cursors
                   WHERE channel = ? AND name = ?), 0)",
        )
        .bind(channel)
        .bind(name)
        .fetch_one(&self.pool)
        .await?;
        Ok(ack)
    }

    /// Proto2: avança o watermark de ack de forma atômica. O `MAX` no UPSERT
    /// impede que duas conexões sobrepostas regredam o cursor: a menor das
    /// duas escritas nunca sobrescreve a maior, mesmo sem lock de aplicação.
    pub async fn advance_ack(&self, channel: &str, name: &str, ack_id: i64) -> Result<()> {
        let updated_at = crate::db::now();
        sqlx::query(
            "INSERT INTO agent_chat_cursors (channel, name, ack_id, updated_at)
             VALUES (?, ?, ?, ?)
             ON CONFLICT(channel, name) DO UPDATE SET
                 ack_id = MAX(agent_chat_cursors.ack_id, excluded.ack_id),
                 updated_at = CASE
                     WHEN excluded.ack_id > agent_chat_cursors.ack_id
                     THEN excluded.updated_at ELSE agent_chat_cursors.updated_at END",
        )
        .bind(channel)
        .bind(name)
        .bind(ack_id)
        .bind(updated_at)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// Grava o ack exatamente como recebido (usado por testes e utilitários).
    /// O caminho do hub usa `advance_ack`, que nunca regrede o watermark.
    pub async fn set_ack(&self, channel: &str, name: &str, ack_id: i64) -> Result<()> {
        let updated_at = crate::db::now();
        sqlx::query(
            "INSERT INTO agent_chat_cursors (channel, name, ack_id, updated_at)
             VALUES (?, ?, ?, ?)
             ON CONFLICT(channel, name) DO UPDATE SET
                 ack_id = excluded.ack_id,
                 updated_at = excluded.updated_at",
        )
        .bind(channel)
        .bind(name)
        .bind(ack_id)
        .bind(updated_at)
        .execute(&self.pool)
        .await?;
        Ok(())
    }
}
