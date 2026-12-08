use chrono::{Duration, Utc};
use sqlx::SqlitePool;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration as StdDuration;
use tracing::{error, info};

use crate::db;

/// Periodo do loop de retention.
pub const INTERVALO: StdDuration = StdDuration::from_secs(6 * 60 * 60);
/// Atraso do PRIMEIRO tick: evita coincidir com o boot do dispatcher e do backup.
pub const ATRASO_INICIAL: StdDuration = StdDuration::from_secs(5 * 60);

/// Remove mensagens antigas de UM canal; os demais permanecem intactos.
pub async fn clean_agent_chat(
    pool: SqlitePool,
    channel: &str,
    before_ts: &str,
) -> anyhow::Result<u64> {
    Ok(crate::db::agent_chat::AgentChatStore::new(pool)
        .delete_before(channel, before_ts)
        .await?)
}

static AGENT_CHAT_RETENTION_STARTED: AtomicBool = AtomicBool::new(false);

pub fn agent_chat_retention_started() -> bool {
    AGENT_CHAT_RETENTION_STARTED.load(Ordering::SeqCst)
}

/// Spawn usado pelo binário do hub junto de `retention::run`.
pub fn spawn_agent_chat_retention(
    pool: SqlitePool,
    config: crate::agent_chat_config::AgentChatConfig,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        run_agent_chat(pool, config).await;
    })
}

/// Loop periódico de retenção do chat nativo, isolado por canal.
pub async fn run_agent_chat(
    pool: SqlitePool,
    config: crate::agent_chat_config::AgentChatConfig,
) {
    AGENT_CHAT_RETENTION_STARTED.store(true, Ordering::SeqCst);
    if config.retention_days <= 0 {
        info!("agent-chat retention desligada (retention-days 0)");
        return;
    }
    let store = crate::db::agent_chat::AgentChatStore::new(pool);
    let mut intervalo =
        tokio::time::interval_at(tokio::time::Instant::now() + ATRASO_INICIAL, INTERVALO);
    loop {
        intervalo.tick().await;
        let corte = db::formatar(Utc::now() - Duration::days(config.retention_days));
        match store.channels().await {
            Ok(channels) => {
                for channel in channels {
                    match store.delete_before(&channel, &corte).await {
                        Ok(removed) => info!(channel = %channel, removed, "agent_chat_retention"),
                        Err(e) => error!("agent-chat retention: {e}"),
                    }
                }
            }
            Err(e) => error!("agent-chat retention: {e}"),
        }
    }
}

pub async fn run(pool: SqlitePool, retention_days: i64) {
    if retention_days <= 0 {
        info!("retention desligada (--retention-days 0)");
        return;
    }

    let mut intervalo =
        tokio::time::interval_at(tokio::time::Instant::now() + ATRASO_INICIAL, INTERVALO);
    loop {
        intervalo.tick().await;

        let corte = db::formatar(Utc::now() - Duration::days(retention_days));
        match db::limpar_retention(&pool, &corte).await {
            Ok((deliveries, attempts, events)) => {
                info!(
                    "retention: {} deliveries, {} attempts and {} events removed",
                    deliveries, attempts, events
                );
            }
            Err(e) => error!("failure in retention: {}", e),
        }
    }
}
