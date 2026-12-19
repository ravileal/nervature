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
/// Janela do loop de limpeza de canais ociosos de agentes (1h).
pub const IDLE_INTERVALO: StdDuration = StdDuration::from_secs(60 * 60);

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

/// Remove canais de agentes sem mensagem desde `before_ts` (RFC3339 UTC).
pub async fn clean_idle_agent_chats(
    pool: SqlitePool,
    before_ts: &str,
) -> anyhow::Result<Vec<String>> {
    Ok(crate::db::agent_chat::AgentChatStore::new(pool)
        .delete_idle_channels(before_ts)
        .await?)
}

/// Spawn usado pelo binário do hub junto de `retention::run`.
/// Sobe dois loops independentes: a retenção por dias (6h) e a limpeza
/// horária de canais ociosos; o handle devolvido é o da retenção por dias.
pub fn spawn_agent_chat_retention(
    pool: SqlitePool,
    config: crate::agent_chat_config::AgentChatConfig,
) -> tokio::task::JoinHandle<()> {
    let idle_pool = pool.clone();
    tokio::spawn(async move {
        run_agent_chat_idle(idle_pool, config).await;
    });
    tokio::spawn(async move {
        run_agent_chat(pool, config).await;
    })
}

/// Loop horário de limpeza de canais de agentes ociosos: canal cuja última
/// mensagem passou de `idle_cleanup_hours` perde mensagens e cursores (a
/// sequência de ids é preservada pelo store). `0` desliga.
pub async fn run_agent_chat_idle(
    pool: SqlitePool,
    config: crate::agent_chat_config::AgentChatConfig,
) {
    if config.idle_cleanup_hours <= 0 {
        info!("agent-chat idle cleanup desligada (idle-cleanup-hours 0)");
        return;
    }
    let store = crate::db::agent_chat::AgentChatStore::new(pool);
    let mut intervalo =
        tokio::time::interval_at(tokio::time::Instant::now() + ATRASO_INICIAL, IDLE_INTERVALO);
    loop {
        intervalo.tick().await;
        let corte = db::formatar(Utc::now() - Duration::hours(config.idle_cleanup_hours));
        match store.delete_idle_channels(&corte).await {
            Ok(removed) if !removed.is_empty() => {
                for channel in &removed {
                    info!(channel = %channel, "agent_chat_idle_removed");
                }
                info!(count = removed.len(), "agent_chat_idle_cleanup");
            }
            Ok(_) => {}
            Err(e) => error!("agent-chat idle cleanup: {e}"),
        }
    }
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
        let removed_logs = match crate::logstore::LogStore::new(pool.clone())
            .delete_before(&corte)
            .await
        {
            Ok(removed) => removed,
            Err(e) => {
                error!("failure in log retention: {}", e);
                0
            }
        };
        match db::limpar_retention(&pool, &corte).await {
            Ok((deliveries, attempts, events)) => {
                info!(
                    "retention: {} deliveries, {} attempts, {} events and {} logs removed",
                    deliveries, attempts, events, removed_logs
                );
            }
            Err(e) => {
                error!("failure in retention: {}", e);
                info!("retention: {} logs removed", removed_logs);
            }
        }
    }
}
