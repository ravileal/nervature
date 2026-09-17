//! Reconcile of the topologia in the boot: aplica the secao `topics` of the file in the banco.
//!
//! **Aditivo by desenho**: creates the that falta and atualiza the that divergiu. Com `dry_run=true`
//! nada and escrito: so relata the that faria (dry-run).
//!
//! Com `prune=true` (flag `--config-prune`, explicita of proposito, never automatica) the
//! subscriber that **not is in the file** and retired (`active = 0`): the cache so carrega
//! `active = 1`, then it for of receber, mas the historico of deliveries fica and desfazer and the
//! UPDATE. Topic outside of the file **not and removed** — it can ter events (FK) and the topic
//! orphan and inerte: quem decide the that and valido and the validacao of the routes, not the poda.
use anyhow::Result;
use sqlx::SqlitePool;
use std::collections::{BTreeMap, BTreeSet};
use tracing::{info, warn};

use crate::db;
use crate::models::{SubscriberSummary, NewSubscriberRequest};
use crate::routes::{SubscriberConfig, EventsConfig};

#[derive(Debug, Default, PartialEq, Eq)]
pub struct Summary {
    pub topics_criados: u64,
    pub subscribers_criados: u64,
    pub subscribers_atualizados: u64,
    /// Aposentados by the flag `--config-prune` (so the that not is in the file).
    pub subscribers_pruned: u64,
}

impl Summary {
    pub fn mudou(&self) -> bool {
        self.topics_criados
            + self.subscribers_criados
            + self.subscribers_atualizados
            + self.subscribers_pruned
            > 0
    }
}

fn para_request(cfg: &SubscriberConfig) -> NewSubscriberRequest {
    NewSubscriberRequest {
        name: cfg.name.clone(),
        url: cfg.url.clone(),
        secret: cfg.secret.clone(),
        max_attempts: cfg.max_attempts,
        backoff_ms: cfg.backoff_ms,
        kind: cfg.kind.clone(),
        command: cfg.command.clone(),
        timeout_ms: cfg.timeout_ms,
    }
}

/// Compara the that the file pede with the that is in the banco.
///
/// `secret` fica of outside of proposito: it not vem of the repo (the file not guarda key),
/// then not can ser motivo pra "update" — senao every boot reescreveria the subscriber.
fn divergiu(atual: &SubscriberSummary, req: &NewSubscriberRequest) -> bool {
    atual.kind != req.kind
        || atual.url != req.url
        || atual.command != req.command
        || atual.timeout_ms != req.timeout_ms
        || atual.max_attempts != req.max_attempts.unwrap_or(5)
        || atual.backoff_ms != req.backoff_ms.unwrap_or(30000)
}

/// Aplica the table in the banco. Returns the that criou/atualizou/aposentou.
pub async fn aplicar(
    pool: &SqlitePool,
    config: &EventsConfig,
    dry_run: bool,
    prune: bool,
) -> Result<Summary> {
    let mut summary = Summary::default();
    let mut ids: BTreeMap<String, i64> = db::topics::list_topics(pool)
        .await?
        .into_iter()
        .map(|t| (t.name, t.id))
        .collect();

    // 1) topics
    for (name, topic) in &config.topics {
        if ids.contains_key(name) {
            continue;
        }
        if dry_run {
            info!("[dry_run] criaria o topic {name}");
            summary.topics_criados += 1;
            continue;
        }
        let created = db::topics::create_topic(pool, name, topic.description.as_deref()).await?;
        info!("topic {name}: created (id={})", created.id);
        ids.insert(name.clone(), created.id);
        summary.topics_criados += 1;
    }

    // 2) subscribers, casando by name DENTRO of the topic
    let com_subscribers = db::topics::list_topics(pool).await?;
    for (name, topic) in &config.topics {
        let Some(topic_id) = ids.get(name).copied() else {
            continue;
        };
        let empty: Vec<SubscriberSummary> = Vec::new();
        let atuais = com_subscribers
            .iter()
            .find(|t| &t.name == name)
            .map(|t| &t.subscribers)
            .unwrap_or(&empty);

        for cfg in &topic.subscribers {
            let req = para_request(cfg);
            match atuais.iter().find(|a| a.name == cfg.name) {
                None => {
                    if dry_run {
                        info!(
                            "[dry_run] criaria o subscriber {} ({}) in {name}",
                            cfg.name, cfg.kind
                        );
                    } else {
                        let created =
                            db::subscribers::create_subscriber(pool, topic_id, &req).await?;
                        info!(
                            "subscriber {} ({}): created (id={}) in {name}",
                            cfg.name, cfg.kind, created.id
                        );
                    }
                    summary.subscribers_criados += 1;
                }
                Some(atual) => {
                    if divergiu(atual, &req) {
                        if dry_run {
                            info!("[dry_run] atualizaria o subscriber {} in {name}", cfg.name);
                        } else {
                            db::subscribers::update_subscriber(pool, atual.id, &req).await?;
                            info!(
                                "subscriber {} in {name}: updated (divergia of file)",
                                cfg.name
                            );
                        }
                        summary.subscribers_atualizados += 1;
                    }
                }
            }
        }
    }

    // 3) prune (so with the flag explicita): aposenta the subscriber that not is in the file
    if prune {
        for topic in &com_subscribers {
            let Some(no_file) = config.topics.get(&topic.name) else {
                warn!(
                    "topic {} not esta in file — mantido (pode have historico)",
                    topic.name
                );
                continue;
            };
            let names: BTreeSet<&str> = no_file
                .subscribers
                .iter()
                .map(|a| a.name.as_str())
                .collect();
            for subscriber in &topic.subscribers {
                if names.contains(subscriber.name.as_str()) {
                    continue;
                }
                if dry_run {
                    info!(
                        "[dry_run] aposentaria o subscriber {} in {}",
                        subscriber.name, topic.name
                    );
                } else {
                    db::subscribers::deactivate_subscriber(pool, subscriber.id).await?;
                    warn!(
                        "subscriber {} in {}: retired (not esta in file)",
                        subscriber.name, topic.name
                    );
                }
                summary.subscribers_pruned += 1;
            }
        }
    }

    Ok(summary)
}
