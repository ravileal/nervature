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
//!
//! The `activities` section (§2.7) is reconciled the same way, keyed by `slug`: missing = created,
//! divergent = updated, absent from the file + `prune` = paused (never deleted, so the run history
//! survives). History and the manual pause are the database's business and are never rewritten.
use anyhow::{Context, Result};
use chrono::Utc;
use serde_json::Value;
use sqlx::SqlitePool;
use std::collections::{BTreeMap, BTreeSet};
use tracing::{info, warn};

use crate::db;
use crate::models::{
    Activity, ActivityFilter, ActivityPause, NewActivityRequest, NewSubscriberRequest,
    SubscriberSummary,
};
use crate::routes::{ActivityConfig, EventsConfig, PipelineConfig, SubscriberConfig};
use crate::schedule;

#[derive(Debug, Default, PartialEq, Eq, Clone, serde::Serialize)]
pub struct Summary {
    pub topics_criados: u64,
    pub subscribers_criados: u64,
    pub subscribers_atualizados: u64,
    /// Aposentados by the flag `--config-prune` (so the that not is in the file).
    pub subscribers_pruned: u64,
    /// Activities created from the `activities` section.
    pub activities_created: u64,
    /// Activities whose stored row diverged from the file and were rewritten.
    pub activities_updated: u64,
    /// Activities paused because `prune` and the file no longer declares them.
    pub activities_pruned: u64,
    /// Pipelines created from the `pipelines` section.
    pub pipelines_created: u64,
    /// Pipelines whose stored row diverged from the file and were rewritten (or re-enabled).
    pub pipelines_updated: u64,
    /// Pipelines disabled because the file no longer declares them (never deleted).
    pub pipelines_disabled: u64,
    pub ephemeral_created: u64,
    pub ephemeral_updated: u64,
    pub ephemeral_disabled: u64,
}

impl Summary {
    pub fn mudou(&self) -> bool {
        self.topics_criados
            + self.subscribers_criados
            + self.subscribers_atualizados
            + self.subscribers_pruned
            + self.activities_created
            + self.activities_updated
            + self.activities_pruned
            + self.pipelines_created
            + self.pipelines_updated
            + self.pipelines_disabled
            + self.ephemeral_created
            + self.ephemeral_updated
            + self.ephemeral_disabled
            > 0
    }
}

/// Builds the create/PATCH-shaped request of one subscriber of the file.
///
/// The legacy `output_kind`/`output_topic` pair is normalized into a single
/// `{"kind":"stream", ...}` sink and written to the `outputs` column; a subscriber that declares
/// both shapes is ambiguous and refuses the boot (same rule as the create route).
///
/// Sinks that are shaped right but point at a missing `event` topic are rejected by the caller,
/// which owns the map of known topics.
fn para_request(cfg: &SubscriberConfig) -> Result<NewSubscriberRequest> {
    let sinks = crate::outputs::resolve(
        &cfg.kind,
        cfg.outputs.as_deref(),
        cfg.output_kind.as_deref(),
        cfg.output_topic.as_deref(),
    )
    .map_err(|e| anyhow::anyhow!("subscriber {}: {}", cfg.name, e))?;

    Ok(NewSubscriberRequest {
        name: cfg.name.clone(),
        url: cfg.url.clone(),
        secret: cfg.secret.clone(),
        max_attempts: cfg.max_attempts,
        backoff_ms: cfg.backoff_ms,
        kind: cfg.kind.clone(),
        command: cfg.command.clone(),
        timeout_ms: cfg.timeout_ms,
        output_kind: None,
        output_topic: None,
        outputs: Some(sinks),
        docker: Some(cfg.docker),
        env: crate::models::normalize_env(&cfg.env),
        data_dir: cfg.data_dir.clone(),
    })
}

/// `kind=event` só publica num tópico que existe: o event cairia em `unclassified` silencioso.
///
/// `topics` é o mapa nome→id já carregado do banco (mais os criados nesta passada) — o mesmo que
/// o reconcile usa para casar subscribers, então não há uma segunda fonte de verdade.
fn validar_outputs(
    name: &str,
    req: &NewSubscriberRequest,
    topics: &BTreeMap<String, i64>,
) -> Result<()> {
    for sink in req
        .outputs
        .as_deref()
        .unwrap_or(&[])
        .iter()
        .filter(|sink| sink.kind == crate::outputs::EVENT)
    {
        if !topics.contains_key(&sink.topic) {
            anyhow::bail!(
                "subscriber {name}: output event topic '{}' does not exist in the `topics` section",
                sink.topic
            );
        }
    }
    Ok(())
}

/// Compara the that the file pede with the that is in the banco.
///
/// `secret` fica of outside of proposito: it not vem of the repo (the file not guarda key),
/// then not can ser motivo pra "update" — senao every boot reescreveria the subscriber.
/// `active` conta: um subscriber declarado no arquivo que foi aposentado pelo `prune` precisa
/// voltar a `active = 1`, mesmo sem nenhum outro campo divergente.
fn divergiu(atual: &SubscriberSummary, req: &NewSubscriberRequest) -> bool {
    atual.active != 1
        || atual.kind != req.kind
        || atual.url != req.url
        || atual.command != req.command
        || atual.timeout_ms != req.timeout_ms
        || !crate::outputs::same(&atual.outputs, req.outputs.as_deref().unwrap_or(&[]))
        || atual.max_attempts != req.max_attempts.unwrap_or(5)
        || atual.backoff_ms != req.backoff_ms.unwrap_or(30000)
        || atual.docker != req.docker.unwrap_or(false)
        || atual.data_dir != req.data_dir
        || crate::models::normalize_env(&atual.env) != crate::models::normalize_env(&req.env)
}

/// Builds the create/PATCH-shaped request of one activity of the file.
///
/// Absent optional fields stay `None`, which is exactly "do not touch" for `update_activity` and
/// "take the default" for `create_activity`. The clearable fields are `Option<Option<T>>`: a value
/// declared in the file becomes `Some(Some(value))`; the file has no way to express `null`, so it
/// can never clear a column. The one exception is a `run_pipeline` activity without `topic`: an
/// explicit empty string tells `update_activity` to clear the stale M1 topic rather than "keep".
fn para_request_atividade(cfg: &ActivityConfig) -> NewActivityRequest {
    // A config that declares a topic for `run_pipeline` keeps it; only an absent topic becomes the
    // explicit clear. Validation rejects the symmetric case (topic-less `publish_event`).
    let topic = match (cfg.action.as_deref(), cfg.topic.as_deref()) {
        (Some("run_pipeline"), None) => Some(String::new()),
        _ => cfg.topic.clone(),
    };
    NewActivityRequest {
        slug: Some(cfg.slug.clone()),
        name: Some(cfg.name.clone()),
        description: cfg.description.clone().map(Some),
        action: Some(
            cfg.action
                .clone()
                .unwrap_or_else(|| String::from("publish_event")),
        ),
        topic,
        pipeline: cfg.pipeline.clone(),
        payload: cfg.payload.clone().map(Some),
        headers: cfg.headers.clone().map(Some),
        schedule: Some(cfg.schedule.clone()),
        tags: cfg.tags.clone(),
        pauses: cfg.pauses.clone(),
        starts_at: cfg.starts_at.clone().map(Some),
        ends_at: cfg.ends_at.clone().map(Some),
        max_runs: cfg.max_runs.map(Some),
    }
}

/// Tags and pauses are sets in the file but rows in the database, and the load order is the
/// database's (tag name, pause start). Compare both sides sorted so ordering never looks like a
/// divergence and every boot does not rewrite the activity.
fn tags_key<I, S>(tags: I) -> Vec<String>
where
    I: IntoIterator<Item = S>,
    S: AsRef<str>,
{
    let mut tags = db::normalize_tags(tags);
    tags.sort();
    tags
}

fn pauses_key(pauses: &[ActivityPause]) -> Vec<(String, String, Option<String>)> {
    let mut pauses: Vec<(String, String, Option<String>)> = pauses
        .iter()
        .map(|pause| {
            (
                pause.starts_at.clone(),
                pause.ends_at.clone(),
                pause.reason.clone(),
            )
        })
        .collect();
    pauses.sort();
    pauses
}

/// Does the stored activity differ from what the file declares?
///
/// Every field the file omits counts as "no opinion": it cannot express a divergence, so a
/// second boot rewrites nothing. Fields the file does declare are compared with the same
/// normalization the database applies on write (defaults, tags, pauses).
fn divergiu_atividade(atual: &Activity, cfg: &ActivityConfig) -> bool {
    let topic = cfg.topic.as_deref().unwrap_or_default();
    if atual.name != cfg.name || atual.topic != topic || atual.schedule != cfg.schedule {
        return true;
    }
    let action = cfg.action.as_deref().unwrap_or("publish_event");
    if atual.action != action {
        return true;
    }
    if action == "run_pipeline" {
        let pipeline = cfg.pipeline.as_deref().unwrap_or_default();
        if atual.pipeline.as_deref().unwrap_or_default() != pipeline {
            return true;
        }
    }
    if let Some(description) = cfg.description.as_deref() {
        if atual.description.as_deref() != Some(description) {
            return true;
        }
    }
    if let Some(payload) = cfg.payload.as_ref() {
        if &atual.payload != payload {
            return true;
        }
    }
    if let Some(headers) = cfg.headers.as_ref() {
        // `null` in the file means "no headers", which is stored as a NULL column.
        let expected: Option<Value> = if headers.is_null() {
            None
        } else {
            Some(headers.clone())
        };
        if atual.headers != expected {
            return true;
        }
    }
    if let Some(tags) = cfg.tags.as_ref() {
        if tags_key(&atual.tags) != tags_key(tags) {
            return true;
        }
    }
    if let Some(pauses) = cfg.pauses.as_ref() {
        if pauses_key(&atual.pauses) != pauses_key(pauses) {
            return true;
        }
    }
    if let Some(starts_at) = cfg.starts_at.as_deref() {
        if atual.starts_at.as_deref() != Some(starts_at) {
            return true;
        }
    }
    if let Some(ends_at) = cfg.ends_at.as_deref() {
        if atual.ends_at.as_deref() != Some(ends_at) {
            return true;
        }
    }
    if let Some(max_runs) = cfg.max_runs {
        if atual.max_runs != Some(max_runs) {
            return true;
        }
    }
    false
}

/// Does the stored pipeline differ from what the file declares?
///
/// `enabled` is part of the comparison on purpose: a disabled pipeline that the file declares
/// again must be rewritten (re-enabled), and that shows up as one update, not a create.
fn divergiu_pipeline(atual: &db::pipelines::Pipeline, cfg: &PipelineConfig) -> bool {
    atual.name != cfg.name
        || atual.description != cfg.description
        // The upsert stores normalized stages; comparing against the raw file would report a
        // change on every boot when a name, env name or output topic carries padding.
        || atual.stages != db::pipelines::normalize_stages(&cfg.stages)
        || atual.executor_source != cfg.executor_source
        || atual.queue != crate::pipeline_queue::PipelineQueueConfig::from_config(cfg)
        || atual.default_environment != cfg.default_environment
        || atual.environments != cfg.environments
        || atual.enabled != 1
}

/// Gives a freshly created activity its first slot.
///
/// `create_activity` leaves `next_run_at` NULL on purpose (the API handler of §2.5 computes it
/// right after the insert); without the slot the scheduler would never see the row, so the file
/// would declare an activity that never fires.
async fn agendar_primeiro(pool: &SqlitePool, activity: &Activity) -> Result<Option<String>> {
    let Some(first) = schedule::first_run(activity, Utc::now()) else {
        return Ok(None);
    };
    let slot = db::formatar(first);
    db::set_next_run(pool, activity.id, Some(&slot), &activity.status)
        .await
        .with_context(|| format!("agendando a primeira execucao of {}", activity.slug))?;
    Ok(Some(slot))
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
            let req = para_request(cfg)?;
            // Roda mesmo em dry_run: um arquivo com output quebrado não pode "passar no teste".
            validar_outputs(&cfg.name, &req, &ids)?;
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

    // 4) activities (§2.7): the slug is the identity, so matching never depends on the name.
    // `limit = -1` is SQLite's "no limit": the prune must see every stored activity, whatever
    // its status, or a paused row would be re-created and die on the unique slug.
    let filter = ActivityFilter {
        limit: -1,
        ..ActivityFilter::default()
    };
    let (existentes, _) = db::list_activities(pool, &filter).await?;
    let mut vistos: BTreeSet<&str> = BTreeSet::new();

    for cfg in &config.activities {
        // A schedule the engine cannot honour would be born broken; refuse it with the slug.
        schedule::validate(&cfg.schedule)
            .map_err(|err| anyhow::anyhow!("activity {}: {}", cfg.slug, err.code()))?;
        let action = cfg.action.as_deref().unwrap_or("publish_event");
        if action == "run_pipeline" {
            if cfg
                .pipeline
                .as_deref()
                .map(str::trim)
                .filter(|slug| !slug.is_empty())
                .is_none()
            {
                anyhow::bail!("activity {}: pipeline required for run_pipeline", cfg.slug);
            }
        } else if action != "publish_event" {
            anyhow::bail!("activity {}: unsupported action '{action}'", cfg.slug);
        } else if cfg.topic.as_deref().unwrap_or_default().trim().is_empty() {
            anyhow::bail!("activity {}: topic required for publish_event", cfg.slug);
        }
        // The slug is the identity of the row; two entries with the same one would make the
        // second boot fight the first (and the create would die on the UNIQUE index).
        if !vistos.insert(cfg.slug.as_str()) {
            anyhow::bail!(
                "activity {}: declared twice in the section `activities`",
                cfg.slug
            );
        }

        match existentes.iter().find(|atual| atual.slug == cfg.slug) {
            None => {
                if dry_run {
                    info!(
                        "[dry_run] criaria a activity {} ({} {})",
                        cfg.slug,
                        cfg.schedule.kind,
                        cfg.topic.as_deref().unwrap_or("-")
                    );
                    summary.activities_created += 1;
                    continue;
                }
                let req = para_request_atividade(cfg);
                let created = db::create_activity(pool, &req)
                    .await
                    .with_context(|| format!("criando a activity {}", cfg.slug))?;
                let slot = agendar_primeiro(pool, &created).await?;
                info!(
                    "activity {}: created (id={}, next_run_at={})",
                    cfg.slug,
                    created.id,
                    slot.as_deref().unwrap_or("-")
                );
                summary.activities_created += 1;
            }
            Some(atual) => {
                if !divergiu_atividade(atual, cfg) {
                    continue;
                }
                if dry_run {
                    info!("[dry_run] atualizaria a activity {}", cfg.slug);
                    summary.activities_updated += 1;
                    continue;
                }
                let req = para_request_atividade(cfg);
                db::update_activity(pool, atual.id, &req)
                    .await
                    .with_context(|| format!("atualizando a activity {}", cfg.slug))?;
                // `next_run_at`, `last_run_at`, `runs_count` and `status` are NOT here on
                // purpose: the slot belongs to the scheduler and the rest is history (§2.7).
                info!("activity {}: updated (divergia of file)", cfg.slug);
                summary.activities_updated += 1;
            }
        }
    }

    // 5) activities out of the file are paused, not deleted: the run history stays readable and
    // re-adding the slug brings the same row back. Already paused/finished rows are left alone,
    // so a repeated boot with `--config-prune` counts nothing.
    //
    // Only when the file declares something: an absent/empty section means "this file does not
    // manage schedules", and pausing every activity in the bank (including the ones created
    // through the API) would be destruction dressed as reconciliation.
    if prune && !config.activities.is_empty() {
        let declaradas: BTreeSet<&str> = config
            .activities
            .iter()
            .map(|cfg| cfg.slug.as_str())
            .collect();
        for atual in &existentes {
            if declaradas.contains(atual.slug.as_str()) || atual.status != "active" {
                continue;
            }
            if dry_run {
                info!("[dry_run] aposentaria a activity {}", atual.slug);
            } else {
                db::set_status(pool, atual.id, "paused", None).await?;
                warn!("activity {}: paused (not esta in file)", atual.slug);
            }
            summary.activities_pruned += 1;
        }
    }

    // 6) pipelines (§M2a): upsert by slug, then disable the ones that left the file. A missing
    // pipeline keeps its row and every run: only the `enabled` flag moves, so the FK from
    // `pipeline_runs` never breaks. `prune` is not required — that is the documented contract —
    // but an absent/empty section still means "this file does not manage pipelines", and nothing
    // is disabled (same guard as `activities`).
    let pipelines = db::pipelines::list_pipelines(pool).await?;
    // Queue dependency graph validation: a config with a missing/disabled prerequisite or a cycle
    // is rejected with a named error, without failing the boot and leaving stored rows untouched.
    let entries: Vec<(String, bool, PipelineConfig)> = config
        .pipelines
        .iter()
        .map(|cfg| (cfg.slug.clone(), true, cfg.clone()))
        .collect();
    if let Err(err) = crate::pipeline_queue::validate_dependency_graph(&entries) {
        warn!(error = %err, "pipelines: queue config rejected; keeping stored pipelines");
    } else {
        let mut slugs: BTreeSet<&str> = BTreeSet::new();
        for cfg in &config.pipelines {
            if !slugs.insert(cfg.slug.as_str()) {
                anyhow::bail!(
                    "pipeline {}: declared twice in the section `pipelines`",
                    cfg.slug
                );
            }
            match pipelines.iter().find(|atual| atual.slug == cfg.slug) {
                None => {
                    if dry_run {
                        info!("[dry_run] criaria o pipeline {}", cfg.slug);
                    } else {
                        db::pipelines::upsert_pipeline(pool, cfg)
                            .await
                            .with_context(|| format!("criando o pipeline {}", cfg.slug))?;
                        info!("pipeline {}: created", cfg.slug);
                    }
                    summary.pipelines_created += 1;
                }
                Some(atual) => {
                    if !divergiu_pipeline(atual, cfg) {
                        continue;
                    }
                    if dry_run {
                        info!("[dry_run] atualizaria o pipeline {}", cfg.slug);
                    } else {
                        db::pipelines::upsert_pipeline(pool, cfg)
                            .await
                            .with_context(|| format!("atualizando o pipeline {}", cfg.slug))?;
                        info!("pipeline {}: updated (divergia of file)", cfg.slug);
                    }
                    summary.pipelines_updated += 1;
                }
            }
        }

        if !config.pipelines.is_empty() {
            let declarados: BTreeSet<&str> = config
                .pipelines
                .iter()
                .map(|cfg| cfg.slug.as_str())
                .collect();
            for atual in &pipelines {
                if declarados.contains(atual.slug.as_str()) || atual.enabled == 0 {
                    continue;
                }
                if dry_run {
                    info!("[dry_run] desabilitaria o pipeline {}", atual.slug);
                } else {
                    db::pipelines::disable_pipeline(pool, atual.id).await?;
                    warn!("pipeline {}: disabled (not esta in file)", atual.slug);
                }
                summary.pipelines_disabled += 1;
            }
        }
    }

    // Ephemeral services
    let existing_ephemeral = db::ephemeral::list_services(pool).await.unwrap_or_default();
    let declared_ephemeral: BTreeSet<&str> = config
        .ephemeral_services
        .iter()
        .map(|s| s.name.as_str())
        .collect();
    for svc in &config.ephemeral_services {
        let config_json =
            serde_json::to_string(svc).context("serializing ephemeral service config")?;
        match existing_ephemeral.iter().find(|r| r.name == svc.name) {
            None => {
                if dry_run {
                    info!("[dry_run] criaria ephemeral service {}", svc.name);
                } else {
                    db::ephemeral::upsert_service(
                        pool,
                        &svc.name,
                        &svc.namespace,
                        &config_json,
                        "idle",
                    )
                    .await?;
                    info!("ephemeral service {}: created", svc.name);
                }
                summary.ephemeral_created += 1;
            }
            Some(row) => {
                if row.config_json == config_json
                    && row.namespace == svc.namespace
                    && row.state != "disabled"
                {
                    continue;
                }
                if dry_run {
                    info!("[dry_run] atualizaria ephemeral service {}", svc.name);
                } else {
                    db::ephemeral::upsert_service(
                        pool,
                        &svc.name,
                        &svc.namespace,
                        &config_json,
                        "idle",
                    )
                    .await?;
                    info!("ephemeral service {}: updated", svc.name);
                }
                summary.ephemeral_updated += 1;
            }
        }
    }
    if !config.ephemeral_services.is_empty() {
        for row in &existing_ephemeral {
            if !declared_ephemeral.contains(row.name.as_str()) && row.state != "disabled" {
                if dry_run {
                    info!("[dry_run] desabilitaria ephemeral service {}", row.name);
                } else {
                    db::ephemeral::mark_disabled(pool, &row.name).await?;
                    warn!("ephemeral service {}: disabled (not in file)", row.name);
                }
                summary.ephemeral_disabled += 1;
            }
        }
    }

    Ok(summary)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn summary(docker: bool) -> SubscriberSummary {
        SubscriberSummary {
            id: 1,
            name: "exec".to_string(),
            url: None,
            active: 1,
            max_attempts: 5,
            backoff_ms: 30000,
            kind: "command".to_string(),
            command: Some("true".to_string()),
            timeout_ms: None,
            output_kind: None,
            output_topic: None,
            outputs: Vec::new(),
            docker,
            env: Vec::new(),
            data_dir: None,
        }
    }

    fn request(docker: bool) -> NewSubscriberRequest {
        NewSubscriberRequest {
            name: "exec".to_string(),
            url: None,
            secret: None,
            max_attempts: None,
            backoff_ms: None,
            kind: "command".to_string(),
            command: Some("true".to_string()),
            timeout_ms: None,
            output_kind: None,
            output_topic: None,
            outputs: Some(Vec::new()),
            docker: Some(docker),
            env: Vec::new(),
            data_dir: None,
        }
    }

    #[test]
    fn docker_divergente_entre_file_e_banco_e_divergencia() {
        assert!(!divergiu(&summary(false), &request(false)));
        assert!(!divergiu(&summary(true), &request(true)));
        assert!(divergiu(&summary(false), &request(true)));
        assert!(divergiu(&summary(true), &request(false)));
    }

    #[test]
    fn subscriber_inativo_contra_file_e_divergencia() {
        let mut stored = summary(false);
        assert!(!divergiu(&stored, &request(false)));

        stored.active = 0;
        assert!(
            divergiu(&stored, &request(false)),
            "declarado no arquivo com active=0 deve contar divergencia para reativar"
        );
    }

    #[test]
    fn data_dir_divergente_entre_file_e_banco_e_divergencia() {
        let mut stored = summary(false);
        stored.data_dir = Some("/srv/data".to_string());
        let mut declared = request(false);
        declared.data_dir = Some("/srv/data".to_string());
        assert!(!divergiu(&stored, &declared));

        declared.data_dir = Some("/srv/other".to_string());
        assert!(divergiu(&stored, &declared));

        declared.data_dir = None;
        assert!(divergiu(&stored, &declared));
    }
}
