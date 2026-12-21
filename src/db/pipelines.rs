//! Persistence of declarative `pipelines` and of their durable execution state.
//!
//! The boot reconcile owns the `pipelines` table (list/upsert/disable). The worker owns
//! `pipeline_runs`, `pipeline_steps` and `pipeline_step_attempts` through the helpers below:
//! `create_run` is idempotent on the trigger key, `claim_next_run` opens at most one run per
//! pipeline under a `BEGIN IMMEDIATE` lock, `start_step` opens a stage as `running`, and the
//! `finish_*` helpers close the state machine. Stages come from the stored pipeline JSON, so the
//! worker always sees the normalized config rather than the raw file text.

use anyhow::{anyhow, bail, Context, Result};
use sqlx::{QueryBuilder, Sqlite, SqlitePool};

use std::collections::BTreeMap;

use crate::outputs::OutputSink;
use crate::pipeline_queue::PipelineQueueConfig;
use crate::routes::{ExecutorSourceConfig, PipelineConfig, StageConfig};

/// Stage defaults from the spec, applied on read so the worker never has to guess.
pub const DEFAULT_MAX_ATTEMPTS: i64 = 5;
pub const DEFAULT_BACKOFF_MS: i64 = 30_000;

/// A pipeline row as stored. `stages` is the parsed JSON column; a malformed value degrades to an
/// empty list instead of dropping the boot (same defensive reading as `outputs::from_stored`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Pipeline {
    pub id: i64,
    pub slug: String,
    pub name: String,
    pub description: Option<String>,
    pub stages: Vec<StageConfig>,
    pub executor_source: Option<ExecutorSourceConfig>,
    pub enabled: i64,
    /// Persisted queue config (`locks`, `depends_on`, `service`, `stack`).
    pub queue: PipelineQueueConfig,
    /// Default environment name used to label runs without an explicit input environment.
    pub default_environment: Option<String>,
    /// Named environment variable sets persisted as JSON.
    pub environments: BTreeMap<String, BTreeMap<String, String>>,
}

/// One queued/running/finished execution. `pipeline_slug` is carried so the API can render a run
/// without a second lookup.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Run {
    pub id: i64,
    pub pipeline_id: i64,
    pub pipeline_slug: String,
    pub trigger: String,
    pub trigger_key: String,
    pub status: String,
    pub input: Option<String>,
    pub error: Option<String>,
    pub created_at: String,
    pub started_at: Option<String>,
    pub finished_at: Option<String>,
    /// Commit pinned for this run (filled by the request resolver or the worker).
    pub commit: Option<String>,
    /// Environment label: input `environment` or the pipeline's `default_environment`.
    pub environment: Option<String>,
    /// Human-readable reason while the run is waiting in the queue.
    pub waiting_reason: Option<String>,
    /// JSON blocker detail (`resources` or `dependencies`) while waiting in the queue.
    pub blocked_on: Option<String>,
    pub cancel_requested: bool,
}

/// One pipeline queue head ready to be evaluated by the scheduler: the run plus its queue config.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueueHead {
    pub run: Run,
    pub queue: PipelineQueueConfig,
}

/// One step of a run, including the execution settings taken from the stage config.
/// `attempts_rows` is populated by `get_run_detail`; `start_step` returns an empty list.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Step {
    pub id: i64,
    pub run_id: i64,
    pub idx: usize,
    pub name: String,
    pub command: String,
    pub status: String,
    pub attempts: i64,
    pub exit_code: Option<i64>,
    pub output: Option<String>,
    pub error: Option<String>,
    /// TEL-1 structured container telemetry (JSON text), when observed.
    pub telemetry: Option<String>,
    /// FB-1 granular progress snapshot (JSON text), when the step declared a plan.
    pub progress: Option<String>,
    pub created_at: String,
    pub started_at: Option<String>,
    pub finished_at: Option<String>,
    pub timeout_ms: Option<i64>,
    pub docker: bool,
    pub env: Vec<String>,
    pub outputs: Vec<OutputSink>,
    pub max_attempts: i64,
    pub backoff_ms: i64,
    pub attempts_rows: Vec<StepAttempt>,
}

/// One recorded execution of a step. `ms` is the wall-clock duration in milliseconds.
#[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
pub struct StepAttempt {
    pub id: i64,
    pub step_id: i64,
    pub attempt: i64,
    pub exit_code: Option<i64>,
    pub output: Option<String>,
    pub error: Option<String>,
    pub ms: Option<i64>,
    /// TEL-1 structured container telemetry (JSON text), when observed.
    pub telemetry: Option<String>,
    pub created_at: String,
}

/// A run with its steps and their attempts, ordered by `idx` then `attempt`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunDetail {
    pub run: Run,
    pub steps: Vec<Step>,
}

#[derive(sqlx::FromRow)]
struct RunRow {
    id: i64,
    pipeline_id: i64,
    pipeline_slug: String,
    trigger: String,
    trigger_key: String,
    status: String,
    input: Option<String>,
    error: Option<String>,
    created_at: String,
    started_at: Option<String>,
    finished_at: Option<String>,
    commit: Option<String>,
    environment: Option<String>,
    waiting_reason: Option<String>,
    blocked_on: Option<String>,
    cancel_requested: i64,
}

#[derive(sqlx::FromRow)]
struct StepRow {
    id: i64,
    run_id: i64,
    idx: i64,
    name: String,
    command: String,
    status: String,
    attempts: i64,
    exit_code: Option<i64>,
    output: Option<String>,
    error: Option<String>,
    telemetry: Option<String>,
    progress: Option<String>,
    created_at: String,
    started_at: Option<String>,
    finished_at: Option<String>,
}

const RUN_SELECT: &str = "SELECT r.id, r.pipeline_id, p.slug AS pipeline_slug, \
     r.trigger, r.trigger_key, r.status, r.input, r.error, r.created_at, \
     r.started_at, r.finished_at, r.\"commit\", r.environment, r.waiting_reason, \
     r.blocked_on, r.cancel_requested \
     FROM pipeline_runs r JOIN pipelines p ON p.id = r.pipeline_id";

// ---------------------------------------------------------------------------------------------
// Rows → domain
// ---------------------------------------------------------------------------------------------

fn run_from(row: RunRow) -> Run {
    Run {
        id: row.id,
        pipeline_id: row.pipeline_id,
        pipeline_slug: row.pipeline_slug,
        trigger: row.trigger,
        trigger_key: row.trigger_key,
        status: row.status,
        input: row.input,
        error: row.error,
        created_at: row.created_at,
        started_at: row.started_at,
        finished_at: row.finished_at,
        commit: row.commit,
        environment: row.environment,
        waiting_reason: row.waiting_reason,
        blocked_on: row.blocked_on,
        cancel_requested: row.cancel_requested != 0,
    }
}

/// The execution settings are not columns of `pipeline_steps`: they live in the pipeline's stage
/// JSON. Reading them here keeps a single source of truth and lets the worker use one `Step`.
fn step_from(row: StepRow, stages: &[StageConfig]) -> Step {
    let idx = row.idx.max(0) as usize;
    let stage = stages.get(idx);
    Step {
        id: row.id,
        run_id: row.run_id,
        idx,
        name: row.name,
        command: row.command,
        status: row.status,
        attempts: row.attempts,
        exit_code: row.exit_code,
        output: row.output,
        error: row.error,
        telemetry: row.telemetry,
        progress: row.progress,
        created_at: row.created_at,
        started_at: row.started_at,
        finished_at: row.finished_at,
        timeout_ms: stage.and_then(|s| s.timeout_ms).map(|ms| ms as i64),
        docker: stage.is_some_and(|s| s.docker),
        env: stage.map_or_else(Vec::new, |s| s.env.clone()),
        outputs: stage.map_or_else(Vec::new, |s| s.outputs.clone()),
        max_attempts: stage
            .and_then(|s| s.max_attempts)
            .unwrap_or(DEFAULT_MAX_ATTEMPTS as u32) as i64,
        backoff_ms: stage
            .and_then(|s| s.backoff_ms)
            .unwrap_or(DEFAULT_BACKOFF_MS as u64) as i64,
        attempts_rows: Vec::new(),
    }
}

async fn load_run(pool: &SqlitePool, run_id: i64) -> Result<Option<Run>> {
    let sql = format!("{RUN_SELECT} WHERE r.id = ?");
    let row = sqlx::query_as::<_, RunRow>(&sql)
        .bind(run_id)
        .fetch_optional(pool)
        .await
        .with_context(|| format!("lendo o run {run_id}"))?;
    Ok(row.map(run_from))
}

/// Public wrapper for loading a run row (used by the queue scheduler).
pub async fn get_run(pool: &SqlitePool, run_id: i64) -> Result<Option<Run>> {
    load_run(pool, run_id).await
}

/// Stages stored for a pipeline, from the same JSON the boot reconcile normalized. The worker
/// needs the count (to walk steps in order) and the execution settings of each stage.
pub async fn stages_for_pipeline(pool: &SqlitePool, pipeline_id: i64) -> Result<Vec<StageConfig>> {
    let raw: Option<String> = sqlx::query_scalar("SELECT stages FROM pipelines WHERE id = ?")
        .bind(pipeline_id)
        .fetch_optional(pool)
        .await
        .with_context(|| format!("lendo os stages do pipeline {pipeline_id}"))?;
    Ok(raw
        .and_then(|text| serde_json::from_str(&text).ok())
        .unwrap_or_default())
}

/// Declared `executor_source` stored for a pipeline: the worker's bootstrap input.
/// `None` when the manifest declares none (the worker then tries the persisted-source
/// fallback and finally the legacy boot-configured mount).
pub async fn executor_source_for_pipeline(
    pool: &SqlitePool,
    pipeline_id: i64,
) -> Result<Option<ExecutorSourceConfig>> {
    let raw: Option<String> =
        sqlx::query_scalar("SELECT executor_source FROM pipelines WHERE id = ?")
            .bind(pipeline_id)
            .fetch_optional(pool)
            .await
            .with_context(|| format!("lendo executor_source do pipeline {pipeline_id}"))?;
    Ok(raw.and_then(|text| serde_json::from_str(&text).ok()))
}

pub async fn environments_for_pipeline(
    pool: &SqlitePool,
    pipeline_id: i64,
) -> Result<std::collections::BTreeMap<String, std::collections::BTreeMap<String, String>>> {
    let raw: Option<String> = sqlx::query_scalar("SELECT environments FROM pipelines WHERE id = ?")
        .bind(pipeline_id)
        .fetch_optional(pool)
        .await
        .with_context(|| format!("lendo environments do pipeline {pipeline_id}"))?;
    Ok(raw
        .and_then(|text| serde_json::from_str(&text).ok())
        .unwrap_or_default())
}

// ---------------------------------------------------------------------------------------------
// Pipelines (boot reconcile)
// ---------------------------------------------------------------------------------------------

/// Trims the fields the validator checks but does not rewrite: stage names, env names and output
/// topics/kinds. Without this, a padded topic from the file would be validated as a trimmed name
/// and then stored with padding, so the worker would publish to a topic nobody provisioned.
pub fn normalize_stages(stages: &[StageConfig]) -> Vec<StageConfig> {
    stages
        .iter()
        .map(|raw| {
            let mut stage = raw.clone();
            stage.name = stage.name.trim().to_string();
            stage.command = stage
                .command
                .as_deref()
                .map(|command| command.trim().to_string())
                .filter(|command| !command.is_empty());
            stage.action = stage
                .action
                .as_deref()
                .map(|action| action.trim().to_string())
                .filter(|action| !action.is_empty());
            stage.env = stage
                .env
                .iter()
                .map(|name| name.trim().to_string())
                .filter(|name| !name.is_empty())
                .collect();
            stage.depends_on = stage
                .depends_on
                .iter()
                .map(|name| name.trim().to_string())
                .filter(|name| !name.is_empty())
                .collect();
            stage.outputs = crate::outputs::validate(&stage.outputs)
                .unwrap_or_else(|_| stage.outputs.clone())
                .into_iter()
                .map(|mut sink| {
                    sink.kind = sink.kind.trim().to_string();
                    sink.topic = sink.topic.trim().to_string();
                    sink
                })
                .collect();
            stage
        })
        .collect()
}

type PipelineRow = (
    i64,
    String,
    String,
    Option<String>,
    String,
    Option<String>,
    i64,
    Option<String>,
    Option<String>,
    Option<String>,
);

fn pipeline_from(row: PipelineRow) -> Pipeline {
    let (
        id,
        slug,
        name,
        description,
        stages,
        executor_source,
        enabled,
        default_environment,
        queue,
        environments,
    ) = row;
    Pipeline {
        id,
        slug,
        name,
        description,
        stages: serde_json::from_str(&stages).unwrap_or_default(),
        executor_source: executor_source
            .and_then(|text| serde_json::from_str(&text).ok()),
        enabled,
        queue: PipelineQueueConfig::from_json(queue.as_deref()),
        default_environment,
        environments: environments
            .and_then(|text| serde_json::from_str(&text).ok())
            .unwrap_or_default(),
    }
}

const PIPELINE_SELECT: &str = "SELECT id, slug, name, description, stages, executor_source, \
     enabled, default_environment, queue, environments FROM pipelines";

/// All pipelines in the order the boot reconcile first inserted them (that is the declared
/// config order). `id` survives upserts and disables, so later reboots do not shuffle the list.
pub async fn list_pipelines(pool: &SqlitePool) -> Result<Vec<Pipeline>> {
    let rows: Vec<PipelineRow> = sqlx::query_as(&format!("{PIPELINE_SELECT} ORDER BY id"))
        .fetch_all(pool)
        .await
        .context("listando pipelines")?;

    Ok(rows.into_iter().map(pipeline_from).collect())
}

/// One pipeline by slug, regardless of `enabled`: disabled pipelines keep their history and must
/// still be readable by the API. `None` means no row, not a database error.
pub async fn get_pipeline(pool: &SqlitePool, slug: &str) -> Result<Option<Pipeline>> {
    let row: Option<PipelineRow> = sqlx::query_as(&format!("{PIPELINE_SELECT} WHERE slug = ?"))
        .bind(slug)
        .fetch_optional(pool)
        .await
        .with_context(|| format!("lendo o pipeline {slug}"))?;
    Ok(row.map(pipeline_from))
}

/// True when the slug names an enabled pipeline. Used by trigger validation to answer `404`
/// instead of letting a request fall through to an opaque worker error.
pub async fn pipeline_enabled(pool: &SqlitePool, slug: &str) -> Result<bool> {
    let enabled: Option<i64> =
        sqlx::query_scalar("SELECT enabled FROM pipelines WHERE slug = ?")
            .bind(slug)
            .fetch_optional(pool)
            .await
            .with_context(|| format!("consultando o pipeline {slug}"))?;
    Ok(enabled == Some(1))
}

/// Creates the pipeline or rewrites it in place (same `id`, so the run history survives) and
/// re-enables it. `created_at` is preserved on conflict; `updated_at` moves with the write.
/// Stages are normalized before serialization so what the worker reads matches what boot checked.
pub async fn upsert_pipeline(pool: &SqlitePool, cfg: &PipelineConfig) -> Result<i64> {
    let stages =
        serde_json::to_string(&normalize_stages(&cfg.stages)).context("serializando os stages")?;
    let environments = serde_json::to_string(&cfg.environments).context("serializando environments")?;
    let executor_source = cfg
        .executor_source
        .as_ref()
        .map(serde_json::to_string)
        .transpose()
        .context("serializando executor_source")?;
    let queue = PipelineQueueConfig::from_config(cfg);
    let queue_json = queue.to_json();
    let now = crate::db::now();
    sqlx::query(
        "INSERT INTO pipelines (slug, name, description, stages, environments, executor_source, \
         default_environment, queue, enabled, created_at, updated_at) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, 1, ?9, ?9)
         ON CONFLICT(slug) DO UPDATE SET
             name = excluded.name,
             description = excluded.description,
             stages = excluded.stages,
             environments = excluded.environments,
             executor_source = excluded.executor_source,
             default_environment = excluded.default_environment,
             queue = excluded.queue,
             enabled = 1,
             updated_at = excluded.updated_at",
    )
    .bind(&cfg.slug)
    .bind(&cfg.name)
    .bind(cfg.description.as_deref())
    .bind(&stages)
    .bind(&environments)
    .bind(&executor_source)
    .bind(cfg.default_environment.as_deref())
    .bind(&queue_json)
    .bind(&now)
    .execute(pool)
    .await
    .with_context(|| format!("gravando o pipeline {}", cfg.slug))?;

    sqlx::query_scalar("SELECT id FROM pipelines WHERE slug = ?")
        .bind(&cfg.slug)
        .fetch_one(pool)
        .await
        .with_context(|| format!("lendo o id do pipeline {}", cfg.slug))
}

/// Flags the pipeline as disabled, keeping every row and every run. Returns whether this call
/// actually flipped the flag (an already disabled row counts nothing, so re-boots are idempotent).
pub async fn disable_pipeline(pool: &SqlitePool, id: i64) -> Result<bool> {
    let result = sqlx::query(
        "UPDATE pipelines SET enabled = 0, updated_at = ? WHERE id = ? AND enabled = 1",
    )
    .bind(crate::db::now())
    .bind(id)
    .execute(pool)
    .await
    .with_context(|| format!("desabilitando o pipeline id={id}"))?;
    Ok(result.rows_affected() > 0)
}

// ---------------------------------------------------------------------------------------------
// Runs
// ---------------------------------------------------------------------------------------------

/// Creates a run or returns the existing one for `trigger_key`. A replay never rewrites `input`,
/// `created_at`, `status` or `commit`: the activity slot and the manual UUID are the idempotency keys.
pub async fn create_run(
    pool: &SqlitePool,
    pipeline_id: i64,
    trigger: &str,
    trigger_key: &str,
    input: Option<&str>,
    commit: Option<&str>,
) -> Result<Run> {
    let (run, _ev) = create_run_with_queued_event(pool, pipeline_id, trigger, trigger_key, input, commit).await?;
    Ok(run)
}

/// Like `create_run`, but also records `pipeline.queued` in the same transaction when the run is
/// newly inserted. Returns the run and the queued event (None when this was an idempotent replay).
pub async fn create_run_with_queued_event(
    pool: &SqlitePool,
    pipeline_id: i64,
    trigger: &str,
    trigger_key: &str,
    input: Option<&str>,
    commit: Option<&str>,
) -> Result<(Run, Option<crate::pipeline_events::PipelineEvent>)> {
    let now = crate::db::now();
    let environment = run_environment(pool, pipeline_id, input).await?;
    let mut tx = pool.begin().await.context("begin create_run tx")?;
    let inserted: Option<i64> = sqlx::query_scalar(
        "INSERT INTO pipeline_runs \
         (pipeline_id, trigger, trigger_key, status, input, environment, \"commit\", created_at) \
         VALUES (?1, ?2, ?3, 'queued', ?4, ?5, ?6, ?7)
         ON CONFLICT(trigger_key) DO NOTHING
         RETURNING id",
    )
    .bind(pipeline_id)
    .bind(trigger)
    .bind(trigger_key)
    .bind(input)
    .bind(environment.as_deref())
    .bind(commit)
    .bind(&now)
    .fetch_optional(&mut *tx)
    .await
    .with_context(|| format!("criando o run {trigger_key}"))?;

    let (id, is_new) = match inserted {
        Some(id) => (id, true),
        None => {
            let id: i64 = sqlx::query_scalar("SELECT id FROM pipeline_runs WHERE trigger_key = ?")
                .bind(trigger_key)
                .fetch_one(&mut *tx)
                .await
                .with_context(|| format!("lendo o run existente {trigger_key}"))?;
            (id, false)
        }
    };

    let event = if is_new {
        Some(crate::db::pipeline_events::record_run_event_tx(
            &mut tx,
            &now,
            id,
            "pipeline.queued",
            None,
            Some("queued"),
            None,
            None,
            Some(None),
        ).await?)
    } else {
        None
    };
    tx.commit().await.context("commit create_run tx")?;

    let run = load_run(pool, id)
        .await?
        .ok_or_else(|| anyhow!("pipeline_run_not_found: {id}"))?;
    Ok((run, event))
}

/// Persists the pinned commit once (only when the run has no commit yet).
pub async fn set_run_commit_once(pool: &SqlitePool, run_id: i64, commit: &str) -> Result<bool> {
    let result = sqlx::query(
        "UPDATE pipeline_runs SET \"commit\" = ?1 WHERE id = ?2 AND (\"commit\" IS NULL OR \"commit\" = '')",
    )
    .bind(commit)
    .bind(run_id)
    .execute(pool)
    .await
    .with_context(|| format!("persistindo commit do run {run_id}"))?;
    Ok(result.rows_affected() > 0)
}

/// Canonical environment rule for a run: explicit `input.environment` (non-blank string, the same
/// key injected as `EVENT_HUB_INPUT_ENVIRONMENT`) wins; otherwise the pipeline's stored
/// `default_environment`; otherwise `None`.
async fn run_environment(
    pool: &SqlitePool,
    pipeline_id: i64,
    input: Option<&str>,
) -> Result<Option<String>> {
    let from_input = input
        .and_then(|text| serde_json::from_str::<serde_json::Value>(text).ok())
        .and_then(|value| {
            value
                .get("environment")
                .and_then(serde_json::Value::as_str)
                .map(str::trim)
                .filter(|name| !name.is_empty())
                .map(str::to_string)
        });
    if from_input.is_some() {
        return Ok(from_input);
    }
    let stored: Option<String> =
        sqlx::query_scalar("SELECT default_environment FROM pipelines WHERE id = ?")
            .bind(pipeline_id)
            .fetch_optional(pool)
            .await
            .with_context(|| format!("lendo o default_environment do pipeline {pipeline_id}"))?;
    Ok(stored
        .map(|name| name.trim().to_string())
        .filter(|name| !name.is_empty()))
}

/// Claimable queue heads: non-terminal runs ordered by `id`, keeping only the first non-terminal
/// run of each pipeline (FIFO head). A head that is `running`/`waiting` is not returned, so later
/// runs of the same pipeline stay untouched until it finishes.
pub async fn queue_heads(pool: &SqlitePool) -> Result<Vec<QueueHead>> {
    let sql = format!(
        "{RUN_SELECT} \
         WHERE r.status IN ('queued','waiting_dependencies','waiting_lock') \
           AND r.id = ( \
               SELECT MIN(x.id) FROM pipeline_runs x \
               WHERE x.pipeline_id = r.pipeline_id \
                 AND x.status IN ('queued','waiting_dependencies','waiting_lock','running','waiting') \
           ) \
         ORDER BY r.id"
    );
    let rows = sqlx::query_as::<_, RunRow>(&sql)
        .fetch_all(pool)
        .await
        .context("lendo cabecas da fila de pipelines")?;
    if rows.is_empty() {
        return Ok(Vec::new());
    }
    let queues: Vec<(i64, Option<String>)> =
        sqlx::query_as("SELECT id, queue FROM pipelines ORDER BY id")
            .fetch_all(pool)
            .await
            .context("lendo configs de fila dos pipelines")?;
    let by_id: BTreeMap<i64, PipelineQueueConfig> = queues
        .into_iter()
        .map(|(id, queue)| (id, PipelineQueueConfig::from_json(queue.as_deref())))
        .collect();
    Ok(rows
        .into_iter()
        .map(|row| {
            let queue = by_id
                .get(&row.pipeline_id)
                .cloned()
                .unwrap_or_default();
            QueueHead {
                queue,
                run: run_from(row),
            }
        })
        .collect())
}

/// All non-terminal runs ordered by `id`: the claimable statuses plus `running`/`waiting`, the
/// same set the `queue_heads` subquery uses. Pure read for the queue view (`GET /pipeline-queue`);
/// `queue_heads` stays the scheduler's head-per-pipeline view and is not reused here because it
/// excludes `running`/`waiting`.
pub async fn list_active_runs(pool: &SqlitePool) -> Result<Vec<Run>> {
    let sql = format!(
        "{RUN_SELECT} \
         WHERE r.status IN ('queued','waiting_dependencies','waiting_lock','running','waiting') \
         ORDER BY r.id"
    );
    let rows = sqlx::query_as::<_, RunRow>(&sql)
        .fetch_all(pool)
        .await
        .context("lendo runs nao-terminais da fila")?;
    Ok(rows.into_iter().map(run_from).collect())
}

/// All stored pipelines as validation entries `(slug, enabled, config)` for
/// `pipeline_queue::validate_dependency_graph`.
pub async fn queue_entries(pool: &SqlitePool) -> Result<Vec<(String, bool, PipelineConfig)>> {
    let pipelines = list_pipelines(pool).await?;
    Ok(pipelines
        .into_iter()
        .map(|pipeline| {
            let enabled = pipeline.enabled != 0;
            let slug = pipeline.slug.clone();
            let config = PipelineConfig {
                slug: pipeline.slug,
                name: pipeline.name,
                description: pipeline.description,
                stages: pipeline.stages,
                environments: Default::default(),
                inputs: Vec::new(),
                executor_source: pipeline.executor_source,
                default_environment: pipeline.default_environment,
                service: pipeline.queue.service,
                stack: pipeline.queue.stack,
                locks: pipeline.queue.locks,
                depends_on: pipeline.queue.depends_on,
            };
            (slug, enabled, config)
        })
        .collect())
}

/// Most recent finished run `(id, status)` of a pipeline slug, terminal statuses only.
pub async fn latest_finished_run(
    pool: &SqlitePool,
    pipeline_slug: &str,
) -> Result<Option<(i64, String)>> {
    let row: Option<(i64, String)> = sqlx::query_as(
        "SELECT r.id, r.status FROM pipeline_runs r \
         JOIN pipelines p ON p.id = r.pipeline_id \
         WHERE p.slug = ? \
           AND r.status IN ('succeeded','failed','interrupted','cancelled') \
         ORDER BY r.id DESC LIMIT 1",
    )
    .bind(pipeline_slug)
    .fetch_optional(pool)
    .await
    .with_context(|| format!("lendo o ultimo run finalizado de {pipeline_slug}"))?;
    Ok(row)
}

/// Atomically moves the oldest claimable run to `running`.
///
/// A run is claimable when it is `queued` and no run of the same pipeline is `running`. The
/// `BEGIN IMMEDIATE` lock serializes concurrent workers on the write; the partial unique index
/// `idx_pipeline_runs_one_running` is the last line of defence. The GLOBAL concurrency limit is
/// the worker's semaphore — this layer deliberately claims a second run of another pipeline.
pub async fn claim_next_run(pool: &SqlitePool) -> Result<Option<Run>> {
    let mut conn = pool.acquire().await.context("adquirindo conexao para claim")?;
    sqlx::query("BEGIN IMMEDIATE")
        .execute(&mut *conn)
        .await
        .context("iniciando transacao do claim")?;

    let claimed: Result<Option<Run>> = async {
        let now = crate::db::now();
        let id: Option<i64> = sqlx::query_scalar(
            "UPDATE pipeline_runs SET status = 'running', started_at = ?1 \
             WHERE id = ( \
                 SELECT r.id FROM pipeline_runs r \
                 WHERE r.status = 'queued' \
                   AND NOT EXISTS (SELECT 1 FROM pipeline_runs x \
                                   WHERE x.pipeline_id = r.pipeline_id AND x.status = 'running') \
                 ORDER BY r.id LIMIT 1 \
             ) \
             RETURNING id",
        )
        .bind(&now)
        .fetch_optional(&mut *conn)
        .await
        .context("reivindicando o proximo run")?;

        let Some(id) = id else {
            return Ok(None);
        };
        let sql = format!("{RUN_SELECT} WHERE r.id = ?");
        let row = sqlx::query_as::<_, RunRow>(&sql)
            .bind(id)
            .fetch_one(&mut *conn)
            .await
            .with_context(|| format!("lendo o run reivindicado {id}"))?;
        Ok(Some(run_from(row)))
    }
    .await;

    match claimed {
        Ok(run) => {
            sqlx::query("COMMIT")
                .execute(&mut *conn)
                .await
                .context("confirmando o claim")?;
            Ok(run)
        }
        Err(err) => {
            let _ = sqlx::query("ROLLBACK").execute(&mut *conn).await;
            Err(err)
        }
    }
}

/// Closes a run as `succeeded`/`failed`/`interrupted`. `None` in `error` clears a stale message.
pub async fn set_run_waiting(pool: &SqlitePool, run_id: i64) -> Result<()> {
    let now = crate::db::now();
    sqlx::query("UPDATE pipeline_runs SET status = 'waiting', finished_at = NULL WHERE id = ?")
        .bind(run_id)
        .execute(pool)
        .await
        .with_context(|| format!("marcando run {run_id} como waiting"))?;
    let _ = now;
    Ok(())
}

pub async fn set_run_running(pool: &SqlitePool, run_id: i64) -> Result<()> {
    sqlx::query("UPDATE pipeline_runs SET status = 'running', finished_at = NULL, error = NULL WHERE id = ?")
        .bind(run_id)
        .execute(pool)
        .await
        .with_context(|| format!("marcando run {run_id} como running"))?;
    Ok(())
}

/// Approves the current waiting step of a run. Returns true if a step was approved.
pub async fn approve_waiting_step(pool: &SqlitePool, run_id: i64) -> Result<bool> {
    let now = crate::db::now();
    let res = sqlx::query(
        "UPDATE pipeline_steps SET status = 'succeeded', finished_at = ?, output = COALESCE(output, 'approved')          WHERE run_id = ? AND status = 'waiting'",
    )
    .bind(&now)
    .bind(run_id)
    .execute(pool)
    .await
    .with_context(|| format!("aprovando step do run {run_id}"))?;
    if res.rows_affected() == 0 {
        return Ok(false);
    }
    set_run_running(pool, run_id).await?;
    Ok(true)
}

/// Rejects the current waiting step of a run. Returns true if a step was rejected.
pub async fn reject_waiting_step(pool: &SqlitePool, run_id: i64, reason: &str) -> Result<bool> {
    let now = crate::db::now();
    let res = sqlx::query(
        "UPDATE pipeline_steps SET status = 'failed', finished_at = ?, error = ?          WHERE run_id = ? AND status = 'waiting'",
    )
    .bind(&now)
    .bind(reason)
    .bind(run_id)
    .execute(pool)
    .await
    .with_context(|| format!("rejeitando step do run {run_id}"))?;
    if res.rows_affected() == 0 {
        return Ok(false);
    }
    sqlx::query("UPDATE pipeline_runs SET status = 'failed', error = ?, finished_at = ? WHERE id = ?")
        .bind(reason)
        .bind(&now)
        .bind(run_id)
        .execute(pool)
        .await
        .with_context(|| format!("falhando run {run_id} por rejeição"))?;
    // Terminal run never keeps a lease.
    let _ = crate::db::pipeline_queue::release_locks(pool, run_id).await;
    Ok(true)
}

pub async fn finish_run(
    pool: &SqlitePool,
    run_id: i64,
    status: &str,
    error: Option<&str>,
) -> Result<()> {
    sqlx::query(
        "UPDATE pipeline_runs SET status = ?, error = ?, finished_at = ? WHERE id = ?",
    )
    .bind(status)
    .bind(error)
    .bind(crate::db::now())
    .bind(run_id)
    .execute(pool)
    .await
    .with_context(|| format!("finalizando o run {run_id}"))?;
    // Terminal run never keeps a lease (spec 45: release on every terminal path).
    let _ = crate::db::pipeline_queue::release_locks(pool, run_id).await;
    Ok(())
}

// ---------------------------------------------------------------------------------------------
// Steps and attempts
// ---------------------------------------------------------------------------------------------

/// Opens stage `idx` of a running run as `running`. Repeating the call for the same `(run_id,
/// idx)` reopens the step after a crash instead of inserting a duplicate; the attempt evidence
/// collected so far is kept.
pub async fn start_step(pool: &SqlitePool, run_id: i64, idx: usize) -> Result<Step> {
    let run = load_run(pool, run_id)
        .await?
        .ok_or_else(|| anyhow!("pipeline_run_not_found: {run_id}"))?;
    if run.status != "running" {
        bail!(
            "pipeline_run_not_running: run {run_id} is '{}', not 'running'",
            run.status
        );
    }

    let stages = stages_for_pipeline(pool, run.pipeline_id).await?;
    let stage = stages
        .get(idx)
        .ok_or_else(|| anyhow!("stage_not_found: idx {idx} in pipeline {}", run.pipeline_slug))?;

    let now = crate::db::now();
    let idx_db = idx as i64;
    sqlx::query(
        "INSERT INTO pipeline_steps (run_id, idx, name, command, status, attempts, created_at, started_at) \
         VALUES (?1, ?2, ?3, ?4, 'running', 0, ?5, ?5) \
         ON CONFLICT(run_id, idx) DO UPDATE SET \
             name = excluded.name, \
             command = excluded.command, \
             status = 'running', \
             started_at = excluded.started_at, \
             finished_at = NULL, \
             error = NULL, \
             progress = NULL",
    )
    .bind(run_id)
    .bind(idx_db)
    .bind(&stage.name)
    .bind(stage.command.as_deref().unwrap_or(""))
    .bind(&now)
    .execute(pool)
    .await
    .with_context(|| format!("abrindo o step {idx} do run {run_id}"))?;

    let row = sqlx::query_as::<_, StepRow>(
        "SELECT * FROM pipeline_steps WHERE run_id = ? AND idx = ?",
    )
    .bind(run_id)
    .bind(idx_db)
    .fetch_one(pool)
    .await
    .with_context(|| format!("lendo o step {idx} do run {run_id}"))?;
    Ok(step_from(row, &stages))
}

/// Closes a step and stores the evidence of the last attempt.
pub async fn finish_step(
    pool: &SqlitePool,
    step_id: i64,
    status: &str,
    exit_code: Option<i64>,
    output: Option<&str>,
    error: Option<&str>,
    telemetry: Option<&str>,
    progress: Option<&str>,
) -> Result<()> {
    sqlx::query(
        "UPDATE pipeline_steps \
         SET status = ?, exit_code = ?, output = ?, error = ?, telemetry = ?, progress = ?, finished_at = ? \
         WHERE id = ?",
    )
    .bind(status)
    .bind(exit_code)
    .bind(output)
    .bind(error)
    .bind(telemetry)
    .bind(progress)
    .bind(crate::db::now())
    .bind(step_id)
    .execute(pool)
    .await
    .with_context(|| format!("finalizando o step {step_id}"))?;
    Ok(())
}

/// Stores a live-progress snapshot of a still-running step (impl 2): updates
/// `output` only while the step is `running`, so a late snapshot can never
/// overwrite the final evidence written by [`finish_step`].
pub async fn update_step_live_output(pool: &SqlitePool, step_id: i64, output: &str) -> Result<()> {
    sqlx::query("UPDATE pipeline_steps SET output = ? WHERE id = ? AND status = 'running'")
        .bind(output)
        .bind(step_id)
        .execute(pool)
        .await
        .with_context(|| format!("gravando progresso vivo do step {step_id}"))?;
    Ok(())
}

/// Stores a live structured progress snapshot of a still-running step;
/// updates only while `status='running'` so a late snapshot can never
/// overwrite the final snapshot frozen by [`finish_step`].
pub async fn update_step_progress(pool: &SqlitePool, step_id: i64, progress: &str) -> Result<()> {
    sqlx::query("UPDATE pipeline_steps SET progress = ? WHERE id = ? AND status = 'running'")
        .bind(progress)
        .bind(step_id)
        .execute(pool)
        .await
        .with_context(|| format!("gravando progresso granular do step {step_id}"))?;
    Ok(())
}

/// Records one attempt and increments the step counter in the same transaction, so a crash can
/// never leave an attempt row without its `attempts` total (or the other way around).
#[allow(clippy::too_many_arguments)]
pub async fn add_step_attempt(
    pool: &SqlitePool,
    step_id: i64,
    attempt: i64,
    exit_code: Option<i64>,
    output: Option<&str>,
    error: Option<&str>,
    ms: i64,
    telemetry: Option<&str>,
) -> Result<()> {
    let mut tx = pool.begin().await.context("abrindo transacao do attempt")?;
    sqlx::query(
        "INSERT INTO pipeline_step_attempts \
             (step_id, attempt, exit_code, output, error, ms, telemetry, created_at) \
         VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
    )
    .bind(step_id)
    .bind(attempt)
    .bind(exit_code)
    .bind(output)
    .bind(error)
    .bind(ms)
    .bind(telemetry)
    .bind(crate::db::now())
    .execute(&mut *tx)
    .await
    .with_context(|| format!("gravando o attempt {attempt} do step {step_id}"))?;

    let bumped = sqlx::query("UPDATE pipeline_steps SET attempts = attempts + 1 WHERE id = ?")
        .bind(step_id)
        .execute(&mut *tx)
        .await
        .with_context(|| format!("contando os attempts do step {step_id}"))?;
    if bumped.rows_affected() == 0 {
        bail!("pipeline_step_not_found: {step_id}");
    }
    tx.commit().await.context("confirmando o attempt")?;
    Ok(())
}

// ---------------------------------------------------------------------------------------------
// Recovery and reads
// ---------------------------------------------------------------------------------------------

/// Boot recovery: every `running` run and step becomes `interrupted` — never resumed on its own.
/// Returns the number of runs interrupted (steps of those runs are counted separately, but they
/// are closed in the same transaction). Failures are logged and counted as zero so a boot with a
/// locked database still starts; the next boot retries the same idempotent UPDATE.
pub async fn recover_running(pool: &SqlitePool) -> usize {
    match try_recover_running(pool).await {
        Ok(recovered) => recovered as usize,
        Err(err) => {
            tracing::warn!(error = %err, "recuperando runs e steps presos em running");
            0
        }
    }
}

async fn try_recover_running(pool: &SqlitePool) -> Result<i64> {
    let mut tx = pool.begin().await.context("abrindo transacao de recovery")?;
    let now = crate::db::now();
    sqlx::query(
        "UPDATE pipeline_steps SET status = CASE \
             WHEN run_id IN (SELECT id FROM pipeline_runs WHERE status = 'running' AND cancel_requested = 1) \
             THEN 'cancelled' ELSE 'interrupted' END, \
         error = COALESCE(error, CASE \
             WHEN run_id IN (SELECT id FROM pipeline_runs WHERE status = 'running' AND cancel_requested = 1) \
             THEN 'cancelled' ELSE 'interrupted on recovery' END), \
         finished_at = ? \
         WHERE status IN ('running', 'waiting')",
    )
    .bind(&now)
    .execute(&mut *tx)
    .await
    .context("interrompendo steps em running")?;
    // A crashed process leaves leases behind; the interrupted run is terminal, so its locks go
    // with it in the same transaction.
    sqlx::query(
        "DELETE FROM pipeline_run_locks \
         WHERE run_id IN (SELECT id FROM pipeline_runs WHERE status IN ('running','waiting'))",
    )
    .execute(&mut *tx)
    .await
    .context("liberando locks dos runs interrompidos")?;
    let runs = sqlx::query(
        "UPDATE pipeline_runs SET \
            status = CASE WHEN cancel_requested = 1 THEN 'cancelled' ELSE 'interrupted' END, \
            error = CASE WHEN cancel_requested = 1 THEN NULL ELSE COALESCE(error, 'interrupted on recovery') END, \
            finished_at = ?, \
            cancelled_at = CASE WHEN cancel_requested = 1 THEN COALESCE(cancelled_at, ?) ELSE cancelled_at END \
         WHERE status IN ('running','waiting')",
    )
    .bind(&now)
    .bind(&now)
    .execute(&mut *tx)
    .await
    .context("interrompendo runs em running")?
    .rows_affected() as i64;
    tx.commit().await.context("confirmando o recovery")?;
    Ok(runs)
}

/// Runs of one pipeline slug, newest first. `limit` is bound, never interpolated.
pub async fn list_runs(pool: &SqlitePool, pipeline_slug: &str, limit: i64) -> Result<Vec<Run>> {
    let sql = format!("{RUN_SELECT} WHERE p.slug = ? ORDER BY r.id DESC LIMIT ?");
    let rows = sqlx::query_as::<_, RunRow>(&sql)
        .bind(pipeline_slug)
        .bind(limit)
        .fetch_all(pool)
        .await
        .with_context(|| format!("listando os runs de {pipeline_slug}"))?;
    Ok(rows.into_iter().map(run_from).collect())
}

/// Run + steps + attempts, with steps ordered by `idx` and attempts by `attempt` number.
/// `None` means the run does not exist; it is not reported as an error.
pub async fn get_run_detail(pool: &SqlitePool, run_id: i64) -> Result<Option<RunDetail>> {
    let Some(run) = load_run(pool, run_id).await? else {
        return Ok(None);
    };
    let stages = stages_for_pipeline(pool, run.pipeline_id).await?;
    let rows = sqlx::query_as::<_, StepRow>(
        "SELECT * FROM pipeline_steps WHERE run_id = ? ORDER BY idx, id",
    )
    .bind(run_id)
    .fetch_all(pool)
    .await
    .with_context(|| format!("lendo os steps do run {run_id}"))?;
    let mut steps: Vec<Step> = rows
        .into_iter()
        .map(|row| step_from(row, &stages))
        .collect();

    if !steps.is_empty() {
        let mut qb = QueryBuilder::<Sqlite>::new(
            "SELECT id, step_id, attempt, exit_code, output, error, ms, telemetry, created_at \
             FROM pipeline_step_attempts WHERE step_id IN (",
        );
        {
            let mut separated = qb.separated(", ");
            for step in &steps {
                separated.push_bind(step.id);
            }
        }
        qb.push(") ORDER BY step_id, attempt, id");
        let attempts = qb
            .build_query_as::<StepAttempt>()
            .fetch_all(pool)
            .await
            .with_context(|| format!("lendo os attempts do run {run_id}"))?;
        for attempt in attempts {
            if let Some(step) = steps.iter_mut().find(|step| step.id == attempt.step_id) {
                step.attempts_rows.push(attempt);
            }
        }
    }

    Ok(Some(RunDetail { run, steps }))
}
