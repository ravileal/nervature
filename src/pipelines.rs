//! Coordinator of declarative pipelines: claim queued runs, execute their stages sequentially,
//! record every attempt and publish the declared outputs.
//!
//! The worker owns no storage of its own: `db::pipelines` is the state machine, the shared
//! `DeliveryContext` is the executor, and `FilaAviso` is only a latency hint. At most `max_runs`
//! runs are in flight in this process (semaphore) and at most one per pipeline (the partial
//! unique index in `claim_next_run`). A lost notification costs two seconds of polling, never a
//! stuck run.

use anyhow::{anyhow, bail, Context, Result};
use futures_util::FutureExt;
use serde_json::{json, Value};
use sqlx::SqlitePool;
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::sync::{Arc, Mutex};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::time::{Duration, Instant};
use tokio::sync::{watch, Semaphore};
use tokio::task::{JoinHandle, JoinSet};
use tracing::{error, info, warn};

use crate::cache::SubscriberCache;
use crate::db;
use crate::destinations::command::{self, Capture};
use crate::destinations::DeliveryContext;
use crate::fila::FilaAviso;
use crate::outputs::{self, OutputSink};
use crate::pipeline_queue::{normalize_locks, PipelineQueueConfig};
use crate::routes::{PipelineDependency, StageConfig};
use crate::service;
use crate::stream;

/// Fallback polling interval: the normal path is the in-memory notification.
pub const POLL_INTERVAL: Duration = Duration::from_millis(2_000);

/// Default scheduler cadence (`NERVATURE_PIPELINE_QUEUE_TICK_MS`).
pub const QUEUE_TICK_DEFAULT_MS: u64 = 500;
/// Default lock lease TTL (`NERVATURE_PIPELINE_LOCK_TTL_MS`).
pub const LOCK_TTL_DEFAULT_MS: u64 = 60_000;
/// Default health probe timeout for a dependency without `health_timeout_ms`.
pub const HEALTH_TIMEOUT_DEFAULT_MS: u64 = 2_000;

/// Queue scheduler knobs. `from_env` reads the documented env vars; tests pass explicit values.
#[derive(Debug, Clone, Copy)]
pub struct QueueOptions {
    pub tick: Duration,
    pub lock_ttl: Duration,
    pub health_timeout: Duration,
}

fn env_ms(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|raw| raw.trim().parse::<u64>().ok())
        .filter(|value| *value > 0)
        .unwrap_or(default)
}

impl QueueOptions {
    pub fn from_env() -> Self {
        Self {
            tick: Duration::from_millis(env_ms(
                "NERVATURE_PIPELINE_QUEUE_TICK_MS",
                QUEUE_TICK_DEFAULT_MS,
            )),
            lock_ttl: Duration::from_millis(env_ms(
                "NERVATURE_PIPELINE_LOCK_TTL_MS",
                LOCK_TTL_DEFAULT_MS,
            )),
            health_timeout: Duration::from_millis(HEALTH_TIMEOUT_DEFAULT_MS),
        }
    }

    pub fn new(tick_ms: u64, lock_ttl_ms: u64) -> Self {
        Self {
            tick: Duration::from_millis(tick_ms.max(1)),
            lock_ttl: Duration::from_millis(lock_ttl_ms.max(1)),
            health_timeout: Duration::from_millis(HEALTH_TIMEOUT_DEFAULT_MS),
        }
    }
}

/// Conservative default: each in-flight run can hold a SQLite connection and a container.
pub const MAX_RUNS_PADRAO: usize = 2;

/// Prefix of the environment variable that carries one declared pipeline input.
pub const INPUT_ENV_PREFIX: &str = "EVENT_HUB_INPUT_";

/// Sentinel persisted in `pipeline_runs.input` in place of a secret value.
pub const SECRET_MASK: &str = "***";

/// Internal key of the run input that records the names the manifest declared and which of them
/// are secrets. `/nerv/run` writes it after validation; the worker reads it to inject only the
/// declared intersection, to find the masked secrets, and to keep a text value that is literally
/// `"***"` from being mistaken for a secret. The key never reaches `EVENT_HUB_EVENT`.
pub const INPUT_META_KEY: &str = "__nrv_inputs";

/// How long a claimed run waits for its volatile secrets to be registered. `/nerv/run` writes the
/// map right after `create_run`, but the loop poll can claim the run in that window; the wait
/// closes the gap without keeping a secret that a restart already dropped. A registration that
/// arrives after the run closed is dropped by [`PipelineWorker::register_secrets`].
const SECRET_WAIT: Duration = Duration::from_millis(500);

/// Volatile secret values of a pipeline run.
///
/// Secrets never reach SQLite or logs: the hub keeps `{run_id -> {NAME: value}}` in this map and
/// hands a copy to every stage of the run, so a run with several stages does not consume the value
/// on the first stage. The entry is removed when the run finishes. A restart before the stage
/// therefore loses the secret on purpose (`secret_unavailable`).
#[derive(Default)]
pub struct SecretStore {
    runs: Mutex<HashMap<i64, BTreeMap<String, String>>>,
}

impl std::fmt::Debug for SecretStore {
    /// Redacted on purpose: run ids and field names are diagnostics, values never are.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let runs = self.runs.lock().unwrap_or_else(|err| err.into_inner());
        let mut map = f.debug_map();
        for (run_id, secrets) in runs.iter() {
            let names: Vec<&str> = secrets.keys().map(String::as_str).collect();
            map.entry(run_id, &names);
        }
        map.finish()
    }
}

impl SecretStore {
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers the secrets of a run. An empty map writes nothing. The first registration wins:
    /// a replay of a run that is still `queued` carries the same masked input, so replacing the
    /// value would pair that mask with a secret the caller never had a run to see.
    pub fn put(&self, run_id: i64, secrets: BTreeMap<String, String>) {
        if secrets.is_empty() {
            return;
        }
        self.runs
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .entry(run_id)
            .or_insert(secrets);
    }

    /// Copies every secret of the run. Non-destructive: every stage of the run reads the same map
    /// and only `remove` (when the run finishes) drops it.
    pub fn resolve(&self, run_id: i64) -> Option<BTreeMap<String, String>> {
        self.runs
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .get(&run_id)
            .cloned()
    }

    /// Drops the secrets of a run once it is no longer executing.
    pub fn remove(&self, run_id: i64) {
        self.runs
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .remove(&run_id);
    }

    /// Reads one secret without consuming the map; used by diagnostics and tests.
    pub fn get(&self, run_id: i64, name: &str) -> Option<String> {
        self.runs
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .get(&run_id)
            .and_then(|secrets| secrets.get(name))
            .cloned()
    }
}

/// The worker handle. Dropping it asks the background loop to stop; `shutdown()` also waits.
pub struct PipelineWorker {
    pool: SqlitePool,
    fila: FilaAviso,
    ctx: Arc<DeliveryContext>,
    /// Real secret values of queued runs, keyed by run id. Never persisted.
    secrets: Arc<SecretStore>,
    max_runs: usize,
    shutdown: watch::Sender<bool>,
    /// Behind a mutex so the shared `Arc<PipelineWorker>` held by the API and the scheduler can
    /// still await the loop once at shutdown.
    task: Arc<Mutex<Option<JoinHandle<()>>>>,
    /// Detached run tasks. Tracked so `shutdown()` can drain runs that are still in flight.
    tasks: Arc<Mutex<Vec<JoinHandle<()>>>>,
    /// Heartbeat task (renews lock leases). Joined on shutdown.
    heartbeat: Arc<Mutex<Option<JoinHandle<()>>>>,
    /// Cooperative cancel signal per in-flight (or just-claimed) run. `true` means cancel requested.
    cancel_senders: Arc<Mutex<std::collections::HashMap<i64, watch::Sender<bool>>>>,
    /// Durable event log + live SSE fan-out.
    event_hub: Arc<crate::pipeline_events::PipelineEventHub>,
}

impl PipelineWorker {
    /// Starts the loop with its own shutdown channel. Use `spawn_with_shutdown` to tie it to the
    /// process-wide `encerrar` signal.
    pub fn spawn(
        pool: SqlitePool,
        ctx: Arc<DeliveryContext>,
        fila: FilaAviso,
        max_runs: usize,
    ) -> Self {
        Self::new(
            pool,
            ctx,
            fila,
            max_runs,
            None,
            QueueOptions::from_env(),
        )
    }

    /// Same as `spawn`, but the external `watch` also stops the loop (the binary's shutdown).
    pub fn spawn_with_shutdown(
        pool: SqlitePool,
        ctx: Arc<DeliveryContext>,
        fila: FilaAviso,
        max_runs: usize,
        encerrar: watch::Receiver<bool>,
    ) -> Self {
        Self::new(
            pool,
            ctx,
            fila,
            max_runs,
            Some(encerrar),
            QueueOptions::from_env(),
        )
    }

    /// Starts the worker with an explicit queue config (tests use short ticks/TTLs).
    pub fn spawn_with_options(
        pool: SqlitePool,
        ctx: Arc<DeliveryContext>,
        fila: FilaAviso,
        max_runs: usize,
        options: QueueOptions,
    ) -> Self {
        Self::new(pool, ctx, fila, max_runs, None, options)
    }

    /// Same as `spawn_with_shutdown`, but with an explicit event hub.
    pub fn spawn_with_shutdown_and_hub(
        pool: SqlitePool,
        ctx: Arc<DeliveryContext>,
        fila: FilaAviso,
        max_runs: usize,
        encerrar: watch::Receiver<bool>,
        event_hub: Arc<crate::pipeline_events::PipelineEventHub>,
    ) -> Self {
        Self::new_inner(pool, ctx, fila, max_runs, Some(encerrar), QueueOptions::from_env(), event_hub)
    }

    /// Same as `spawn_with_options`, tied to an external process-wide shutdown signal.
    pub fn spawn_with_shutdown_and_options(
        pool: SqlitePool,
        ctx: Arc<DeliveryContext>,
        fila: FilaAviso,
        max_runs: usize,
        encerrar: watch::Receiver<bool>,
        options: QueueOptions,
    ) -> Self {
        Self::new(pool, ctx, fila, max_runs, Some(encerrar), options)
    }

    /// Same as `spawn_with_options`, but with an explicit event hub.
    pub fn spawn_with_options_and_hub(
        pool: SqlitePool,
        ctx: Arc<DeliveryContext>,
        fila: FilaAviso,
        max_runs: usize,
        options: QueueOptions,
        event_hub: Arc<crate::pipeline_events::PipelineEventHub>,
    ) -> Self {
        Self::new_inner(pool, ctx, fila, max_runs, None, options, event_hub)
    }

    fn new(
        pool: SqlitePool,
        ctx: Arc<DeliveryContext>,
        fila: FilaAviso,
        max_runs: usize,
        encerrar: Option<watch::Receiver<bool>>,
        options: QueueOptions,
    ) -> Self {
        Self::new_inner(pool, ctx, fila, max_runs, encerrar, options, Arc::new(crate::pipeline_events::PipelineEventHub::default()))
    }

    fn new_inner(
        pool: SqlitePool,
        ctx: Arc<DeliveryContext>,
        fila: FilaAviso,
        max_runs: usize,
        encerrar: Option<watch::Receiver<bool>>,
        options: QueueOptions,
        event_hub: Arc<crate::pipeline_events::PipelineEventHub>,
    ) -> Self {
        let max_runs = max_runs.max(1);
        let (shutdown, shutdown_rx) = watch::channel(false);

        // The process shutdown is a one-way bridge into the loop's own channel, so the loop only
        // ever has to select on one `watch`. An already-closed receiver stops it before boot.
        if let Some(mut encerrar) = encerrar {
            if *encerrar.borrow() {
                let _ = shutdown.send(true);
            } else {
                let tx = shutdown.clone();
                tokio::spawn(async move {
                    let _ = encerrar.changed().await;
                    let _ = tx.send(true);
                });
            }
        }

        let loop_pool = pool.clone();
        let loop_ctx = ctx.clone();
        let loop_fila = fila.clone();
        let cache = Arc::new(SubscriberCache::new());
        let tasks: Arc<Mutex<Vec<JoinHandle<()>>>> = Arc::new(Mutex::new(Vec::new()));
        let secrets = Arc::new(SecretStore::new());
        let cancel_senders: Arc<Mutex<std::collections::HashMap<i64, watch::Sender<bool>>>> =
            Arc::new(Mutex::new(std::collections::HashMap::new()));

        // Heartbeat: renew active leases every TTL/3 (min 50ms) so a healthy long run
        // never loses its lock; stops cleanly on shutdown.
        let hb_pool = pool.clone();
        let mut hb_shutdown = shutdown_rx.clone();
        let hb_ttl_ms = options.lock_ttl.as_millis() as u64;
        let hb_every = Duration::from_millis((hb_ttl_ms / 3).max(50));
        let heartbeat = tokio::spawn(async move {
            let mut ticker = tokio::time::interval(hb_every);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tokio::select! {
                    _ = ticker.tick() => {
                        let now = db::now();
                        if let Err(err) = db::pipeline_queue::renew_locks(&hb_pool, &now, hb_ttl_ms).await {
                            warn!(error = %err, "pipeline worker: lock heartbeat failed");
                        }
                    }
                    _ = hb_shutdown.changed() => break,
                }
            }
        });

        let task = tokio::spawn(run_loop(
            loop_pool,
            loop_ctx,
            loop_fila,
            cache.clone(),
            secrets.clone(),
            max_runs,
            shutdown_rx,
            tasks.clone(),
            options,
            cancel_senders.clone(),
            event_hub.clone(),
        ));
        info!(max_runs, "pipeline worker: awaiting queued runs");

        Self {
            pool,
            fila,
            ctx,
            secrets,
            max_runs,
            shutdown,
            task: Arc::new(Mutex::new(Some(task))),
            tasks,
            heartbeat: Arc::new(Mutex::new(Some(heartbeat))),
            cancel_senders,
            event_hub,
        }
    }

    /// Wakes the loop immediately after a run enters the queue. Safe to call many times.
    pub fn notify(&self) {
        self.fila.acordar();
    }

    /// Signals a cooperative cancellation to an in-flight run, if one is tracked.
    /// The DB `cancel_requested` flag is the durable source of truth; this only wakes the run.
    pub fn signal_cancel(&self, run_id: i64) {
        if let Some(tx) = self
            .cancel_senders
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .get(&run_id)
        {
            let _ = tx.send(true);
        }
        self.notify();
    }

    /// Number of runs this worker is allowed to have in flight. Exposed for diagnostics.
    pub fn max_runs(&self) -> usize {
        self.max_runs
    }

    /// Number of run tasks still in flight. Finished handles are pruned on read.
    pub fn active_runs(&self) -> usize {
        let mut tasks = self.tasks.lock().unwrap_or_else(|err| err.into_inner());
        tasks.retain(|task| !task.is_finished());
        tasks.len()
    }

    /// The shared executor context, the same instance the background loop uses.
    pub fn context(&self) -> &Arc<DeliveryContext> {
        &self.ctx
    }

    /// Reads one volatile secret by run id; the value never touches SQLite or logs.
    pub fn secret(&self, run_id: i64, name: &str) -> Option<String> {
        self.secrets.get(run_id, name)
    }

    /// The volatile secret store shared with the run loop. Every stage reads the same snapshot;
    /// the entry is dropped when the run finishes, never by a stage.
    pub fn secrets(&self) -> Arc<SecretStore> {
        self.secrets.clone()
    }

    pub fn event_hub(&self) -> Arc<crate::pipeline_events::PipelineEventHub> {
        self.event_hub.clone()
    }

    /// Stops the loop, then drains every in-flight run. The shared pool/executor are untouched.
    pub async fn shutdown(&self) {
        let _ = self.shutdown.send(true);
        let task = self
            .task
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .take();
        if let Some(task) = task {
            let _ = task.await;
        }
        // The loop has stopped, so no new run task can be spawned after this point.
        loop {
            let task = self
                .tasks
                .lock()
                .unwrap_or_else(|err| err.into_inner())
                .pop();
            match task {
                Some(task) => {
                    let _ = task.await;
                }
                None => break,
            }
        }
        let heartbeat = self
            .heartbeat
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .take();
        if let Some(task) = heartbeat {
            let _ = task.await;
        }
    }

    /// Boot recovery: runs and steps left `running` become `interrupted`; queued runs stay queued.
    /// Returns the number of interrupted runs. Called by the binary after migrations and before
    /// the worker starts, so no half-executed run is resumed on its own.
    pub async fn recover_on_boot(pool: &SqlitePool) -> usize {
        db::pipelines::recover_running(pool).await
    }

    /// Enqueues a run for an enabled pipeline and wakes the worker. Returns the run id; a replay
    /// of the same trigger key returns the existing id without rewriting its input or status.
    ///
    /// `trigger_key` is taken from `input.trigger_key` when present. Otherwise `activity` builds
    /// `activity:<slug>:<input.scheduled_for>` (the activity slot idempotency), and any other
    /// trigger — including `manual` — gets a fresh `manual:<uuid>` / `<trigger>:<uuid>` key.
    pub async fn request(&self, pipeline_slug: &str, trigger: &str, input: Value) -> Result<i64> {
        self.request_with_secrets(pipeline_slug, trigger, input, BTreeMap::new())
            .await
    }

    /// Same as `request`, plus the volatile secret values of a run. The caller passes the already
    /// masked input (secrets replaced by `"***"`); the real values stay only in `SecretStore`,
    /// keyed by the run id, and are registered before the worker is woken.
    pub async fn request_with_secrets(
        &self,
        pipeline_slug: &str,
        trigger: &str,
        input: Value,
        secrets: BTreeMap<String, String>,
    ) -> Result<i64> {
        self.request_with_commit(pipeline_slug, trigger, input, secrets, None)
            .await
    }

    /// Same as `request_with_secrets`, plus an optional pinned commit (resolved at request time).
    pub async fn request_with_commit(
        &self,
        pipeline_slug: &str,
        trigger: &str,
        input: Value,
        secrets: BTreeMap<String, String>,
        commit: Option<String>,
    ) -> Result<i64> {
        let pipeline_id: Option<i64> =
            sqlx::query_scalar("SELECT id FROM pipelines WHERE slug = ? AND enabled = 1")
                .bind(pipeline_slug)
                .fetch_optional(&self.pool)
                .await
                .with_context(|| format!("resolvendo o pipeline {pipeline_slug}"))?;
        let pipeline_id =
            pipeline_id.ok_or_else(|| anyhow!("pipeline_not_enabled: {pipeline_slug}"))?;

        let trigger_key = trigger_key_for(pipeline_slug, trigger, &input);
        let input_text = if input.is_null() {
            None
        } else {
            Some(input.to_string())
        };
        let (run, queued_event) = db::pipelines::create_run_with_queued_event(
            &self.pool,
            pipeline_id,
            trigger,
            &trigger_key,
            input_text.as_deref(),
            commit.as_deref(),
        )
        .await?;
        if let Some(ev) = queued_event {
            self.event_hub.publish(ev);
        }
        // Only a run the loop will still execute receives the secrets. A replay of a run that
        // already finished must not leave a value behind with no one to drop it.
        if run.status == "queued" {
            // Register before `notify`: a claimed run must already see its secrets.
            self.register_secrets(run.id, secrets).await?;
        }
        self.notify();
        Ok(run.id)
    }

    /// Registers the volatile secrets of a run that can still consume them.
    ///
    /// A run that already left the live states has no task left to `remove` the value, so a late
    /// registration (`/nerv/run` stalled past the worker's wait) is dropped instead of leaving an
    /// orphan in the store. The status is read again after the `put` because the worker can claim
    /// and close the run in that window; if it went terminal, the value is removed here.
    pub async fn register_secrets(
        &self,
        run_id: i64,
        secrets: BTreeMap<String, String>,
    ) -> Result<()> {
        if secrets.is_empty() {
            return Ok(());
        }
        if !self.run_accepts_secrets(run_id).await? {
            warn!(
                run_id,
                "pipeline worker: secret registration for a finished run rejected"
            );
            return Ok(());
        }
        self.secrets.put(run_id, secrets);
        if !self.run_accepts_secrets(run_id).await? {
            self.secrets.remove(run_id);
        }
        Ok(())
    }

    /// A run accepts a registration while it is queued, waiting for approval or already running
    /// (the claim can beat the `put`). Terminal runs never do.
    async fn run_accepts_secrets(&self, run_id: i64) -> Result<bool> {
        let status: Option<String> =
            sqlx::query_scalar("SELECT status FROM pipeline_runs WHERE id = ?")
                .bind(run_id)
                .fetch_optional(&self.pool)
                .await
                .with_context(|| format!("lendo o status do run {run_id}"))?;
        Ok(matches!(
            status.as_deref(),
            Some("queued") | Some("running") | Some("waiting")
        ))
    }
}

impl Drop for PipelineWorker {
    fn drop(&mut self) {
        let _ = self.shutdown.send(true);
    }
}

/// Stable identity of a trigger, exported so the scheduler and the manual API can predict it.
pub fn trigger_key_for(pipeline_slug: &str, trigger: &str, input: &Value) -> String {
    if let Some(key) = input
        .get("trigger_key")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|key| !key.is_empty())
    {
        return key.to_string();
    }

    match trigger.trim() {
        "activity" => {
            let slot = input
                .get("scheduled_for")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|slot| !slot.is_empty())
                .map(str::to_string)
                .unwrap_or_else(command::novo_id_run);
            format!("activity:{pipeline_slug}:{slot}")
        }
        "" => format!("manual:{}", command::novo_id_run()),
        other => format!("{other}:{}", command::novo_id_run()),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct DepBlock {
    pipeline: String,
    service: String,
    reason: String,
    run_id: Option<i64>,
    health_url: Option<String>,
}

fn dep_blocked_on(blocks: &[DepBlock]) -> String {
    let deps: Vec<serde_json::Value> = blocks
        .iter()
        .map(|b| {
            let mut m = serde_json::Map::new();
            m.insert("pipeline".into(), serde_json::Value::String(b.pipeline.clone()));
            m.insert("service".into(), serde_json::Value::String(b.service.clone()));
            m.insert("reason".into(), serde_json::Value::String(b.reason.clone()));
            if let Some(id) = b.run_id {
                m.insert("run_id".into(), serde_json::Value::Number(id.into()));
            }
            if let Some(url) = &b.health_url {
                m.insert("health_url".into(), serde_json::Value::String(url.clone()));
            }
            serde_json::Value::Object(m)
        })
        .collect();
    serde_json::json!({ "dependencies": deps }).to_string()
}

fn lock_blocked_on(blockers: &[db::pipeline_queue::LockBlocker]) -> String {
    let resources: Vec<serde_json::Value> = blockers
        .iter()
        .map(|b| {
            serde_json::json!({
                "resource": b.resource,
                "run_id": b.run_id,
                "pipeline": b.pipeline,
                "expires_at": b.expires_at,
            })
        })
        .collect();
    serde_json::json!({ "resources": resources }).to_string()
}

async fn health_ok(client: &reqwest::Client, dep: &PipelineDependency, default_timeout: Duration) -> Result<(), String> {
    let Some(url) = dep.health_url.as_deref().map(str::trim).filter(|u| !u.is_empty()) else {
        return Ok(());
    };
    let timeout = dep
        .health_timeout_ms
        .filter(|ms| *ms > 0)
        .map(|ms| Duration::from_millis(ms as u64))
        .unwrap_or(default_timeout);
    match client.get(url).timeout(timeout).send().await {
        Ok(resp) if resp.status().is_success() => Ok(()),
        Ok(resp) => Err(format!("health_url {} returned HTTP {}", url, resp.status().as_u16())),
        Err(err) => {
            if err.is_timeout() {
                Err(format!("health_url {} timed out", url))
            } else {
                Err(format!("health_url {} unreachable: {}", url, err))
            }
        }
    }
}

async fn evaluate_dependencies(
    pool: &SqlitePool,
    client: &reqwest::Client,
    default_timeout: Duration,
    queue: &PipelineQueueConfig,
) -> Result<Option<(String, String)>> {
    let mut blocks: Vec<DepBlock> = Vec::new();
    for dep in &queue.depends_on {
        let slug = dep.pipeline.trim();
        if slug.is_empty() {
            continue;
        }
        let service = dep
            .service
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(slug)
            .to_string();
        let latest = db::pipelines::latest_finished_run(pool, slug).await?;
        match latest {
            Some((run_id, status)) if status == "succeeded" => {
                if let Err(reason) = health_ok(client, dep, default_timeout).await {
                    blocks.push(DepBlock {
                        pipeline: slug.to_string(),
                        service,
                        reason: format!("dependency {slug}: {reason}"),
                        run_id: Some(run_id),
                        health_url: dep.health_url.clone(),
                    });
                }
            }
            Some((run_id, status)) => {
                blocks.push(DepBlock {
                    pipeline: slug.to_string(),
                    service,
                    reason: format!("latest finished run #{} of {} is '{}' (needs succeeded)", run_id, slug, status),
                    run_id: Some(run_id),
                    health_url: dep.health_url.clone(),
                });
            }
            None => {
                blocks.push(DepBlock {
                    pipeline: slug.to_string(),
                    service,
                    reason: format!("pipeline {} has no finished run yet", slug),
                    run_id: None,
                    health_url: dep.health_url.clone(),
                });
            }
        }
    }
    if blocks.is_empty() {
        return Ok(None);
    }
    let reason = blocks.iter().map(|b| b.reason.clone()).collect::<Vec<_>>().join("; ");
    Ok(Some((reason, dep_blocked_on(&blocks))))
}

async fn expire_and_fail_holders(
    pool: &SqlitePool,
    event_hub: &crate::pipeline_events::PipelineEventHub,
    cancel_senders: &Arc<Mutex<std::collections::HashMap<i64, watch::Sender<bool>>>>,
) {
    let now = db::now();
    let holders = match db::pipeline_queue::expired_lock_holders(pool, &now).await {
        Ok(h) => h,
        Err(err) => {
            warn!(error = %err, "pipeline worker: lock expiry failed");
            return;
        }
    };
    for run_id in holders {
        let now = db::now();
        match db::pipeline_queue::close_expired_holder(pool, run_id, &now).await {
            Ok(Some(ev)) => {
                if let Some(tx) = cancel_senders
                    .lock()
                    .unwrap_or_else(|err| err.into_inner())
                    .get(&run_id)
                {
                    let _ = tx.send(true);
                }
                event_hub.publish(ev);
            }
            Ok(None) => {}
            Err(err) => {
                warn!(run_id, error = %err, "pipeline worker: failed to close expired holder");
            }
        }
    }
}

/// Single coordinator loop (queue scheduler). Evaluates heads in FIFO order, checks
/// dependencies then locks, and claims a run only when a permit is available immediately.
async fn run_loop(
    pool: SqlitePool,
    ctx: Arc<DeliveryContext>,
    fila: FilaAviso,
    cache: Arc<SubscriberCache>,
    secrets: Arc<SecretStore>,
    max_runs: usize,
    mut shutdown: watch::Receiver<bool>,
    tasks: Arc<Mutex<Vec<JoinHandle<()>>>>,
    options: QueueOptions,
    cancel_senders: Arc<Mutex<std::collections::HashMap<i64, watch::Sender<bool>>>>,
    event_hub: Arc<crate::pipeline_events::PipelineEventHub>,
) {
    let semaphore = Arc::new(Semaphore::new(max_runs));
    let http = reqwest::Client::builder()
        .timeout(options.health_timeout)
        .build()
        .unwrap_or_else(|_| reqwest::Client::new());
    let ttl_ms = options.lock_ttl.as_millis() as u64;
    let mut last_purge = Instant::now() - Duration::from_secs(600);
    loop {
        // Slow retention purge (not on every 100ms tick).
        if last_purge.elapsed() >= Duration::from_secs(600) {
            let retention = crate::pipeline_events::retention_days_from_env();
            let _ = db::pipeline_events::purge_expired(&pool, &db::now(), retention).await;
            last_purge = Instant::now();
        }
        if *shutdown.borrow() {
            break;
        }
        tasks
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .retain(|task| !task.is_finished());

        expire_and_fail_holders(&pool, &event_hub, &cancel_senders).await;

        let vista = fila.geracao();
        let mut claimed_any = false;
        let heads = match db::pipelines::queue_heads(&pool).await {
            Ok(h) => h,
            Err(err) => {
                error!(error = %err, "pipeline worker: failed to list queue heads");
                Vec::new()
            }
        };

        for head in heads {
            if *shutdown.borrow() {
                break;
            }
            // 1) Dependencies first (no permit, no lock).
            match evaluate_dependencies(&pool, &http, options.health_timeout, &head.queue).await {
                Ok(Some((reason, blocked))) => {
                    if let Ok(Some(ev)) = db::pipeline_queue::set_run_waiting(
                        &pool,
                        head.run.id,
                        "waiting_dependencies",
                        &reason,
                        Some(&blocked),
                    )
                    .await
                    {
                        event_hub.publish(ev);
                    }
                    continue;
                }
                Ok(None) => {}
                Err(err) => {
                    warn!(run_id = head.run.id, error = %err, "pipeline worker: dependency evaluation failed");
                    continue;
                }
            }

            // 2) Host-group gate (only when deps are satisfied).
            let work_guard = match ctx.group_begin_work() {
                p if p.is_blocked() => {
                    drop(p);
                    break;
                }
                p => p.into_guard(),
            };

            // 3) Global max_runs: take permit only for an immediately-claimable run.
            let permit = match semaphore.clone().try_acquire_owned() {
                Ok(p) => p,
                Err(_) => {
                    drop(work_guard);
                    break; // saturated
                }
            };

            let now = db::now();
            let resources = normalize_locks(&head.queue.locks);
            match db::pipeline_queue::claim_run_with_locks_with_event(&pool, head.run.id, &resources, ttl_ms, &now).await {
                Ok((db::pipeline_queue::LockAcquire::Acquired, started_event)) => {
                    if let Some(ev) = started_event { event_hub.publish(ev); }
                    let run = match db::pipelines::get_run(&pool, head.run.id).await {
                        Ok(Some(r)) => r,
                        Ok(None) => {
                            let reason = "pipeline worker: claimed run missing";
                            error!(run_id = head.run.id, "{reason}");
                            close_failed_run(&pool, head.run.id, reason).await;
                            record_pipeline_event_explicit(
                                &pool,
                                &event_hub,
                                head.run.id,
                                &head.run.pipeline_slug,
                                head.queue.service.as_deref(),
                                head.queue.stack.as_deref(),
                                head.run.environment.as_deref(),
                                head.run.commit.as_deref(),
                                "failed",
                                Some(reason),
                                Some("claimed_run_missing"),
                            )
                            .await;
                            let _ = db::pipeline_queue::release_locks(&pool, head.run.id).await;
                            drop(work_guard);
                            drop(permit);
                            continue;
                        }
                        Err(err) => {
                            let reason =
                                format!("pipeline worker: claimed run reload failed: {err}");
                            error!(run_id = head.run.id, error = %err, "pipeline worker: failed to reload claimed run");
                            close_failed_run(&pool, head.run.id, &reason).await;
                            record_pipeline_event_explicit(
                                &pool,
                                &event_hub,
                                head.run.id,
                                &head.run.pipeline_slug,
                                head.queue.service.as_deref(),
                                head.queue.stack.as_deref(),
                                head.run.environment.as_deref(),
                                head.run.commit.as_deref(),
                                "failed",
                                Some(&reason),
                                Some("claim_reload_failed"),
                            )
                            .await;
                            let _ = db::pipeline_queue::release_locks(&pool, head.run.id).await;
                            drop(work_guard);
                            drop(permit);
                            continue;
                        }
                    };
                    let run_id = run.id;
                    let (cancel_tx, cancel_rx) = watch::channel(false);
                    // If the run was already requested to cancel (durable flag), honor it now.
                    if run.cancel_requested {
                        let _ = cancel_tx.send(true);
                    }
                    cancel_senders
                        .lock()
                        .unwrap_or_else(|err| err.into_inner())
                        .insert(run_id, cancel_tx);

                    let run_pool = pool.clone();
                    let run_ctx = ctx.clone();
                    let run_fila = fila.clone();
                    let run_cache = cache.clone();
                    let run_secrets = secrets.clone();
                    let run_tasks = tasks.clone();
                    let run_cancel_senders = cancel_senders.clone();
                    let run_cancel_rx = cancel_rx;
                    let run_event_hub = event_hub.clone();
                    let handle = tokio::spawn(async move {
                        let _work = work_guard;
                        if let Some(gate) = &run_ctx.group {
                            gate.note_work();
                        }
                        supervise_run_with_hub(
                            &run_pool,
                            run_id,
                            execute_run(
                                &run_pool,
                                &run_ctx,
                                &run_fila,
                                &run_cache,
                                &run_secrets,
                                run,
                                run_cancel_rx,
                                run_event_hub.clone(),
                            ),
                            Some(run_event_hub),
                        )
                        .await;
                        // Success, failure and panic all leave the run terminal here.
                        run_secrets.remove(run_id);
                        run_cancel_senders
                            .lock()
                            .unwrap_or_else(|err| err.into_inner())
                            .remove(&run_id);
                        let _ = db::pipeline_queue::release_locks(&run_pool, run_id).await;
                        drop(permit);
                    });
                    run_tasks
                        .lock()
                        .unwrap_or_else(|err| err.into_inner())
                        .push(handle);
                    claimed_any = true;
                    continue;
                }
                Ok((db::pipeline_queue::LockAcquire::Busy(blockers), _ev)) => {
                    drop(work_guard);
                    drop(permit);
                    if !blockers.is_empty() {
                        let reason = blockers
                            .iter()
                            .map(|b| format!("resource {} held by run {} ({})", b.resource, b.run_id, b.pipeline))
                            .collect::<Vec<_>>()
                            .join("; ");
                        let blocked = lock_blocked_on(&blockers);
                        if let Ok(Some(ev)) = db::pipeline_queue::set_run_waiting(
                            &pool,
                            head.run.id,
                            "waiting_lock",
                            &reason,
                            Some(&blocked),
                        )
                        .await
                        {
                            event_hub.publish(ev);
                        }
                    }
                    continue;
                }
                Err(err) => {
                    error!(run_id = head.run.id, error = %err, "pipeline worker: claim failed");
                    drop(work_guard);
                    drop(permit);
                    continue;
                }
            }
        }

        if claimed_any {
            continue;
        }

        tokio::select! {
            _ = fila.esperar(vista, options.tick) => {}
            _ = shutdown.changed() => break,
        }
    }
    info!("pipeline worker: stopped");
}

/// Supervises one claimed run. Both an `Err` and a panic close the run and any step still open:
/// otherwise the partial unique index would block every later run of the same pipeline until a
/// restart. `catch_unwind` is applied to the future as a whole, so a panic anywhere in the stage
/// loop is caught before the task ends.
pub async fn supervise_run<F>(pool: &SqlitePool, run_id: i64, future: F)
where
    F: Future<Output = Result<()>>,
{
    supervise_run_with_hub(pool, run_id, future, None).await;
}

pub async fn supervise_run_with_hub<F>(
    pool: &SqlitePool,
    run_id: i64,
    future: F,
    event_hub: Option<Arc<crate::pipeline_events::PipelineEventHub>>,
)
where
    F: Future<Output = Result<()>>,
{
    let outcome = AssertUnwindSafe(future).catch_unwind().await;
    let reason = match outcome {
        Ok(Ok(())) => None,
        Ok(Err(err)) => {
            error!(run_id, error = %err, "pipeline run: coordination failed");
            Some(format!("worker error: {err}"))
        }
        Err(panic) => {
            let message = panic_message(panic.as_ref());
            error!(run_id, panic = %message, "pipeline run: worker panicked");
            Some(format!("panic in pipeline worker: {message}"))
        }
    };
    if let Some(reason) = reason {
        close_failed_run(pool, run_id, &reason).await;
        if let Some(hub) = event_hub {
            let code = if reason.contains("pinned_commit_mismatch") { Some("pinned_commit_mismatch") } else { None };
            record_pipeline_event(pool, &hub, run_id, "pipeline.finished", None, Some("failed"), Some(&reason), code, None).await;
        }
    }
}

fn panic_message(payload: &(dyn std::any::Any + Send)) -> String {
    if let Some(text) = payload.downcast_ref::<&str>() {
        (*text).to_string()
    } else if let Some(text) = payload.downcast_ref::<String>() {
        text.clone()
    } else {
        "non-string panic payload".to_string()
    }
}

/// Closes the run and every step left `running`. The `WHERE status = 'running'` guards keep a run
/// or step already closed by `execute_run` untouched.
async fn close_failed_run(pool: &SqlitePool, run_id: i64, reason: &str) {
    let now = db::now();
    if let Err(err) = sqlx::query(
        "UPDATE pipeline_steps SET status = 'interrupted', error = ?, finished_at = ? \
         WHERE run_id = ? AND status = 'running'",
    )
    .bind(reason)
    .bind(&now)
    .bind(run_id)
    .execute(pool)
    .await
    {
        warn!(run_id, error = %err, "failed to close a step after worker failure");
    }
    if let Err(err) = sqlx::query(
        "UPDATE pipeline_runs SET status = 'failed', error = ?, finished_at = ? \
         WHERE id = ? AND status = 'running'",
    )
    .bind(reason)
    .bind(&now)
    .bind(run_id)
    .execute(pool)
    .await
    {
        warn!(run_id, error = %err, "failed to close the run after worker failure");
    }
    // Terminal run never keeps a lease (spec 45: release on every terminal path).
    let _ = db::pipeline_queue::release_locks(pool, run_id).await;
}

/// Evidence of the last execution of a stage. `error` is `None` only when the stage succeeded.
#[derive(Debug, Default)]
struct Evidence {
    code: Option<i64>,
    output: String,
    error: Option<String>,
    /// stdout JSON object with a `kind` field, handed to later stages as EVENT_HUB_ARTIFACT.
    artifact: Option<String>,
    /// TEL-1 container telemetry JSON (already redacted), when observed.
    telemetry: Option<String>,
    /// FB-1 granular progress snapshot JSON (already redacted), when declared.
    progress: Option<String>,
}

/// Serialize TEL-1 events for persistence; empty observation stays absent.
fn telemetry_json_of(
    events: &[crate::provision_engine::ContainerTelemetryEvent],
) -> Option<String> {
    if events.is_empty() {
        None
    } else {
        serde_json::to_string(events).ok()
    }
}

/// A stage runs when every `when` entry equals the corresponding string value in the run
/// input. No `when` (or an empty one) always runs.
fn when_matches(stage: &StageConfig, input: &Value) -> bool {
    stage.when.iter().all(|(key, want)| {
        input.get(key).and_then(Value::as_str).is_some_and(|got| got == want.as_str())
    })
}

fn effective_deps(stages: &[StageConfig], idx: usize) -> Vec<String> {
    let stage = &stages[idx];
    if !stage.depends_on.is_empty() {
        return stage.depends_on.clone();
    }
    if idx > 0 {
        return vec![stages[idx - 1].name.clone()];
    }
    Vec::new()
}

fn validate_deps(stages: &[StageConfig]) -> Result<()> {
    let names: BTreeSet<String> = stages.iter().map(|s| s.name.clone()).collect();
    for (idx, stage) in stages.iter().enumerate() {
        for dep in effective_deps(stages, idx) {
            if !names.contains(&dep) {
                bail!("stage '{}' depends on unknown stage '{}'", stage.name, dep);
            }
            if dep == stage.name {
                bail!("stage '{}' depends on itself", stage.name);
            }
        }
    }
    Ok(())
}


async fn record_pipeline_event(
    pool: &SqlitePool,
    hub: &crate::pipeline_events::PipelineEventHub,
    run_id: i64,
    typ: &str,
    stage: Option<&str>,
    status: Option<&str>,
    error: Option<&str>,
    code: Option<&str>,
    blocked_on: Option<Option<&str>>,
) {
    match db::pipeline_events::record_run_event_pool(pool, &db::now(), run_id, typ, stage, status, error, code, blocked_on).await {
        Ok(ev) => hub.publish(ev),
        Err(err) => warn!(run_id, typ, error = %err, "pipeline event: failed to record"),
    }
}

/// Records a terminal event without loading run context from DB.
///
/// Used when the run row is missing or unreadable after a claim: the normal
/// record path would fail to load context, leaving a started run with no finished event.
async fn record_pipeline_event_explicit(
    pool: &SqlitePool,
    hub: &crate::pipeline_events::PipelineEventHub,
    run_id: i64,
    pipeline: &str,
    service: Option<&str>,
    stack: Option<&str>,
    environment: Option<&str>,
    commit: Option<&str>,
    status: &str,
    error: Option<&str>,
    code: Option<&str>,
) {
    let now = crate::db::now();
    let ctx = crate::db::pipeline_events::RunCtx {
        run_id,
        pipeline: pipeline.to_string(),
        service: service.map(str::to_string),
        stack: stack.map(str::to_string),
        environment: environment.map(str::to_string),
        commit: commit.map(str::to_string),
        status: status.to_string(),
        error: error.map(str::to_string),
        blocked_on: None,
    };
    let payload = crate::db::pipeline_events::build_payload(
        "pipeline.finished",
        &now,
        &ctx,
        None,
        Some(status),
        error,
        code,
        None,
    );
    let ev = crate::pipeline_events::NewPipelineEvent {
        r#type: "pipeline.finished",
        run_id: Some(run_id),
        pipeline: Some(pipeline),
        service,
        stack,
        environment,
        commit,
        stage: None,
        status: Some(status),
        error,
        code,
        blocked_on: None,
        payload: &payload,
    };
    match crate::db::pipeline_events::record_event(pool, &now, &ev).await {
        Ok(ev) => hub.publish(ev),
        Err(err) => warn!(run_id, error = %err, "pipeline event: failed to record explicit finished"),
    }
}

/// Runs one claimable run to completion. Stages run when their dependencies have succeeded;
/// independent ready stages run in parallel. A stage failure stops scheduling new stages and
/// fails the run (in-flight stages are awaited to completion).
async fn execute_run(
    pool: &SqlitePool,
    ctx: &Arc<DeliveryContext>,
    fila: &FilaAviso,
    cache: &Arc<SubscriberCache>,
    secrets: &SecretStore,
    run: db::pipelines::Run,
    cancel: watch::Receiver<bool>,
    event_hub: Arc<crate::pipeline_events::PipelineEventHub>,
) -> Result<()> {
    let requested_input = run
        .input
        .as_deref()
        .and_then(|text| serde_json::from_str::<Value>(text).ok())
        .map(|input| public_input(&input))
        .unwrap_or(Value::Null);
    let requested = json!({
        "run_id": run.id,
        "pipeline": run.pipeline_slug,
        "trigger": run.trigger,
        "input": requested_input,
    });
    emit_run_event(
        pool,
        cache,
        "pipeline.requested",
        &format!("pipeline:{}:requested", run.id),
        requested,
    )
    .await;

    let stages = db::pipelines::stages_for_pipeline(pool, run.pipeline_id).await?;
    let all_envs = db::pipelines::environments_for_pipeline(pool, run.pipeline_id).await.unwrap_or_default();
    let selected_env_name: Option<String> = run
        .input
        .as_deref()
        .and_then(|t| serde_json::from_str::<Value>(t).ok())
        .and_then(|v| v.get("environment").and_then(|e| e.as_str()).map(str::to_string));
    let env_overrides: std::collections::BTreeMap<String, String> = selected_env_name
        .as_deref()
        .and_then(|n| all_envs.get(n))
        .cloned()
        .unwrap_or_default();
    let mut failure: Option<String> = None;
    let mut cancelled = false;
    if stages.is_empty() {
        failure = Some("pipeline has no stages".to_string());
    } else if let Err(err) = validate_deps(&stages) {
        failure = Some(err.to_string());
    } else {
        let input_value: Value = run
            .input
            .as_deref()
            .and_then(|text| serde_json::from_str(text).ok())
            .unwrap_or(Value::Null);
        // Resolve once, before opening any step: a missing secret closes the run with
        // `secret_unavailable` and no stage starts. The wait absorbs the `create_run -> put`
        // window without keeping a value a restart already dropped.
        let stage_inputs = match resolve_run_inputs(secrets, run.id, &input_value).await {
            Ok(inputs) => inputs,
            Err(err) => {
                failure = Some(err.to_string());
                BTreeMap::new()
            }
        };
        // Commit pinning (spec 47, single owner): resolve once at claim/start before any stage.
        // If the request did not resolve (no URL/ref resolvable), resolve here from the executor
        // source; persist and reuse the same SHA for all phases. Never re-resolve a movable ref.
        let declared_source = db::pipelines::executor_source_for_pipeline(pool, run.pipeline_id)
            .await
            .unwrap_or(None);
        let persisted_source = db::nerv_sources::AgentNervSourcesStore::new(pool.clone())
            .get(&run.pipeline_slug)
            .await
            .unwrap_or(None);
        let mut pinned_commit = run.commit.clone().filter(|c| !c.trim().is_empty());
        if failure.is_none() && pinned_commit.is_none() {
            let (url, git_ref) = crate::pipeline_queue::commit_source_from_executor(
                declared_source.as_ref(),
                persisted_source.as_ref().map(|s| s.git_ref.as_str()),
            );
            let resolve = tokio::task::spawn_blocking(move || {
                crate::pipeline_queue::resolve_commit_for_source(url, git_ref)
            })
            .await;
            match resolve {
                Ok(Ok(Some(sha))) => {
                    let _ = db::pipelines::set_run_commit_once(pool, run.id, &sha).await;
                    pinned_commit = Some(sha);
                }
                Ok(Ok(None)) => {}
                Ok(Err(err)) => {
                    failure = Some(err);
                }
                Err(err) => {
                    failure = Some(format!("commit resolution task failed: {err}"));
                }
            }
        }

        // Explicit artifact/input rule (spec 47): if input carries an explicit artifact with a
        // commit that diverges from the pinned commit, fail named (do not overwrite). If an
        // explicit artifact is present, do not seed a source artifact over it (only seed when
        // absent). EVENT_HUB_PINNED_COMMIT is still injected for all stages.
        let explicit_artifact = input_value.get("artifact").and_then(|v| {
            if v.is_null() { None } else { Some(v.clone()) }
        });
        if failure.is_none() {
            if let (Some(pin), Some(art)) = (pinned_commit.as_deref(), explicit_artifact.as_ref()) {
                let art_commit = art.get("commit").and_then(|v| v.as_str()).map(str::trim).filter(|s| !s.is_empty());
                if let Some(ac) = art_commit {
                    if !ac.eq_ignore_ascii_case(pin) {
                        failure = Some(format!(
                            "{}: input artifact commit {} != pinned {}",
                            crate::pipeline_queue::ERR_PINNED_COMMIT_MISMATCH,
                            ac,
                            pin
                        ));
                    }
                }
            }
        }

        // Executor bootstrap, once per run and before any stage: when the manifest
        // declares an executor source (or the persisted source derives one), clone it
        // and mount its scripts directory instead of the boot-configured one. A named
        // failure closes the run here — a stage never starts against an empty mount.
        // No source anywhere keeps the legacy boot-configured mount untouched.
        let mut writable_override: Option<String> = None;
        let mut seeded_artifact: Option<String> = None;
        let scripts_override: Option<String> = if failure.is_none() {
            let declared = declared_source.clone();
            let persisted = persisted_source.clone();
            let commands: Vec<String> = stages
                .iter()
                .filter_map(|stage| stage.command.clone())
                .filter(|command| !command.trim().is_empty())
                .collect();
            let bootstrap_dir = ctx.config.bootstrap_dir.clone();
            let bootstrap_path = (!bootstrap_dir.trim().is_empty())
                .then(|| std::path::PathBuf::from(&bootstrap_dir));
            let cloner = crate::executor_bootstrap::GitCloner::default();
            let pinned_for_bootstrap = pinned_commit.clone();
            let outcome = tokio::task::spawn_blocking(move || {
                crate::executor_bootstrap::ensure_executor_scripts(
                    declared.as_ref(),
                    persisted.as_ref(),
                    &commands,
                    bootstrap_path.as_deref(),
                    &cloner,
                    pinned_for_bootstrap.as_deref(),
                )
            })
            .await;
            match outcome {
                Ok(Ok(crate::executor_bootstrap::BootstrapOutcome::Scripts {
                    scripts,
                    root,
                    url,
                    git_ref,
                    commit,
                })) => {
                    // Spec 12 (G1) + spec 47: seed source artifact with the pinned commit (and
                    // URL/ref) only when no explicit artifact was provided by input.
                    if explicit_artifact.is_none() {
                        seeded_artifact = Some(
                            serde_json::json!({
                                "kind": "source",
                                "ref": url,
                                "commit": pinned_commit.clone().unwrap_or_else(|| commit.clone()),
                                "git_ref": git_ref,
                            })
                            .to_string(),
                        );
                    }
                    // If the run had no commit but bootstrap resolved one (legacy/no-pin path),
                    // persist it once so the run record/env/artifact stay consistent.
                    if pinned_commit.is_none() && !commit.is_empty() {
                        let _ = db::pipelines::set_run_commit_once(pool, run.id, &commit).await;
                        pinned_commit = Some(commit);
                    }
                    writable_override = Some(root.to_string_lossy().into_owned());
                    Some(scripts.to_string_lossy().into_owned())
                }
                Ok(Ok(crate::executor_bootstrap::BootstrapOutcome::Legacy)) => {
                    // No bootstrap source: if input provided an explicit artifact, honor it.
                    if let Some(art) = explicit_artifact.as_ref() {
                        seeded_artifact = Some(art.to_string());
                    }
                    None
                }
                Ok(Err(err)) => {
                    failure = Some(err);
                    None
                }
                Err(err) => {
                    failure = Some(format!("executor bootstrap: task failed: {err}"));
                    None
                }
            }
        } else {
            if let Some(art) = explicit_artifact.as_ref() {
                seeded_artifact = Some(art.to_string());
            }
            None
        };
        // Real secret values only in memory: every persisted/published text goes through this.
        let redactions = secret_values(&input_value, &stage_inputs);
        #[derive(Clone, Copy, PartialEq, Eq)]
        enum SState { Pending, Running, Succeeded, Failed, Skipped, CondSkipped }
        let mut state: Vec<SState> = vec![SState::Pending; stages.len()];
        let name_to_idx: BTreeMap<String, usize> = stages.iter().enumerate().map(|(i, s)| (s.name.clone(), i)).collect();
        let mut join: JoinSet<(usize, db::pipelines::Step, Evidence)> = JoinSet::new();
        let mut last_artifact: Option<String> = seeded_artifact;
        // A resolution failure starts blocked: the loop records nothing and breaks immediately.
        let mut blocked = failure.is_some();

        loop {
            if !cancelled && (*cancel.borrow() || db::pipeline_queue::cancel_requested(pool, run.id).await.unwrap_or(false)) {
                cancelled = true;
                blocked = true;
            }
            // schedule ready stages
            if !blocked {
                // Input condition: stages whose `when` does not match this run's input are
                // recorded as skipped up front; dependents treat them as satisfied.
                for idx in 0..stages.len() {
                    if state[idx] == SState::Pending && !when_matches(&stages[idx], &input_value) {
                        let step = db::pipelines::start_step(pool, run.id, idx).await?;
                        db::pipelines::finish_step(
                            pool, step.id, "skipped", None, None, None, None, None,
                        )
                        .await?;
                        state[idx] = SState::CondSkipped;
                    }
                }
                let mut ready: Vec<usize> = Vec::new();
                for idx in 0..stages.len() {
                    if state[idx] != SState::Pending { continue; }
                    let deps = effective_deps(&stages, idx);
                    let mut ok = true;
                    let mut dep_failed = false;
                    for dep in &deps {
                        if let Some(&di) = name_to_idx.get(dep) {
                            match state[di] {
                                SState::Succeeded | SState::CondSkipped => {}
                                SState::Failed | SState::Skipped => { dep_failed = true; ok = false; }
                                SState::Pending | SState::Running => { ok = false; }
                            }
                        } else {
                            dep_failed = true; ok = false;
                        }
                    }
                    if dep_failed {
                        state[idx] = SState::Skipped;
                    } else if ok {
                        ready.push(idx);
                    }
                }
                for idx in ready {
                    let step = db::pipelines::start_step(pool, run.id, idx).await?;
                    state[idx] = SState::Running;
                    record_pipeline_event(pool, &event_hub, run.id, "pipeline.stage", Some(&stages[idx].name), Some("running"), None, None, None).await;
                    if stages[idx].deploy {
                        record_pipeline_event(pool, &event_hub, run.id, "deploy.started", Some(&stages[idx].name), Some("running"), None, None, None).await;
                    }
                    if stages[idx].manual {
                        record_pipeline_event(pool, &event_hub, run.id, "pipeline.waiting_approval", Some(&stages[idx].name), Some("waiting"), None, None, None).await;
                    }
                    let pool = pool.clone();
                    let ctx = ctx.clone();
                    let fila = fila.clone();
                    let cache = cache.clone();
                    let run = run.clone();
                    let stage = stages[idx].clone();
                    let step2 = step.clone();
                    let env_overrides = env_overrides.clone();
                    let selected_env_name = selected_env_name.clone();
                    let artifact = last_artifact.clone();
                    let stage_inputs = stage_inputs.clone();
                    let redactions = redactions.clone();
                    let scripts_override = scripts_override.clone();
                    let writable_override = writable_override.clone();
                    let pinned_for_stage = pinned_commit.clone();
                    let mut cancel_rx = cancel.clone();
                    join.spawn(async move {
                        let evidence = if stage.manual {
                            // Manual gate: park until approved or rejected.
                            let _ = db::pipelines::set_run_waiting(&pool, run.id).await;
                            let _ = sqlx::query(
                                "UPDATE pipeline_steps SET status = 'waiting', output = 'awaiting approval' WHERE id = ?"
                            ).bind(step2.id).execute(&pool).await;
                            loop {
                                if *cancel_rx.borrow() {
                                    break Evidence {
                                        code: None,
                                        output: String::new(),
                                        error: Some("cancelled".to_string()),
                                        artifact: None,
                                        telemetry: None,
                                        progress: None,
                                    };
                                }
                                // Also observe durable cancel flag (robustness on restart/signal miss).
                                if db::pipeline_queue::cancel_requested(&pool, run.id).await.unwrap_or(false) {
                                    break Evidence {
                                        code: None,
                                        output: String::new(),
                                        error: Some("cancelled".to_string()),
                                        artifact: None,
                                        telemetry: None,
                                        progress: None,
                                    };
                                }
                                let row: Option<(String, Option<String>)> = sqlx::query_as(
                                    "SELECT status, error FROM pipeline_steps WHERE id = ?"
                                ).bind(step2.id).fetch_optional(&pool).await.unwrap_or(None);
                                match row.as_ref().map(|(s, _)| s.as_str()) {
                                    Some("succeeded") => break Evidence { code: None, output: "approved".to_string(), error: None, artifact: None, telemetry: None, progress: None },
                                    Some("failed") => {
                                        let err = row.and_then(|(_, e)| e).unwrap_or_else(|| "rejected".to_string());
                                        break Evidence { code: None, output: String::new(), error: Some(err), artifact: None, telemetry: None, progress: None };
                                    }
                                    Some("waiting") => {}
                                    _ => break Evidence { code: None, output: String::new(), error: Some("manual step lost".to_string()), artifact: None, telemetry: None, progress: None },
                                }
                                tokio::select! {
                                    _ = tokio::time::sleep(Duration::from_millis(250)) => {}
                                    _ = cancel_rx.changed() => {}
                                }
                            }
                        } else {
                            attempt_stage(&pool, &ctx, &fila, &cache, &run, &step2, &stage, idx, &env_overrides, selected_env_name.as_deref(), artifact, &stage_inputs, &redactions, scripts_override.as_deref(), writable_override.as_deref(), pinned_for_stage.as_deref(), cancel_rx.clone()).await
                                .unwrap_or_else(|err| Evidence { code: None, output: String::new(), error: Some(err.to_string()), artifact: None, telemetry: None, progress: None })
                        };
                        (idx, step2, evidence)
                    });
                }
            } else {
                // blocked: mark remaining pending as skipped
                for idx in 0..stages.len() {
                    if state[idx] == SState::Pending { state[idx] = SState::Skipped; }
                }
            }

            if join.is_empty() {
                break;
            }
            let Some(res) = join.join_next().await else { break; };
            match res {
                Ok((idx, step, evidence)) => {
                    if evidence.error.is_none() {
                        if let Some(artifact) = &evidence.artifact {
                            last_artifact = Some(artifact.clone());
                        }
                    }
                    let stage = &stages[idx];
                    match evidence.error.as_deref() {
                        None => {
                            db::pipelines::finish_step(
                                pool,
                                step.id,
                                "succeeded",
                                evidence.code,
                                Some(&evidence.output),
                                None,
                                evidence.telemetry.as_deref(),
                                evidence.progress.as_deref(),
                            )
                            .await?;
                            record_pipeline_event(pool, &event_hub, run.id, "pipeline.stage", Some(&stage.name), Some("succeeded"), None, None, None).await;
                            if stage.deploy {
                                record_pipeline_event(pool, &event_hub, run.id, "deploy.succeeded", Some(&stage.name), Some("succeeded"), None, None, None).await;
                            }
                            state[idx] = SState::Succeeded;
                        }
                        Some(reason) if reason == "cancelled" => {
                            db::pipelines::finish_step(
                                pool,
                                step.id,
                                "cancelled",
                                evidence.code,
                                Some(&evidence.output),
                                Some("cancelled"),
                                evidence.telemetry.as_deref(),
                                evidence.progress.as_deref(),
                            )
                            .await?;
                            record_pipeline_event(pool, &event_hub, run.id, "pipeline.stage", Some(&stage.name), Some("cancelled"), Some("cancelled"), Some("cancelled"), None).await;
                            if stage.deploy {
                                record_pipeline_event(pool, &event_hub, run.id, "deploy.failed", Some(&stage.name), Some("cancelled"), Some("cancelled"), Some("cancelled"), None).await;
                            }
                            state[idx] = SState::Failed; // terminal for scheduling purposes
                            cancelled = true;
                            blocked = true;
                        }
                        Some(reason) => {
                            db::pipelines::finish_step(
                                pool,
                                step.id,
                                "failed",
                                evidence.code,
                                Some(&evidence.output),
                                Some(reason),
                                evidence.telemetry.as_deref(),
                                evidence.progress.as_deref(),
                            )
                            .await?;
                            let code = if reason.contains("pinned_commit_mismatch") { Some("pinned_commit_mismatch") } else { None };
                            record_pipeline_event(pool, &event_hub, run.id, "pipeline.stage", Some(&stage.name), Some("failed"), Some(reason), code, None).await;
                            if stage.deploy {
                                record_pipeline_event(pool, &event_hub, run.id, "deploy.failed", Some(&stage.name), Some("failed"), Some(reason), code, None).await;
                            }
                            state[idx] = SState::Failed;
                            if failure.is_none() {
                                failure = Some(format!("stage '{}': {}", stage.name, reason));
                            }
                            blocked = true;
                        }
                    }
                }
                Err(err) => {
                    if failure.is_none() {
                        failure = Some(format!("stage task join failed: {err}"));
                    }
                    blocked = true;
                }
            }
        }

        // any stage left pending/skipped with no failure means unmet deps (cycle); mark as failure
        if failure.is_none() {
            let stuck: Vec<String> = stages.iter().enumerate()
                .filter(|(i, _)| state[*i] == SState::Pending || state[*i] == SState::Skipped)
                .map(|(_, s)| s.name.clone()).collect();
            if !stuck.is_empty() {
                failure = Some(format!("stages not executed (unmet dependencies): {}", stuck.join(", ")));
            }
        }
    }

    if cancelled {
        let transitioned = db::pipeline_queue::finish_cancelled_run(pool, run.id, "cancelled").await?;
        if transitioned {
            record_pipeline_event(pool, &event_hub, run.id, "pipeline.finished", None, Some("cancelled"), None, Some("cancelled"), None).await;
            emit_run_event(
                pool,
                cache,
                "pipeline.run.finished",
                &format!("pipeline:{}:finished", run.id),
                json!({
                    "run_id": run.id,
                    "pipeline": run.pipeline_slug,
                    "status": "cancelled",
                    "error": null,
                    "code": "cancelled",
                }),
            )
            .await;
        }
        return Ok(());
    }

    let status = if failure.is_some() {
        "failed"
    } else {
        "succeeded"
    };
    db::pipelines::finish_run(pool, run.id, status, failure.as_deref()).await?;
    let code = if failure.as_deref().is_some_and(|e| e.contains("pinned_commit_mismatch")) { Some("pinned_commit_mismatch") } else { None };
    record_pipeline_event(pool, &event_hub, run.id, "pipeline.finished", None, Some(status), failure.as_deref(), code, None).await;
    emit_run_event(
        pool,
        cache,
        "pipeline.run.finished",
        &format!("pipeline:{}:finished", run.id),
        json!({
            "run_id": run.id,
            "pipeline": run.pipeline_slug,
            "status": status,
            "error": failure,
        }),
    )
    .await;
    Ok(())
}

/// Single-owner holder for one attempt's live-output sender. The
/// executing branch (builtin ctx, legacy call, or an error arm) takes it
/// exactly once; no clone is ever kept in `attempt_stage`'s scope, so when
/// the branch finishes and drops its copy every sender is gone and the
/// forwarder's channel closes (the rollout deadlock this prevents: the
/// original sender must never outlive the executor that owns the sink).
struct LiveSinkSlot {
    sender: Option<command::LiveSink>,
}

impl LiveSinkSlot {
    fn new(sender: command::LiveSink) -> Self {
        Self { sender: Some(sender) }
    }

    fn take(&mut self) -> Option<command::LiveSink> {
        self.sender.take()
    }
}

/// Executes one stage with retry. Each attempt is persisted before any backoff or output work, so
/// a crash never leaves an execution without its evidence row. Invalid stdout is an output error
/// only: it is logged and never turns a successful stage into a failure.
#[allow(clippy::too_many_arguments)]
async fn attempt_stage(
    pool: &SqlitePool,
    ctx: &DeliveryContext,
    fila: &FilaAviso,
    cache: &SubscriberCache,
    run: &db::pipelines::Run,
    step: &db::pipelines::Step,
    stage: &StageConfig,
    idx: usize,
    env_overrides: &std::collections::BTreeMap<String, String>,
    environment_name: Option<&str>,
    artifact: Option<String>,
    inputs: &BTreeMap<String, String>,
    redactions: &[String],
    scripts_override: Option<&str>,
    writable_override: Option<&str>,
    pinned_commit: Option<&str>,
    cancel: watch::Receiver<bool>,
) -> Result<Evidence> {
    let max_attempts = stage
        .max_attempts
        .unwrap_or(db::pipelines::DEFAULT_MAX_ATTEMPTS as u32)
        .max(1) as i64;
    let backoff = Duration::from_millis(
        stage
            .backoff_ms
            .unwrap_or(db::pipelines::DEFAULT_BACKOFF_MS as u64),
    );
    let timeout = Duration::from_millis(stage.timeout_ms.unwrap_or(ctx.config.timeout_ms).max(1));
    let capture = Capture {
        stdout: !stage.outputs.is_empty(),
        stderr: false,
        combined: true,
    };
    let mut evidence = Evidence::default();

    for attempt in 1..=max_attempts {
        if *cancel.borrow() || db::pipeline_queue::cancel_requested(pool, run.id).await.unwrap_or(false) {
            return Ok(Evidence {
                code: None,
                output: String::new(),
                error: Some("cancelled".to_string()),
                artifact: None,
                telemetry: None,
                progress: None,
            });
        }
        let env = stage_env(run, stage, idx, attempt, env_overrides, environment_name, artifact.as_deref(), inputs, writable_override, pinned_commit);
        let started = Instant::now();
        // Per-run effective config: the bootstrap may point `scripts` at the cloned
        // executor source; `scripts_mount` and the boot config stay untouched.
        let mut effective_config = ctx.config.clone();
        if let Some(scripts) = scripts_override {
            effective_config.scripts = scripts.to_string();
        }
        if let Some(writable) = writable_override {
            effective_config.writable_root = writable.to_string();
        }
        let (live_tx, live_rx) = tokio::sync::mpsc::channel::<String>(128);
        let mut live_slot = LiveSinkSlot::new(live_tx);
        let forwarder = tokio::spawn(forward_live_output(
            pool.clone(),
            step.id,
            redactions.to_vec(),
            live_rx,
        ));
        let mut builtin_progress: Option<String> = None;
        // Provision-engine seam: a stage declaring a builtin `action` (or,
        // for compatibility, whose command is exactly a builtin action
        // name) runs in the engine (sync transport on a blocking thread,
        // PROGRESS flowing through the same live sink); an unknown builtin
        // name fails before any spawn; anything else keeps the legacy
        // execution below untouched.
        let result = match crate::provision_engine::builtin_action_for_stage(
            stage.action.as_deref(),
            stage.command.as_deref().unwrap_or(""),
        ) {
            Ok(Some(action)) => {
                // FB-1: structured progress snapshots flow to the DB through
                // their own channel (same seam, independent of legacy text
                // PROGRESS) so every real transition is visible while the
                // step is still running.
                let (progress_tx, progress_rx) = tokio::sync::mpsc::channel::<String>(256);
                let progress_sink =
                    crate::provision_engine::new_shared_progress_with_sink(progress_tx);
                let progress_forwarder = tokio::spawn(forward_live_progress(
                    pool.clone(),
                    step.id,
                    redactions.to_vec(),
                    progress_rx,
                ));
                let progress_for_ctx = progress_sink.clone();
                // Take (never clone) the sender for the builtin ctx: it
                // dies with the ctx inside the blocking closure, so the
                // forwarder channel closes as soon as the engine returns.
                let live = live_slot.take();
                // TEL-1 (D1i): the telemetry collector is minted HERE,
                // before the blocking closure, and a clone travels into
                // the ctx — this handle drains it on BOTH the Ok and
                // the Err path below (the ctx itself dies with the
                // closure, the clone does not).
                let telemetry_sink = crate::provision_engine::new_shared_telemetry();
                let source_root = writable_override
                    .map(std::path::PathBuf::from)
                    .filter(|dir| !dir.as_os_str().is_empty())
                    .or_else(|| {
                        let configured = ctx.config.writable_root.trim();
                        (!configured.is_empty()).then(|| std::path::PathBuf::from(configured))
                    });
                let exec_run = match source_root {
                    Some(source_root) => {
                        // Per-run base: the bootstrap dir when configured, else the source
                        // root's parent, else the source root. prepare() lands the workspace
                        // at <base>/runs/<run_id>-<project_name>, unique per run.
                        let base_dir = {
                            let bootstrap = ctx.config.bootstrap_dir.trim();
                            if !bootstrap.is_empty() {
                                std::path::PathBuf::from(bootstrap)
                            } else {
                                source_root
                                    .parent()
                                    .filter(|parent| !parent.as_os_str().is_empty())
                                    .map(|parent| parent.to_path_buf())
                                    .unwrap_or_else(|| source_root.clone())
                            }
                        };
                        match crate::provision_engine::load_seam_plan(
                            &source_root,
                            environment_name,
                            run.id,
                            inputs,
                        ) {
                            Ok(seam_plan) => {
                                let project_name = seam_plan.project_name.clone();
                                let project_for_error = project_name.clone();
                                let run_id = run.id;
                                let http_preference = seam_plan.http_preference;
                                let alt_preference = seam_plan.alt_preference;
                                let teardown = seam_plan.teardown.clone();
                                // The selected profile travels as manifest
                                // data: the engine derives the fileset base,
                                // the events flavor and the nginx base from it.
                                let profile = seam_plan.profile.clone();
                                let transport: std::sync::Arc<
                                    dyn crate::docker_adapter::ComposeTransport,
                                > = std::sync::Arc::new(
                                    crate::docker_adapter::DockerComposeTransport::new(
                                        ctx.config.socket.clone(),
                                    ),
                                );
                                let socket_path = ctx.config.socket.clone();
                                let builtin_redactions = redactions.to_vec();
                                // Same environment the legacy stage would see (stage_env:
                                // EVENT_HUB_INPUT_* already mounted, inputs last), overlaid
                                // with the manifest-resolved canonical values.
                                let mut builtin_env: std::collections::BTreeMap<String, String> =
                                    env.iter().cloned().collect();
                                builtin_env.insert(
                                    "MEDIA_DIR".to_string(),
                                    seam_plan.media_dir.to_string_lossy().into_owned(),
                                );
                                // The raw input alias wins in the engine's env lookup; override
                                // it too so the resolved `<stack>/media` path is what reaches
                                // .env/compose, not the parent Directory input.
                                builtin_env.insert(
                                    "EVENT_HUB_INPUT_MEDIA_DIR".to_string(),
                                    seam_plan.media_dir.to_string_lossy().into_owned(),
                                );
                                builtin_env.insert(
                                    "PRODUCT".to_string(),
                                    seam_plan.product.as_str().to_string(),
                                );
                                if let Some(lan_domain) = &seam_plan.lan_domain {
                                    builtin_env
                                        .insert("LAN_DOMAIN".to_string(), lan_domain.clone());
                                }
                                // Production sync destination: the selected
                                // environment's own stack_dir, resolved by the
                                // manifest (never a hardcoded default).
                                if let Some(stack_dir) = &seam_plan.environment_stack_dir {
                                    builtin_env.insert(
                                        "ENVIRONMENT_STACK_DIR".to_string(),
                                        stack_dir.to_string_lossy().into_owned(),
                                    );
                                }
                                // Destination project identity (manifest
                                // data like the stack dir above): only the
                                // production sync consumes it, to merge the
                                // destination .env under its own name.
                                if let Some(project_name) = &seam_plan.environment_project_name {
                                    builtin_env.insert(
                                        "ENVIRONMENT_PROJECT_NAME".to_string(),
                                        project_name.clone(),
                                    );
                                }
                                // Docker socket desta execucao (mesma fonte que a
                                // alocacao efemera abaixo usa): o sync de
                                // producao busca o socket no env do ctx para
                                // listar redes ao alocar a subnet do destino
                                // (DEST-4), em vez de assumir o default.
                                if !socket_path.is_empty() {
                                    builtin_env
                                        .insert("DOCKER_SOCKET".to_string(), socket_path.clone());
                                }
                                // Same single owner as the boot resolution: the derived bootstrap
                                // dir (from --db when the env flag is absent) travels to the
                                // builtin stage, so a clean-install hub without
                                // HUB_EXECUTOR_BOOTSTRAP_DIR does not fall back to the hardcoded
                                // /var/lib/nervature/executor-bootstrap default.
                                let bootstrap_dir = ctx.config.bootstrap_dir.trim();
                                if !bootstrap_dir.is_empty() {
                                    builtin_env.insert(
                                        "HUB_EXECUTOR_BOOTSTRAP_DIR".to_string(),
                                        bootstrap_dir.to_string(),
                                    );
                                }
                                let sections = crate::provision_engine::default_sections(action);
                                let telemetry_for_ctx = telemetry_sink.clone();
                                // The stage timeout wraps the whole blocking unit (workspace
                                // prepare + port allocation + execute) via the engine's named
                                // timeout helper. Limitation: a blocking task cannot be
                                // aborted — on timeout we stop waiting and report the stage
                                // error while the detached thread runs on in the background.
                                let joined = crate::provision_engine::run_timed_blocking(
                                    action,
                                    &project_for_error,
                                    timeout,
                                    move || -> Result<crate::provision_engine::ActionOutcome> {
                                        let workspace =
                                            crate::run_workspace::RunWorkspace::prepare(
                                                &source_root,
                                                &base_dir,
                                                run_id,
                                                &project_name,
                                            )
                                            .with_context(|| {
                                                format!(
                                                    "preparing run workspace for project {project_name}"
                                                )
                                            })?;
                                        let mut builtin_ctx =
                                            crate::provision_engine::BuiltinCtx {
                                                run_id,
                                                workspace,
                                                project_name,
                                                transport,
                                                live,
                                                redactions: builtin_redactions,
                                                http_port: 0,
                                                alt_port: 0,
                                                sections,
                                                compose_files: Vec::new(),
                                                profile,
                                                env: builtin_env,
                                                published_ports: std::collections::BTreeSet::new(),
                                                media_net_subnet: None,
                                                stack_inspector: Some(std::sync::Arc::new(
                                                    crate::docker_adapter::DockerStackInspector::new(
                                                        socket_path.clone(),
                                                    ),
                                                )),
                                                argv_runner: None,
                                                teardown,
                                                sibling_runner: Some(std::sync::Arc::new(
                                                    crate::docker_adapter::DockerSiblingCommandRunner::new(
                                                        socket_path.clone(),
                                                    ),
                                                )),
                                                service_health: Some(std::sync::Arc::new(
                                                    crate::docker_adapter::DockerServiceHealthProbe::new(
                                                        socket_path.clone(),
                                                    ),
                                                )),
                                                telemetry: telemetry_for_ctx,
                                                progress: progress_for_ctx,
                                                before_rename: None,
                                            };
                                        // Fail closed: without the daemon's published-port
                                        // view no port is allocated and no compose runs.
                                        crate::provision_engine::apply_published_ports(
                                            &mut builtin_ctx,
                                            &crate::docker_adapter::DockerPublishedPorts::new(
                                                socket_path.clone(),
                                            ),
                                        )?;
                                        // Fail closed before the plan: the per-run media
                                        // network subnet is carved from the daemon's view
                                        // of existing Docker subnets.
                                        crate::provision_engine::apply_media_net_subnet(
                                            &mut builtin_ctx,
                                            &crate::docker_adapter::DockerNetworkSubnets::new(
                                                socket_path,
                                            ),
                                        )?;
                                        let mut ports =
                                            crate::docker_adapter::PortAllocator::with_taken(
                                                builtin_ctx.published_ports.clone(),
                                            );
                                        builtin_ctx.http_port =
                                            ports.allocate(http_preference)?;
                                        builtin_ctx.alt_port =
                                            ports.allocate(alt_preference)?;
                                        let outcome = crate::provision_engine::execute_builtin(
                                            action,
                                            &builtin_ctx,
                                        );
                                        // Release every sender clone held by the ctx (the
                                        // moved live sink) before the blocking task ends,
                                        // so the forwarder channel closes promptly.
                                        drop(builtin_ctx);
                                        outcome
                                    },
                                )
                                .await;
                                // TEL-1 (D1): drain whatever the act
                                // observed before returning — on Ok the
                                // wrapper already drained the collector
                                // into the outcome (this catches any
                                // late writes); on Err/timeout this is
                                // the only discharge path, partial by
                                // declaration (spec/24 D8).
                                let drained_telemetry = telemetry_sink
                                    .lock()
                                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                                    .drain();
                                match joined {
                                    Ok(outcome) => {
                                        let mut events = outcome.telemetry.clone();
                                        events.extend(drained_telemetry);
                                        command::ExecRun {
                                            code: outcome.code,
                                            stdout: outcome.output.clone(),
                                            stderr: String::new(),
                                            detail: outcome.output,
                                            timed_out: false,
                                            error: None,
                                            ms: 0,
                                            telemetry_json: telemetry_json_of(&events),
                                        }
                                    }
                                    Err(err) => command::ExecRun {
                                        detail: redact_secrets(&err.to_string(), redactions),
                                        error: Some(redact_secrets(&err.to_string(), redactions)),
                                        telemetry_json: telemetry_json_of(&drained_telemetry),
                                        ..Default::default()
                                    },
                                }
                            }
                            Err(err) => command::ExecRun {
                                detail: format!("builtin seam plan failed: {err}"),
                                error: Some(format!("builtin seam plan failed: {err}")),
                                ..Default::default()
                            },
                        }
                    }
                    None => command::ExecRun {
                        detail: "builtin stage requires a run workspace (no writable clone root)"
                            .to_string(),
                        error: Some(
                            "builtin stage requires a run workspace (no writable clone root)"
                                .to_string(),
                        ),
                        ..Default::default()
                    },
                };
                builtin_progress = finalize_builtin_progress(&progress_sink, &exec_run, redactions);
                let _ = progress_forwarder.await;
                exec_run
            }
            Ok(None) => {
                command::execute_with_access_redacted_cancellable(
                    &ctx.executor,
                    &effective_config,
                    stage.command.as_deref().unwrap_or(""),
                    &env,
                    timeout,
                    capture,
                    stage.docker,
                    stage.data_dir.as_deref(),
                    redactions,
                    Some(
                        live_slot
                            .take()
                            .expect("live sender is taken exactly once, by the branch that runs"),
                    ),
                    Some(cancel.clone()),
                )
                .await
            }
            Err(err) => {
                // Drop the sender here too: no executor runs on this arm,
                // so nobody else can close the forwarder's channel.
                let _ = live_slot.take();
                command::ExecRun {
                    detail: err.to_string(),
                    error: Some(err.to_string()),
                    ..Default::default()
                }
            }
        };
        let _ = forwarder.await;
        let ms = started.elapsed().as_millis().min(i64::MAX as u128) as i64;

        let error = if let Some(transport) = result.error.as_deref() {
            Some(redact_secrets(transport, redactions))
        } else if result.timed_out || result.code != Some(0) {
            Some(redact_secrets(&result.detail, redactions))
        } else {
            None
        };
        // A stdout that parses as one JSON object with a `kind` field is an artifact:
        // handed to later stages as EVENT_HUB_ARTIFACT (capture outputs, build results). It crosses
        // a stage boundary, so the same secrets redacted from the log are redacted here.
        let artifact = if error.is_none() {
            let text = result.stdout.trim();
            serde_json::from_str::<Value>(text)
                .ok()
                .filter(|v| v.get("kind").is_some())
                .map(|_| redact_secrets(text, redactions))
        } else {
            None
        };
        evidence = Evidence {
            code: result.code.map(i64::from),
            output: redact_secrets(&result.detail, redactions),
            error: error.clone(),
            artifact,
            // TEL-1 condition (b): redaction applies on the Ok AND the
            // Err path — this single point covers both.
            telemetry: result
                .telemetry_json
                .as_deref()
                .map(|json| redact_secrets(json, redactions)),
            progress: builtin_progress.take(),
        };
        db::pipelines::add_step_attempt(
            pool,
            step.id,
            attempt,
            evidence.code,
            Some(&evidence.output),
            error.as_deref(),
            ms,
            evidence.telemetry.as_deref(),
        )
        .await?;

        if error.is_none() {
            if !stage.outputs.is_empty() {
                if let Err(err) = publish_stage_outputs(
                    ctx,
                    pool,
                    cache,
                    fila,
                    run.id,
                    idx,
                    &stage.name,
                    &stage.outputs,
                    &redact_secrets(&result.stdout, redactions),
                )
                .await
                {
                    warn!(run_id = run.id, stage = %stage.name, error = %err, "stage output not published");
                }
            }
            return Ok(evidence);
        }
        if error.as_deref() == Some("cancelled") {
            return Ok(evidence);
        }
        if attempt < max_attempts && !backoff.is_zero() {
            let mut cancel_rx = cancel.clone();
            tokio::select! {
                _ = tokio::time::sleep(backoff) => {}
                _ = async {
                    loop {
                        if *cancel_rx.borrow() { break; }
                        if cancel_rx.changed().await.is_err() { break; }
                    }
                } => {
                    return Ok(Evidence {
                        code: None,
                        output: evidence.output,
                        error: Some("cancelled".to_string()),
                        artifact: None,
                        telemetry: evidence.telemetry,
                        progress: evidence.progress,
                    });
                }
            }
        }
    }
    Ok(evidence)
}

/// Drains one attempt's live chunks into redacted step snapshots (impl 2).
/// Best-effort by design: a failed snapshot never fails the stage — the final
/// evidence still comes from the completed `ExecRun` via `finish_step`.
async fn forward_live_output(
    pool: SqlitePool,
    step_id: i64,
    redactions: Vec<String>,
    mut rx: tokio::sync::mpsc::Receiver<String>,
) {
    let mut buffer = LiveBuffer::new();
    while let Some(chunk) = rx.recv().await {
        if let Some(snapshot) = buffer.push(&chunk, Instant::now(), &redactions) {
            if let Err(err) =
                db::pipelines::update_step_live_output(&pool, step_id, &snapshot).await
            {
                warn!(step_id, error = %err, "live progress snapshot nao gravado");
            }
        }
    }
    if let Some(snapshot) = buffer.finish(&redactions) {
        if let Err(err) = db::pipelines::update_step_live_output(&pool, step_id, &snapshot).await {
            warn!(step_id, error = %err, "live progress final nao gravado");
        }
    }
}

/// Persists each FB-1 structured progress snapshot while the step runs,
/// redacted with the same secret list as the step output. Best-effort: a
/// failed write logs and never fails the stage; `finish_step` still freezes
/// the final snapshot.
async fn forward_live_progress(
    pool: SqlitePool,
    step_id: i64,
    redactions: Vec<String>,
    mut rx: tokio::sync::mpsc::Receiver<String>,
) {
    while let Some(chunk) = rx.recv().await {
        let json = redact_secrets(&chunk, &redactions);
        if let Err(err) = db::pipelines::update_step_progress(&pool, step_id, &json).await {
            warn!(step_id, error = %err, "progresso granular live nao gravado");
        }
    }
}

/// Freezes the attempt's progress snapshot for the final evidence. On any
/// failed result (timeout, transport/act error, non-zero exit) the cause is
/// recorded through `fail_step` when the act did not already name the failure;
/// the collector is sealed so a detached timed-out task cannot mutate it.
fn finalize_builtin_progress(
    sink: &crate::provision_engine::SharedProgress,
    result: &command::ExecRun,
    redactions: &[String],
) -> Option<String> {
    let cause = if let Some(error) = result.error.as_deref() {
        Some(error.to_string())
    } else if result.timed_out {
        Some(format!("timed out: {}", result.detail))
    } else if result.code != Some(0) {
        let detail = result
            .detail
            .lines()
            .rev()
            .find(|line| !line.trim().is_empty())
            .map(|line| line.trim().to_string())
            .unwrap_or_default();
        Some(match (&result.code, detail.is_empty()) {
            (Some(code), false) => format!("step exited {code}: {detail}"),
            (Some(code), true) => format!("step exited {code}"),
            (None, false) => detail,
            (None, true) => "step failed".to_string(),
        })
    } else {
        None
    };
    let mut collector = sink.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    if let Some(cause) = cause {
        let cause = redact_secrets(&cause, redactions);
        collector.fail_step(&cause);
    }
    let json = collector
        .to_json()
        .map(|json| redact_secrets(&json, redactions));
    collector.seal();
    json
}

/// The names `/nerv/run` recorded in the persisted input: `(declared, secret)`.
///
/// An input without the metadata (a direct `POST /pipelines/{slug}/run`, or a legacy row) declares
/// nothing, so the worker injects no `EVENT_HUB_INPUT_*` for it. Names are filtered by the same
/// env-name rule as the declaration itself.
fn input_declarations(input: &Value) -> (BTreeSet<String>, BTreeSet<String>) {
    let read = |key: &str| -> BTreeSet<String> {
        input
            .get(INPUT_META_KEY)
            .and_then(|meta| meta.get(key))
            .and_then(Value::as_array)
            .map(|items| {
                items
                    .iter()
                    .filter_map(Value::as_str)
                    .filter(|name| crate::routes::input_name_valid(name))
                    .map(str::to_string)
                    .collect()
            })
            .unwrap_or_default()
    };
    (read("declared"), read("secret"))
}

/// Extracts the declared input values from the run input.
///
/// Only names that the manifest declared (recorded in [`INPUT_META_KEY`]) are kept: a direct
/// `POST /pipelines/{slug}/run` cannot invent an environment variable. Only string and boolean
/// values with an env-valid name are accepted (`confirm` answers arrive as booleans).
fn declared_inputs(input: &Value) -> BTreeMap<String, String> {
    let Some(map) = input.get("inputs").and_then(Value::as_object) else {
        return BTreeMap::new();
    };
    let (declared, _) = input_declarations(input);
    if declared.is_empty() {
        return BTreeMap::new();
    }
    map.iter()
        .filter(|(name, _)| declared.contains(name.as_str()))
        .filter_map(|(name, value)| {
            let text = match value {
                Value::String(text) => text.clone(),
                Value::Bool(flag) => flag.to_string(),
                _ => return None,
            };
            Some((name.clone(), text))
        })
        .collect()
}

/// The run input without the internal declaration metadata. Single owner of the filter: stages use
/// it for `EVENT_HUB_EVENT` and the read API uses it before rendering a run.
pub fn public_input(input: &Value) -> Value {
    match input {
        Value::Object(map) => {
            let mut map = map.clone();
            map.remove(INPUT_META_KEY);
            Value::Object(map)
        }
        other => other.clone(),
    }
}

/// The real secret values of a resolved run, longest first so a value that contains another one is
/// redacted whole.
fn secret_values(input: &Value, values: &BTreeMap<String, String>) -> Vec<String> {
    let (_, secret) = input_declarations(input);
    let mut out: Vec<String> = secret
        .iter()
        .filter_map(|name| values.get(name))
        .filter(|value| !value.is_empty())
        .cloned()
        .collect();
    out.sort_by_key(|value| std::cmp::Reverse(value.len()));
    out
}

/// Accumulated live output of one attempt (impl 2). Snapshots are emitted at
/// most once per second and only over complete lines: a secret split across
/// writes is never persisted as a prefix, and the snapshot text that reaches
/// the database is always the redacted tail of the accumulated output.
pub(crate) struct LiveBuffer {
    text: String,
    sent_upto: usize,
    last_sent: Option<Instant>,
}

const LIVE_TAIL_LINES: usize = 64;
const LIVE_BUFFER_KEEP: usize = 256 * 1024;

impl LiveBuffer {
    pub(crate) fn new() -> Self {
        Self {
            text: String::new(),
            sent_upto: 0,
            last_sent: None,
        }
    }

    pub(crate) fn push(
        &mut self,
        chunk: &str,
        now: Instant,
        redactions: &[String],
    ) -> Option<String> {
        self.text.push_str(chunk);
        self.drain_old();
        let complete = live_complete_len(&self.text);
        if complete <= self.sent_upto {
            return None;
        }
        if let Some(last) = self.last_sent {
            if now.duration_since(last) < Duration::from_secs(1) {
                return None;
            }
        }
        self.emit(complete, now, redactions)
    }

    pub(crate) fn finish(&mut self, redactions: &[String]) -> Option<String> {
        let complete = live_complete_len(&self.text);
        if complete <= self.sent_upto {
            return None;
        }
        self.emit(complete, Instant::now(), redactions)
    }

    fn emit(&mut self, complete: usize, now: Instant, redactions: &[String]) -> Option<String> {
        let snapshot = live_tail_lines(&self.text[..complete], LIVE_TAIL_LINES);
        self.sent_upto = complete;
        self.last_sent = Some(now);
        Some(redact_secrets(&snapshot, redactions))
    }

    fn drain_old(&mut self) {
        if self.text.len() <= LIVE_BUFFER_KEEP {
            return;
        }
        let mut cut = self.text.len() - LIVE_BUFFER_KEEP;
        while cut < self.text.len() && !self.text.is_char_boundary(cut) {
            cut += 1;
        }
        self.text.drain(..cut);
        self.sent_upto = self.sent_upto.saturating_sub(cut);
    }
}

fn live_complete_len(text: &str) -> usize {
    text.rfind('\n').map(|i| i + 1).unwrap_or(0)
}

fn live_tail_lines(text: &str, max: usize) -> String {
    let lines: Vec<&str> = text.lines().collect();
    let start = lines.len().saturating_sub(max);
    let mut snapshot = lines[start..].join("\n");
    if text.ends_with('\n') {
        snapshot.push('\n');
    }
    snapshot
}

/// Replaces every occurrence of a volatile secret with [`SECRET_MASK`]. Used before any value is
/// persisted (attempts, steps, run error) or published (event/stream payload), so a stage that
/// prints its own environment never writes the secret to SQLite or to the event log.
pub fn redact_secrets(text: &str, secrets: &[String]) -> String {
    let mut ordered: Vec<String> = Vec::new();
    for secret in secrets.iter().filter(|secret| !secret.is_empty()) {
        ordered.push(secret.clone());
        // A stage that prints JSON writes the escaped form (`a\"b`, `\n`), not the raw value.
        if let Ok(quoted) = serde_json::to_string(secret) {
            if let Some(escaped) = quoted.strip_prefix('"').and_then(|s| s.strip_suffix('"')) {
                if !escaped.is_empty() && escaped != secret {
                    ordered.push(escaped.to_string());
                }
            }
        }
    }
    ordered.sort_by_key(|secret| std::cmp::Reverse(secret.len()));
    ordered.dedup();
    let mut out = text.to_string();
    for secret in &ordered {
        out = out.replace(secret, SECRET_MASK);
    }
    out
}

/// Resolves the masked input of a run into the values handed to every stage.
///
/// A secret is persisted as `"***"`; the real value comes from the volatile `SecretStore` of the
/// run. The store is read (not consumed), so all stages see the same value. When a masked name is
/// not in the store (restart before the stage, or a run that never registered one), the run fails
/// with `secret_unavailable`; the short wait covers the `create_run -> put` window of `/nerv/run`.
async fn resolve_run_inputs(
    secrets: &SecretStore,
    run_id: i64,
    input: &Value,
) -> Result<BTreeMap<String, String>> {
    let mut inputs = declared_inputs(input);
    let (_, secret) = input_declarations(input);
    // Only the fields the manifest declared as secret are resolved. A text input whose literal
    // value is `"***"` is ordinary text, not a mask.
    let masked: Vec<String> = secret
        .iter()
        .filter(|name| inputs.contains_key(name.as_str()))
        .cloned()
        .collect();
    if masked.is_empty() {
        return Ok(inputs);
    }

    let deadline = Instant::now() + SECRET_WAIT;
    loop {
        if let Some(volatile) = secrets.resolve(run_id) {
            for name in &masked {
                let Some(real) = volatile.get(name) else {
                    bail!("secret_unavailable: input {name:?} was not registered for this run");
                };
                inputs.insert(name.clone(), real.clone());
            }
            return Ok(inputs);
        }
        if Instant::now() >= deadline {
            // The value never reached this process (hub restart between create and stage).
            bail!("secret_unavailable: volatile secrets of run {run_id} are no longer available");
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// The contract every stage sees. Named variables come from the hub process environment: M2a
/// accepts names only; values remain global (documented limitation of the design).
#[allow(clippy::too_many_arguments)]
fn stage_env(
    run: &db::pipelines::Run,
    stage: &StageConfig,
    idx: usize,
    attempt: i64,
    env_overrides: &std::collections::BTreeMap<String, String>,
    environment_name: Option<&str>,
    artifact: Option<&str>,
    inputs: &BTreeMap<String, String>,
    writable_root: Option<&str>,
    pinned_commit: Option<&str>,
) -> Vec<(String, String)> {
    let event = run
        .input
        .as_deref()
        .and_then(|text| serde_json::from_str::<Value>(text).ok())
        .map(|input| public_input(&input).to_string())
        .unwrap_or_else(|| "{}".to_string());
    let mut env = vec![
        ("EVENT_HUB_PIPELINE".to_string(), run.pipeline_slug.clone()),
        ("EVENT_HUB_RUN_ID".to_string(), run.id.to_string()),
        // The M1 command scripts (pipeline-capture.sh, deploy.sh) already require this name.
        // Keeping both aliases on the same value lets them run unchanged inside a pipeline stage.
        ("EVENT_HUB_EVENT_ID".to_string(), run.id.to_string()),
        ("EVENT_HUB_STAGE".to_string(), stage.name.clone()),
        ("EVENT_HUB_STAGE_INDEX".to_string(), idx.to_string()),
        ("EVENT_HUB_ATTEMPT".to_string(), attempt.to_string()),
        ("EVENT_HUB_EVENT".to_string(), event),
    ];
    if let Some(artifact) = artifact {
        env.push(("EVENT_HUB_ARTIFACT".to_string(), artifact.to_string()));
    }
    let effective_commit = pinned_commit
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .or_else(|| run.commit.clone().filter(|s| !s.trim().is_empty()));
    if let Some(commit) = effective_commit {
        env.push(("EVENT_HUB_PINNED_COMMIT".to_string(), commit));
    }
    // Spec 12 interface with the media lane: docker stages get the writable clone root
    // (container path + same clone on the host); host stages never see these names.
    if stage.docker {
        if let Some(writable) = writable_root.filter(|root| !root.trim().is_empty()) {
            env.push((
                "EXECUTOR_WRITABLE_ROOT".to_string(),
                crate::destinations::EXECUTOR_WRITABLE_TARGET.to_string(),
            ));
            env.push((
                "EXECUTOR_WRITABLE_ROOT_HOST".to_string(),
                writable.to_string(),
            ));
        }
    }
    if let Some(name) = environment_name {
        env.push(("EVENT_HUB_ENVIRONMENT".to_string(), name.to_string()));
    }
    for (k, v) in env_overrides {
        env.push((k.clone(), v.clone()));
    }
    for name in &stage.env {
        // The selected environment's overrides win over the hub process value.
        if env_overrides.contains_key(name) {
            continue;
        }
        match std::env::var(name) {
            Ok(value) => env.push((name.clone(), value)),
            Err(_) => warn!(
                run_id = run.id,
                stage = %stage.name,
                name = %name,
                "pipeline stage env missing in the hub process"
            ),
        }
    }
    // Declared inputs go last: the value of THIS run wins over any static override with the
    // same `EVENT_HUB_INPUT_*` name.
    for (name, value) in inputs {
        env.push((format!("{INPUT_ENV_PREFIX}{name}"), value.clone()));
    }
    env
}

/// Sends the parsed stdout to every declared sink.
///
/// `event` sinks go through `service::ingest_event` with key
/// `pipeline:<run_id>:<stage_idx>:<topic>:<index>`, so replaying the same stage output never
/// duplicates a message. `stream` sinks are fire-and-forget batches on the shared `StreamHub`.
/// Output failures never change the stage status; the caller logs and moves on.
#[allow(clippy::too_many_arguments)]
pub async fn publish_stage_outputs(
    ctx: &DeliveryContext,
    pool: &SqlitePool,
    cache: &SubscriberCache,
    fila: &FilaAviso,
    run_id: i64,
    stage_idx: usize,
    stage_name: &str,
    sinks: &[OutputSink],
    stdout: &str,
) -> Result<usize> {
    if sinks.is_empty() {
        return Ok(0);
    }
    let messages = stream::messages_from_stdout(stdout).map_err(anyhow::Error::msg)?;
    if messages.is_empty() {
        return Ok(0);
    }

    let mut created = 0usize;
    for sink in sinks.iter().filter(|sink| sink.kind == outputs::EVENT) {
        for (index, message) in messages.iter().enumerate() {
            let key = format!("pipeline:{run_id}:{stage_idx}:{}:{index}", sink.topic);
            let body = serde_json::to_vec(message).context("serializando o stdout do stage")?;
            let headers = json!({
                "origin": "pipeline",
                "pipeline_run_id": run_id,
                "stage": stage_name,
            })
            .to_string();
            match service::ingest_event(
                pool,
                cache,
                None,
                &sink.topic,
                &body,
                Some(&headers),
                Some(&key),
                "",
            )
            .await
            {
                Ok(accepted) => {
                    if !accepted.duplicado {
                        created += 1;
                    }
                }
                Err(err) => warn!(
                    run_id,
                    stage = %stage_name,
                    topic = %sink.topic,
                    error = ?err,
                    "pipeline output: failed to publish event"
                ),
            }
        }
    }

    for sink in sinks.iter().filter(|sink| sink.kind == outputs::STREAM) {
        let out = ctx.stream.publish_batch(&sink.topic, messages.clone());
        info!(
            run_id,
            stage = %stage_name,
            topic = %sink.topic,
            published = messages.len(),
            receivers = out.receivers,
            dropped = out.dropped,
            "pipeline output: stdout publicado no stream"
        );
    }

    if created > 0 {
        fila.acordar();
    }
    Ok(created)
}

/// Observability events are durable but have no subscribers: a missing topic is logged, never
/// allowed to fail a run. Their keys never collide with stage output keys.
async fn emit_run_event(
    pool: &SqlitePool,
    cache: &SubscriberCache,
    topic: &str,
    key: &str,
    payload: Value,
) {
    let body = match serde_json::to_vec(&payload) {
        Ok(body) => body,
        Err(err) => {
            warn!(error = %err, "serializando evento observável do pipeline");
            return;
        }
    };
    match service::ingest_event(pool, cache, None, topic, &body, None, Some(key), "").await {
        Ok(_) => info!(key, topic, "pipeline: observability event published"),
        Err(err) => warn!(topic, error = ?err, "pipeline: observability event not published"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn sample_run(input: Value) -> db::pipelines::Run {
        db::pipelines::Run {
            id: 41,
            pipeline_id: 1,
            pipeline_slug: "anime-tracker".to_string(),
            trigger: "manual".to_string(),
            trigger_key: "manual:test".to_string(),
            status: "running".to_string(),
            input: Some(input.to_string()),
            error: None,
            created_at: "2026-12-11T00:00:00Z".to_string(),
            started_at: None,
            finished_at: None,
            commit: None,
            environment: None,
            waiting_reason: None,
            blocked_on: None,
            cancel_requested: false,
        }
    }

    fn sample_stage() -> StageConfig {
        serde_json::from_value(json!({"name": "capture", "command": "/bin/true"}))
            .expect("stage parses")
    }

    #[tokio::test]
    async fn live_slot_builtin_path_closes_channel_after_engine_finishes() {
        // Regression (rollout run 23 deadlock): the builtin arm takes the
        // sender into its ctx (never clones it in attempt_stage scope), so
        // once the engine task drops its copy the channel closes and the
        // forwarder can finish — while messages sent before the end were
        // delivered.
        let (live_tx, mut rx) = tokio::sync::mpsc::channel::<String>(8);
        let mut slot = LiveSinkSlot::new(live_tx);
        let live = slot.take();
        assert!(live.is_some());
        assert!(slot.take().is_none(), "the sender is taken exactly once");
        let engine = tokio::task::spawn_blocking(move || {
            let holder = live;
            if let Some(sender) = &holder {
                let _ = sender.try_send("PROGRESS 1/1 done".to_string());
            }
            drop(holder);
        });
        engine.await.unwrap();
        let first = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .expect("message must arrive before the channel closes");
        assert_eq!(first.as_deref(), Some("PROGRESS 1/1 done"));
        let closed = tokio::time::timeout(Duration::from_secs(2), rx.recv()).await;
        assert_eq!(closed, Ok(None), "channel must close once every sender is dropped");
    }

    fn env_value<'a>(env: &'a [(String, String)], name: &str) -> Option<&'a str> {
        env.iter()
            .find(|(key, _)| key == name)
            .map(|(_, value)| value.as_str())
    }

    static STAGE_ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    struct StageEnvVarGuard {
        name: String,
        previous: Option<std::ffi::OsString>,
    }

    impl StageEnvVarGuard {
        fn set(name: &str, value: &str) -> Self {
            let previous = std::env::var_os(name);
            std::env::set_var(name, value);
            Self {
                name: name.to_string(),
                previous,
            }
        }
    }

    impl Drop for StageEnvVarGuard {
        fn drop(&mut self) {
            match &self.previous {
                Some(value) => std::env::set_var(&self.name, value),
                None => std::env::remove_var(&self.name),
            }
        }
    }

    #[test]
    fn stage_env_keeps_selected_environment_override_over_hub_process_value() {
        let _lock = STAGE_ENV_LOCK
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let pid = std::process::id();
        let overridden = format!("EVENT_HUB_TEST_OVERRIDDEN_{pid}");
        let from_process = format!("EVENT_HUB_TEST_FROM_PROCESS_{pid}");
        let _overridden_guard = StageEnvVarGuard::set(&overridden, "from-hub-process");
        let _process_guard = StageEnvVarGuard::set(&from_process, "from-hub-process");

        let mut stage = sample_stage();
        stage.env = vec![overridden.clone(), from_process.clone()];
        let env_overrides =
            BTreeMap::from([(overridden.clone(), "from-selected-environment".to_string())]);
        let env = stage_env(
            &sample_run(json!({})),
            &stage,
            0,
            1,
            &env_overrides,
            Some("gated"),
            None,
            &BTreeMap::new(),
            None,
            None,
        );

        // The executor receives the vec as command env vars, where the last value for a
        // name wins; collapsing it into a map mirrors that resolution.
        let resolved: BTreeMap<String, String> = env.iter().cloned().collect();
        assert_eq!(
            resolved.get(&overridden).map(String::as_str),
            Some("from-selected-environment"),
            "the selected environment override must not be shadowed by the hub process"
        );
        assert_eq!(
            env.iter().filter(|(name, _)| name == &overridden).count(),
            1,
            "the overridden name is pushed exactly once: {env:?}"
        );
        assert_eq!(
            resolved.get(&from_process).map(String::as_str),
            Some("from-hub-process"),
            "names without an override still come from the hub process"
        );
    }

    #[test]
    fn stage_env_without_inputs_keeps_the_event_payload() {
        let run = sample_run(json!({"url": "episode-1"}));
        let env = stage_env(
            &run,
            &sample_stage(),
            0,
            1,
            &BTreeMap::new(),
            None,
            None,
            &BTreeMap::new(),
            None,
            None,
        );
        assert_eq!(
            env_value(&env, "EVENT_HUB_EVENT"),
            Some(r#"{"url":"episode-1"}"#)
        );
        assert!(
            env.iter().all(|(key, _)| !key.starts_with(INPUT_ENV_PREFIX)),
            "a pipeline without inputs injects no EVENT_HUB_INPUT_*: {env:?}"
        );
    }

    #[test]
    fn stage_env_injects_every_declared_input() {
        let run = sample_run(json!({"inputs": {"TARGET": "anime2", "TOKEN": "***"}}));
        let inputs = BTreeMap::from([
            ("TARGET".to_string(), "anime2".to_string()),
            ("TOKEN".to_string(), "hunter2".to_string()),
        ]);
        let env = stage_env(
            &run,
            &sample_stage(),
            0,
            1,
            &BTreeMap::new(),
            None,
            None,
            &inputs,
            None,
            None,
        );
        assert_eq!(env_value(&env, "EVENT_HUB_INPUT_TARGET"), Some("anime2"));
        assert_eq!(env_value(&env, "EVENT_HUB_INPUT_TOKEN"), Some("hunter2"));
        // The event payload is untouched: inputs are an addition, not a replacement.
        assert_eq!(
            env_value(&env, "EVENT_HUB_EVENT"),
            Some(r#"{"inputs":{"TARGET":"anime2","TOKEN":"***"}}"#)
        );
    }

    #[test]
    fn stage_env_exposes_writable_root_only_to_docker_stages() {
        let run = sample_run(json!({}));
        let mut docker_stage = sample_stage();
        docker_stage.docker = true;
        let env = stage_env(
            &run,
            &docker_stage,
            0,
            1,
            &BTreeMap::new(),
            None,
            Some(r#"{"kind":"source","ref":"https://github.com/example/stack","commit":"abc"}"#),
            &BTreeMap::new(),
            Some("/srv/clone"),
            None,
        );
        assert_eq!(
            env_value(&env, "EXECUTOR_WRITABLE_ROOT"),
            Some(crate::destinations::EXECUTOR_WRITABLE_TARGET)
        );
        assert_eq!(env_value(&env, "EXECUTOR_WRITABLE_ROOT_HOST"), Some("/srv/clone"));
        assert_eq!(
            env_value(&env, "EVENT_HUB_ARTIFACT"),
            Some(r#"{"kind":"source","ref":"https://github.com/example/stack","commit":"abc"}"#)
        );

        // Non-docker stage on the host fs: no writable-root envs leak in.
        let plain = stage_env(
            &run,
            &sample_stage(),
            0,
            1,
            &BTreeMap::new(),
            None,
            None,
            &BTreeMap::new(),
            Some("/srv/clone"),
            None,
        );
        assert_eq!(env_value(&plain, "EXECUTOR_WRITABLE_ROOT"), None);
        assert_eq!(env_value(&plain, "EXECUTOR_WRITABLE_ROOT_HOST"), None);
    }

    #[test]
    fn declared_inputs_only_accept_env_names_with_string_or_bool_values() {
        let inputs = declared_inputs(&json!({
            "inputs": {
                "TARGET": "anime2",
                "FORCE": true,
                "lower": "ignored",
                "WITH-DASH": "ignored",
                "NUMBER": 7
            },
            "__nrv_inputs": {
                "declared": ["TARGET", "FORCE", "lower", "WITH-DASH", "NUMBER"],
                "secret": []
            }
        }));
        assert_eq!(
            inputs,
            BTreeMap::from([
                ("FORCE".to_string(), "true".to_string()),
                ("TARGET".to_string(), "anime2".to_string()),
            ])
        );
        assert!(declared_inputs(&json!({"url": "episode-1"})).is_empty());
    }

    #[tokio::test]
    async fn resolve_run_inputs_replaces_the_mask_with_the_volatile_secret() {
        let store = SecretStore::new();
        store.put(
            41,
            BTreeMap::from([("TOKEN".to_string(), "hunter2".to_string())]),
        );
        let resolved = resolve_run_inputs(
            &store,
            41,
            &json!({
                "inputs": {"TARGET": "anime2", "TOKEN": "***"},
                "__nrv_inputs": {"declared": ["TARGET", "TOKEN"], "secret": ["TOKEN"]}
            }),
        )
        .await
        .expect("resolve");
        assert_eq!(resolved.get("TARGET").map(String::as_str), Some("anime2"));
        assert_eq!(resolved.get("TOKEN").map(String::as_str), Some("hunter2"));
    }

    #[tokio::test]
    async fn resolve_run_inputs_fails_closed_after_a_restart() {
        let store = SecretStore::new();
        let err = resolve_run_inputs(
            &store,
            41,
            &json!({
                "inputs": {"TOKEN": "***"},
                "__nrv_inputs": {"declared": ["TOKEN"], "secret": ["TOKEN"]}
            }),
        )
        .await
        .expect_err("missing secret");
        assert!(
            err.to_string().contains("secret_unavailable"),
            "clear failure code: {err}"
        );
        assert!(
            !err.to_string().contains("***"),
            "the error must not echo the masked body: {err}"
        );
    }

    #[tokio::test]
    async fn resolve_run_inputs_names_the_missing_secret() {
        let store = SecretStore::new();
        store.put(
            41,
            BTreeMap::from([("OTHER".to_string(), "unrelated".to_string())]),
        );
        let err = resolve_run_inputs(
            &store,
            41,
            &json!({
                "inputs": {"TOKEN": "***"},
                "__nrv_inputs": {"declared": ["TOKEN"], "secret": ["TOKEN"]}
            }),
        )
        .await
        .expect_err("missing secret");
        let text = err.to_string();
        assert!(text.contains("secret_unavailable"), "clear code: {text}");
        assert!(text.contains("TOKEN"), "names the field: {text}");
        assert!(!text.contains("***"), "does not echo the mask: {text}");
    }

    #[tokio::test]
    async fn resolve_run_inputs_does_not_wait_when_no_value_is_masked() {
        let store = SecretStore::new();
        let started = Instant::now();
        let resolved = resolve_run_inputs(
            &store,
            7,
            &json!({
                "inputs": {"TARGET": "anime2"},
                "__nrv_inputs": {"declared": ["TARGET"], "secret": []}
            }),
        )
        .await
        .expect("resolve");
        assert!(started.elapsed() < SECRET_WAIT, "no wait without a secret");
        assert_eq!(resolved.get("TARGET").map(String::as_str), Some("anime2"));
    }

    #[test]
    fn secret_store_first_registration_wins() {
        let store = SecretStore::new();
        store.put(
            9,
            BTreeMap::from([("TOKEN".to_string(), "first".to_string())]),
        );
        store.put(
            9,
            BTreeMap::from([("TOKEN".to_string(), "second".to_string())]),
        );
        assert_eq!(
            store.get(9, "TOKEN").as_deref(),
            Some("first"),
            "a replay must not replace the value paired with the persisted mask"
        );
    }

    #[test]
    fn secret_store_snapshot_is_not_destructive() {
        let store = SecretStore::new();
        store.put(
            5,
            BTreeMap::from([("TOKEN".to_string(), "hunter2".to_string())]),
        );
        for _ in 0..2 {
            let snapshot = store.resolve(5).expect("secret still readable");
            assert_eq!(snapshot.get("TOKEN").map(String::as_str), Some("hunter2"));
        }
        assert_eq!(store.get(5, "TOKEN").as_deref(), Some("hunter2"));
        store.remove(5);
        assert!(store.resolve(5).is_none());
        assert!(store.get(5, "TOKEN").is_none());
    }

    #[test]
    fn declared_inputs_intersects_with_the_names_the_manifest_declared() {
        let inputs = declared_inputs(&json!({
            "inputs": {"TARGET": "anime2", "EXTRA": "not-declared"},
            "__nrv_inputs": {"declared": ["TARGET"], "secret": []}
        }));
        assert_eq!(
            inputs,
            BTreeMap::from([("TARGET".to_string(), "anime2".to_string())]),
            "only the declared names become EVENT_HUB_INPUT_*"
        );
    }

    #[test]
    fn redact_secrets_replaces_every_occurrence_and_ignores_empty_values() {
        let redacted = redact_secrets(
            "token=hunter2; again hunter2; nested hunter",
            &["hunter".to_string(), "hunter2".to_string(), String::new()],
        );
        assert_eq!(
            redacted,
            format!("token={m}; again {m}; nested {m}", m = SECRET_MASK)
        );
        assert!(!redacted.contains("hunter"), "secret survived: {redacted}");
        assert_eq!(redact_secrets("clean", &[]), "clean");
    }

    #[test]
    fn redact_secrets_covers_the_json_escaped_form() {
        let secret = "a\"b\nc".to_string();
        let text = r#"{"leak":"a\"b\nc"}"#;
        let redacted = redact_secrets(text, &[secret]);
        assert_eq!(redacted, r#"{"leak":"***"}"#, "escaped leak: {redacted}");
    }

    #[test]
    fn stage_env_hides_the_declaration_metadata_from_the_event_payload() {
        let run = sample_run(json!({
            "inputs": {"TARGET": "anime2"},
            "__nrv_inputs": {"declared": ["TARGET"], "secret": []}
        }));
        let env = stage_env(
            &run,
            &sample_stage(),
            0,
            1,
            &BTreeMap::new(),
            None,
            None,
            &BTreeMap::from([("TARGET".to_string(), "anime2".to_string())]),
            None,
            None,
        );
        assert_eq!(
            env_value(&env, "EVENT_HUB_EVENT"),
            Some(r#"{"inputs":{"TARGET":"anime2"}}"#)
        );
    }

    #[tokio::test]
    async fn a_text_input_literal_mask_is_not_a_secret() {
        let resolved = resolve_run_inputs(
            &SecretStore::new(),
            41,
            &json!({
                "inputs": {"NOTE": "***"},
                "__nrv_inputs": {"declared": ["NOTE"], "secret": []}
            }),
        )
        .await
        .expect("a literal mask in a text field is just text");
        assert_eq!(resolved.get("NOTE").map(String::as_str), Some("***"));
    }

    #[test]
    fn secret_store_debug_hides_the_values() {
        let store = SecretStore::new();
        store.put(
            5,
            BTreeMap::from([("TOKEN".to_string(), "hunter2".to_string())]),
        );
        let rendered = format!("{store:?}");
        assert!(!rendered.contains("hunter2"), "value leaked: {rendered}");
        assert!(rendered.contains("TOKEN"), "names stay visible: {rendered}");
    }

    #[test]
    fn live_buffer_emits_only_complete_lines_throttled_and_redacted() {
        // Segredo partido entre writes: snapshot so sai em fim de linha
        // completa (prefixo nunca vaza), com throttle de 1s e redacao total.
        let secret = "SEGREDO-parcial-continua";
        let redactions = vec![secret.to_string()];
        let t0 = std::time::Instant::now();
        let mut buf = LiveBuffer::new();

        let first = buf
            .push("PROGRESS 1/17 primeira\ntoken=SEGREDO-par", t0, &redactions)
            .expect("linha completa emite snapshot");
        assert!(first.contains("PROGRESS 1/17"), "snapshot 1: {first}");
        assert!(
            !first.contains("SEGREDO-par"),
            "prefixo de segredo vazou antes da linha completar: {first}"
        );

        assert!(
            buf.push(
                "cial-continua\nPROGRESS 2/17 segunda\n",
                t0 + Duration::from_millis(100),
                &redactions
            )
            .is_none(),
            "throttle de 1s nao pode emitir de novo"
        );

        let second = buf
            .push("", t0 + Duration::from_millis(1100), &redactions)
            .expect("apos o throttle emite o acumulado");
        assert!(second.contains("PROGRESS 2/17"), "snapshot 2: {second}");
        assert!(!second.contains(secret), "segredo cru no snapshot: {second}");
        assert!(second.contains("***"), "snapshot redigido esperado: {second}");

        // DEPOIS: sem linha completa nova, finish nao inventa snapshot.
        assert!(buf.push("parcial-sem-newline", t0 + Duration::from_millis(2200), &redactions).is_none());
        assert!(buf.finish(&redactions).is_none(), "finish sem linha completa nova");
    }

    #[test]
    fn live_buffer_tail_keeps_the_latest_progress_marker() {
        let redactions: Vec<String> = Vec::new();
        let t0 = std::time::Instant::now();
        let mut buf = LiveBuffer::new();
        let mut out = String::from("PROGRESS 1/17 primeira\n");
        for i in 0..200 {
            out.push_str(&format!("ruido {i}\n"));
        }
        out.push_str("PROGRESS 17/17 verifica claim do Plex\n");
        let snap = buf.push(&out, t0, &redactions).expect("snapshot");
        assert!(
            snap.contains("PROGRESS 17/17"),
            "ultimo marcador fora da cauda live: {snap}"
        );
        assert!(snap.lines().count() <= 64, "cauda live acima do cap: {}", snap.lines().count());
    }

    // --- TEL-1 condition (a): Err-path telemetry persisted through the seam ---

    use std::path::{Path, PathBuf};

    /// Essential faithful subset of the canonical media-stack
    /// `provision.yaml` (same shape the e2e-sim fixture uses).
    const TEL1_MANIFEST_YAML: &str = r#"schema: provision/v1
inputs:
  media_dir:
    type: text
    required: true
    default: $cwd
  product:
    type: select
    required: true
    default: anideck
    options: [anideck, plex, jellyfin]
  lan_domain:
    type: text
    required: false
  plex_claim:
    type: secret
    required: false
    when: product=plex
profiles:
  anideck:
    media_server: anideck
    anime: true
    image: ghcr.io/ravileal/anideck-api:latest
  plex:
    media_server: plex
    anime: false
    requires_secret: plex_claim
  jellyfin:
    media_server: jellyfin
    anime: false
execution:
  isolation: per-run
  project_name: media-stack-{run_id}
  ports:
    http:
      preferred: 80
      fallback: next-free
    alt:
      preferred: 32560
      fallback: next-free
  teardown:
    enabled: true
    scope: per-run
environments:
  local:
    stack_dir: null
    project_name: null
stages:
  - name: provision
    action: provision_stack
    timeout_ms: 1800000
"#;

    struct FakeDockerState {
        creates: std::sync::atomic::AtomicUsize,
        log: PathBuf,
        /// FB-1 seam tests: delay the FIRST `POST /containers/create` response
        /// so live progress can be observed while the builtin step is blocked.
        delay_first_create_ms: u64,
        delay_used: std::sync::atomic::AtomicBool,
    }

    fn fake_inspect_json(service: &str, healthy: bool) -> Value {
        json!({
            "Id": format!("{service}-id"),
            "Name": format!("/media-stack-1-{service}-1"),
            "RestartCount": 0,
            "State": {
                "Running": true,
                "StartedAt": "2026-12-16T03:00:00.000Z",
                "Health": {"Status": if healthy { "healthy" } else { "starting" }}
            },
            "Config": {"Labels": {
                "com.docker.compose.service": service,
                "com.docker.compose.project": "media-stack-1"
            }},
            "NetworkSettings": {"Networks": {"media-network": {
                "IPAddress": "10.99.0.2",
                "GlobalIPv6Address": "",
                "Gateway": "10.99.0.1",
                "IPv6Gateway": ""
            }}}
        })
    }

    fn fake_container_list_json() -> Value {
        let mut summaries = Vec::new();
        for n in 1..=20 {
            for service in ["vpn", "anideck", "transmission", "nginx"] {
                summaries.push(json!({
                    "Id": format!("{service}-id"),
                    "Names": [format!("/media-stack-{n}-{service}-1")],
                    "Labels": {
                        "com.docker.compose.project": format!("media-stack-{n}"),
                        "com.docker.compose.service": service
                    },
                    "State": "running",
                    "Status": "Up 1 minute"
                }));
            }
        }
        Value::Array(summaries)
    }

    fn fake_docker_route(state: &FakeDockerState, method: &str, raw_path: &str) -> (u16, Vec<u8>) {
        let path = raw_path.split('?').next().unwrap_or(raw_path);
        let mut segments: Vec<&str> = path.split('/').filter(|part| !part.is_empty()).collect();
        if segments.first().is_some_and(|first| {
            first.starts_with('v') && first[1..].chars().all(|c| c.is_ascii_digit() || c == '.')
        }) {
            segments.remove(0);
        }
        let json_bytes = |value: &Value| (200u16, value.to_string().into_bytes());
        match (method, segments.as_slice()) {
            ("GET", ["images", ..]) => json_bytes(&json!({"Id": "sha256:fake"})),
            ("GET", ["networks"]) => (200, b"[]".to_vec()),
            ("POST", ["containers", "create"]) => {
                let n = state
                    .creates
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
                    + 1;
                (
                    201,
                    json!({"Id": format!("sibling-{n}"), "Warnings": []})
                        .to_string()
                        .into_bytes(),
                )
            }
            ("POST", ["containers", _, "start"]) => (204, Vec::new()),
            ("DELETE", ["containers", ..]) => (204, Vec::new()),
            ("GET", ["containers", "json"]) => json_bytes(&fake_container_list_json()),
            ("POST", ["containers", id, "wait"]) => {
                let n: usize = id
                    .strip_prefix("sibling-")
                    .and_then(|num| num.parse().ok())
                    .unwrap_or(0);
                if n >= 3 {
                    (500, br#"{"message":"wait boom"}"#.to_vec())
                } else {
                    (200, b"{\"StatusCode\":0}\n".to_vec())
                }
            }
            ("GET", ["containers", _, "logs", ..]) => {
                // One stdout frame: type byte, reserved, BE length, payload.
                let mut body = vec![1u8, 0, 0, 0, 0, 0, 0, 3];
                body.extend_from_slice(b"ok\n");
                (200, body)
            }
            ("GET", ["containers", name, "json"]) => {
                if name.contains("anideck") {
                    json_bytes(&fake_inspect_json("anideck", false))
                } else if name.contains("vpn") {
                    json_bytes(&fake_inspect_json("vpn", true))
                } else if name.contains("transmission") {
                    json_bytes(&fake_inspect_json("transmission", true))
                } else {
                    json_bytes(&fake_inspect_json("nginx", true))
                }
            }
            _ => (
                404,
                br#"{"message":"fake docker rota desconhecida"}"#.to_vec(),
            ),
        }
    }

    fn fake_docker_handle(
        mut stream: std::os::unix::net::UnixStream,
        state: std::sync::Arc<FakeDockerState>,
    ) {
        use std::io::{BufRead, BufReader, Read, Write};
        let _ = stream.set_read_timeout(Some(Duration::from_secs(10)));
        let _ = stream.set_write_timeout(Some(Duration::from_secs(10)));
        let mut reader = BufReader::new(match stream.try_clone() {
            Ok(clone) => clone,
            Err(_) => return,
        });
        let mut request_line = String::new();
        if reader.read_line(&mut request_line).is_err() {
            return;
        }
        let mut parts = request_line.split_whitespace();
        let method = parts.next().unwrap_or("").to_string();
        let path = parts.next().unwrap_or("").to_string();
        let mut content_length: usize = 0;
        let mut chunked = false;
        loop {
            let mut line = String::new();
            match reader.read_line(&mut line) {
                Ok(0) | Err(_) => return,
                Ok(_) => {}
            }
            let trimmed = line.trim();
            if trimmed.is_empty() {
                break;
            }
            let lower = trimmed.to_ascii_lowercase();
            if let Some(value) = lower.strip_prefix("content-length:") {
                content_length = value.trim().parse().unwrap_or(0);
            } else if lower.starts_with("transfer-encoding:") && lower.contains("chunked") {
                chunked = true;
            }
        }
        if chunked {
            loop {
                let mut size_line = String::new();
                if reader.read_line(&mut size_line).is_err() {
                    return;
                }
                let size =
                    usize::from_str_radix(size_line.trim().split(';').next().unwrap_or("0"), 16)
                        .unwrap_or(0);
                if size == 0 {
                    // Trailer lines until the empty one.
                    loop {
                        let mut trailer = String::new();
                        match reader.read_line(&mut trailer) {
                            Ok(0) | Err(_) => break,
                            Ok(_) => {
                                if trailer.trim().is_empty() {
                                    break;
                                }
                            }
                        }
                    }
                    break;
                }
                let mut chunk = vec![0u8; size + 2];
                if reader.read_exact(&mut chunk).is_err() {
                    return;
                }
            }
        } else if content_length > 0 {
            let mut body = vec![0u8; content_length];
            if reader.read_exact(&mut body).is_err() {
                return;
            }
        }
        if method == "POST"
            && path.contains("/containers/create")
            && state.delay_first_create_ms > 0
            && !state
                .delay_used
                .swap(true, std::sync::atomic::Ordering::SeqCst)
        {
            std::thread::sleep(Duration::from_millis(state.delay_first_create_ms));
        }
        let (status, body) = fake_docker_route(&state, &method, &path);
        {
            use std::io::Write as _;
            if let Ok(mut file) = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(&state.log)
            {
                let _ = writeln!(file, "{method} {path} -> {status}");
            }
        }
        let reason = match status {
            200 => "OK",
            201 => "Created",
            204 => "No Content",
            404 => "Not Found",
            _ => "Internal Server Error",
        };
        let header = format!(
            "HTTP/1.1 {status} {reason}\r\ncontent-length: {}\r\ncontent-type: application/json\r\nconnection: close\r\n\r\n",
            body.len()
        );
        let _ = stream.write_all(header.as_bytes());
        let _ = stream.write_all(&body);
        let _ = stream.flush();
    }

    fn start_fake_docker(dir: &Path) -> PathBuf {
        start_fake_docker_with_delay(dir, 0)
    }

    fn start_fake_docker_with_delay(dir: &Path, delay_first_create_ms: u64) -> PathBuf {
        let socket = dir.join("docker.sock");
        let listener = std::os::unix::net::UnixListener::bind(&socket).expect("bind fake docker");
        let state = std::sync::Arc::new(FakeDockerState {
            creates: std::sync::atomic::AtomicUsize::new(0),
            log: dir.join("docker-requests.log"),
            delay_first_create_ms,
            delay_used: std::sync::atomic::AtomicBool::new(false),
        });
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(stream) = stream else { continue };
                let state = state.clone();
                std::thread::spawn(move || fake_docker_handle(stream, state));
            }
        });
        socket
    }

    fn write_stub_scripts(source: &Path) {
        let scripts = source.join("scripts");
        std::fs::create_dir_all(&scripts).unwrap();
        let render_copy = "import shutil,sys\nshutil.copyfile(sys.argv[1], sys.argv[2])\n";
        for name in [
            "player-render-conf.py",
            "headless-render-conf.py",
            "lan-domain-render.py",
        ] {
            std::fs::write(scripts.join(name), render_copy).unwrap();
        }
        std::fs::write(
            scripts.join("events-render.py"),
            "import sys\nopen(sys.argv[2],'w').write(\"{}\\n\")\n",
        )
        .unwrap();
        std::fs::write(
            scripts.join("warp-register.py"),
            "import os,sys\nout=sys.argv[sys.argv.index('--out')+1]\nos.makedirs(os.path.dirname(out) or '.', exist_ok=True)\nopen(out,'w').write('STUB-WARP\\n')\n",
        )
        .unwrap();
    }

    fn seam_fixture_source(parent: &Path) -> PathBuf {
        let source = parent.join("source");
        std::fs::create_dir_all(source.join("transmission")).unwrap();
        std::fs::write(source.join("provision.yaml"), TEL1_MANIFEST_YAML).unwrap();
        std::fs::write(
            source.join("transmission/settings.template.json"),
            "{\"rpc-whitelist\": \"__LAN_WHITELIST__\", \"proxy_url\": \"__VPN_PROXY__\"}\n",
        )
        .unwrap();
        std::fs::create_dir_all(source.join("nginx")).unwrap();
        std::fs::write(
            source.join("nginx/nginx.conf"),
            "set $tr_upstream transmission:9091;\n",
        )
        .unwrap();
        std::fs::create_dir_all(source.join("executor-bootstrap")).unwrap();
        // The engine refuses to write `.env` without the executor
        // scripts tree at the run root (real workspaces carry the
        // cloned executor/scripts).
        std::fs::create_dir_all(source.join("executor/scripts")).unwrap();
        write_stub_scripts(&source);
        std::fs::create_dir_all(parent.join("media")).unwrap();
        source
    }

    #[tokio::test]
    async fn seam_persists_telemetry_on_builtin_error_path() {
        // TEL-1 condition (a): the vpn healthy observation must land in
        // the attempt row through the seam Err arm (full-up sibling
        // wait fails after the vpn wait + pre-up sweep succeeded).
        let stamp = format!(
            "tel1-seam-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0)
        );
        let parent = std::env::temp_dir().join(stamp);
        std::fs::create_dir_all(&parent).unwrap();
        let source = seam_fixture_source(&parent);
        let socket = start_fake_docker(&parent);

        let pool = crate::db::init(parent.join("hub.db").to_str().expect("path"))
            .await
            .expect("db");
        let cfg: crate::routes::EventsConfig = serde_json::from_value(json!({
            "topics": {},
            "pipelines": [{
                "slug": "tel1",
                "name": "TEL1 seam",
                "stages": [{
                    "name": "provision",
                    "command": "provision_stack",
                    "action": "provision_stack",
                    "timeout_ms": 30000,
                    "max_attempts": 1,
                    "backoff_ms": 0
                }]
            }]
        }))
        .expect("config parses");
        crate::provision::aplicar(&pool, &cfg, false, false)
            .await
            .expect("seed pipeline");
        let pipeline = db::pipelines::list_pipelines(&pool)
            .await
            .expect("list")
            .into_iter()
            .next()
            .expect("one pipeline");
        let run = db::pipelines::create_run(&pool, pipeline.id, "manual", "manual:tel1-seam", None, None)
            .await
            .expect("create run");
        db::pipelines::claim_next_run(&pool)
            .await
            .expect("claim")
            .expect("claimable");
        let step = db::pipelines::start_step(&pool, run.id, 0)
            .await
            .expect("start step");

        let ctx = crate::destinations::DeliveryContext {
            http: reqwest::Client::new(),
            executor: crate::destinations::Executor::Local,
            config: crate::destinations::ExecutorConfig {
                socket: socket.to_string_lossy().into_owned(),
                image: String::new(),
                network: String::new(),
                timeout_ms: 30_000,
                env: Vec::new(),
                peer_routes: String::new(),
                scripts: String::new(),
                bootstrap_dir: String::new(),
                stack_dir: String::new(),
                writable_root: String::new(),
                run_timeout_max_ms: 120_000,
                limits: std::sync::Arc::new(std::sync::RwLock::new(
                    crate::destinations::ExecutorLimits::default(),
                )),
            },
            stream: crate::stream::StreamHub::new(),
            group: None,
        };
        let fila = crate::fila::FilaAviso::nova();
        let cache = crate::cache::SubscriberCache::new();
        let stage: StageConfig = serde_json::from_value(json!({
            "name": "provision",
            "command": "provision_stack",
            "action": "provision_stack",
            "timeout_ms": 30000,
            "max_attempts": 1,
            "backoff_ms": 0
        }))
        .expect("stage parses");
        let mut env_overrides = std::collections::BTreeMap::new();
        env_overrides.insert("VPN".to_string(), "gluetun".to_string());
        env_overrides.insert("VPN_HEALTH_TIMEOUT_SECS".to_string(), "5".to_string());
        env_overrides.insert(
            "HUB_EXECUTOR_BOOTSTRAP_DIR".to_string(),
            source
                .join("executor-bootstrap")
                .to_string_lossy()
                .into_owned(),
        );
        let mut inputs = std::collections::BTreeMap::new();
        inputs.insert(
            "MEDIA_DIR".to_string(),
            parent.join("media").to_string_lossy().into_owned(),
        );
        // The fake vpn IP doubles as the redaction probe (condition b).
        let redactions = vec!["10.99.0.2".to_string()];

        let source_str = source.to_string_lossy().into_owned();
        let (_cancel_tx, cancel_rx) = watch::channel(false);
        let evidence = attempt_stage(
            &pool,
            &ctx,
            &fila,
            &cache,
            &run,
            &step,
            &stage,
            0,
            &env_overrides,
            None,
            None,
            &inputs,
            &redactions,
            None,
            Some(source_str.as_str()),
            None,
            cancel_rx,
        )
        .await
        .expect("attempt_stage returns evidence");

        assert!(
            evidence.error.is_some(),
            "the full-up failure must surface as stage error: {evidence:?}"
        );
        let telemetry_text = evidence
            .telemetry
            .clone()
            .unwrap_or_else(|| panic!("Err path must discharge telemetry, evidence: {evidence:?}"));
        let events: Value = serde_json::from_str(&telemetry_text).expect("telemetry parses");
        let events = events.as_array().expect("telemetry array");
        let vpn_healthy = events
            .iter()
            .find(|event| event["kind"] == "healthy" && event["service"] == "vpn");
        assert!(
            vpn_healthy.is_some(),
            "vpn healthy discharged: {telemetry_text}"
        );
        assert!(
            !vpn_healthy.expect("vpn healthy")["healthy_at"].is_null(),
            "healthy_at recorded"
        );
        assert!(
            events
                .iter()
                .all(|event| !(event["kind"] == "healthy" && event["service"] == "anideck")),
            "negative: no healthy invented for the never-healthy app"
        );
        // Condition (b) on the Err path: the secret IP is masked.
        assert!(
            !telemetry_text.contains("10.99.0.2"),
            "redaction must mask the IP on the Err path: {telemetry_text}"
        );
        assert!(
            telemetry_text.contains(SECRET_MASK),
            "mask present: {telemetry_text}"
        );

        // Condition (a): the attempt row in the DB carries the discharge.
        let detail = db::pipelines::get_run_detail(&pool, run.id)
            .await
            .expect("detail")
            .expect("run detail");
        let attempts = &detail.steps[0].attempts_rows;
        assert_eq!(attempts.len(), 1);
        assert_eq!(
            attempts[0].telemetry.as_deref(),
            Some(telemetry_text.as_str())
        );
        assert!(attempts[0].error.is_some(), "attempt recorded as failed");
    }

    // --- FB-1 Task 1: seam live progress + timeout snapshot ---

    struct Fb1SeamFixture {
        pool: SqlitePool,
        run: db::pipelines::Run,
        step: db::pipelines::Step,
        stage: StageConfig,
        ctx: crate::destinations::DeliveryContext,
        env_overrides: std::collections::BTreeMap<String, String>,
        redactions: Vec<String>,
        source: String,
        media_dir: String,
    }

    async fn fb1_seam_fixture(
        tag: &str,
        delay_first_create_ms: u64,
        timeout_ms: u64,
    ) -> Fb1SeamFixture {
        let stamp = format!(
            "fb1-{tag}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0)
        );
        let parent = std::env::temp_dir().join(stamp);
        std::fs::create_dir_all(&parent).unwrap();
        let source = seam_fixture_source(&parent);
        let socket = start_fake_docker_with_delay(&parent, delay_first_create_ms);
        let pool = crate::db::init(parent.join("hub.db").to_str().expect("path"))
            .await
            .expect("db");
        let cfg: crate::routes::EventsConfig = serde_json::from_value(json!({
            "topics": {},
            "pipelines": [{
                "slug": "fb1",
                "name": "FB1 seam",
                "stages": [{
                    "name": "provision",
                    "command": "provision_stack",
                    "action": "provision_stack",
                    "timeout_ms": timeout_ms,
                    "max_attempts": 1,
                    "backoff_ms": 0
                }]
            }]
        }))
        .expect("config parses");
        crate::provision::aplicar(&pool, &cfg, false, false)
            .await
            .expect("seed pipeline");
        let pipeline = db::pipelines::list_pipelines(&pool)
            .await
            .expect("list")
            .into_iter()
            .next()
            .expect("one pipeline");
        let trigger_key = format!("manual:fb1-{tag}");
        let run = db::pipelines::create_run(&pool, pipeline.id, "manual", &trigger_key, None, None)
            .await
            .expect("create run");
        db::pipelines::claim_next_run(&pool)
            .await
            .expect("claim")
            .expect("claimable");
        let step = db::pipelines::start_step(&pool, run.id, 0)
            .await
            .expect("start step");
        let ctx = crate::destinations::DeliveryContext {
            http: reqwest::Client::new(),
            executor: crate::destinations::Executor::Local,
            config: crate::destinations::ExecutorConfig {
                socket: socket.to_string_lossy().into_owned(),
                image: String::new(),
                network: String::new(),
                timeout_ms: 30_000,
                env: Vec::new(),
                peer_routes: String::new(),
                scripts: String::new(),
                bootstrap_dir: String::new(),
                stack_dir: String::new(),
                writable_root: String::new(),
                run_timeout_max_ms: 120_000,
                limits: std::sync::Arc::new(std::sync::RwLock::new(
                    crate::destinations::ExecutorLimits::default(),
                )),
            },
            stream: crate::stream::StreamHub::new(),
            group: None,
        };
        let stage: StageConfig = serde_json::from_value(json!({
            "name": "provision",
            "command": "provision_stack",
            "action": "provision_stack",
            "timeout_ms": timeout_ms,
            "max_attempts": 1,
            "backoff_ms": 0
        }))
        .expect("stage parses");
        let mut env_overrides = std::collections::BTreeMap::new();
        env_overrides.insert("VPN".to_string(), "gluetun".to_string());
        env_overrides.insert("PLAYER".to_string(), "0".to_string());
        env_overrides.insert("VPN_HEALTH_TIMEOUT_SECS".to_string(), "5".to_string());
        env_overrides.insert(
            "HUB_EXECUTOR_BOOTSTRAP_DIR".to_string(),
            source
                .join("executor-bootstrap")
                .to_string_lossy()
                .into_owned(),
        );
        std::fs::create_dir_all(parent.join("media")).unwrap();
        let media_dir = parent.join("media").to_string_lossy().into_owned();
        env_overrides.insert("MEDIA_DIR".to_string(), media_dir.clone());
        Fb1SeamFixture {
            pool,
            run,
            step,
            stage,
            ctx,
            env_overrides,
            redactions: vec!["10.99.0.2".to_string()],
            source: source.to_string_lossy().into_owned(),
            media_dir,
        }
    }

    async fn run_fb1_attempt(fixture: Fb1SeamFixture) -> Evidence {
        let Fb1SeamFixture {
            pool,
            run,
            step,
            stage,
            ctx,
            env_overrides,
            redactions,
            source,
            media_dir,
        } = fixture;
        let fila = crate::fila::FilaAviso::nova();
        let cache = crate::cache::SubscriberCache::new();
        let mut inputs = std::collections::BTreeMap::new();
        inputs.insert("MEDIA_DIR".to_string(), media_dir);
        let (_cancel_tx, cancel_rx) = watch::channel(false);
        attempt_stage(
            &pool,
            &ctx,
            &fila,
            &cache,
            &run,
            &step,
            &stage,
            0,
            &env_overrides,
            None,
            None,
            &inputs,
            &redactions,
            None,
            Some(source.as_str()),
            None,
            cancel_rx,
        )
        .await
        .expect("attempt_stage evidence")
    }

    #[tokio::test]
    async fn seam_streams_progress_live_before_finish_and_freezes_final_snapshot() {
        let fixture = fb1_seam_fixture("live", 900, 30_000).await;
        let pool = fixture.pool.clone();
        let run_id = fixture.run.id;
        let handle = tokio::spawn(run_fb1_attempt(fixture));

        // DURANTE: step ainda running, cada transição real chega ao detalhe
        // (espera a transição de `compose config`, travada pela primeira criação).
        let mut observed: Option<Value> = None;
        let mut live_snapshots: Vec<Value> = Vec::new();
        for _ in 0..1000 {
            let detail = db::pipelines::get_run_detail(&pool, run_id)
                .await
                .expect("detail")
                .expect("run detail");
            if let Some(progress) = detail.steps[0].progress.as_deref() {
                assert_eq!(detail.steps[0].status, "running", "live antes do finish");
                assert!(detail.steps[0].finished_at.is_none());
                let value: Value = serde_json::from_str(progress).expect("progress json");
                if live_snapshots.last() != Some(&value) {
                    live_snapshots.push(value.clone());
                }
                if value["current"]["name"] == "compose config" {
                    observed = Some(value);
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let live = observed.expect("live progress must reach the detail while running");
        assert_eq!(live["total"], 13);
        assert_eq!(live["completed"], 6);
        assert_eq!(live["percent"], 46);
        assert_eq!(live["current"]["name"], "compose config");
        assert_eq!(live["current"]["waiting"], false);
        assert_eq!(live["last_completed"], "run env");
        assert_eq!(live["done"], false);
        assert!(live["failed"].is_null());

        let evidence = handle.await.expect("join attempt");
        // Falha real do fake no stack up (sibling 3 wait 500): snapshot final nomeia substep/causa.
        let progress_text = evidence.progress.clone().expect("final progress evidence");
        let final_progress: Value = serde_json::from_str(&progress_text).expect("final json");
        assert_eq!(final_progress["total"], 13);
        assert_eq!(final_progress["completed"], 9);
        assert_eq!(final_progress["percent"], 69);
        assert_eq!(final_progress["current"]["name"], "stack up");
        assert_eq!(final_progress["last_completed"], "vpn healthy");
        assert_eq!(final_progress["failed"]["substep"], "stack up");
        assert!(!final_progress["failed"]["cause"]
            .as_str()
            .unwrap_or("")
            .is_empty());
        assert_eq!(final_progress["done"], false);

        let step_id = db::pipelines::get_run_detail(&pool, run_id)
            .await
            .expect("detail")
            .expect("run detail")
            .steps[0]
            .id;
        db::pipelines::finish_step(
            &pool,
            step_id,
            "failed",
            evidence.code,
            Some(&evidence.output),
            evidence.error.as_deref(),
            evidence.telemetry.as_deref(),
            evidence.progress.as_deref(),
        )
        .await
        .expect("finish step");
        let detail = db::pipelines::get_run_detail(&pool, run_id)
            .await
            .expect("detail")
            .expect("run detail");
        let stored: Value = serde_json::from_str(
            detail.steps[0]
                .progress
                .as_deref()
                .expect("stored progress"),
        )
        .expect("stored json");
        assert_eq!(stored, final_progress, "finish congela o snapshot final");
        assert_eq!(detail.steps[0].status, "failed");
    }

    #[tokio::test]
    async fn seam_timeout_drains_progress_with_current_phase_last_completed_and_cause() {
        let fixture = fb1_seam_fixture("timeout", 3600, 3000).await;
        let pool = fixture.pool.clone();
        let run_id = fixture.run.id;
        let step_id = fixture.step.id;
        let evidence = run_fb1_attempt(fixture).await;
        assert!(
            evidence
                .error
                .as_deref()
                .unwrap_or("")
                .contains("timed out"),
            "timeout error must surface: {:?}",
            evidence.error
        );
        let progress_text = evidence
            .progress
            .clone()
            .expect("timeout progress snapshot");
        let progress: Value = serde_json::from_str(&progress_text).expect("timeout json");
        assert_eq!(progress["total"], 13);
        assert_eq!(progress["completed"], 6);
        assert_eq!(progress["percent"], 46);
        assert_eq!(progress["last_completed"], "run env");
        assert_eq!(progress["current"]["name"], "compose config");
        assert_eq!(progress["failed"]["substep"], "compose config");
        let cause = progress["failed"]["cause"].as_str().expect("named cause");
        assert!(cause.contains("timed out"), "cause must be named: {cause}");
        assert_eq!(progress["done"], false);
        // Redação do passo continua aplicada no snapshot final.
        assert!(!progress_text.contains("10.99.0.2"));

        db::pipelines::finish_step(
            &pool,
            step_id,
            "failed",
            evidence.code,
            Some(&evidence.output),
            evidence.error.as_deref(),
            evidence.telemetry.as_deref(),
            evidence.progress.as_deref(),
        )
        .await
        .expect("finish timed out step");
        let detail = db::pipelines::get_run_detail(&pool, run_id)
            .await
            .expect("detail")
            .expect("run detail");
        let stored: Value = serde_json::from_str(
            detail.steps[0]
                .progress
                .as_deref()
                .expect("stored progress"),
        )
        .expect("stored json");
        assert_eq!(
            stored, progress,
            "snapshot de timeout congelado no finish_step"
        );
    }

    #[test]
    fn finalize_builtin_progress_redacts_cause_and_seals_collector() {
        let sink = crate::provision_engine::new_shared_progress();
        {
            let mut collector = sink.lock().unwrap();
            collector.declare_plan(vec![
                "promote sync files".to_string(),
                "hub healthy".to_string(),
            ]);
            collector.start_substep("promote sync files");
            collector.complete_substep("promote sync files");
            collector.enter_wait("hub healthy", Some(600));
        }
        let result = command::ExecRun {
            error: Some("timed out token=secret-value".to_string()),
            ..Default::default()
        };
        let json = finalize_builtin_progress(&sink, &result, &["secret-value".to_string()])
            .expect("snapshot");
        let value: Value = serde_json::from_str(&json).expect("json");
        assert_eq!(value["last_completed"], "promote sync files");
        assert_eq!(value["current"]["name"], "hub healthy");
        assert_eq!(value["failed"]["substep"], "hub healthy");
        let cause = value["failed"]["cause"].as_str().expect("cause");
        assert!(!cause.contains("secret-value"), "cause leaked: {cause}");
        assert!(cause.contains("***"), "cause redacted: {cause}");
        // Collector selado: mutação tardia da thread destacada não altera o snapshot.
        {
            let mut collector = sink.lock().unwrap();
            collector.complete_substep("hub healthy");
            collector.fail_step("late error");
        }
        let after = sink.lock().unwrap().snapshot().expect("snapshot");
        assert_eq!(after.completed, 1);
        assert!(after
            .failed
            .as_ref()
            .is_some_and(|f| f.cause.contains("timed out")));
    }
}
