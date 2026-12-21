//! Builtin provision actions (Tasks 4+6): typed execution of the closed
//! catalog from `provision_spec` through the docker adapter, with the
//! AniDeck profile semantics ported from the media-stack setup.
//!
//! Section scaffolding runs preflight → plan → act → verify hooks with
//! `PROGRESS n/total label` lines emitted through the existing live
//! output sink (`destinations::command::LiveSink`). `ProvisionStack` runs
//! every profile from published images only: the app image comes from the
//! profile `image` declaration (or an explicit context override) and is
//! written as `ANIME_IMAGE`; no app repository is cloned and no app image
//! is built inside the run. It writes the run `.env` as structured data
//! (ordered map, atomic tmp+rename, absent optionals omitted — never an
//! unbound variable), renders `events.json` and guarantees the fileset
//! bind sources plus the VPN warp config through the injectable argv
//! runner before any compose call, derives the Transmission whitelist
//! from the default route without assuming an `ip` binary, and validates
//! the profile fileset through the compose transport. `SyncStack` keeps
//! the historical validate-only behavior for local runs (writes stay
//! inside the run root); with a selected environment that declares its
//! own `stack_dir` it promotes the run artifacts there with a timestamped
//! backup + manifest, rebuilds `hub-executor:local` through a typed CLI
//! sibling, restarts the hub and waits for its health under a named
//! deadline, rolling the replaced files back on any later failure.
//! `VerifyStack` reads project/ports from the generated `.env` and probes
//! the ingress endpoints. On act/verify failure a [`FailureSummary`] is
//! persisted at `<run_root>/.provision-failure.json` before the failure
//! propagates.
//!
//! Profile data is manifest-owned: the fileset base, the events stack
//! flavor and the nginx base come from the selected profile, never from a
//! hardcoded per-product file name. The only historical fallbacks are the
//! AniDeck ones, applied when the manifest omits them; every other
//! product must declare all three or execution refuses by name before any
//! side effect.
//!
//! Dispatch: a pipeline stage whose command is exactly a builtin action
//! name is executed by this engine; a builtin-looking but unknown name
//! fails before any transport call; anything else is legacy and
//! untouched. The pipelines seam owns building the context (run id,
//! workspace, live sink, redactions) — this module owns the catalog
//! decision, the AniDeck semantics and execution.

use std::collections::{BTreeMap, BTreeSet};
use std::io::{Read, Write};
use std::net::{Ipv4Addr, TcpStream, ToSocketAddrs, UdpSocket};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use anyhow::{anyhow, bail, Context, Result};
use sha2::Digest;
use serde::Serialize;
use uuid::Uuid;

use crate::destinations::command::LiveSink;
use crate::docker_adapter::{
    allocate_media_subnet, CidrV4, CommandRequest, ComposeRequest, ComposeTransport,
    ContainerSnapshot, DockerNetworkSubnets, NetworkSnapshot, NetworkSubnetSource, PortAllocator,
    PublishedPortSource, ServiceHealthProbe, SiblingCommandRunner, StackInspector, SIBLING_IMAGE,
};
use crate::pipelines::redact_secrets;
use crate::provision_spec::{
    is_builtin_action, resolve_inputs, Product, Profile, ProfileExecution, ProvisionSpec,
    TeardownPolicy, BUILTIN_ACTIONS,
};
use crate::run_workspace::{assert_destination_allowed, normalize_lexical, RunWorkspace};

/// Default WireGuard config path inside the run root (warp).
pub const VPN_CONF_DEFAULT: &str = "vpn/warp.conf";
/// ffmpeg/ffprobe paths inside the shared read-only `ffmpeg-bin` volume
/// (mirrors media-stack setup.sh's generated .env).
pub const FFMPEG_BIN_DEFAULT: &str = "/opt/ffmpeg/ffmpeg";
pub const FFPROBE_BIN_DEFAULT: &str = "/opt/ffmpeg/ffprobe";
/// Compose profile that enables the ffmpeg overlay's `player` service when
/// PLAYER=1 (media-stack setup.sh exports the same value).
pub const FFMPEG_PLAYER_PROFILE: &str = "ffmpeg-player";
/// Shell flavor of the AniDeck (headless) profile, mirroring the setup's
/// `STACK=headless` chain: the events render is filtered for this stack.
/// Historical fallback only, used when the AniDeck profile omits
/// `stack_flavor`; every other profile declares its own.
pub const EVENTS_SHELL_FLAVOR: &str = "headless";
/// Historical AniDeck base fileset (overlays excluded), used only when
/// the AniDeck profile omits `compose_files`.
pub const ANIDECK_COMPOSE_BASE: [&str; 4] = [
    "docker-compose.yml",
    "docker-compose.headless.yml",
    "docker-compose.hub.yml",
    "docker-compose.anime.yml",
];
/// Historical AniDeck base nginx conf, used only when the AniDeck profile
/// omits `nginx_base`.
pub const ANIDECK_NGINX_BASE: &str = "nginx/nginx.conf";
/// Default executor-bootstrap bind source of the hub overlay
/// (`${HUB_EXECUTOR_BOOTSTRAP_DIR:-/var/lib/nervature/executor-bootstrap}`,
/// an absolute host path shared identity host==container). Pre-checked
/// as an existing directory before `up` — never created here and never
/// left for the daemon to create blindly.
pub const EXECUTOR_BOOTSTRAP_DEFAULT: &str = "/var/lib/nervature/executor-bootstrap";
/// Bind-source JSON files of the fileset that must exist as regular files
/// before `up` (`./proxy.json`, read by the hub proxy). Created with `{}`
/// when absent, mirroring the setup's copy of `scripts/proxy.json`.
pub const BIND_SOURCE_JSON_FILES: [&str; 1] = ["proxy.json"];
/// Fallback Transmission RPC whitelist when no default route/LAN address
/// can be proven (mirrors the setup's undetected-interface branch). Used
/// only when no per-run subnet was allocated (paths that do not bring a
/// Docker network up).
pub const WHITELIST_FALLBACK: &str = "127.0.0.1,::1,172.*";

/// One builtin provision action, parsed from a stage `action` name.
/// Unknown names are already rejected by `ProvisionSpec` validation; this
/// parse is the dispatch-time guard for stages that bypass the manifest.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum BuiltinAction {
    ProvisionStack,
    SyncStack,
    VerifyStack,
}

impl BuiltinAction {
    pub fn parse(name: &str) -> Result<Self> {
        let trimmed = name.trim();
        if !is_builtin_action(trimmed) {
            bail!(
                "unknown builtin action {trimmed:?} (catalog: {})",
                BUILTIN_ACTIONS.join(", ")
            );
        }
        Ok(match trimmed {
            "provision_stack" => BuiltinAction::ProvisionStack,
            "sync_stack" => BuiltinAction::SyncStack,
            _ => BuiltinAction::VerifyStack,
        })
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            BuiltinAction::ProvisionStack => "provision_stack",
            BuiltinAction::SyncStack => "sync_stack",
            BuiltinAction::VerifyStack => "verify_stack",
        }
    }
}

/// Decide whether a stage command declares a builtin action. Exact
/// catalog names dispatch to the engine; builtin-looking unknowns
/// (`provision_*`, `sync_*`, `verify_*` outside the catalog) are errors
/// raised before any transport call; everything else is legacy.
pub fn builtin_action_for_command(command: &str) -> Result<Option<BuiltinAction>> {
    let trimmed = command.trim();
    if let Ok(action) = BuiltinAction::parse(trimmed) {
        return Ok(Some(action));
    }
    if trimmed.starts_with("provision_")
        || trimmed.starts_with("sync_")
        || trimmed.starts_with("verify_")
    {
        bail!(
            "unknown builtin action {trimmed:?} (catalog: {})",
            BUILTIN_ACTIONS.join(", ")
        );
    }
    Ok(None)
}

/// Last 40 lines of stage output, secrets redacted. Redaction runs on the
/// sliced tail (line-based, so a secret cannot be split by the cut).
pub fn redact_tail(output: &str, redactions: &[String]) -> String {
    let lines: Vec<&str> = output.lines().collect();
    let start = lines.len().saturating_sub(40);
    redact_secrets(&lines[start..].join("\n"), redactions)
}

/// Persisted failure evidence for a run. Serialized to
/// `<run_root>/.provision-failure.json`; `tail` is always redacted.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct FailureSummary {
    pub run_id: i64,
    pub section: String,
    pub action: String,
    pub project_name: String,
    pub http_port: u16,
    pub alt_port: u16,
    pub tail: String,
}

impl FailureSummary {
    pub fn new(
        run_id: i64,
        section: &str,
        action: BuiltinAction,
        project_name: &str,
        http_port: u16,
        alt_port: u16,
        output: &str,
        redactions: &[String],
    ) -> Self {
        Self {
            run_id,
            section: section.to_string(),
            action: action.as_str().to_string(),
            project_name: project_name.to_string(),
            http_port,
            alt_port,
            tail: redact_tail(output, redactions),
        }
    }

    /// Write `<run_root>/.provision-failure.json`, returning its path.
    pub fn write_to(&self, run_root: &Path) -> Result<PathBuf> {
        std::fs::create_dir_all(run_root)
            .with_context(|| format!("creating run root {}", run_root.display()))?;
        let path = run_root.join(".provision-failure.json");
        let text = serde_json::to_string_pretty(self).context("serializing failure summary")?;
        std::fs::write(&path, text)
            .with_context(|| format!("writing failure summary {}", path.display()))?;
        Ok(path)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActionOutcome {
    pub code: Option<i32>,
    pub output: String,
    pub summary_path: Option<PathBuf>,
    /// TEL-1 structured container telemetry drained from the context
    /// collector by [`execute_builtin`]. Empty when nothing was
    /// observed; absence is never filled with invented values.
    pub telemetry: Vec<ContainerTelemetryEvent>,
}

/// Telemetry event kinds recorded by the provision act (TEL-1).
pub const TELEMETRY_KIND_HEALTHY: &str = "healthy";
pub const TELEMETRY_KIND_SNAPSHOT: &str = "snapshot";
pub const TELEMETRY_KIND_RECREATED: &str = "recreated";
pub const TELEMETRY_KIND_RESTARTED: &str = "restarted";

/// One observed container-telemetry fact (TEL-1): a healthy observation,
/// a point-in-time snapshot sweep entry, or a mutation the act itself
/// executed (proven by a before/after container-id or restart-count
/// diff). Absent observations stay explicit `None`s — a service without
/// a probe or inspect never gains a healthy instant or a start time.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ContainerTelemetryEvent {
    pub kind: String,
    pub source: String,
    pub service: String,
    pub container: String,
    pub container_id: Option<String>,
    pub before_container_id: Option<String>,
    pub before_restart_count: Option<i64>,
    pub healthy_at: Option<String>,
    pub started_at: Option<String>,
    pub restart_count: Option<i64>,
    pub running: Option<bool>,
    pub health_status: Option<String>,
    pub observed_at: String,
    pub networks: BTreeMap<String, NetworkSnapshot>,
}

fn telemetry_service_name(snapshot: &ContainerSnapshot) -> String {
    snapshot
        .service
        .clone()
        .filter(|service| !service.trim().is_empty())
        .unwrap_or_else(|| snapshot.name.clone())
}

impl ContainerTelemetryEvent {
    /// Build a sweep event from one snapshot at an explicit instant.
    pub fn from_snapshot(source: &str, snapshot: &ContainerSnapshot, observed_at: &str) -> Self {
        Self {
            kind: TELEMETRY_KIND_SNAPSHOT.to_string(),
            source: source.to_string(),
            service: telemetry_service_name(snapshot),
            container: snapshot.name.clone(),
            container_id: snapshot.container_id.clone(),
            before_container_id: None,
            before_restart_count: None,
            healthy_at: None,
            started_at: snapshot.started_at.clone(),
            restart_count: snapshot.restart_count,
            running: snapshot.running,
            health_status: snapshot.health_status.clone(),
            observed_at: observed_at.to_string(),
            networks: snapshot.networks.clone(),
        }
    }

    fn healthy(
        source: &str,
        service: &str,
        container: &str,
        healthy_at: String,
        snapshot: Option<&ContainerSnapshot>,
    ) -> Self {
        let (started_at, restart_count, running, health_status, container_id, networks) =
            match snapshot {
                Some(snapshot) => (
                    snapshot.started_at.clone(),
                    snapshot.restart_count,
                    snapshot.running,
                    snapshot.health_status.clone(),
                    snapshot.container_id.clone(),
                    snapshot.networks.clone(),
                ),
                None => (None, None, None, None, None, BTreeMap::new()),
            };
        Self {
            kind: TELEMETRY_KIND_HEALTHY.to_string(),
            source: source.to_string(),
            service: service.to_string(),
            container: container.to_string(),
            container_id,
            before_container_id: None,
            before_restart_count: None,
            healthy_at: Some(healthy_at.clone()),
            started_at,
            restart_count,
            running,
            health_status,
            observed_at: healthy_at,
            networks,
        }
    }

    fn mutation(
        kind: &str,
        source: &str,
        before: &ContainerSnapshot,
        after: &ContainerSnapshot,
        observed_at: String,
    ) -> Self {
        Self {
            kind: kind.to_string(),
            source: source.to_string(),
            service: telemetry_service_name(after),
            container: after.name.clone(),
            container_id: after.container_id.clone(),
            before_container_id: before.container_id.clone(),
            before_restart_count: before.restart_count,
            healthy_at: None,
            started_at: after.started_at.clone(),
            restart_count: after.restart_count,
            running: after.running,
            health_status: after.health_status.clone(),
            observed_at,
            networks: after.networks.clone(),
        }
    }

    /// Dedup identity (spec/24 D2): healthy collapses per observation
    /// instant, snapshots per observed instant (successive sweeps at
    /// distinct instants stay), mutations per before/after identity
    /// regardless of which site observed the same transition.
    fn dedup_key(&self) -> (String, String, String, String, String) {
        let (healthy_at, before_id, observed_at) = match self.kind.as_str() {
            TELEMETRY_KIND_HEALTHY => (
                self.healthy_at.clone().unwrap_or_default(),
                String::new(),
                String::new(),
            ),
            TELEMETRY_KIND_SNAPSHOT => (String::new(), String::new(), self.observed_at.clone()),
            _ => (
                String::new(),
                self.before_container_id.clone().unwrap_or_default(),
                String::new(),
            ),
        };
        (
            self.kind.clone(),
            self.service.clone(),
            self.container_id.clone().unwrap_or_default(),
            healthy_at,
            format!("{before_id}|{observed_at}"),
        )
    }
}

/// Append-only TEL-1 collector owned by the builtin context. Events are
/// recorded after any docker I/O (never snapshot/inspect under the lock)
/// and drained exactly once by the execution seam: into the outcome on
/// success, or by the pipelines seam on the error path.
#[derive(Debug, Default)]
pub struct TelemetryCollector {
    events: Vec<ContainerTelemetryEvent>,
}

impl TelemetryCollector {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn record(&mut self, event: ContainerTelemetryEvent) {
        let key = event.dedup_key();
        if !self
            .events
            .iter()
            .any(|existing| existing.dedup_key() == key)
        {
            self.events.push(event);
        }
    }

    pub fn record_snapshot(&mut self, source: &str, snapshot: &ContainerSnapshot) {
        let observed_at = telemetry_now();
        self.record(ContainerTelemetryEvent::from_snapshot(
            source,
            snapshot,
            &observed_at,
        ));
    }

    pub fn record_healthy(
        &mut self,
        source: &str,
        service: &str,
        container: &str,
        healthy_at: String,
        snapshot: Option<&ContainerSnapshot>,
    ) {
        self.record(ContainerTelemetryEvent::healthy(
            source, service, container, healthy_at, snapshot,
        ));
    }

    /// Emit one mutation event per service whose before/after identity
    /// proves an act-executed recreate (new container id) or restart
    /// (same id, higher restart count). Unmatched or unprovable pairs
    /// emit nothing.
    pub fn record_diff(
        &mut self,
        source: &str,
        before: &[ContainerSnapshot],
        after: &[ContainerSnapshot],
    ) {
        for after_snapshot in after {
            let Some(before_snapshot) = before
                .iter()
                .find(|candidate| snapshot_matches(candidate, after_snapshot))
            else {
                continue;
            };
            let (Some(before_id), Some(after_id)) = (
                before_snapshot.container_id.as_deref(),
                after_snapshot.container_id.as_deref(),
            ) else {
                continue;
            };
            if before_id != after_id {
                let event = ContainerTelemetryEvent::mutation(
                    TELEMETRY_KIND_RECREATED,
                    source,
                    before_snapshot,
                    after_snapshot,
                    telemetry_now(),
                );
                self.record(event);
            } else if matches!(
                (before_snapshot.restart_count, after_snapshot.restart_count),
                (Some(before_count), Some(after_count)) if after_count > before_count
            ) {
                let event = ContainerTelemetryEvent::mutation(
                    TELEMETRY_KIND_RESTARTED,
                    source,
                    before_snapshot,
                    after_snapshot,
                    telemetry_now(),
                );
                self.record(event);
            }
        }
    }

    pub fn events(&self) -> &[ContainerTelemetryEvent] {
        &self.events
    }

    pub fn drain(&mut self) -> Vec<ContainerTelemetryEvent> {
        std::mem::take(&mut self.events)
    }
}

fn snapshot_matches(a: &ContainerSnapshot, b: &ContainerSnapshot) -> bool {
    match (&a.service, &b.service) {
        (Some(left), Some(right)) if !left.trim().is_empty() && !right.trim().is_empty() => {
            left == right
        }
        _ => a.name == b.name,
    }
}

// ---------------------------------------------------------------------------
// Generic granular progress collector (FB-1). No product/service names here:
// acts declare their own plan and report real substep transitions.
// ---------------------------------------------------------------------------

/// One active substep shown to the operator. `timeout_secs` is present only
/// when the wait has a known ceiling (the real wait deadline of the act).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ProgressCurrent {
    pub name: String,
    pub waiting: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timeout_secs: Option<u64>,
}

/// Named failure of the active substep (or step), already redacted by the
/// persistence seam before it reaches storage/API.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ProgressFailure {
    pub substep: String,
    pub cause: String,
}

/// Structured progress snapshot persisted as JSON in `pipeline_steps.progress`
/// and exposed by `GET /pipeline-runs/{id}`. `percent` is integer division of
/// `completed * 100 / total` only when `total > 0`; derived from real observed
/// substep completions, never from elapsed time or polling.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ProgressSnapshot {
    pub total: usize,
    pub completed: usize,
    pub percent: Option<u32>,
    pub current: Option<ProgressCurrent>,
    pub last_completed: Option<String>,
    pub failed: Option<ProgressFailure>,
    pub done: bool,
}

/// Shared collector handle carried by [`BuiltinCtx`] (same pattern as
/// [`SharedTelemetry`]); the pipelines seam retains a clone so it can stream
/// live transitions and freeze the final snapshot on timeout/error.
pub type SharedProgress = Arc<Mutex<ProgressCollector>>;

/// Generic progress collector owned by the builtin context. Acts declare a
/// plan and emit real transitions through the methods below; the collector
/// only computes the contract shape and forwards snapshots to the optional
/// live sink (raw JSON — the sink applies the step's secret redaction).
#[derive(Debug, Default)]
pub struct ProgressCollector {
    plan: Vec<String>,
    declared: bool,
    completed_names: BTreeSet<String>,
    last_completed: Option<String>,
    current: Option<ProgressCurrent>,
    failed: Option<ProgressFailure>,
    sealed: bool,
    sink: Option<tokio::sync::mpsc::Sender<String>>,
}

impl ProgressCollector {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_sink(sender: tokio::sync::mpsc::Sender<String>) -> Self {
        Self {
            sink: Some(sender),
            ..Self::default()
        }
    }

    /// Declares the conditional plan for this act: exactly the substeps that
    /// will really execute. Re-declaring resets the tracked state.
    pub fn declare_plan(&mut self, substeps: Vec<String>) {
        if self.sealed {
            return;
        }
        self.plan = substeps;
        self.declared = true;
        self.completed_names.clear();
        self.last_completed = None;
        self.current = None;
        self.failed = None;
        self.emit();
    }

    /// Marks a non-waiting substep as active (completed/percent unchanged).
    pub fn start_substep(&mut self, name: &str) {
        if self.sealed || !self.declared || self.failed.is_some() {
            return;
        }
        self.current = Some(ProgressCurrent {
            name: name.to_string(),
            waiting: false,
            timeout_secs: None,
        });
        self.emit();
    }

    /// Marks the active substep as waiting with an optional named ceiling.
    /// Entering/leaving a wait only changes `current`, never completed/percent.
    pub fn enter_wait(&mut self, name: &str, timeout_secs: Option<u64>) {
        if self.sealed || !self.declared || self.failed.is_some() {
            return;
        }
        self.current = Some(ProgressCurrent {
            name: name.to_string(),
            waiting: true,
            timeout_secs,
        });
        self.emit();
    }

    /// Records a successfully observed completion of one planned substep.
    /// Unknown or duplicate completions are ignored (no invented progress).
    pub fn complete_substep(&mut self, name: &str) {
        if self.sealed || !self.declared || self.failed.is_some() {
            return;
        }
        if !self.plan.iter().any(|planned| planned == name) {
            return;
        }
        if !self.completed_names.insert(name.to_string()) {
            return;
        }
        self.last_completed = Some(name.to_string());
        self.current = None;
        self.emit();
    }

    /// Marks one named substep as failed with a named cause.
    pub fn fail_substep(&mut self, name: &str, cause: &str) {
        if self.sealed {
            return;
        }
        self.failed = Some(ProgressFailure {
            substep: name.to_string(),
            cause: cause.to_string(),
        });
        self.emit();
    }

    /// Marks the step failed, naming the active substep (or the next
    /// uncompleted planned one) when one is active; a failure after every
    /// planned substep finished (e.g. a post-step write) is named `"step"`,
    /// never blamed on `last_completed`.
    pub fn fail_step(&mut self, cause: &str) {
        if self.sealed || !self.declared || self.failed.is_some() {
            return;
        }
        let substep = self
            .current
            .as_ref()
            .map(|current| current.name.clone())
            .or_else(|| {
                self.plan
                    .iter()
                    .find(|name| !self.completed_names.contains(*name))
                    .cloned()
            })
            .unwrap_or_else(|| "step".to_string());
        self.failed = Some(ProgressFailure {
            substep,
            cause: cause.to_string(),
        });
        self.emit();
    }

    /// Freezes the collector and drops the live sink: a detached blocking
    /// task from a timed-out step can no longer mutate the persisted snapshot.
    pub fn seal(&mut self) {
        self.sealed = true;
        self.sink = None;
    }

    pub fn snapshot(&self) -> Option<ProgressSnapshot> {
        if !self.declared {
            return None;
        }
        let total = self.plan.len();
        let completed = self.completed_names.len();
        let percent = if total > 0 {
            Some((completed as u64 * 100 / total as u64) as u32)
        } else {
            None
        };
        let done = completed == total && self.failed.is_none();
        Some(ProgressSnapshot {
            total,
            completed,
            percent,
            current: if done { None } else { self.current.clone() },
            last_completed: self.last_completed.clone(),
            failed: self.failed.clone(),
            done,
        })
    }

    pub fn to_json(&self) -> Option<String> {
        self.snapshot()
            .and_then(|snapshot| serde_json::to_string(&snapshot).ok())
    }

    fn emit(&self) {
        if let (Some(sender), Some(json)) = (&self.sink, self.to_json()) {
            let _ = sender.try_send(json);
        }
    }
}

pub fn new_shared_progress() -> SharedProgress {
    Arc::new(Mutex::new(ProgressCollector::new()))
}

pub fn new_shared_progress_with_sink(sender: tokio::sync::mpsc::Sender<String>) -> SharedProgress {
    Arc::new(Mutex::new(ProgressCollector::with_sink(sender)))
}

fn lock_progress(ctx: &BuiltinCtx) -> MutexGuard<'_, ProgressCollector> {
    ctx.progress
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Shared collector handle carried by [`BuiltinCtx`]; the pipelines seam
/// mints it before the blocking closure and retains a clone so the
/// error path can drain what the act observed before failing.
pub type SharedTelemetry = Arc<Mutex<TelemetryCollector>>;

pub fn new_shared_telemetry() -> SharedTelemetry {
    Arc::new(Mutex::new(TelemetryCollector::new()))
}

fn lock_telemetry(ctx: &BuiltinCtx) -> MutexGuard<'_, TelemetryCollector> {
    ctx.telemetry
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn telemetry_now() -> String {
    chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}

/// Collect one project's snapshots through the health probe seam and
/// record them as sweep events. The docker I/O happens before the
/// collector lock is taken (spec/24 condition c); returns the collected
/// snapshots for before/after diffs by the caller.
fn sweep_project_telemetry(
    ctx: &BuiltinCtx,
    project: &str,
    source: &str,
) -> Vec<ContainerSnapshot> {
    let Some(probe) = ctx.service_health.as_deref() else {
        return Vec::new();
    };
    let snapshots = probe.project_snapshots(project);
    if !snapshots.is_empty() {
        let mut collector = lock_telemetry(ctx);
        for snapshot in &snapshots {
            collector.record_snapshot(source, snapshot);
        }
    }
    snapshots
}

fn record_diff_telemetry(
    ctx: &BuiltinCtx,
    source: &str,
    before: &[ContainerSnapshot],
    after: &[ContainerSnapshot],
) {
    lock_telemetry(ctx).record_diff(source, before, after);
}

fn snapshot_for(ctx: &BuiltinCtx, container: &str) -> Option<ContainerSnapshot> {
    ctx.service_health
        .as_deref()
        .and_then(|probe| probe.snapshot(container))
}

/// Everything a builtin execution needs. Built by the pipelines seam from
/// the run/stage context; the engine itself reads no globals. Profile
/// inputs that have no dedicated field yet (product, repo, VPN choice,
/// sync target) travel in `env`, the same map the seam already passes.
#[derive(Clone)]
pub struct BuiltinCtx {
    pub run_id: i64,
    pub project_name: String,
    pub workspace: RunWorkspace,
    pub transport: Arc<dyn ComposeTransport>,
    pub live: Option<LiveSink>,
    pub redactions: Vec<String>,
    pub http_port: u16,
    pub alt_port: u16,
    /// Caller-provided section labels (one per spec stage). Empty falls
    /// back to the per-action default scaffolding.
    pub sections: Vec<String>,
    /// Compose files relative to (or under) the workspace host root.
    /// Non-empty is an explicit caller override of the whole fileset
    /// (overlays included, as given); empty means "derive it from the
    /// profile with the engine's overlay rule".
    pub compose_files: Vec<PathBuf>,
    /// Declared profile selected by the seam for this run (manifest
    /// data: fileset base, events flavor, nginx base, anime flag).
    pub profile: Profile,
    pub env: BTreeMap<String, String>,
    /// Host ports another stack already published (via the Docker
    /// daemon); the allocator must skip them on top of local probes.
    pub published_ports: BTreeSet<u16>,
    /// Per-run media network subnet allocated before the plan from the
    /// Docker network list (`None` on paths that do not bring a network
    /// up, keeping the documented whitelist fallback).
    pub media_net_subnet: Option<CidrV4>,
    /// Real-stack inspector for verify (project container + published
    /// port). `None` falls back to the TCP prober.
    pub stack_inspector: Option<Arc<dyn StackInspector>>,
    /// Pre-`up` argv seam (events render, WARP registration). `None` uses
    /// the production [`SystemArgvRunner`]; tests inject a fake so no real
    /// `python3` runs.
    pub argv_runner: Option<Arc<dyn ArgvRunner>>,
    /// Manifest teardown policy; `None` never tears down.
    pub teardown: Option<TeardownPolicy>,
    /// Typed argv runner in the CLI sibling (production rebuild).
    pub sibling_runner: Option<Arc<dyn SiblingCommandRunner>>,
    /// Container health source for the production hub restart wait.
    pub service_health: Option<Arc<dyn ServiceHealthProbe>>,
    /// TEL-1 telemetry collector shared with the pipelines seam, which
    /// retains a clone to drain on the error path (spec/24 D1).
    pub telemetry: SharedTelemetry,
    /// FB-1 generic granular progress collector shared with the pipelines
    /// seam, which retains a clone to stream live transitions and freeze the
    /// final snapshot on timeout/error.
    pub progress: SharedProgress,
    /// Test seam: runs after the pre-rename gate of a promoted file and
    /// before its rename, so a test can simulate a concurrent actor moving
    /// the destination parent. `None` in production.
    pub before_rename: Option<Arc<dyn Fn(&Path) + Send + Sync>>,
}

/// The full default scaffolding every action runs through:
/// preflight → plan → act → verify. Callers that assemble a context from
/// the action alone use this instead of inventing their own labels.
pub fn default_sections(_action: BuiltinAction) -> Vec<String> {
    ["preflight", "plan", "act", "verify"]
        .iter()
        .map(|label| (*label).to_string())
        .collect()
}

fn section_labels(action: BuiltinAction, provided: &[String]) -> Vec<String> {
    if !provided.is_empty() {
        return provided.to_vec();
    }
    default_sections(action)
}

fn emit(ctx: &BuiltinCtx, parts: &mut Vec<String>, line: String) {
    if let Some(sink) = &ctx.live {
        let _ = sink.try_send(line.clone());
    }
    parts.push(line);
}

// ---------------------------------------------------------------------------
// AniDeck semantics (Task 6)
// ---------------------------------------------------------------------------

/// Output of one typed argv invocation: exit code plus captured streams.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArgvOutput {
    pub exit_code: i32,
    pub stdout: String,
    pub stderr: String,
}

/// Injectable argv runner (trait + production impl, argv never shell) to
/// any program: one program, its argv pieces, a working directory and an
/// env map. The pre-`up` artifacts (`events.json` render, WARP
/// registration) run through this seam so tests fake them without a real
/// `python3`.
pub trait ArgvRunner: Send + Sync {
    fn run(
        &self,
        program: &str,
        args: &[String],
        cwd: &Path,
        env: &BTreeMap<String, String>,
    ) -> Result<ArgvOutput>;
}

/// Production argv runner: `Command` argv in `cwd`, never a shell string.
/// A spawn failure is a named error naming the program.
pub struct SystemArgvRunner;

impl ArgvRunner for SystemArgvRunner {
    fn run(
        &self,
        program: &str,
        args: &[String],
        cwd: &Path,
        env: &BTreeMap<String, String>,
    ) -> Result<ArgvOutput> {
        let output = std::process::Command::new(program)
            .args(args)
            .current_dir(cwd)
            .envs(env.iter())
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .output()
            .with_context(|| {
                format!(
                    "spawning {program} in {} (is {program} installed and on PATH?)",
                    cwd.display()
                )
            })?;
        Ok(ArgvOutput {
            exit_code: output.status.code().unwrap_or(-1),
            stdout: String::from_utf8_lossy(&output.stdout).into_owned(),
            stderr: String::from_utf8_lossy(&output.stderr).into_owned(),
        })
    }
}

/// Whitelist prefix covering an allocated subnet: the first two octets of
/// its network address plus `.*` (`172.20.0.0/16` -> `172.20.*`), matching
/// the Transmission RPC whitelist wildcard syntax without broadening to
/// the generic `172.*`.
pub fn subnet_whitelist_prefix(subnet: &CidrV4) -> String {
    let octets = subnet.addr().octets();
    format!("{}.{}.*", octets[0], octets[1])
}

/// Pure whitelist derivation from `/proc/net/route` content plus the LAN
/// address. With an allocated per-run subnet, its prefix replaces the
/// generic `172.*` and the final list is
/// `127.0.0.1,::1,<subnet prefix>[,<LAN /24 prefix>]`; without one the
/// documented fallback keeps the historical `172.*` entry.
pub fn derive_whitelist_for_subnet(
    route_table: &str,
    lan_ip: Option<Ipv4Addr>,
    subnet: Option<&CidrV4>,
) -> String {
    let has_default_route = route_table.lines().any(|line| {
        let mut fields = line.split_whitespace();
        let _iface = fields.next();
        fields.next() == Some("00000000")
    });
    let lan_prefix = match (has_default_route, lan_ip) {
        (true, Some(ip)) => {
            let octets = ip.octets();
            Some(format!("{}.{}.{}.*", octets[0], octets[1], octets[2]))
        }
        _ => None,
    };
    match subnet {
        Some(subnet) => {
            let mut entries = vec![
                "127.0.0.1".to_string(),
                "::1".to_string(),
                subnet_whitelist_prefix(subnet),
            ];
            if let Some(lan) = lan_prefix {
                entries.push(lan);
            }
            entries.join(",")
        }
        None => match lan_prefix {
            Some(lan) => format!("127.0.0.1,::1,172.*,{lan}"),
            None => WHITELIST_FALLBACK.to_string(),
        },
    }
}

/// Whitelist derivation without an allocated subnet (legacy paths that do
/// not bring a Docker network up): keeps the historical `172.*` entry.
pub fn derive_whitelist(route_table: &str, lan_ip: Option<Ipv4Addr>) -> String {
    derive_whitelist_for_subnet(route_table, lan_ip, None)
}

/// Whitelist for this run: explicit `WHITELIST` env override wins;
/// otherwise derive from `/proc/net/route`, the UDP-probed LAN address
/// (no `ip` binary assumed) and the per-run allocated subnet when present.
fn whitelist_for(ctx: &BuiltinCtx) -> String {
    if let Some(override_value) = ctx
        .env
        .get("WHITELIST")
        .map(|value| value.trim())
        .filter(|value| !value.is_empty())
    {
        return override_value.to_string();
    }
    let route_table = std::fs::read_to_string("/proc/net/route").unwrap_or_default();
    let lan_ip = UdpSocket::bind("0.0.0.0:0")
        .and_then(|socket| {
            socket.connect("1.1.1.1:80")?;
            socket.local_addr()
        })
        .ok()
        .and_then(|addr| match addr.ip() {
            std::net::IpAddr::V4(ip) => Some(ip),
            _ => None,
        });
    derive_whitelist_for_subnet(&route_table, lan_ip, ctx.media_net_subnet.as_ref())
}

/// Overlay rule shared by every profile: the declared base list, the two
/// gluetun VPN overlays when the VPN is enabled, and
/// `docker-compose.nginx-conf.yml` always last (the setup appends it
/// unconditionally, last).
pub fn compose_fileset(base: &[PathBuf], vpn_enabled: bool) -> Vec<PathBuf> {
    let mut files = base.to_vec();
    if vpn_enabled {
        files.push(PathBuf::from("docker-compose.vpn-gluetun.yml"));
        files.push(PathBuf::from("docker-compose.vpn-netns.yml"));
    }
    files.push(PathBuf::from("docker-compose.nginx-conf.yml"));
    files
}

/// The AniDeck compose fileset, mirroring the setup's flavor chain for
/// the headless AniDeck profile: base is the media-stack compose, the
/// headless overlay parks plex/jellyfin/sonarr/seerr behind `media`
/// profile, hub and anime overlays follow, the gluetun VPN overlays join
/// when the VPN is enabled, and `docker-compose.nginx-conf.yml` is always
/// the last overlay.
pub fn anideck_compose_files(vpn_enabled: bool) -> Vec<PathBuf> {
    let base: Vec<PathBuf> = ANIDECK_COMPOSE_BASE.iter().map(PathBuf::from).collect();
    compose_fileset(&base, vpn_enabled)
}

/// Resolve the execution data of the selected profile. The AniDeck
/// profile keeps its historical values per absent field; any other
/// product must declare all three, otherwise execution refuses by name.
fn resolve_profile_execution(product: Product, profile: &Profile) -> Result<ProfileExecution> {
    let anideck_fallback = product == Product::Anideck;
    let compose_files = if !profile.compose_files.is_empty() {
        profile.compose_files.clone()
    } else if anideck_fallback {
        ANIDECK_COMPOSE_BASE.iter().map(PathBuf::from).collect()
    } else {
        bail!(
            "profile incomplete in manifest: {} declares no compose_files",
            product.as_str()
        );
    };
    let stack_flavor = match profile
        .stack_flavor
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
    {
        Some(flavor) => flavor.to_string(),
        None if anideck_fallback => EVENTS_SHELL_FLAVOR.to_string(),
        None => bail!(
            "profile incomplete in manifest: {} declares no stack_flavor",
            product.as_str()
        ),
    };
    let nginx_base = match profile
        .nginx_base
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
    {
        Some(base) => PathBuf::from(base),
        None if anideck_fallback => PathBuf::from(ANIDECK_NGINX_BASE),
        None => bail!(
            "profile incomplete in manifest: {} declares no nginx_base",
            product.as_str()
        ),
    };
    Ok(ProfileExecution {
        compose_files,
        conditional_compose_files: profile.conditional_compose_files.clone(),
        stack_flavor,
        nginx_base,
        anime: profile.anime,
        // The published app image is manifest data, never derived. The
        // requirement is enforced where the anime block is written
        // (`build_anideck_env`), after a context override is considered.
        image: profile
            .image
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_string),
        access_label: profile
            .access_label
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_string),
    })
}

/// Resolved execution plan (pure apart from the whitelist input). The
/// product and its manifest-declared execution data travel here so every
/// act/verify path reads the same profile decision.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AniDeckPlan {
    pub project_name: String,
    pub http_port: u16,
    pub alt_port: u16,
    pub compose_files: Vec<PathBuf>,
    pub vpn_enabled: bool,
    pub vpn_conf: String,
    pub whitelist: String,
    pub product: Product,
    pub execution: ProfileExecution,
}

impl AniDeckPlan {
    pub fn anime(&self) -> bool {
        self.execution.anime
    }

    pub fn stack_flavor(&self) -> &str {
        &self.execution.stack_flavor
    }

    pub fn nginx_base(&self) -> &Path {
        &self.execution.nginx_base
    }

    /// Published app image declared by the profile (`None` means only an
    /// explicit context override can supply it; see `build_anideck_env`).
    pub fn image(&self) -> Option<&str> {
        self.execution.image.as_deref()
    }

    /// Operator-facing LAN label declared by the profile (see
    /// `resolve_access_base` for how it shapes SONARR_BASE/verify URLs).
    pub fn access_label(&self) -> Option<&str> {
        self.execution.access_label.as_deref()
    }
}

/// Resolved access base for operator-facing URLs (single owner for the
/// `.env` SONARR_BASE and the verify lines/probes).
///
/// Precedence: explicit `SONARR_BASE` override (ctx/input, then a custom
/// `.env` value) > `<profile.access_label>.<LAN_DOMAIN>` > loopback
/// `127.0.0.1`. A LAN base is probed through `127.0.0.1:<port>` with the
/// LAN name in the `Host` header (nginx routes by server_name); the
/// displayed URL stays the resolved LAN URL.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AccessBase {
    override_url: Option<String>,
    host: String,
    lan: bool,
}

impl AccessBase {
    /// Authority host without scheme/port (`<label>.<lan>` or `127.0.0.1`).
    pub fn host(&self) -> &str {
        &self.host
    }

    pub fn is_lan(&self) -> bool {
        self.lan
    }

    /// Base URL without trailing slash: explicit override verbatim, else
    /// `http://<host>:<port>`. Used for the generated `SONARR_BASE`.
    pub fn base_url(&self, port: u16) -> String {
        match &self.override_url {
            Some(url) => url.clone(),
            None => format!("http://{}:{port}", self.host),
        }
    }

    /// URL displayed as `ok <url>` and handed to the prober: explicit
    /// override verbatim, else `http://<host>:<port>/`.
    pub fn verify_url(&self, port: u16) -> String {
        match &self.override_url {
            Some(url) => url.clone(),
            None => format!("http://{}:{port}/", self.host),
        }
    }

    /// TCP dial host for probing: LAN bases dial loopback while keeping
    /// the resolved host in the `Host` header; other bases dial the URL.
    pub fn connect_host(&self) -> Option<&'static str> {
        if self.lan {
            Some("127.0.0.1")
        } else {
            None
        }
    }
}

fn url_host(url: &str) -> Option<String> {
    let rest = url.trim().strip_prefix("http://")?;
    let authority = rest.split('/').next().unwrap_or(rest);
    let (host, _) = authority.rsplit_once(':').unwrap_or((authority, ""));
    (!host.is_empty()).then(|| host.to_string())
}

fn url_port(url: &str) -> Option<u16> {
    let rest = url.trim().strip_prefix("http://")?;
    let authority = rest.split('/').next().unwrap_or(rest);
    authority.rsplit_once(':')?.1.parse().ok()
}

/// Single owner of access URL resolution (see [`AccessBase`]).
pub fn resolve_access_base(
    ctx: &BuiltinCtx,
    values: &BTreeMap<String, String>,
) -> Result<AccessBase> {
    let execution = execution_profile(ctx)?;
    let lan_domain = env_value(ctx, &["EVENT_HUB_INPUT_LAN_DOMAIN", "LAN_DOMAIN"]);
    let lan_host = match (execution.access_label.as_deref(), lan_domain) {
        (Some(label), Some(domain)) => Some(format!("{label}.{domain}")),
        _ => None,
    };

    let ctx_override = env_value(ctx, &["SONARR_BASE"]).map(str::to_string);
    let env_override = values
        .get("SONARR_BASE")
        .map(|value| value.trim())
        .filter(|value| !value.is_empty())
        .map(str::to_string);

    let (override_url, host, lan) = if let Some(url) = ctx_override {
        let host = url_host(&url).unwrap_or_else(|| "127.0.0.1".to_string());
        let lan = lan_host.as_deref() == Some(host.as_str());
        (Some(url), host, lan)
    } else if let Some(url) = env_override {
        let host = url_host(&url).unwrap_or_else(|| "127.0.0.1".to_string());
        if lan_host.as_deref() == Some(host.as_str()) {
            // The generated LAN SONARR_BASE is not an override; keep the
            // loopback + Host-header probe for it.
            (None, host, true)
        } else if host == "127.0.0.1" && lan_host.is_some() {
            // Stale loopback from an older run: current profile resolution wins.
            let host = lan_host.expect("checked is_some");
            (None, host, true)
        } else if host == "127.0.0.1"
            && values
                .get("NGINX_ALT_PORT")
                .and_then(|value| value.trim().parse::<u16>().ok())
                .is_some_and(|alt_port| url_port(&url) != Some(alt_port))
        {
            // Stale loopback from a previous allocation (preserved in the
            // destination .env across updates): the .env NGINX_* ports
            // of THIS run are authoritative, so verify_url derives both
            // lines from them instead of returning the override verbatim.
            (None, "127.0.0.1".to_string(), false)
        } else {
            (Some(url), host, false)
        }
    } else if let Some(host) = lan_host {
        (None, host, true)
    } else {
        (None, "127.0.0.1".to_string(), false)
    };

    Ok(AccessBase {
        override_url,
        host,
        lan,
    })
}

fn env_value<'a>(ctx: &'a BuiltinCtx, keys: &[&str]) -> Option<&'a str> {
    keys.iter().find_map(|key| {
        ctx.env
            .get(*key)
            .map(|value| value.trim())
            .filter(|value| !value.is_empty())
    })
}

/// The product this execution targets. Precedence mirrors the pipeline
/// setup: the pipeline input form `EVENT_HUB_INPUT_PRODUCT` wins over the
/// direct `PRODUCT` (and over the lowercase manifest spelling); the
/// canonical manifest default is `anideck`. The seam resolves the same
/// precedence into [`Profile`], so the declaration and the name agree.
fn requested_product(ctx: &BuiltinCtx) -> String {
    // The legacy pipeline input name is STACK; it resolves after the
    // canonical PRODUCT keys (which, in EVENT_HUB_INPUT_* form, win).
    env_value(
        ctx,
        &[
            "EVENT_HUB_INPUT_PRODUCT",
            "PRODUCT",
            "product",
            "EVENT_HUB_INPUT_STACK",
            "STACK",
            "stack",
        ],
    )
    .unwrap_or("anideck")
    .to_ascii_lowercase()
}

/// Resolve the execution data of this context's profile. Single entry
/// used by every builtin action: the product name must be known and its
/// declared triple complete (the AniDeck historical fallback included).
/// Called before any side effect, so an incomplete profile never creates
/// a workspace, writes a file or reaches a transport.
fn execution_profile(ctx: &BuiltinCtx) -> Result<ProfileExecution> {
    let product = Product::parse_name(&requested_product(ctx))?;
    resolve_profile_execution(product, &ctx.profile)
}

/// VPN choice from the env, shared by the plan and the pre-`down` paths.
/// Opt-in: absent means no VPN step at all; `gluetun` only when declared.
fn resolve_vpn_enabled(ctx: &BuiltinCtx) -> Result<bool> {
    let vpn_setting = env_value(ctx, &["EVENT_HUB_INPUT_VPN", "VPN"])
        .unwrap_or("none")
        .to_ascii_lowercase();
    match vpn_setting.as_str() {
        "gluetun" => Ok(true),
        "none" => Ok(false),
        other => bail!("VPN must be gluetun or none (got {other:?})"),
    }
}

/// Single owner of the effective fileset: an explicit caller override is
/// the full list as given; otherwise the resolved profile base plus the
/// engine's overlay rule (vpn overlays when enabled, nginx-conf last).
/// Provision, verify, sync and teardown all resolve through here, so the
/// AniDeck historical fallback applies to every action instead of only to
/// the plan.
fn resolved_compose_files(ctx: &BuiltinCtx, vpn_enabled: bool) -> Result<Vec<PathBuf>> {
    let mut files = if !ctx.compose_files.is_empty() {
        ctx.compose_files.clone()
    } else {
        let execution = execution_profile(ctx)?;
        compose_fileset(&execution.compose_files, vpn_enabled)
    };
    // Conditional overlays declared on the profile (manifest data): each
    // joins only when its named declared input equals the declared value.
    // A caller override is the full list as given, so nothing is appended.
    if ctx.compose_files.is_empty() {
        let execution = execution_profile(ctx)?;
        let mut conditional: Vec<PathBuf> = Vec::new();
        for entry in &execution.conditional_compose_files {
            let declared_key = format!("EVENT_HUB_INPUT_{}", entry.input);
            let hit = env_value(ctx, &[declared_key.as_str(), entry.input.as_str()])
                .map(|value| value == entry.equals)
                .unwrap_or(false);
            if hit {
                if entry.file.is_absolute()
                    || entry
                        .file
                        .components()
                        .any(|c| matches!(c, std::path::Component::ParentDir))
                {
                    bail!(
                        "conditional compose file {} must be a workspace-relative path without '..'",
                        entry.file.display()
                    );
                }
                if !ctx.workspace.host_root.join(&entry.file).is_file() {
                    bail!(
                        "conditional compose file {} not found in workspace {} (declared via {}={})",
                        entry.file.display(),
                        ctx.workspace.host_root.display(),
                        entry.input,
                        entry.equals
                    );
                }
                conditional.push(entry.file.clone());
            }
        }
        if !conditional.is_empty() {
            let nginx_conf = PathBuf::from("docker-compose.nginx-conf.yml");
            let insert_at = if files.last() == Some(&nginx_conf) {
                files.len() - 1
            } else {
                files.len()
            };
            for (offset, file) in conditional.into_iter().enumerate() {
                files.insert(insert_at + offset, file);
            }
        }
    }
    // Declared extra overlays (consumer-named, comma-separated): appended
    // before the nginx-conf overlay when the workspace clone carries the
    // files; a missing file is a named refusal here, before any compose
    // invocation, instead of a compose error downstream.
    if let Some(extras_raw) =
        env_value(ctx, &["EVENT_HUB_INPUT_EXTRA_COMPOSE_FILES", "EXTRA_COMPOSE_FILES"])
    {
        let extras: Vec<PathBuf> = extras_raw
            .split(',')
            .map(str::trim)
            .filter(|name| !name.is_empty())
            .map(PathBuf::from)
            .collect();
        for extra in &extras {
            if extra.is_absolute()
                || extra
                    .components()
                    .any(|c| matches!(c, std::path::Component::ParentDir))
            {
                bail!(
                    "extra compose file {} must be a workspace-relative path without '..'",
                    extra.display()
                );
            }
            if !ctx.workspace.host_root.join(extra).is_file() {
                bail!(
                    "extra compose file {} not found in workspace {} (declared via EXTRA_COMPOSE_FILES)",
                    extra.display(),
                    ctx.workspace.host_root.display()
                );
            }
        }
        let nginx_conf = PathBuf::from("docker-compose.nginx-conf.yml");
        let insert_at = if files.last() == Some(&nginx_conf) {
            files.len() - 1
        } else {
            files.len()
        };
        for (offset, extra) in extras.into_iter().enumerate() {
            files.insert(insert_at + offset, extra);
        }
    }
    Ok(files)
}

/// Build the plan from the context. Ports come from the seam's
/// allocation when present; zero ports are allocated here against the
/// canonical preferences (80 / 32560, next-free via the allocator). The
/// profile execution data is resolved before anything else, so an
/// incomplete profile refuses before any side effect.
pub fn plan_anideck(ctx: &BuiltinCtx, whitelist: String) -> Result<AniDeckPlan> {
    let execution = execution_profile(ctx)?;
    let product = Product::parse_name(&requested_product(ctx))?;
    // Ports another stack already published (per the Docker daemon) are
    // taken from the start, on top of the local bind probes.
    let mut allocator = PortAllocator::with_taken(ctx.published_ports.clone());
    let http_port = if ctx.http_port != 0 {
        let _ = allocator.taken.insert(ctx.http_port);
        ctx.http_port
    } else {
        allocator.allocate(80)?
    };
    let alt_port = if ctx.alt_port != 0 {
        if ctx.alt_port == http_port {
            bail!("http and alt ports must be distinct, both are {http_port}");
        }
        ctx.alt_port
    } else {
        allocator.allocate(32560)?
    };

    let vpn_enabled = resolve_vpn_enabled(ctx)?;
    let vpn_conf = env_value(ctx, &["EVENT_HUB_INPUT_VPN_CONF", "VPN_CONF"])
        .unwrap_or(VPN_CONF_DEFAULT)
        .to_string();

    // Filled by the same resolver verify/sync/teardown use, so the plan can
    // never diverge from the fileset the later stages operate on.
    let compose_files = resolved_compose_files(ctx, vpn_enabled)?;

    Ok(AniDeckPlan {
        project_name: ctx.project_name.clone(),
        http_port,
        alt_port,
        compose_files,
        vpn_enabled,
        vpn_conf,
        whitelist,
        product,
        execution,
    })
}

/// Build the structured `.env` values for a run. Optional values are
/// omitted when absent (never written unbound). The anime block is only
/// written for profiles that run the anime stack; the Plex claim token is
/// written as `PLEX_TOKEN` only for the Plex profile. Keys are returned
/// in a `BTreeMap`, so rendering is ordered.
pub fn build_anideck_env(ctx: &BuiltinCtx, plan: &AniDeckPlan) -> Result<BTreeMap<String, String>> {
    let mut values: BTreeMap<String, String> = BTreeMap::new();
    values.insert(
        "COMPOSE_PROJECT_NAME".to_string(),
        plan.project_name.clone(),
    );
    values.insert("NGINX_HTTP_PORT".to_string(), plan.http_port.to_string());
    values.insert("NGINX_ALT_PORT".to_string(), plan.alt_port.to_string());
    // SONARR_BASE: single owner `resolve_access_base` (explicit context
    // override > profile access_label + LAN domain > loopback).
    let access = resolve_access_base(ctx, &values)?;
    values.insert("SONARR_BASE".to_string(), access.base_url(plan.alt_port));
    let mut insert = |key: &str, value: String| {
        values.insert(key.to_string(), value);
    };
    insert(
        "TRANSMISSION_HOST",
        env_value(ctx, &["TRANSMISSION_HOST"])
            .map(str::to_string)
            .unwrap_or_else(|| {
                if plan.vpn_enabled {
                    "vpn".to_string()
                } else {
                    "transmission".to_string()
                }
            }),
    );
    insert(
        "TRANSMISSION_URL",
        env_value(ctx, &["TRANSMISSION_URL"])
            .map(str::to_string)
            .unwrap_or_else(|| {
                if plan.vpn_enabled {
                    "http://vpn:9091/transmission/rpc".to_string()
                } else {
                    "http://transmission:9091/transmission/rpc".to_string()
                }
            }),
    );
    insert("WHITELIST", plan.whitelist.clone());
    if let Some(subnet) = &ctx.media_net_subnet {
        insert("MEDIA_NET_SUBNET", subnet.to_string());
    }
    // The anime block is the AniDeck profile contract: it must not be
    // written for plex/jellyfin (their filesets carry no anime stack, and
    // ANIME=1 would stage services that do not exist there).
    if plan.anime() {
        let import_mode = env_value(ctx, &["ANIME_IMPORT_MODE"]).unwrap_or("copy");
        if !matches!(import_mode, "copy" | "hardlink" | "auto") {
            bail!("ANIME_IMPORT_MODE must be copy, hardlink or auto (got {import_mode:?})");
        }
        insert("ANIME", "1".to_string());
        // Published image precedence (single owner: this resolver):
        // explicit context override (`EVENT_HUB_INPUT_ANIME_IMAGE` from the
        // stage inputs, then the direct `ANIME_IMAGE`) > profile `image`
        // declaration > named refusal. There is no local build fallback:
        // the engine never clones or builds an app image inside the run.
        let image = env_value(ctx, &["EVENT_HUB_INPUT_ANIME_IMAGE", "ANIME_IMAGE"])
            .map(str::to_string)
            .or_else(|| plan.image().map(str::to_string))
            .ok_or_else(|| {
                anyhow!(
                    "profile {} requires an image: declare `image` in the manifest or set ANIME_IMAGE",
                    plan.product.as_str()
                )
            })?;
        insert("ANIME_IMAGE", image);
        insert(
            "ANIME_DATA",
            env_value(ctx, &["ANIME_DATA"])
                .unwrap_or("./anime-data")
                .to_string(),
        );
        insert("ANIME_IMPORT_MODE", import_mode.to_string());
        if let Some(indexers) = env_value(ctx, &["ANIME_INDEXERS"]) {
            insert("ANIME_INDEXERS", indexers.to_string());
        }
        // Declared PLAYER input (seam EVENT_HUB_INPUT_* first, then the
        // bare spelling for direct callers): when present it must reach
        // the generated `.env` so compose can derive the player resource
        // from it; absent, no key is written and behavior is unchanged.
        if let Some(player) = env_value(ctx, &["EVENT_HUB_INPUT_PLAYER", "PLAYER"]) {
            if !matches!(player, "0" | "1") {
                bail!("PLAYER must be 0 or 1 (got {player:?})");
            }
            insert("PLAYER", player.to_string());
            if player == "1" {
                if let Some(token) = env_value(ctx, &["PLAYER_TOKEN"]) {
                    insert("PLAYER_TOKEN", token.to_string());
                }
                // The ffmpeg overlay defines the player service behind
                // `profiles: [ffmpeg-player]`; compose skips it unless the
                // profile is enabled. setup.sh exports the same values.
                insert("COMPOSE_PROFILES", FFMPEG_PLAYER_PROFILE.to_string());
                insert("FFMPEG_BIN", FFMPEG_BIN_DEFAULT.to_string());
                insert("FFPROBE_BIN", FFPROBE_BIN_DEFAULT.to_string());
            }
        }
    }
    // The Plex claim token lands only in the run `.env` (compose reads it
    // from the project directory); no plan, output, summary, argv or
    // compose process env carries it. The execution adds its value to the
    // redactions, so a stray echo is masked too.
    if plan.product == Product::Plex {
        // The seam carries declared inputs as EVENT_HUB_INPUT_*; the bare
        // spellings stay accepted for direct callers.
        let claim = env_value(
            ctx,
            &["EVENT_HUB_INPUT_PLEX_CLAIM", "PLEX_CLAIM", "plex_claim"],
        )
        .ok_or_else(|| anyhow!("plex_claim is required when product is plex"))?;
        insert("PLEX_TOKEN", claim.to_string());
    }
    insert(
        "COMPOSE_FILE",
        plan.compose_files
            .iter()
            .map(|file| file.to_string_lossy().into_owned())
            .collect::<Vec<_>>()
            .join(":"),
    );
    // Custom bind paths are written resolved so compose interpolates the
    // exact paths `ensure_bind_sources` prepared — never divergent. With
    // no customization both keys stay absent and the compose defaults
    // (`./hub-data`, the bootstrap default path) apply unchanged.
    if let Some(hub_data) = env_value(ctx, &["EVENT_HUB_INPUT_HUB_DATA", "HUB_DATA"]) {
        insert("HUB_DATA", hub_data.to_string());
    }
    if let Some(bootstrap_dir) = env_value(
        ctx,
        &[
            "EVENT_HUB_INPUT_HUB_EXECUTOR_BOOTSTRAP_DIR",
            "HUB_EXECUTOR_BOOTSTRAP_DIR",
        ],
    ) {
        insert("HUB_EXECUTOR_BOOTSTRAP_DIR", bootstrap_dir.to_string());
    }
    insert(
        "HUB_EXECUTOR_NETWORK",
        format!("{}_media_net", plan.project_name),
    );
    // The hub compose forwards HUB_SCRIPTS_DIR to the executor scripts mount
    // (docker-compose.hub.yml: HUB_EXECUTOR_SCRIPTS=${HUB_SCRIPTS_DIR:-});
    // without it the executor image ships no commands. The path must be an
    // absolute host path (the Docker daemon resolves the bind mount, not the
    // hub container), same rule as setup.sh. A missing scripts dir is a named
    // refusal before `.env`/`up`: never bring a stack up without commands.
    let scripts_dir = ctx.workspace.host_root.join(SYNC_REPO_SCRIPTS);
    if !scripts_dir.is_dir() {
        bail!(
            "provision_stack requires the executor scripts directory {} at the run root; refusing to write .env or bring the stack up without scripts",
            scripts_dir.display()
        );
    }
    let scripts_dir_abs = if scripts_dir.is_absolute() {
        normalize_lexical(&scripts_dir)
    } else {
        normalize_lexical(&std::env::current_dir()?.join(&scripts_dir))
    };
    insert(
        "HUB_SCRIPTS_DIR",
        scripts_dir_abs.to_string_lossy().into_owned(),
    );
    insert("NAME_PREFIX", format!("{}-", plan.project_name));
    insert(
        "VPN",
        if plan.vpn_enabled {
            "gluetun".to_string()
        } else {
            "none".to_string()
        },
    );
    insert("VPN_CONF", plan.vpn_conf.clone());
    // MEDIA_DIR is always written resolved (pipeline input wins, then the
    // direct env, then the run-local media dir), and DOWNLOAD_DIR derives
    // from it unless explicitly provided — never conditional on whatever
    // happened to be in the context.
    let media_dir = env_value(ctx, &["EVENT_HUB_INPUT_MEDIA_DIR", "MEDIA_DIR"])
        .map(PathBuf::from)
        .unwrap_or_else(|| ctx.workspace.host_root.join("media"));
    insert("MEDIA_DIR", media_dir.to_string_lossy().into_owned());
    let download_dir = env_value(ctx, &["EVENT_HUB_INPUT_DOWNLOAD_DIR", "DOWNLOAD_DIR"])
        .map(str::to_string)
        .unwrap_or_else(|| media_dir.join("downloads").to_string_lossy().into_owned());
    insert("DOWNLOAD_DIR", download_dir);
    if let Some(lan_domain) = env_value(ctx, &["LAN_DOMAIN"]) {
        insert("LAN_DOMAIN", lan_domain.to_string());
    }
    if let Some(wg_mock_dir) =
        env_value(ctx, &["EVENT_HUB_INPUT_WG_MOCK_DIR", "WG_MOCK_DIR"])
    {
        insert("WG_MOCK_DIR", wg_mock_dir.to_string());
    }
    for key in ["PUID", "PGID", "TZ"] {
        if let Some(value) = env_value(ctx, &[key]) {
            insert(key, value.to_string());
        }
    }
    Ok(values)
}

/// Write the run `.env` as structured data: `KEY=VALUE` lines from the
/// ordered map, written to a tmp file and renamed into place (atomic on
/// POSIX). Values containing newlines are refused, keys must be plain.
pub fn write_run_env(run_root: &Path, values: &BTreeMap<String, String>) -> Result<PathBuf> {
    let mut rendered = String::new();
    for (key, value) in values {
        if key.is_empty() || key.contains('=') || key.contains('\n') {
            bail!("invalid .env key {key:?}");
        }
        if value.contains('\n') || value.contains('\r') {
            bail!(".env value for {key} contains a newline");
        }
        rendered.push_str(&format!("{key}={value}\n"));
    }
    std::fs::create_dir_all(run_root)
        .with_context(|| format!("creating run root {}", run_root.display()))?;
    let tmp = run_root.join(".env.tmp");
    let dest = run_root.join(".env");
    std::fs::write(&tmp, rendered)
        .with_context(|| format!("writing temporary env file {}", tmp.display()))?;
    std::fs::rename(&tmp, &dest)
        .with_context(|| format!("renaming {} into {}", tmp.display(), dest.display()))?;
    Ok(dest)
}

/// Parse a generated `.env` back into an ordered map (comments and blank
/// lines skipped; later keys win, matching shell sourcing order).
pub fn read_run_env(path: &Path) -> Result<BTreeMap<String, String>> {
    let text = std::fs::read_to_string(path)
        .with_context(|| format!("reading generated env file {}", path.display()))?;
    let mut values = BTreeMap::new();
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        if let Some((key, value)) = line.split_once('=') {
            values.insert(key.trim().to_string(), value.trim().to_string());
        }
    }
    Ok(values)
}

/// Health probe seam for `VerifyStack` (injectable in tests).
pub trait HealthProber: Send + Sync {
    fn healthy(&self, url: &str) -> bool;

    /// Probe `url`; when `connect_host` is set (LAN base resolved by
    /// `resolve_access_base`), dial that host on the URL's port while
    /// keeping the URL host in the `Host` header. The default delegates
    /// to `healthy(url)`.
    fn probe_url(&self, url: &str, connect_host: Option<&str>) -> bool {
        let _ = connect_host;
        self.healthy(url)
    }
}

/// Production prober: plain HTTP/1.0 GET over a TCP socket with timeouts,
/// succeeding on a 200 response line. No `curl` binary assumed.
#[derive(Debug, Clone)]
pub struct TcpHealthProber {
    pub timeout: Duration,
}

impl Default for TcpHealthProber {
    fn default() -> Self {
        Self {
            timeout: Duration::from_secs(5),
        }
    }
}

impl HealthProber for TcpHealthProber {
    fn healthy(&self, url: &str) -> bool {
        probe_http(url, None, self.timeout).unwrap_or(false)
    }

    fn probe_url(&self, url: &str, connect_host: Option<&str>) -> bool {
        probe_http(url, connect_host, self.timeout).unwrap_or(false)
    }
}

fn probe_http(url: &str, connect_host: Option<&str>, timeout: Duration) -> Result<bool> {
    let rest = url
        .strip_prefix("http://")
        .ok_or_else(|| anyhow!("only http:// health URLs are supported: {url}"))?;
    let (authority, path) = match rest.find('/') {
        Some(index) => (&rest[..index], &rest[index..]),
        None => (rest, "/"),
    };
    let (host, port) = match authority.rsplit_once(':') {
        Some((host, port)) => (
            host,
            port.parse::<u16>()
                .with_context(|| format!("invalid port in health URL {url}"))?,
        ),
        None => (authority, 80),
    };
    let connect_authority = match connect_host {
        Some(connect) => format!("{connect}:{port}"),
        None => authority.to_string(),
    };
    let addr = connect_authority
        .to_socket_addrs()?
        .next()
        .ok_or_else(|| anyhow!("cannot resolve health endpoint {url}"))?;
    let mut stream = TcpStream::connect_timeout(&addr, timeout)?;
    stream.set_read_timeout(Some(timeout))?;
    stream.set_write_timeout(Some(timeout))?;
    let request = format!("GET {path} HTTP/1.0\r\nHost: {host}\r\nConnection: close\r\n\r\n");
    stream.write_all(request.as_bytes())?;
    let mut response = [0u8; 256];
    let read = stream.read(&mut response)?;
    let text = String::from_utf8_lossy(&response[..read]);
    Ok(text.starts_with("HTTP/") && text.contains(" 200 "))
}

/// `VerifyStack` semantics over an injected health source: read
/// project/ports from the generated `.env` (never fixed defaults), check
/// both published ports through `check(project, port)`, and persist a
/// failure summary on any unhealthy endpoint. A missing/unreadable
/// `.env` is a named error before probing.
type VerifyCheck<'a> = dyn Fn(&str, u16, &str, Option<&str>) -> bool + 'a;

fn verify_impl(ctx: &BuiltinCtx, check: &VerifyCheck<'_>) -> Result<ActionOutcome> {
    // A production environment verifies against the destination stack's
    // own `.env` (the merged one the sync promoted, with the ports the
    // destination actually publishes); a local run keeps reading the
    // generated run `.env` exactly as before.
    let (env_path, production) = match resolve_sync_target(ctx)? {
        SyncTarget::Production(stack_dir) => (stack_dir.join(".env"), true),
        SyncTarget::Local => (ctx.workspace.host_root.join(".env"), false),
    };
    if !env_path.is_file() {
        if production {
            bail!(
                "verify_stack requires the destination .env at {} (run sync_stack first)",
                env_path.display()
            );
        }
        bail!(
            "verify_stack requires the generated .env at {} (run provision_stack first)",
            env_path.display()
        );
    }
    let values = read_run_env(&env_path)?;
    let project = values
        .get("COMPOSE_PROJECT_NAME")
        .map(|value| value.trim())
        .filter(|value| !value.is_empty())
        .map(str::to_string)
        .unwrap_or_else(|| ctx.project_name.clone());
    let parse_port = |key: &str| -> Result<u16> {
        let raw = values
            .get(key)
            .map(|value| value.trim())
            .filter(|value| !value.is_empty())
            .ok_or_else(|| anyhow!("generated .env is missing {key}"))?;
        raw.parse::<u16>()
            .map_err(|_| anyhow!("generated .env {key}={raw:?} is not a port number"))
    };
    let http_port = parse_port("NGINX_HTTP_PORT")?;
    let alt_port = parse_port("NGINX_ALT_PORT")?;

    // Single owner of the access URL (same helper as SONARR_BASE in
    // `build_anideck_env`): explicit override > profile label + LAN domain
    // > loopback. The displayed line is the URL actually probed/resolved.
    let access = resolve_access_base(ctx, &values)?;
    // Shared probe deadline across both ports (same env pattern as the
    // sibling health waits): the ports are probed round-robin on the
    // poll interval — each round probes only the ports that have not
    // settled yet — until both settle or the deadline passes, always
    // probing at least once per port. Sequential per-port loops would
    // let the first port burn the whole window while the second gets
    // a single probe at expiry; round-robin gives every port the full
    // window. The happy path adds no latency (first round green
    // exits immediately).
    let verify_timeout_secs = match env_value(ctx, &["VERIFY_TIMEOUT_SECS"]) {
        Some(raw) => raw.parse::<u64>().map_err(|_| {
            anyhow!("VERIFY_TIMEOUT_SECS must be a whole number of seconds (got {raw:?})")
        })?,
        None => VERIFY_TIMEOUT_SECS,
    };
    let ports = [http_port, alt_port];
    let pending_wait_name = |settled: &[bool; 2]| -> Vec<String> {
        [0usize, 1]
            .iter()
            .filter(|index| !settled[**index])
            .map(|index| format!("probe {}", access.verify_url(ports[*index])))
            .collect()
    };
    lock_progress(ctx).declare_plan(vec![
        format!("probe {}", access.verify_url(http_port)),
        format!("probe {}", access.verify_url(alt_port)),
    ]);
    let deadline = std::time::Instant::now() + Duration::from_secs(verify_timeout_secs);
    let mut lines: Vec<String> = Vec::new();
    let mut all_healthy = true;
    let mut settled = [false; 2];
    let mut healthy_ports = [false; 2];
    loop {
        let pending_names = pending_wait_name(&settled);
        if pending_names.is_empty() {
            break;
        }
        let wait_name = pending_names.join(" + ");
        lock_progress(ctx).enter_wait(&wait_name, Some(verify_timeout_secs));
        for (index, port) in ports.iter().enumerate() {
            if settled[index] {
                continue;
            }
            let url = access.verify_url(*port);
            if check(&project, *port, &url, access.connect_host()) {
                settled[index] = true;
                healthy_ports[index] = true;
                lock_progress(ctx).complete_substep(&format!("probe {url}"));
                let remaining_names = pending_wait_name(&settled);
                if !remaining_names.is_empty() {
                    lock_progress(ctx)
                        .enter_wait(&remaining_names.join(" + "), Some(verify_timeout_secs));
                }
            }
        }
        if settled.iter().all(|done| *done) {
            break;
        }
        let remaining_names = pending_wait_name(&settled);
        let remaining_wait_name = remaining_names.join(" + ");
        lock_progress(ctx).enter_wait(&remaining_wait_name, Some(verify_timeout_secs));
        let remaining = deadline.saturating_duration_since(std::time::Instant::now());
        if remaining.is_zero() {
            let pending_urls: Vec<String> = [0usize, 1]
                .iter()
                .filter(|index| !settled[**index])
                .map(|index| access.verify_url(ports[*index]))
                .collect();
            let cause = redact_secrets(
                &format!(
                    "verify timed out after {verify_timeout_secs}s waiting for {}",
                    pending_urls.join(", ")
                ),
                &ctx.redactions,
            );
            lock_progress(ctx).fail_step(&cause);
            break;
        }
        std::thread::sleep(HUB_HEALTH_POLL.min(remaining));
    }
    for (index, port) in [http_port, alt_port].iter().enumerate() {
        if !healthy_ports[index] {
            all_healthy = false;
        }
        lines.push(format!(
            "{} {}",
            if healthy_ports[index] { "ok" } else { "FAIL" },
            access.verify_url(*port)
        ));
    }
    // Operator-facing service URLs on the alt port (names, not only the
    // probed base): derived from the resolved access host suffix. The
    // generated loopback SONARR_BASE also lands in override_url, so this
    // cannot key off it being absent.
    {
        let suffix = if access.is_lan() {
            access
                .host()
                .split_once('.')
                .map(|(_, domain)| domain.to_string())
                .unwrap_or_else(|| "localhost".to_string())
        } else if access
            .host()
            .split_once('.')
            .is_some_and(|(first, _)| !first.is_empty() && !first.chars().next().unwrap().is_ascii_digit())
        {
            access
                .host()
                .split_once('.')
                .map(|(_, domain)| domain.to_string())
                .unwrap_or_else(|| "localhost".to_string())
        } else {
            "localhost".to_string()
        };
        let service_url = |name: &str, path: &str| {
            format!("service {name} http://{name}.{suffix}:{alt_port}{path}")
        };
        // Final operator summary: only the AniDeck UI (with /tv) and the
        // Transmission web UI are listed.
        if ctx.profile.anime {
            let media_label = ctx
                .profile
                .access_label
                .as_deref()
                .filter(|label| !label.trim().is_empty())
                .unwrap_or("anime");
            lines.push(service_url(media_label, "/tv"));
        }
        lines.push(service_url("transmission", "/transmission/web/"));
    }
    // TEL-1: final per-project sweep (containers the verify probed by
    // port are observed by identity here, through the same probe).
    sweep_project_telemetry(ctx, &project, "verify-final");
    let output = redact_secrets(&lines.join("\n"), &ctx.redactions);
    if all_healthy {
        return Ok(ActionOutcome {
            code: Some(0),
            output,
            summary_path: None,
            telemetry: Vec::new(),
        });
    }
    let summary = FailureSummary::new(
        ctx.run_id,
        "verify",
        BuiltinAction::VerifyStack,
        &project,
        http_port,
        alt_port,
        &lines.join("\n"),
        &ctx.redactions,
    );
    let path = summary.write_to(&ctx.workspace.host_root)?;
    Ok(ActionOutcome {
        code: Some(1),
        output,
        summary_path: Some(path),
        telemetry: Vec::new(),
    })
}

/// Verify through the injected TCP prober (hub-namespace probes; kept for
/// tests and same-host runs).
pub fn verify_stack_with(ctx: &BuiltinCtx, prober: &dyn HealthProber) -> Result<ActionOutcome> {
    verify_impl(ctx, &|_project, _port, url, connect_host| {
        prober.probe_url(url, connect_host)
    })
}

/// Verify through the Docker stack inspector: the project's container
/// publishing the allocated port must be running. This is the correct
/// namespace when the hub itself runs in a container.
pub fn verify_stack_with_inspector(
    ctx: &BuiltinCtx,
    inspector: &dyn StackInspector,
) -> Result<ActionOutcome> {
    verify_impl(ctx, &|project, port, _url, _connect_host| {
        inspector.port_running(project, port)
    })
}

/// Where `SyncStack` writes. Local runs (no selected environment, or the
/// environment pointing at the run root) keep the historical validate-only
/// behavior; a selected environment with its own `stack_dir` promotes the
/// run artifacts to that real stack.
#[derive(Debug, Clone, PartialEq, Eq)]
enum SyncTarget {
    Local,
    Production(PathBuf),
}

/// Resolve the sync destination, the single owner of that decision.
///
/// Production destinations come only from the selected environment's
/// `stack_dir` (never a hardcoded default): a local run may target its own
/// run root, an explicit `STACK_DIR` is accepted only when it matches the
/// environment destination, and the production path additionally passes
/// [`assert_destination_allowed`].
fn resolve_sync_target(ctx: &BuiltinCtx) -> Result<SyncTarget> {
    let run_root = normalize_lexical(&ctx.workspace.host_root);
    let environment = env_value(ctx, &["ENVIRONMENT_STACK_DIR"]).map(PathBuf::from);
    let requested = env_value(ctx, &["STACK_DIR"]).map(PathBuf::from);
    let environment_label = environment
        .as_ref()
        .map(|dir| dir.to_string_lossy().into_owned());

    match &environment {
        Some(environment_dir) if normalize_lexical(environment_dir) != run_root => {
            assert_destination_allowed(environment_dir, environment_label.as_deref())?;
            if let Some(requested) = &requested {
                assert_destination_allowed(requested, environment_label.as_deref())?;
                if normalize_lexical(requested) != normalize_lexical(environment_dir) {
                    bail!(
                        "STACK_DIR {} diverges from the selected environment stack_dir {}; refusing to sync",
                        requested.display(),
                        environment_dir.display()
                    );
                }
            }
            Ok(SyncTarget::Production(environment_dir.clone()))
        }
        _ => {
            let requested = requested.unwrap_or_else(|| ctx.workspace.host_root.clone());
            assert_destination_allowed(&requested, environment_label.as_deref())?;
            if normalize_lexical(&requested) != run_root {
                bail!(
                    "local sync target {} is outside the run workspace {}; refusing to write outside the run root",
                    requested.display(),
                    ctx.workspace.host_root.display()
                );
            }
            Ok(SyncTarget::Local)
        }
    }
}

/// Name of the sync marker written into the run root by `SyncStack`.
pub const SYNC_MARKER: &str = ".provision-synced.json";

/// Backup tree (relative to the run root) holding the pre-sync copies of
/// every destination file a production sync replaces.
pub const SYNC_BACKUP_DIR: &str = "backup";
/// Manifest recording every write of a production sync (backup path and
/// pre/post sha256), written in the run root.
pub const SYNC_BACKUP_MANIFEST: &str = ".provision-sync-backup.json";
/// Generated artifacts promoted from the run root, only when they exist.
pub const SYNC_PROMOTE_FILES: [&str; 7] = [
    ".env",
    "events.json",
    "nginx/nginx.generated.conf",
    "nginx/nginx.player.conf",
    "nginx/nginx.lan.conf",
    "nginx/nginx.headless.conf",
    "transmission/config/settings.json",
];
/// Repo content copied to the destination before the promotion.
pub const SYNC_REPO_SCRIPTS: &str = "executor/scripts";
pub const SYNC_REPO_COMPOSE: &str = "docker-compose.hub.yml";
/// Executor build-context files the `hub-executor:local` rebuild
/// consumes from the destination (`docker build -t hub-executor:local
/// <dest>/executor`): the Dockerfile and its sole `COPY` source.
/// Promoted from the run root only when present, so a destination that
/// is not a full checkout still has a build context; a source without
/// them keeps the current named rebuild failure.
pub const SYNC_EXECUTOR_CONTEXT_FILES: [&str; 2] = ["executor/Dockerfile", "executor/runner.py"];
/// File-bind sources the destination compose files mount from the stack
/// root (`./proxy.json:/data/proxy.json:ro`,
/// `./transmission/on-torrent-done.sh:/config/on-torrent-done.sh:ro`):
/// a fresh destination has neither, so both are promoted on every sync
/// when present as regular files in the run root.
pub const SYNC_FILE_BIND_SOURCES: [&str; 2] = ["proxy.json", "transmission/on-torrent-done.sh"];
/// Regular underlays inside the otherwise excluded `hub-data` tree
/// (produced by the ephemeral run): the only `hub-data` files a fresh
/// destination is seeded with.
const SYNC_SEED_UNDERLAY_FILES: [&str; 2] = ["hub-data/events.json", "hub-data/proxy.json"];
/// Image the production sync rebuilds from the destination executor dir.
pub const HUB_EXECUTOR_IMAGE: &str = "hub-executor:local";
/// Default deadline of the hub health wait after the restart.
pub const HUB_HEALTH_TIMEOUT_SECS: u64 = 120;
/// Default deadline for the app-service health wait that gates the
/// single nginx recreate in `provision_stack`.
pub const NGINX_NORMALIZE_TIMEOUT_SECS: u64 = 180;
/// Default deadline for the VPN service health wait before the full
/// `up`: the tunnel's own healthcheck loop keeps retrying internally,
/// so the act waits on that mechanism instead of letting compose abort
/// the stack at the first unhealthy declaration.
pub const VPN_HEALTH_TIMEOUT_SECS: u64 = 600;
/// Default shared deadline for verify probes: one window across both
/// ports, so a port still recreating (its container not yet RUNNING
/// publishing the port) is re-probed instead of failing the stage on
/// the first look. Matches the nginx-ready precedent above.
pub const VERIFY_TIMEOUT_SECS: u64 = 180;
const HUB_HEALTH_POLL: Duration = Duration::from_secs(1);

/// One file written by a production sync, with everything rollback and the
/// manifest need.
#[derive(Debug, Clone)]
struct SyncWrite {
    rel: PathBuf,
    destination: PathBuf,
    backup: Option<PathBuf>,
    permissions_before: Option<std::fs::Permissions>,
    sha256_before: Option<String>,
    sha256_after: String,
}

fn sha256_hex(bytes: &[u8]) -> String {
    hex::encode(sha2::Sha256::digest(bytes))
}

/// Deterministic 8-hex identity of a run's destination stack, keyed by
/// `run_id` + normalized `media_dir` so every stage of the same run renders
/// the same `<media_dir>/media-stack-<uuid8>` and project name.
fn destination_uuid8(run_id: i64, media_dir: &Path) -> String {
    let digest = sha256_hex(format!("{run_id}:{}", media_dir.display()).as_bytes());
    digest[..8].to_string()
}

/// Atomic write inside the destination: tmp file in the same directory,
/// permissions applied to the tmp **before** the rename (a restricted
/// `.env` must never be readable through the umask window), then rename.
/// Parent directories are created as needed.
fn write_atomic(
    destination: &Path,
    bytes: &[u8],
    permissions: Option<&std::fs::Permissions>,
    pre_rename: Option<&dyn Fn() -> Result<()>>,
) -> Result<()> {
    let parent = destination.parent().ok_or_else(|| {
        anyhow!(
            "destination {} has no parent directory",
            destination.display()
        )
    })?;
    std::fs::create_dir_all(parent)
        .with_context(|| format!("creating destination dir {}", parent.display()))?;
    let name = destination
        .file_name()
        .ok_or_else(|| anyhow!("destination {} has no file name", destination.display()))?;
    let tmp = parent.join(format!(".{}.provision-tmp", name.to_string_lossy()));
    std::fs::write(&tmp, bytes)
        .with_context(|| format!("writing temporary file {}", tmp.display()))?;
    if let Some(permissions) = permissions {
        if let Err(err) = std::fs::set_permissions(&tmp, permissions.clone()) {
            let _ = std::fs::remove_file(&tmp);
            return Err(err)
                .with_context(|| format!("applying permissions to {}", tmp.display()));
        }
    }
    // Last gate before the rename. What remains without openat2 is the
    // rename itself: a parent redirected in that window makes the rename
    // land outside the stack, and a content change at the destination is
    // not visible to the gate. Both are detected right after the rename by
    // the caller (containment of the parent, then hash of the written
    // bytes against the source), and detected is not the same as prevented:
    // the window still exists.
    if let Some(check) = pre_rename {
        if let Err(err) = check() {
            let _ = std::fs::remove_file(&tmp);
            return Err(err);
        }
    }
    if let Err(err) = std::fs::rename(&tmp, destination) {
        let _ = std::fs::remove_file(&tmp);
        return Err(err).with_context(|| {
            format!(
                "renaming {} into {}",
                tmp.display(),
                destination.display()
            )
        });
    }
    Ok(())
}

/// Canonical form of a sync source, required to stay inside `root`: a
/// symlink that escapes (the hub compose override included) is refused
/// before any read or write.
fn canonical_source_inside(root: &Path, path: &Path) -> Result<PathBuf> {
    let canonical_root = std::fs::canonicalize(root)
        .with_context(|| format!("canonicalizing sync source root {}", root.display()))?;
    let canonical = std::fs::canonicalize(path)
        .with_context(|| format!("resolving sync source {}", path.display()))?;
    if !canonical.starts_with(&canonical_root) {
        bail!(
            "sync source {} escapes the source root {} (target {}); refusing to copy it",
            path.display(),
            root.display(),
            canonical.display()
        );
    }
    Ok(canonical)
}

/// Canonical `stack_dir`, computed once per sync: the reference every
/// destination parent must stay inside.
fn canonical_stack_dir(stack_dir: &Path) -> Result<PathBuf> {
    // First installation of a named environment: the declared destination
    // does not exist yet, so create it (mkdir -p of the declared path
    // itself) before canonicalizing. An existing non-directory stays a
    // named refusal; every containment guarantee below then applies to
    // the canonical result unchanged.
    if !stack_dir.is_dir() {
        if stack_dir.exists() {
            bail!(
                "sync destination {} exists and is not a directory; refusing it",
                stack_dir.display()
            );
        }
        std::fs::create_dir_all(stack_dir)
            .with_context(|| format!("creating sync destination {}", stack_dir.display()))?;
    }
    std::fs::canonicalize(stack_dir)
        .with_context(|| format!("canonicalizing sync destination {}", stack_dir.display()))
}

/// Nearest existing ancestor of one destination's parent, required to stay
/// inside the canonical stack dir: a pre-existing directory symlink cannot
/// redirect a read or a write outside the stack.
fn ensure_parent_contained(canonical_stack: &Path, destination: &Path) -> Result<()> {
    let parent = destination.parent().ok_or_else(|| {
        anyhow!(
            "destination {} has no parent directory",
            destination.display()
        )
    })?;
    let mut ancestor = parent.to_path_buf();
    loop {
        match std::fs::symlink_metadata(&ancestor) {
            Ok(_) => break,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                if !ancestor.pop() {
                    bail!(
                        "destination {} has no existing ancestor inside the stack dir {}; refusing it",
                        destination.display(),
                        canonical_stack.display()
                    );
                }
            }
            Err(err) => {
                return Err(err).with_context(|| {
                    format!("inspecting destination ancestor {}", ancestor.display())
                });
            }
        }
    }
    let canonical_ancestor = std::fs::canonicalize(&ancestor).with_context(|| {
        format!(
            "canonicalizing destination ancestor {} (cannot prove it stays inside {})",
            ancestor.display(),
            canonical_stack.display()
        )
    })?;
    if !canonical_ancestor.starts_with(canonical_stack) {
        bail!(
            "destination {} escapes the stack dir {} through {} (canonical {}); refusing to read or write it",
            destination.display(),
            canonical_stack.display(),
            ancestor.display(),
            canonical_ancestor.display()
        );
    }
    Ok(())
}

/// Every regular file under `dir`, as paths relative to `root`, refusing a
/// symlink whose target escapes the source root (and any symlinked
/// directory, so the copy is a flat file enumeration).
fn collect_files_under(root: &Path, dir: &Path, out: &mut Vec<PathBuf>) -> Result<()> {
    let canonical_root = std::fs::canonicalize(root)
        .with_context(|| format!("canonicalizing sync source {}", root.display()))?;
    collect_files_inner(root, dir, &canonical_root, out)
}

fn collect_files_inner(
    root: &Path,
    dir: &Path,
    canonical_root: &Path,
    out: &mut Vec<PathBuf>,
) -> Result<()> {
    let mut entries: Vec<_> = std::fs::read_dir(dir)
        .with_context(|| format!("listing sync source dir {}", dir.display()))?
        .collect::<std::result::Result<Vec<_>, _>>()
        .with_context(|| format!("reading sync source dir {}", dir.display()))?;
    entries.sort_by_key(|entry| entry.file_name());
    for entry in entries {
        let path = entry.path();
        let file_type = entry
            .file_type()
            .with_context(|| format!("inspecting sync source {}", path.display()))?;
        if file_type.is_symlink() {
            let target = std::fs::canonicalize(&path).with_context(|| {
                format!("resolving sync source symlink {}", path.display())
            })?;
            if !target.starts_with(canonical_root) {
                bail!(
                    "sync source symlink {} escapes the source root {} (target {}); refusing to copy it",
                    path.display(),
                    root.display(),
                    target.display()
                );
            }
            if target.is_dir() {
                bail!(
                    "sync source symlink {} points to a directory inside the source; refusing to recurse through it",
                    path.display()
                );
            }
            out.push(
                path.strip_prefix(root)
                    .with_context(|| format!("relativizing sync source {}", path.display()))?
                    .to_path_buf(),
            );
        } else if file_type.is_dir() {
            collect_files_inner(root, &path, canonical_root, out)?;
        } else if file_type.is_file() {
            out.push(
                path.strip_prefix(root)
                    .with_context(|| format!("relativizing sync source {}", path.display()))?
                    .to_path_buf(),
            );
        } else {
            bail!(
                "sync source {} is neither a regular file, a directory nor a symlink; refusing to copy it",
                path.display()
            );
        }
    }
    Ok(())
}

fn push_unique_rel(rels: &mut Vec<PathBuf>, rel: PathBuf) {
    if !rels.contains(&rel) {
        rels.push(rel);
    }
}

/// Regular `docker-compose*.yml` files present in the run root, in name
/// order. A destination up consumes the whole `COMPOSE_FILE` list, so
/// every root compose file travels on every sync; the hub override is
/// already required above and deduped against it.
fn root_compose_files(run_root: &Path) -> Result<Vec<PathBuf>> {
    let mut files: Vec<PathBuf> = Vec::new();
    let entries = std::fs::read_dir(run_root)
        .with_context(|| format!("listing sync source dir {}", run_root.display()))?;
    for entry in entries {
        let entry =
            entry.with_context(|| format!("reading sync source dir {}", run_root.display()))?;
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if name.starts_with("docker-compose") && name.ends_with(".yml") && entry.path().is_file() {
            files.push(PathBuf::from(name.into_owned()));
        }
    }
    files.sort();
    Ok(files)
}

fn rel_components(rel: &Path) -> Vec<String> {
    rel.components()
        .filter_map(|component| match component {
            std::path::Component::Normal(part) => Some(part.to_string_lossy().into_owned()),
            _ => None,
        })
        .collect()
}

/// Whether a directory in the seeded tree is pruned: the runtime trees
/// at the run root (`.git`, the sync backup tree, tracker runtime and
/// build output) and `node_modules`/`__pycache__` at any depth.
/// `hub-data` is deliberately not pruned: its regular underlays are
/// collected file by file.
fn seed_dir_excluded(rel: &Path) -> bool {
    let parts = rel_components(rel);
    if parts
        .iter()
        .any(|part| matches!(part.as_str(), "node_modules" | "__pycache__"))
    {
        return true;
    }
    parts.len() == 1
        && matches!(
            parts.first().map(String::as_str),
            Some(".git" | "backup" | "anime-data" | "target")
        )
}

/// Whether a regular file in the seeded tree travels: runtime trees and
/// `node_modules`/`__pycache__` never do; under `hub-data` only the
/// regular underlays do.
fn seed_file_included(rel: &Path) -> bool {
    let parts = rel_components(rel);
    if parts
        .iter()
        .any(|part| matches!(part.as_str(), "node_modules" | "__pycache__"))
    {
        return false;
    }
    match parts.first().map(String::as_str) {
        Some(".git" | "backup" | "anime-data" | "target") => false,
        Some("hub-data") => SYNC_SEED_UNDERLAY_FILES
            .iter()
            .any(|allowed| Path::new(*allowed) == rel),
        _ => true,
    }
}

/// Symlinks under an excluded tree (the `hub-data` underlay paths
/// included: a symlink there is not the regular file seeding copies)
/// are never followed or copied; any other symlink goes through the
/// same escaping-target refusal as the selective promotes.
fn seed_symlink_excluded(rel: &Path) -> bool {
    let parts = rel_components(rel);
    if parts
        .iter()
        .any(|part| matches!(part.as_str(), "node_modules" | "__pycache__"))
    {
        return true;
    }
    matches!(
        parts.first().map(String::as_str),
        Some(".git" | "backup" | "anime-data" | "target" | "hub-data")
    )
}

/// Every file a fresh destination is seeded with: the run-root tree
/// minus the runtime exclusions. Same source discipline as
/// [`collect_files_under`] — an escaping symlink, a symlinked
/// directory, or a symlink whose target resolves into an excluded
/// tree is a named refusal before any write.
fn collect_seed_files(run_root: &Path) -> Result<Vec<PathBuf>> {
    let canonical_root = std::fs::canonicalize(run_root)
        .with_context(|| format!("canonicalizing sync source {}", run_root.display()))?;
    let mut out = Vec::new();
    collect_seed_files_inner(run_root, run_root, &canonical_root, &mut out)?;
    Ok(out)
}

fn collect_seed_files_inner(
    root: &Path,
    dir: &Path,
    canonical_root: &Path,
    out: &mut Vec<PathBuf>,
) -> Result<()> {
    let mut entries: Vec<_> = std::fs::read_dir(dir)
        .with_context(|| format!("listing sync source dir {}", dir.display()))?
        .collect::<std::result::Result<Vec<_>, _>>()
        .with_context(|| format!("reading sync source dir {}", dir.display()))?;
    entries.sort_by_key(|entry| entry.file_name());
    for entry in entries {
        let path = entry.path();
        let rel = path
            .strip_prefix(root)
            .with_context(|| format!("relativizing sync source {}", path.display()))?
            .to_path_buf();
        let file_type = entry
            .file_type()
            .with_context(|| format!("inspecting sync source {}", path.display()))?;
        if file_type.is_symlink() {
            if seed_symlink_excluded(&rel) {
                continue;
            }
            let target = std::fs::canonicalize(&path)
                .with_context(|| format!("resolving sync source symlink {}", path.display()))?;
            if !target.starts_with(canonical_root) {
                bail!(
                    "sync source symlink {} escapes the source root {} (target {}); refusing to copy it",
                    path.display(),
                    root.display(),
                    target.display()
                );
            }
            // An alias at an included path must not smuggle excluded
            // runtime bytes into the destination under another name:
            // the resolved target itself must be seed-includable.
            let resolved_rel = target
                .strip_prefix(canonical_root)
                .with_context(|| format!("relativizing sync source symlink {}", path.display()))?
                .to_path_buf();
            if !seed_file_included(&resolved_rel) {
                bail!(
                    "sync source symlink {} resolves to {} ({}), which is excluded from seeding; refusing to copy it",
                    path.display(),
                    resolved_rel.display(),
                    target.display()
                );
            }
            if target.is_dir() {
                bail!(
                    "sync source symlink {} points to a directory inside the source; refusing to recurse through it",
                    path.display()
                );
            }
            out.push(rel);
        } else if file_type.is_dir() {
            if seed_dir_excluded(&rel) {
                continue;
            }
            collect_seed_files_inner(root, &path, canonical_root, out)?;
        } else if file_type.is_file() {
            if seed_file_included(&rel) {
                out.push(rel);
            }
        } else {
            bail!(
                "sync source {} is neither a regular file, a directory nor a symlink; refusing to copy it",
                path.display()
            );
        }
    }
    Ok(())
}

/// Whether a directory in the source tree is pruned from the
/// destination pre-creation: `.git`/`backup`/`target` at the run root
/// and `node_modules`/`__pycache__` at any depth — the same pruning
/// as the seed file collection, except the content-excluded runtime
/// trees (`anime-data`, `hub-data`) are NOT pruned here: their dirs
/// are exactly the bind dirs the daemon would otherwise create
/// root-owned at the destination up (DEST-6).
fn source_dir_pruned(rel: &Path) -> bool {
    let parts = rel_components(rel);
    if parts
        .iter()
        .any(|part| matches!(part.as_str(), "node_modules" | "__pycache__"))
    {
        return true;
    }
    parts.len() == 1
        && matches!(
            parts.first().map(String::as_str),
            Some(".git" | "backup" | "target")
        )
}

/// Every directory in the run-root tree, parents before children,
/// minus the pruned trees above. Symlinked directories are never
/// followed or pre-created (same discipline as the seed collection);
/// non-directory entries are skipped.
fn collect_source_dirs(run_root: &Path) -> Result<Vec<PathBuf>> {
    let mut out = Vec::new();
    collect_source_dirs_inner(run_root, run_root, &mut out)?;
    Ok(out)
}

fn collect_source_dirs_inner(root: &Path, dir: &Path, out: &mut Vec<PathBuf>) -> Result<()> {
    let mut entries: Vec<_> = std::fs::read_dir(dir)
        .with_context(|| format!("listing sync source dir {}", dir.display()))?
        .collect::<std::result::Result<Vec<_>, _>>()
        .with_context(|| format!("reading sync source dir {}", dir.display()))?;
    entries.sort_by_key(|entry| entry.file_name());
    for entry in entries {
        let path = entry.path();
        let file_type = entry
            .file_type()
            .with_context(|| format!("inspecting sync source {}", path.display()))?;
        if file_type.is_symlink() || !file_type.is_dir() {
            continue;
        }
        let rel = path
            .strip_prefix(root)
            .with_context(|| format!("relativizing sync source {}", path.display()))?
            .to_path_buf();
        if source_dir_pruned(&rel) {
            continue;
        }
        out.push(rel);
        collect_source_dirs_inner(root, &path, out)?;
    }
    Ok(())
}

/// Pre-create every source-tree directory in the destination as the
/// hub user (0755), under the same containment as the sync writes:
/// the canonical parent must stay inside the canonical stack dir and
/// a destination dir symlink must not escape it. An existing
/// destination directory (or a contained symlink to one) is preserved
/// untouched — no chmod/chown ever lands on it; an existing
/// non-directory or an escaping symlink is a named refusal before
/// the first write. Returns the rels actually created, parents first.
fn precreate_destination_dirs(
    run_root: &Path,
    stack_dir: &Path,
    canonical_stack: &Path,
) -> Result<Vec<PathBuf>> {
    let rels = collect_source_dirs(run_root)?;
    // Pass 1: prove every destination contained and dir-shaped before
    // creating anything, so a refusal creates nothing at all.
    for rel in &rels {
        let destination = stack_dir.join(rel);
        ensure_parent_contained(canonical_stack, &destination)?;
        match std::fs::symlink_metadata(&destination) {
            Ok(metadata) if metadata.is_dir() => {}
            Ok(metadata) if metadata.file_type().is_symlink() => {
                let canonical = std::fs::canonicalize(&destination).with_context(|| {
                    format!(
                        "resolving sync destination directory {} (cannot prove it stays inside {})",
                        destination.display(),
                        canonical_stack.display()
                    )
                })?;
                if !canonical.starts_with(canonical_stack) {
                    bail!(
                        "sync destination directory {} escapes the stack dir {} through {} (canonical {}); refusing to create it",
                        destination.display(),
                        canonical_stack.display(),
                        destination.display(),
                        canonical.display()
                    );
                }
            }
            Ok(_) => bail!(
                "sync destination directory {} exists but is not a directory; refusing to create it",
                destination.display()
            ),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(err) => {
                return Err(err).with_context(|| {
                    format!(
                        "inspecting sync destination directory {}",
                        destination.display()
                    )
                });
            }
        }
    }
    // Pass 2: create the absent ones 0755, parents first (the
    // collection order), re-proving containment after each creation.
    let mut created = Vec::new();
    for rel in rels {
        let destination = stack_dir.join(&rel);
        match std::fs::symlink_metadata(&destination) {
            Ok(_) => {}
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                std::fs::create_dir_all(&destination).with_context(|| {
                    format!(
                        "creating sync destination directory {}",
                        destination.display()
                    )
                })?;
                #[cfg(unix)]
                {
                    use std::os::unix::fs::PermissionsExt;
                    std::fs::set_permissions(&destination, std::fs::Permissions::from_mode(0o755))
                        .with_context(|| {
                            format!(
                                "setting mode 0755 on sync destination directory {}",
                                destination.display()
                            )
                        })?;
                }
                ensure_parent_contained(canonical_stack, &destination)?;
                created.push(rel);
            }
            Err(err) => {
                return Err(err).with_context(|| {
                    format!(
                        "inspecting sync destination directory {}",
                        destination.display()
                    )
                });
            }
        }
    }
    Ok(created)
}

/// Every relative path a production sync writes, computed (and validated)
/// before the first write: repo scripts recursively, the hub compose
/// override, every root compose file and the present file-bind sources,
/// the present executor build-context files, then the existing promoted
/// artifacts in allowlist order. A destination that did not exist
/// before the sync — or that exists without a `.env` (the partial
/// directory a rolled-back first attempt leaves behind) — additionally
/// seeds the whole run tree (minus the runtime exclusions): a
/// selective promotion alone cannot bring a fresh stack up, and it
/// never re-seeds files like `nginx/nginx.conf` that the nested
/// compose mounts need.
fn plan_production_sync(run_root: &Path, seed_destination: bool) -> Result<Vec<PathBuf>> {
    let scripts = run_root.join(SYNC_REPO_SCRIPTS);
    if !scripts.is_dir() {
        bail!(
            "production sync requires the repo scripts dir {} (run provision_stack first)",
            scripts.display()
        );
    }
    let mut rels: Vec<PathBuf> = Vec::new();
    collect_files_under(run_root, &scripts, &mut rels)?;
    let compose = run_root.join(SYNC_REPO_COMPOSE);
    if !compose.is_file() {
        bail!(
            "production sync requires the hub compose override {} (run provision_stack first)",
            compose.display()
        );
    }
    // The hub compose override follows the same source containment rule as
    // the scripts: a symlink pointing outside the run root is a named
    // refusal before any read.
    canonical_source_inside(run_root, &compose)?;
    rels.push(PathBuf::from(SYNC_REPO_COMPOSE));
    // Every other root compose file follows the same containment rule:
    // the destination up consumes the whole `COMPOSE_FILE` list, so a
    // missing or stale compose file breaks (or silently freezes) it.
    for rel in root_compose_files(run_root)? {
        canonical_source_inside(run_root, &run_root.join(&rel))?;
        push_unique_rel(&mut rels, rel);
    }
    // The executor build context follows the same source containment
    // rule as the compose override: present files only, and a symlink
    // escaping the run root is a named refusal before any write.
    for rel in SYNC_EXECUTOR_CONTEXT_FILES {
        let source = run_root.join(rel);
        if source.is_file() {
            canonical_source_inside(run_root, &source)?;
            rels.push(PathBuf::from(rel));
        }
    }
    // The stack-root file-bind sources follow the same rule: a fresh or
    // partial destination has neither, and an absent bind source makes
    // the daemon create a directory where the file must be.
    for rel in SYNC_FILE_BIND_SOURCES {
        let source = run_root.join(rel);
        if source.is_file() {
            canonical_source_inside(run_root, &source)?;
            push_unique_rel(&mut rels, PathBuf::from(rel));
        }
    }
    for rel in SYNC_PROMOTE_FILES {
        if run_root.join(rel).is_file() {
            rels.push(PathBuf::from(rel));
        }
    }
    // Fresh (or .env-less partial) destination: seed the run tree
    // (minus runtime exclusions) through the same write/backup/
    // rollback pipeline as every other rel; files already planned
    // above keep their original position.
    if seed_destination {
        for rel in collect_seed_files(run_root)? {
            push_unique_rel(&mut rels, rel);
        }
    }
    Ok(rels)
}

/// Restore every replaced destination file from its backup (bytes and
/// permissions) and remove the ones this sync created. Every touch goes
/// through the same parent-containment gate as the promotion: without a
/// proven contained parent the rollback skips the path (never restoring or
/// removing through a redirected parent) and records the skipped cleanup
/// as a named secondary error.
fn rollback_sync_writes(canonical_stack: &Path, writes: &[SyncWrite]) -> Vec<String> {
    let mut failures = Vec::new();
    for write in writes.iter().rev() {
        if let Err(err) = ensure_parent_contained(canonical_stack, &write.destination) {
            failures.push(format!(
                "{}: cleanup skipped (parent not contained): {err:#}",
                write.rel.display()
            ));
            continue;
        }
        let outcome = match &write.backup {
            Some(backup) => std::fs::read(backup)
                .map_err(anyhow::Error::from)
                .and_then(|bytes| {
                    write_atomic(
                        &write.destination,
                        &bytes,
                        write.permissions_before.as_ref(),
                        None,
                    )
                }),
            None => match std::fs::remove_file(&write.destination) {
                Ok(()) => Ok(()),
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
                Err(err) => Err(err.into()),
            },
        };
        if let Err(err) = outcome {
            failures.push(format!("{}: {err}", write.rel.display()));
        }
    }
    failures
}

fn rollback_note(failures: &[String]) -> String {
    if failures.is_empty() {
        "rollback restored every replaced file".to_string()
    } else {
        format!("rollback secondary errors: {}", failures.join(", "))
    }
}

/// One destination as seen before the first write: its sha256 when the
/// path exists, `None` when it does not. Rechecked immediately before each
/// rename, so an external change aborts instead of being overwritten.
type DriftSnapshot = BTreeMap<PathBuf, Option<String>>;

/// Remove `destination` when it is an empty directory — the artifact a
/// previous compose `up` leaves behind when the daemon creates a missing
/// file bind source root-owned (the sync-write mirror of the workspace
/// rules in `ensure_events_rendered`/`ensure_json_file`). Only a proven
/// empty directory (metadata + empty `read_dir`) is removed and treated
/// as absent by the caller; a non-empty directory keeps the named
/// refusal, and any other existing type is left to the caller's gates.
/// Callers run the parent-containment gate first.
fn remove_empty_destination_dir(destination: &Path) -> Result<bool> {
    match std::fs::symlink_metadata(destination) {
        Ok(metadata) if metadata.is_dir() => {
            let empty = std::fs::read_dir(destination)
                .map(|mut entries| entries.next().is_none())
                .unwrap_or(false);
            if !empty {
                bail!(
                    "sync destination {} is a non-empty directory; refusing to replace it",
                    destination.display()
                );
            }
            std::fs::remove_dir(destination).with_context(|| {
                format!(
                    "removing empty sync destination directory {}",
                    destination.display()
                )
            })?;
            Ok(true)
        }
        Ok(_) => Ok(false),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(err) => Err(err)
            .with_context(|| format!("inspecting sync destination {}", destination.display())),
    }
}

/// Destination binds guaranteed before each destination up: the
/// generated regular artifacts present in the run root at guarantee
/// time (independent of what this sync's writes recorded), excluding
/// `.env` — its promoted bytes are the merged destination `.env`,
/// never the ephemeral run-root copy — plus the nested hub underlays
/// (`hub-data/events.json`, `hub-data/proxy.json`) targeted by the
/// file binds `:/data/events.json:ro` / `:/data/proxy.json:ro` under
/// the parent bind `${HUB_DATA:-./hub-data}:/data` (BIND-2). The
/// daemon resolves those nested targets inside the parent bind source
/// on the host; an absent underlay would be created as a directory.
/// Underlays enter the guarantee when the destination path exists (so
/// a regular one is verified untouched, an empty directory removed, a
/// non-regular one refused by name) or the run root carries a valid
/// regular source file (so an absent underlay is recreated byte-equal
/// from it). Absent with no valid source stays unhandled, never
/// fabricated.
fn destination_bind_rels(run_root: &Path, stack_dir: &Path) -> Vec<PathBuf> {
    let mut rels: Vec<PathBuf> = SYNC_PROMOTE_FILES
        .iter()
        .map(PathBuf::from)
        .filter(|rel| rel != Path::new(".env") && run_root.join(rel).is_file())
        .collect();
    for rel in SYNC_SEED_UNDERLAY_FILES {
        let rel = PathBuf::from(rel);
        let source_valid = std::fs::symlink_metadata(run_root.join(&rel))
            .map(|meta| meta.is_file())
            .unwrap_or(false);
        let destination_present = std::fs::symlink_metadata(stack_dir.join(&rel)).is_ok();
        if (source_valid || destination_present) && !rels.contains(&rel) {
            rels.push(rel);
        }
    }
    rels
}

/// What the pre-up guarantee found or did at one destination bind,
/// recorded per bind in the act parts (BIND-1 telemetry).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BindGuarantee {
    VerifiedRegular,
    RecreatedByteEqual,
    RemovedEmptyDirAndRecreated,
    /// BIND-2 underlay: an empty daemon-created directory was removed and
    /// no valid regular run-root source exists to recreate the file; the
    /// path is left absent instead of fabricating an empty placeholder.
    RemovedEmptyDirNoValidSource,
}

impl BindGuarantee {
    fn token(&self) -> &'static str {
        match self {
            BindGuarantee::VerifiedRegular => "verified-regular",
            BindGuarantee::RecreatedByteEqual => "recreated-byte-equal-from-run-root",
            BindGuarantee::RemovedEmptyDirAndRecreated => {
                "removed-empty-dir+recreated-byte-equal-from-run-root"
            }
            BindGuarantee::RemovedEmptyDirNoValidSource => {
                "removed-empty-dir-no-valid-source"
            }
        }
    }
}

fn is_hub_underlay_rel(rel: &Path) -> bool {
    SYNC_SEED_UNDERLAY_FILES
        .iter()
        .any(|underlay| Path::new(underlay) == rel)
}

/// Guarantee one promoted destination bind exists as a regular file
/// before a destination up: an existing regular file is untouched
/// (first up: just promoted; restore-up with backup: restored old
/// bytes), an empty daemon-created directory is removed via
/// `remove_empty_destination_dir`, and an absent bind is re-created
/// with the run-root promoted bytes — byte-equal by construction,
/// because promotion wrote those bytes verbatim for every non-`.env`
/// rel. This matters most on the restore-up path: the rollback deletes
/// promoted files that had no backup, and a bind that is absent at
/// container create makes the daemon create a directory at the file
/// bind source. A non-empty directory or any other non-regular type
/// (symlink included, via `symlink_metadata`) refuses the up by name
/// before the transport is called; an absent bind whose run-root
/// source is also gone refuses by name with the read context.
fn ensure_destination_bind_file(
    ctx: &BuiltinCtx,
    canonical_stack: &Path,
    stack_dir: &Path,
    rel: &Path,
) -> Result<BindGuarantee> {
    let destination = stack_dir.join(rel);
    ensure_parent_contained(canonical_stack, &destination)?;
    let removed_empty_dir = remove_empty_destination_dir(&destination)?;
    match std::fs::symlink_metadata(&destination) {
        Ok(metadata) if metadata.is_file() => Ok(BindGuarantee::VerifiedRegular),
        Ok(metadata) => bail!(
            "sync destination bind {} is not a regular file ({}); refusing to bring the destination stack up",
            destination.display(),
            if metadata.is_dir() {
                "directory"
            } else {
                "non-regular file"
            }
        ),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            let source = ctx.workspace.host_root.join(rel);
            if is_hub_underlay_rel(rel) {
                let source_valid = std::fs::symlink_metadata(&source)
                    .map(|meta| meta.is_file())
                    .unwrap_or(false);
                if !source_valid {
                    if removed_empty_dir {
                        return Ok(BindGuarantee::RemovedEmptyDirNoValidSource);
                    }
                    // Caller only lists an absent underlay when a valid
                    // source exists, so this is a race: leave it absent
                    // rather than fabricate bytes.
                    return Err(anyhow!(
                        "run-root underlay source {} is not a regular file; leaving destination underlay {} absent",
                        source.display(),
                        destination.display()
                    ));
                }
            }
            let bytes = std::fs::read(&source).with_context(|| {
                format!(
                    "reading run-root bind source {} for destination bind {}",
                    source.display(),
                    destination.display()
                )
            })?;
            let permissions = std::fs::metadata(&source)
                .map(|meta| meta.permissions())
                .with_context(|| format!("reading permissions of {}", source.display()))?;
            write_atomic(&destination, &bytes, Some(&permissions), None)?;
            Ok(if removed_empty_dir {
                BindGuarantee::RemovedEmptyDirAndRecreated
            } else {
                BindGuarantee::RecreatedByteEqual
            })
        }
        Err(err) => Err(err).with_context(|| {
            format!("inspecting sync destination bind {}", destination.display())
        }),
    }
}

/// Post-failure state of every guaranteed bind, captured before the
/// rollback touches anything: proves in the error output whether the
/// bind was still the regular file the guarantee verified, or had
/// become absent/a directory/another type inside the up window.
fn post_failure_bind_lines(
    ctx: &BuiltinCtx,
    canonical_stack: &Path,
    stack_dir: &Path,
) -> Vec<String> {
    destination_bind_rels(&ctx.workspace.host_root, stack_dir)
        .iter()
        .map(|rel| {
            format!(
                "destination bind {}: post-failure={}",
                canonical_stack.join(rel).display(),
                bind_state_kind(&stack_dir.join(rel))
            )
        })
        .collect()
}

/// Kind of one destination bind path right now, for the post-up and
/// post-failure telemetry lines.
fn bind_state_kind(destination: &Path) -> &'static str {
    match std::fs::symlink_metadata(destination) {
        Ok(metadata) if metadata.file_type().is_symlink() => "symlink",
        Ok(metadata) if metadata.is_dir() => {
            let empty = std::fs::read_dir(destination)
                .map(|mut entries| entries.next().is_none())
                .unwrap_or(false);
            if empty {
                "empty-directory"
            } else {
                "non-empty-directory"
            }
        }
        Ok(metadata) if metadata.is_file() => "regular-file",
        Ok(_) => "other",
        Err(_) => "absent",
    }
}

/// Append the post-up state of every guaranteed bind to `parts`,
/// captured immediately after the transport call returns (success,
/// non-zero exit or transport error alike): together with the
/// guarantee lines emitted before the call, this proves per bind
/// whether the file the guarantee verified is still the file that
/// exists after the up window closed.
fn push_post_up_bind_lines(
    ctx: &BuiltinCtx,
    canonical_stack: &Path,
    stack_dir: &Path,
    parts: &mut Vec<String>,
) {
    for rel in destination_bind_rels(&ctx.workspace.host_root, stack_dir) {
        parts.push(format!(
            "destination bind {}: post-up={}",
            canonical_stack.join(&rel).display(),
            bind_state_kind(&stack_dir.join(&rel))
        ));
    }
}

/// Fold the per-bind telemetry emitted during this sync call (plus the
/// post-failure re-stat lines) into the error suffix, so the lines
/// survive the error path into the stage output instead of living
/// only in `parts` (which the returned error discards).
fn bind_telemetry_suffix(parts: &[String], from: usize, post_failure: &[String]) -> String {
    let mut lines: Vec<&str> = parts[from..]
        .iter()
        .map(String::as_str)
        .filter(|line| line.starts_with("destination bind "))
        .collect();
    lines.extend(post_failure.iter().map(String::as_str));
    if lines.is_empty() {
        String::new()
    } else {
        format!("\n{}", lines.join("\n"))
    }
}

/// Snapshot every destination **after** proving its parent stays inside the
/// stack: a directory symlink escaping the stack is refused by name before
/// the target is read, so an external file is never opened.
fn snapshot_destinations(
    canonical_stack: &Path,
    stack_dir: &Path,
    rels: &[PathBuf],
) -> Result<DriftSnapshot> {
    let mut snapshot = DriftSnapshot::new();
    for rel in rels {
        let destination = stack_dir.join(rel);
        ensure_parent_contained(canonical_stack, &destination)?;
        let _ = remove_empty_destination_dir(&destination)?;
        match std::fs::symlink_metadata(&destination) {
            Ok(metadata) if metadata.is_dir() => bail!(
                "sync destination {} is a directory; refusing to replace it",
                destination.display()
            ),
            Ok(_) => {
                let bytes = std::fs::read(&destination).with_context(|| {
                    format!("reading pre-sync destination {}", destination.display())
                })?;
                snapshot.insert(rel.clone(), Some(sha256_hex(&bytes)));
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                snapshot.insert(rel.clone(), None);
            }
            Err(err) => {
                return Err(err).with_context(|| {
                    format!("inspecting pre-sync destination {}", destination.display())
                });
            }
        }
    }
    Ok(snapshot)
}

/// Recheck one destination immediately before its rename: the parent must
/// still canonicalize inside the stack and the current hash (or absence)
/// must still match the snapshot.
fn recheck_before_rename(
    canonical_stack: &Path,
    destination: &Path,
    rel: &Path,
    snapshot: &DriftSnapshot,
) -> Result<()> {
    ensure_parent_contained(canonical_stack, destination)?;
    let expected = snapshot.get(rel).cloned().unwrap_or(None);
    match std::fs::symlink_metadata(destination) {
        Ok(metadata) if metadata.is_dir() => bail!(
            "drift detected for {}: destination became a directory before its rename; refusing to overwrite it",
            rel.display()
        ),
        Ok(_) => {
            let current = sha256_hex(
                &std::fs::read(destination).with_context(|| {
                    format!("reading destination before rename {}", destination.display())
                })?,
            );
            if expected.as_deref() != Some(current.as_str()) {
                bail!(
                    "drift detected for {}: destination changed externally between the sync snapshot and its rename (snapshot {:?}, current {}); refusing to overwrite it",
                    rel.display(),
                    expected,
                    current
                );
            }
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            if expected.is_some() {
                bail!(
                    "drift detected for {}: destination disappeared after the sync snapshot; refusing to write it",
                    rel.display()
                );
            }
        }
        Err(err) => {
            return Err(err).with_context(|| {
                format!("inspecting destination before rename {}", destination.display())
            });
        }
    }
    Ok(())
}

/// Absolute host scripts dir of the destination stack, the single owner of
/// that value: the setup rule (`$(pwd)/executor/scripts`) applied to the
/// production stack root.
fn stack_hub_scripts_dir(stack_dir: &Path) -> String {
    normalize_lexical(&stack_dir.join(SYNC_REPO_SCRIPTS))
        .to_string_lossy()
        .into_owned()
}

/// Rewrite only `HUB_SCRIPTS_DIR` in the promoted `.env` to the destination
/// stack's absolute scripts dir (never leak the disposable run workspace
/// path into the real stack); every other key/line stays byte-identical.
fn rewrite_env_hub_scripts_dir(env_text: &str, stack_dir: &Path) -> Result<String> {
    let target = stack_hub_scripts_dir(stack_dir);
    if target.contains('\n') || target.contains('\r') {
        bail!("stack scripts dir for HUB_SCRIPTS_DIR contains a newline");
    }
    let mut out = String::new();
    let mut replaced = false;
    for line in env_text.split_inclusive('\n') {
        let body = line.strip_suffix('\n').unwrap_or(line);
        let ending = if line.ends_with("\r\n") {
            "\r\n"
        } else if line.ends_with('\n') {
            "\n"
        } else {
            ""
        };
        let body = body.strip_suffix('\r').unwrap_or(body);
        let key = body.split_once('=').map(|(key, _)| key.trim());
        if key == Some("HUB_SCRIPTS_DIR") {
            out.push_str(&format!("HUB_SCRIPTS_DIR={target}{ending}"));
            replaced = true;
        } else {
            out.push_str(line);
        }
    }
    if !replaced {
        if !out.is_empty() && !out.ends_with('\n') {
            out.push('\n');
        }
        out.push_str(&format!("HUB_SCRIPTS_DIR={target}\n"));
    }
    Ok(out)
}

/// Destination `.env` keys that always win over the generated ones when
/// the destination carries a non-empty value: the ingress ports actually
/// published, the destination project identity and the values derived
/// from them. The generated run validates under ephemeral ports/project;
/// promoting those would repoint a live stack at ports it does not
/// publish and under a project that is not its own.
const DESTINATION_ENV_PRESERVE_KEYS: &[&str] = &[
    "COMPOSE_PROJECT_NAME",
    "NGINX_HTTP_PORT",
    "NGINX_ALT_PORT",
    "NAME_PREFIX",
    "HUB_EXECUTOR_NETWORK",
    "SONARR_BASE",
    "MEDIA_NET_SUBNET",
];

/// Parse `.env` text into an ordered map (comments and blank lines
/// skipped; later keys win, matching [`read_run_env`]).
fn parse_env_text(text: &str) -> BTreeMap<String, String> {
    let mut values = BTreeMap::new();
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        if let Some((key, value)) = line.split_once('=') {
            values.insert(key.trim().to_string(), value.trim().to_string());
        }
    }
    values
}

/// Destination subnet decision for one production sync (DEST-4): the
/// subnet newly allocated for the destination in this sync, alongside
/// the ephemeral generated subnet it replaces. Both `None` when the
/// destination keeps its own subnet or no allocation applies.
#[derive(Debug, Clone)]
struct DestinationSubnet {
    allocated: Option<CidrV4>,
    ephemeral: Option<CidrV4>,
}

/// Daemon view for the destination allocation: the socket declared in
/// the sync context env (`DOCKER_SOCKET`, the same carrier the seam
/// uses for the environment stack dir/project), else the platform
/// default socket.
fn destination_subnet_source(ctx: &BuiltinCtx) -> DockerNetworkSubnets {
    DockerNetworkSubnets::new(
        env_value(ctx, &["DOCKER_SOCKET"])
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from(crate::platform::docker_socket_default())),
    )
}

/// Compute the destination subnet once, before any sync write: a
/// destination `.env` carrying `MEDIA_NET_SUBNET` keeps it untouched
/// (no allocation, no daemon listing); a destination without one gets
/// a freshly allocated subnet — probed against the daemon, ephemeral
/// network included — only when the generated `.env` carries the
/// ephemeral allocation to replace. Listing failure is fail-closed
/// and named, mirroring [`apply_media_net_subnet`].
fn resolve_destination_subnet(
    ctx: &BuiltinCtx,
    stack_dir: &Path,
    values: &BTreeMap<String, String>,
    source: &dyn NetworkSubnetSource,
) -> Result<DestinationSubnet> {
    let none = DestinationSubnet {
        allocated: None,
        ephemeral: None,
    };
    let Some(raw_ephemeral) = values
        .get("MEDIA_NET_SUBNET")
        .map(|value| value.trim())
        .filter(|value| !value.is_empty())
    else {
        return Ok(none);
    };
    let dest_env = stack_dir.join(".env");
    let dest_subnet = match std::fs::read_to_string(&dest_env) {
        Ok(text) => parse_env_text(&text)
            .get("MEDIA_NET_SUBNET")
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty()),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => None,
        Err(err) => {
            return Err(err)
                .with_context(|| format!("reading destination .env {}", dest_env.display()));
        }
    };
    if dest_subnet.is_some() {
        return Ok(none);
    }
    let ephemeral = CidrV4::parse(raw_ephemeral).with_context(|| {
        format!("generated .env MEDIA_NET_SUBNET {raw_ephemeral:?} is not a valid IPv4 CIDR")
    })?;
    match source.existing_subnets() {
        Ok(subnets) => {
            let allocated = allocate_media_subnet(&subnets)?;
            Ok(DestinationSubnet {
                allocated: Some(allocated),
                ephemeral: Some(ephemeral),
            })
        }
        Err(err) => Err(anyhow!(
            "listing Docker network subnets failed (failing closed, refusing to allocate destination MEDIA_NET_SUBNET without the daemon view): {}",
            redact_secrets(&err.to_string(), &ctx.redactions)
        )),
    }
}

/// Stamp the destination whitelist prefix into the promoted
/// transmission settings: only when a new destination subnet was
/// allocated in this sync, the ephemeral subnet's derived prefix is
/// replaced by the destination's. Otherwise bytes pass through.
fn stamp_destination_settings(
    bytes: &[u8],
    rel: &Path,
    destination_subnet: &DestinationSubnet,
) -> Result<Vec<u8>> {
    let (Some(ephemeral), Some(allocated)) =
        (&destination_subnet.ephemeral, &destination_subnet.allocated)
    else {
        return Ok(bytes.to_vec());
    };
    let text = String::from_utf8(bytes.to_vec())
        .with_context(|| format!("promoted {} is not valid UTF-8", rel.display()))?;
    Ok(text
        .replace(
            &subnet_whitelist_prefix(ephemeral),
            &subnet_whitelist_prefix(allocated),
        )
        .into_bytes())
}

/// Destination ports decision for one production sync (DEST-5): the
/// ingress ports newly allocated for the destination in this sync,
/// stamped into the promoted `.env` in place of the ephemeral
/// generated ones. Both `None` when the destination already carries
/// its own ports (preservation stays byte-identical, no allocation).
#[derive(Debug, Clone, Default)]
struct DestinationPorts {
    http_port: Option<u16>,
    alt_port: Option<u16>,
    /// Generated (`ephemeral`) alt port the allocated one replaces;
    /// set only when an alt port was allocated, so the loopback
    /// `SONARR_BASE` rewrite can recognise the generated base.
    ephemeral_alt_port: Option<u16>,
}

/// Compute the destination ports once, before any sync write: a
/// destination `.env` carrying both `NGINX_HTTP_PORT` and
/// `NGINX_ALT_PORT` keeps them untouched (no allocation against the
/// published view); a destination missing either key gets the missing
/// ports freshly allocated with the existing [`PortAllocator`]
/// seeded from the daemon-published ports the seam already applied
/// to the context (the live validation stack's ports included),
/// using the generated values as preferences. Exhaustion is a named
/// fail-closed error before any write, mirroring
/// [`resolve_destination_subnet`].
fn resolve_destination_ports(
    ctx: &BuiltinCtx,
    stack_dir: &Path,
    values: &BTreeMap<String, String>,
) -> Result<DestinationPorts> {
    let none = DestinationPorts {
        http_port: None,
        alt_port: None,
        ephemeral_alt_port: None,
    };
    let dest_env = stack_dir.join(".env");
    let dest = if dest_env.symlink_metadata().is_ok() {
        let text = std::fs::read_to_string(&dest_env)
            .with_context(|| format!("reading destination .env {}", dest_env.display()))?;
        parse_env_text(&text)
    } else {
        BTreeMap::new()
    };
    let dest_value = |key: &str| {
        dest.get(key)
            .map(|value| value.trim())
            .filter(|value| !value.is_empty())
    };
    let dest_http = dest_value("NGINX_HTTP_PORT");
    let dest_alt = dest_value("NGINX_ALT_PORT");
    if dest_http.is_some() && dest_alt.is_some() {
        return Ok(none);
    }
    let generated_port = |key: &str| -> Result<u16> {
        let raw = values
            .get(key)
            .map(|value| value.trim())
            .filter(|value| !value.is_empty())
            .ok_or_else(|| {
                anyhow!("generated .env is missing {key}; refusing to allocate destination ports")
            })?;
        raw.parse::<u16>().map_err(|_| {
            anyhow!(
                "generated .env {key}={raw:?} is not a port number; refusing to allocate destination ports"
            )
        })
    };
    let mut allocator = PortAllocator::with_taken(ctx.published_ports.clone());
    // A preserved destination port must never be handed out again as
    // the other ingress port of this same destination.
    for raw in [dest_http, dest_alt].into_iter().flatten() {
        if let Ok(port) = raw.parse::<u16>() {
            allocator.taken.insert(port);
        }
    }
    let mut decision = none;
    if dest_http.is_none() {
        let preference = generated_port("NGINX_HTTP_PORT")?;
        decision.http_port = Some(allocator.allocate(preference).map_err(|err| {
            anyhow!(
                "allocating destination NGINX_HTTP_PORT failed (failing closed, refusing to allocate destination ports without a free port): {err}"
            )
        })?);
    }
    if dest_alt.is_none() {
        let preference = generated_port("NGINX_ALT_PORT")?;
        decision.alt_port = Some(allocator.allocate(preference).map_err(|err| {
            anyhow!(
                "allocating destination NGINX_ALT_PORT failed (failing closed, refusing to allocate destination ports without a free port): {err}"
            )
        })?);
        decision.ephemeral_alt_port = Some(preference);
    }
    Ok(decision)
}

/// Rewrite the port of a generated loopback `SONARR_BASE` to the
/// destination alt port allocated in this sync, keeping the promoted
/// `.env` self-consistent. Only the generated shape qualifies: a
/// loopback authority whose port is the ephemeral alt port being
/// replaced. Anything else (LAN host, foreign port, no port) passes
/// through untouched as `None`.
fn rewrite_loopback_sonarr_base(
    value: &str,
    ephemeral_alt_port: Option<u16>,
    allocated_alt_port: u16,
) -> Option<String> {
    let ephemeral_alt_port = ephemeral_alt_port?;
    let trimmed = value.trim();
    let (scheme, rest) = if let Some(rest) = trimmed.strip_prefix("http://") {
        ("http", rest)
    } else if let Some(rest) = trimmed.strip_prefix("https://") {
        ("https", rest)
    } else {
        return None;
    };
    let (authority, path) = match rest.split_once('/') {
        Some((authority, tail)) => (authority, format!("/{tail}")),
        None => (rest, String::new()),
    };
    let (host, raw_port) = authority.rsplit_once(':')?;
    if !matches!(host, "127.0.0.1" | "localhost" | "[::1]") {
        return None;
    }
    if raw_port.parse::<u16>().ok() != Some(ephemeral_alt_port) {
        return None;
    }
    Some(format!("{scheme}://{host}:{allocated_alt_port}{path}"))
}

/// Merge the generated `.env` with the destination stack's current one
/// before promotion: destination ports, project identity (and its
/// derived prefix/network/base/subnet) and existing secrets the
/// generated file does not carry (e.g. `PLAYER_TOKEN`) survive; every
/// other generated key wins. A destination key that only exists there
/// is appended only when it is preserved or secret-looking. When the
/// destination lacks `COMPOSE_PROJECT_NAME`, the environment's declared
/// project (`environment_project`) names it — never the ephemeral
/// validation project. `HUB_SCRIPTS_DIR` is rewritten to the destination
/// stack last, as before.
fn merge_destination_env(
    generated: &str,
    destination: Option<&str>,
    stack_dir: &Path,
    environment_project: Option<&str>,
    destination_subnet: &DestinationSubnet,
    destination_ports: &DestinationPorts,
) -> Result<String> {
    let dest = destination.map(parse_env_text).unwrap_or_default();
    let dest_value = |key: &str| dest.get(key).filter(|value| !value.trim().is_empty());
    let generated_values = parse_env_text(generated);
    let generated_project = generated_values
        .get("COMPOSE_PROJECT_NAME")
        .filter(|value| !value.trim().is_empty())
        .cloned();
    let effective_project = dest_value("COMPOSE_PROJECT_NAME")
        .cloned()
        .or_else(|| {
            environment_project
                .map(str::trim)
                .filter(|name| !name.is_empty())
                .map(str::to_string)
        })
        .or_else(|| generated_project.clone());
    if let Some(project) = &effective_project {
        if project.contains('\n') || project.contains('\r') {
            bail!("destination project name contains a newline");
        }
    }
    // Derived identity follows the effective project only when the
    // destination does not carry the key itself (the preserve branch
    // above already took those) and the effective project differs from
    // the ephemeral generated one.
    let derived_identity = |key: &str| -> Option<String> {
        if dest_value(key).is_some() {
            return None;
        }
        let effective = effective_project.as_ref()?;
        if Some(effective) == generated_project.as_ref() {
            return None;
        }
        Some(match key {
            "NAME_PREFIX" => format!("{effective}-"),
            _ => format!("{effective}_media_net"),
        })
    };
    let mut out = String::new();
    for line in generated.split_inclusive('\n') {
        let ending = if line.ends_with("\r\n") {
            "\r\n"
        } else if line.ends_with('\n') {
            "\n"
        } else {
            ""
        };
        let body = line.strip_suffix('\n').unwrap_or(line);
        let body = body.strip_suffix('\r').unwrap_or(body);
        let Some((key_raw, gen_value)) = body.split_once('=') else {
            out.push_str(line);
            continue;
        };
        let key = key_raw.trim();
        // DEST-4 stamp: only when a destination subnet was newly
        // allocated in this sync, it replaces the ephemeral generated
        // subnet and its derived whitelist prefix.
        // DEST-5 stamp: only for ports the destination lacks (a
        // preserved destination port always wins below), the newly
        // allocated destination port replaces the ephemeral generated
        // one; when the alt port was allocated, a generated loopback
        // SONARR_BASE follows it — never over a SONARR_BASE the
        // destination itself carries.
        let stamped = match key {
            "NGINX_HTTP_PORT" => destination_ports.http_port.map(|port| port.to_string()),
            "NGINX_ALT_PORT" => destination_ports.alt_port.map(|port| port.to_string()),
            "SONARR_BASE" => destination_ports.alt_port.and_then(|allocated_alt| {
                if dest_value("SONARR_BASE").is_some() {
                    return None;
                }
                rewrite_loopback_sonarr_base(
                    gen_value,
                    destination_ports.ephemeral_alt_port,
                    allocated_alt,
                )
            }),
            "MEDIA_NET_SUBNET" => destination_subnet
                .allocated
                .as_ref()
                .map(|subnet| subnet.to_string()),
            "WHITELIST" => match (&destination_subnet.ephemeral, &destination_subnet.allocated) {
                (Some(ephemeral), Some(allocated)) => {
                    let replaced = gen_value.replace(
                        &subnet_whitelist_prefix(ephemeral),
                        &subnet_whitelist_prefix(allocated),
                    );
                    (replaced != gen_value).then_some(replaced)
                }
                _ => None,
            },
            _ => None,
        };
        let replacement = stamped
            .or_else(|| {
                DESTINATION_ENV_PRESERVE_KEYS
                    .contains(&key)
                    .then(|| dest_value(key).cloned())
                    .flatten()
            })
            .or_else(|| {
                if key == "COMPOSE_PROJECT_NAME" {
                    effective_project.clone()
                } else {
                    None
                }
            })
            .or_else(|| {
                if matches!(key, "NAME_PREFIX" | "HUB_EXECUTOR_NETWORK") {
                    derived_identity(key)
                } else {
                    None
                }
            })
            .or_else(|| {
                if is_secret_env_key(key) && gen_value.trim().is_empty() {
                    dest_value(key).cloned()
                } else {
                    None
                }
            });
        match replacement {
            Some(value) => out.push_str(&format!("{key}={value}{ending}")),
            None => out.push_str(line),
        }
    }
    for (key, value) in &dest {
        if generated_values.contains_key(key) || value.trim().is_empty() {
            continue;
        }
        if DESTINATION_ENV_PRESERVE_KEYS.contains(&key.as_str()) || is_secret_env_key(key) {
            if !out.is_empty() && !out.ends_with('\n') {
                out.push('\n');
            }
            out.push_str(&format!("{key}={value}\n"));
        }
    }
    rewrite_env_hub_scripts_dir(&out, stack_dir)
}

/// Write one planned file after the containment, drift and backup gates.
/// The caller owns the rollback list; this function appends the entry as
/// soon as the destination is renamed, so a post-rename mismatch is rolled
/// back too.
fn write_sync_file(
    run_root: &Path,
    canonical_stack: &Path,
    stack_dir: &Path,
    backup_dir: &Path,
    rel: &Path,
    snapshot: &DriftSnapshot,
    environment_project: Option<&str>,
    destination_subnet: &DestinationSubnet,
    destination_ports: &DestinationPorts,
    before_rename: Option<&dyn Fn(&Path)>,
    writes: &mut Vec<SyncWrite>,
) -> Result<()> {
    let source = run_root.join(rel);
    let source_bytes = std::fs::read(&source)
        .with_context(|| format!("reading sync source {}", source.display()))?;
    let destination = stack_dir.join(rel);
    // Containment before inspecting (and before any read of the target).
    ensure_parent_contained(canonical_stack, &destination)?;
    // A daemon-created empty directory may have (re)appeared since the
    // snapshot; remove it here too so the metadata gate below sees the
    // same absent target the snapshot recorded.
    let _ = remove_empty_destination_dir(&destination)?;

    let metadata = match std::fs::symlink_metadata(&destination) {
        Ok(metadata) if metadata.is_dir() => bail!(
            "sync destination {} is a directory; refusing to replace it",
            destination.display()
        ),
        Ok(metadata) => Some(metadata),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => None,
        Err(err) => {
            return Err(err).with_context(|| {
                format!("inspecting sync destination {}", destination.display())
            });
        }
    };

    // Existing destination bytes, read once after the containment gate:
    // the `.env` merge and the drift/backup gate below share this view
    // of the target (the snapshot comparison still refuses drift).
    let existing_bytes: Option<Vec<u8>> =
        match &metadata {
            Some(_) => Some(std::fs::read(&destination).with_context(|| {
                format!("reading pre-sync destination {}", destination.display())
            })?),
            None => None,
        };
    let bytes = if rel == Path::new(".env") {
        let text = String::from_utf8(source_bytes)
            .with_context(|| format!("generated .env {} is not valid UTF-8", source.display()))?;
        let dest_text = match &existing_bytes {
            Some(bytes) => Some(String::from_utf8(bytes.clone()).with_context(|| {
                format!(
                    "destination .env {} is not valid UTF-8",
                    destination.display()
                )
            })?),
            None => None,
        };
        merge_destination_env(
            &text,
            dest_text.as_deref(),
            stack_dir,
            environment_project,
            destination_subnet,
            destination_ports,
        )?
        .into_bytes()
    } else if rel == Path::new("transmission/config/settings.json") {
        stamp_destination_settings(&source_bytes, rel, destination_subnet)?
    } else {
        source_bytes
    };
    let expected_after = sha256_hex(&bytes);

    let (backup, permissions_before, sha256_before) = match metadata {
        Some(_) => {
            let previous = existing_bytes.expect("existing destination bytes were read above");
            let current = sha256_hex(&previous);
            let expected = snapshot.get(rel).cloned().unwrap_or(None);
            if expected.as_deref() != Some(current.as_str()) {
                bail!(
                    "drift detected for {}: destination changed externally between the sync snapshot and its write (snapshot {:?}, current {}); refusing to overwrite it",
                    rel.display(),
                    expected,
                    current
                );
            }
            let permissions = std::fs::metadata(&destination)
                .map(|meta| meta.permissions())
                .with_context(|| {
                    format!("reading permissions of {}", destination.display())
                })?;
            let backup_path = backup_dir.join(rel);
            write_atomic(&backup_path, &previous, Some(&permissions), None)?;
            (Some(backup_path), Some(permissions), Some(current))
        }
        None => (None, None, None),
    };

    // A new destination inherits the source permissions; an existing one
    // keeps its own (applied to the tmp before the rename).
    let permissions = match &permissions_before {
        Some(permissions) => permissions.clone(),
        None => std::fs::metadata(&source)
            .map(|meta| meta.permissions())
            .with_context(|| format!("reading permissions of {}", source.display()))?,
    };
    let pre_rename = || {
        recheck_before_rename(canonical_stack, &destination, rel, snapshot)?;
        // Test seam: a concurrent actor can move the parent exactly here.
        if let Some(hook) = before_rename {
            hook(&destination);
        }
        Ok(())
    };
    write_atomic(
        &destination,
        &bytes,
        Some(&permissions),
        Some(&pre_rename as &dyn Fn() -> Result<()>),
    )?;
    // From here on the destination IS modified: record it before the
    // post-rename verification so any error rolls this file back as well.
    writes.push(SyncWrite {
        rel: rel.to_path_buf(),
        destination: destination.clone(),
        backup,
        permissions_before,
        sha256_before,
        sha256_after: expected_after.clone(),
    });
    // Post-rename containment FIRST: if the parent was redirected between
    // the gate and the rename, the bytes read back through the same path
    // could look right while the write landed outside the stack.
    ensure_parent_contained(canonical_stack, &destination).map_err(|err| {
        anyhow!(
            "drift detected for {} after writing: destination parent escaped the stack dir; {err:#}",
            rel.display()
        )
    })?;
    let written = sha256_hex(
        &std::fs::read(&destination).with_context(|| {
            format!("reading back written destination {}", destination.display())
        })?,
    );
    if written != expected_after {
        bail!(
            "drift detected for {} after writing: destination hash {} differs from the source hash {} (residual rename window); refusing to accept it",
            rel.display(),
            written,
            expected_after
        );
    }
    Ok(())
}

/// Apply the planned copy/promotion with drift checks, backup and atomic
/// writes. Any error after the first write (a later source/destination
/// read included) rolls the applied ones back before returning.
fn apply_production_sync(
    ctx: &BuiltinCtx,
    stack_dir: &Path,
    canonical_stack: &Path,
    rels: &[PathBuf],
    destination_subnet: &DestinationSubnet,
    destination_ports: &DestinationPorts,
    parts: &mut Vec<String>,
) -> Result<Vec<SyncWrite>> {
    let run_root = &ctx.workspace.host_root;
    let backup_dir = run_root
        .join(SYNC_BACKUP_DIR)
        .join(chrono::Utc::now().format("%Y%m%dT%H%M%SZ").to_string());
    // Snapshot before anything else touches the destination (and before the
    // backup dir exists): containment + hash of every target.
    let snapshot = snapshot_destinations(canonical_stack, stack_dir, rels)?;
    // Created even when nothing is replaced, so the manifest's backup_dir
    // always names an existing directory of this attempt.
    std::fs::create_dir_all(&backup_dir)
        .with_context(|| format!("creating sync backup dir {}", backup_dir.display()))?;
    let mut writes: Vec<SyncWrite> = Vec::new();

    for rel in rels {
        if let Err(err) = write_sync_file(
            run_root,
            canonical_stack,
            stack_dir,
            &backup_dir,
            rel,
            &snapshot,
            env_value(ctx, &["ENVIRONMENT_PROJECT_NAME"]),
            destination_subnet,
            destination_ports,
            ctx.before_rename
                .as_deref()
                .map(|hook| hook as &dyn Fn(&Path)),
            &mut writes,
        ) {
            let failures = rollback_sync_writes(canonical_stack, &writes);
            return Err(anyhow!(
                "{err:#}\nsync aborted at {}; {}",
                rel.display(),
                rollback_note(&failures)
            ));
        }
    }

    let manifest = serde_json::json!({
        "run_id": ctx.run_id,
        "project_name": ctx.project_name,
        "stack_dir": stack_dir.to_string_lossy(),
        "created_at": chrono::Utc::now().to_rfc3339(),
        "backup_dir": backup_dir.to_string_lossy(),
        "files": writes.iter().map(|write| serde_json::json!({
            "path": write.rel.to_string_lossy(),
            "destination": write.destination.to_string_lossy(),
            "backup": write.backup.as_ref().map(|path| path.to_string_lossy().into_owned()),
            "existed_before": write.backup.is_some(),
            "sha256_before": write.sha256_before,
            "sha256_after": write.sha256_after,
        })).collect::<Vec<_>>(),
    });
    let manifest_path = run_root.join(SYNC_BACKUP_MANIFEST);
    if let Err(err) = write_atomic(
        &manifest_path,
        format!("{manifest}\n").as_bytes(),
        None,
        None,
    ) {
        let failures = rollback_sync_writes(canonical_stack, &writes);
        return Err(anyhow!(
            "{err:#}\nwriting the sync backup manifest {}; {}",
            manifest_path.display(),
            rollback_note(&failures)
        ));
    }
    parts.push(format!(
        "promoted {} files into {} (backup at {})",
        writes.len(),
        stack_dir.display(),
        backup_dir.display()
    ));
    Ok(writes)
}

/// Restart files of the destination: `DEPLOY_FILES` when the context
/// carries it (mirroring pipeline-restart-hub.sh), otherwise the promoted
/// `COMPOSE_FILE` from the generated `.env`. Names are relative to the
/// stack dir; absolute or escaping entries are refused.
fn restart_compose_files(
    ctx: &BuiltinCtx,
    values: &BTreeMap<String, String>,
) -> Result<Vec<PathBuf>> {
    let raw = env_value(ctx, &["DEPLOY_FILES"])
        .map(str::to_string)
        .or_else(|| values.get("COMPOSE_FILE").cloned())
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| {
            anyhow!(
                "production sync restart needs DEPLOY_FILES or a COMPOSE_FILE in the generated .env"
            )
        })?;
    let files: Vec<PathBuf> = raw
        .split(':')
        .map(str::trim)
        .filter(|name| !name.is_empty())
        .map(PathBuf::from)
        .collect();
    for file in &files {
        if file.is_absolute()
            || file
                .components()
                .any(|component| !matches!(component, std::path::Component::Normal(_)))
        {
            bail!(
                "restart compose file {} must be a plain name relative to the stack dir",
                file.display()
            );
        }
    }
    Ok(files)
}

/// Candidate container names for one compose service, most specific
/// first: the generated `NAME_PREFIX` + service, then the compose
/// defaults of the project (`<project>-<service>-1`, `<project>-<service>`).
fn service_container_candidates(
    values: &BTreeMap<String, String>,
    service: &str,
) -> Vec<String> {
    let mut candidates: Vec<String> = Vec::new();
    let mut push = |name: String| {
        if !name.trim().is_empty() && !candidates.contains(&name) {
            candidates.push(name);
        }
    };
    if let Some(prefix) = values
        .get("NAME_PREFIX")
        .map(|value| value.trim())
        .filter(|value| !value.is_empty())
    {
        push(format!("{prefix}{service}"));
    }
    if let Some(project) = values
        .get("COMPOSE_PROJECT_NAME")
        .map(|value| value.trim())
        .filter(|value| !value.is_empty())
    {
        push(format!("{project}-{service}-1"));
        push(format!("{project}-{service}"));
    }
    candidates
}

/// Wait for a service container to report healthy through the container
/// health seam, with a named deadline. Timeout is a named error naming
/// the service, the deadline label and every container tried.
fn wait_for_service_health(
    ctx: &BuiltinCtx,
    values: &BTreeMap<String, String>,
    service: &str,
    timeout: u64,
    deadline_label: &str,
    parts: &mut Vec<String>,
) -> Result<String> {
    let probe = ctx.service_health.as_deref().ok_or_else(|| {
        anyhow!(
            "{service} health wait requires the container health probe (service_health seam missing)"
        )
    })?;
    let candidates = service_container_candidates(values, service);
    if candidates.is_empty() {
        bail!(
            "cannot name the {service} container (no NAME_PREFIX or COMPOSE_PROJECT_NAME in the generated .env)"
        );
    }
    let deadline = Duration::from_secs(timeout);
    let started = std::time::Instant::now();
    loop {
        if let Some(name) = candidates.iter().find(|name| probe.healthy(name)) {
            parts.push(format!("{service} {name} healthy"));
            // TEL-1: the observation instant is taken at the first
            // healthy probe; the snapshot inspect runs outside the
            // collector lock and may legitimately be absent.
            let healthy_at = telemetry_now();
            let snapshot = probe.snapshot(name);
            lock_telemetry(ctx).record_healthy(
                &format!("wait:{deadline_label}"),
                service,
                name,
                healthy_at,
                snapshot.as_ref(),
            );
            return Ok(name.clone());
        }
        if started.elapsed() >= deadline {
            bail!(
                "{service} did not become healthy within {timeout}s (deadline {deadline_label}); containers tried: {}",
                candidates.join(", ")
            );
        }
        let remaining = deadline.saturating_sub(started.elapsed());
        std::thread::sleep(HUB_HEALTH_POLL.min(remaining));
    }
}

/// Wait for the hub container to report healthy, with a named deadline.
/// Timeout is a named error (the caller rolls the promotion back).
fn wait_for_hub_health(
    ctx: &BuiltinCtx,
    values: &BTreeMap<String, String>,
    parts: &mut Vec<String>,
) -> Result<()> {
    let timeout = match env_value(ctx, &["HUB_HEALTH_TIMEOUT_SECS"]) {
        Some(raw) => raw.parse::<u64>().map_err(|_| {
            anyhow!("HUB_HEALTH_TIMEOUT_SECS must be a whole number of seconds (got {raw:?})")
        })?,
        None => HUB_HEALTH_TIMEOUT_SECS,
    };
    lock_progress(ctx).enter_wait("hub healthy", Some(timeout));
    wait_for_service_health(ctx, values, "hub", timeout, "hub-health", parts)?;
    lock_progress(ctx).complete_substep("hub healthy");
    Ok(())
}

/// Rebuild the executor image from the destination scripts through the
/// typed CLI sibling (argv only, identity bind of the stack dir).
fn rebuild_hub_executor(
    ctx: &BuiltinCtx,
    stack_dir: &Path,
    parts: &mut Vec<String>,
) -> Result<()> {
    let runner = ctx.sibling_runner.as_deref().ok_or_else(|| {
        anyhow!("production sync requires the sibling command runner (docker build seam missing)")
    })?;
    let executor = stack_dir.join("executor");
    let argv = vec![
        "build".to_string(),
        "-t".to_string(),
        HUB_EXECUTOR_IMAGE.to_string(),
        executor.to_string_lossy().into_owned(),
    ];
    let output = runner
        .run(&CommandRequest {
            workdir: stack_dir.to_path_buf(),
            argv,
            env: BTreeMap::new(),
        })
        .with_context(|| format!("rebuilding {HUB_EXECUTOR_IMAGE} through the sibling"))?;
    if output.exit_code != 0 {
        bail!(
            "rebuilding {HUB_EXECUTOR_IMAGE} exited {}: {}",
            output.exit_code,
            redact_tail(&output.stdout, &ctx.redactions)
        );
    }
    parts.push(format!(
        "{HUB_EXECUTOR_IMAGE} rebuilt from {}",
        executor.display()
    ));
    Ok(())
}

/// Bring the destination stack up (`up -d --force-recreate`) under the
/// project identity carried by `values` (the merged destination `.env`
/// for the update, the restored one for the rollback restore). The full
/// recreate is deliberate: promoted bind-mounted configuration (nginx,
/// events, transmission settings) is only re-read when its container is
/// recreated, and a hub-only restart would leave the rest of the stack
/// on the previous configuration.
fn up_destination_stack(
    ctx: &BuiltinCtx,
    stack_dir: &Path,
    values: &BTreeMap<String, String>,
    canonical_stack: &Path,
    parts: &mut Vec<String>,
) -> Result<()> {
    // Bind guarantee first: a refused guarantee means no transport call
    // at all, so the daemon never creates a directory at a file bind.
    // Each bind's resolved path and guarantee outcome lands in the act
    // parts (BIND-1 telemetry), proving per-file state at this up.
    for rel in destination_bind_rels(&ctx.workspace.host_root, stack_dir) {
        let resolved = canonical_stack.join(&rel);
        match ensure_destination_bind_file(ctx, canonical_stack, stack_dir, &rel) {
            Ok(outcome) => parts.push(format!(
                "destination bind {}: {}",
                resolved.display(),
                outcome.token()
            )),
            Err(err) => {
                parts.push(format!(
                    "destination bind {}: bail: {err:#}",
                    resolved.display()
                ));
                return Err(err);
            }
        }
    }
    let files = restart_compose_files(ctx, values)?;
    let project_name = values
        .get("COMPOSE_PROJECT_NAME")
        .map(|value| value.trim())
        .filter(|value| !value.is_empty())
        .unwrap_or(ctx.project_name.as_str())
        .to_string();
    let request = ComposeRequest {
        workspace_host: stack_dir.to_path_buf(),
        project_name: project_name.clone(),
        files,
        args: vec![
            "up".to_string(),
            "-d".to_string(),
            "--force-recreate".to_string(),
        ],
        // Compose reads the destination `.env` from `--project-directory`;
        // no run secret travels in the sibling process env.
        env: BTreeMap::new(),
    };
    // TEL-1: identity of the DESTINATION project (the local variable
    // above, from the destination values) before/after the recreate.
    let before_up = sweep_project_telemetry(ctx, &project_name, "destination-up-before");
    let output = match ctx.transport.run_compose(&request).with_context(|| {
        format!(
            "bringing up the destination stack in {}",
            stack_dir.display()
        )
    }) {
        Ok(output) => output,
        Err(err) => {
            push_post_up_bind_lines(ctx, canonical_stack, stack_dir, parts);
            return Err(err);
        }
    };
    push_post_up_bind_lines(ctx, canonical_stack, stack_dir, parts);
    if output.exit_code != 0 {
        bail!(
            "bringing up the destination stack in {} (project {project_name}) exited {}: {}",
            stack_dir.display(),
            output.exit_code,
            redact_tail(&output.stdout, &ctx.redactions)
        );
    }
    parts.push(format!(
        "destination stack up in {} (project {project_name})",
        stack_dir.display()
    ));
    let after_up = sweep_project_telemetry(ctx, &project_name, "destination-up-after");
    record_diff_telemetry(ctx, "act:destination-up", &before_up, &after_up);
    Ok(())
}

/// Outcome of the rollback restore-up decision: either the destination
/// stack was actually brought up from its restored files, or the restore
/// was skipped by name without touching the transport.
enum RestoreUpOutcome {
    Restored,
    Skipped(String),
}

/// Restore-up after a rollback: bring the destination stack up again
/// strictly from the restored destination `.env` and its compose files.
/// The project identity comes from the restored `.env` (fallback
/// `ENVIRONMENT_PROJECT_NAME`), never from the ephemeral generated values
/// or `ctx.project_name`; without a restorable project or with a missing
/// restored `.env`/compose file the transport is not called and the skip
/// is named.
fn restore_destination_up(
    ctx: &BuiltinCtx,
    stack_dir: &Path,
    canonical_stack: &Path,
    parts: &mut Vec<String>,
) -> Result<RestoreUpOutcome> {
    let env_path = stack_dir.join(".env");
    let env_is_regular = std::fs::symlink_metadata(&env_path)
        .map(|metadata| metadata.is_file())
        .unwrap_or(false);
    if !env_is_regular {
        return Ok(RestoreUpOutcome::Skipped(format!(
            "no restored .env at {}",
            env_path.display()
        )));
    }
    let mut values = match read_run_env(&env_path) {
        Ok(values) => values,
        Err(err) => return Ok(RestoreUpOutcome::Skipped(format!("{err:#}"))),
    };
    let project = values
        .get("COMPOSE_PROJECT_NAME")
        .map(|value| value.trim())
        .filter(|value| !value.is_empty())
        .map(str::to_string)
        .or_else(|| env_value(ctx, &["ENVIRONMENT_PROJECT_NAME"]).map(str::to_string));
    let Some(project) = project else {
        return Ok(RestoreUpOutcome::Skipped(
            "no restorable destination project in restored .env or ENVIRONMENT_PROJECT_NAME"
                .to_string(),
        ));
    };
    values.insert("COMPOSE_PROJECT_NAME".to_string(), project);
    let files = match restart_compose_files(ctx, &values) {
        Ok(files) if !files.is_empty() => files,
        Ok(_) => {
            return Ok(RestoreUpOutcome::Skipped(
                "restored destination names no compose files".to_string(),
            ));
        }
        Err(err) => return Ok(RestoreUpOutcome::Skipped(format!("{err:#}"))),
    };
    let missing: Vec<String> = files
        .iter()
        .filter(|file| {
            !std::fs::symlink_metadata(stack_dir.join(file))
                .map(|metadata| metadata.is_file())
                .unwrap_or(false)
        })
        .map(|file| file.display().to_string())
        .collect();
    if !missing.is_empty() {
        return Ok(RestoreUpOutcome::Skipped(format!(
            "required compose files missing: {}",
            missing.join(", ")
        )));
    }
    up_destination_stack(ctx, stack_dir, &values, canonical_stack, parts)?;
    Ok(RestoreUpOutcome::Restored)
}

/// Roll the promoted files back and, when a destination up was already
/// attempted and the destination had a restorable stack before the sync
/// (a regular `.env` in an existing destination), bring the destination
/// stack up again from the restored files. First install or a partial
/// destination without a previous `.env` never calls restore-up (named
/// skip note). The outcome note names both halves; a failed restore never
/// masks the primary error.
fn rollback_writes_and_restore(
    ctx: &BuiltinCtx,
    canonical_stack: &Path,
    stack_dir: &Path,
    writes: &[SyncWrite],
    up_attempted: bool,
    had_restorable_stack: bool,
    parts: &mut Vec<String>,
) -> String {
    let failures = rollback_sync_writes(canonical_stack, writes);
    let mut note = rollback_note(&failures);
    if up_attempted {
        if !had_restorable_stack {
            note.push_str(
                "; destination restore up skipped: no previous destination stack to restore",
            );
        } else {
            match restore_destination_up(ctx, stack_dir, canonical_stack, parts) {
                Ok(RestoreUpOutcome::Restored) => {
                    note.push_str("; destination stack restored up after rollback")
                }
                Ok(RestoreUpOutcome::Skipped(reason)) => {
                    note.push_str(&format!("; destination restore up skipped: {reason}"))
                }
                Err(err) => note.push_str(&format!("; destination restore up failed: {err:#}")),
            }
        }
    }
    note
}

/// Production sync: repo copy + allowlist promotion (backup, sha256,
/// `.env` merge with the destination and rollback), executor rebuild,
/// full up of the destination stack and the hub health deadline on the
/// destination identity. Any failure after the first write restores the
/// replaced files first — and the destination stack up again when an up
/// was already attempted.
fn sync_production(
    ctx: &BuiltinCtx,
    stack_dir: &Path,
    values: &BTreeMap<String, String>,
    parts: &mut Vec<String>,
) -> Result<()> {
    lock_progress(ctx).declare_plan(vec![
        "precreate destination dirs".to_string(),
        "promote sync files".to_string(),
        "rebuild hub executor".to_string(),
        "destination up".to_string(),
        "hub healthy".to_string(),
    ]);
    // Absence is decided before `canonical_stack_dir` creates the
    // declared destination (DEST-1): any existing entry (directory,
    // regular file, symlink) keeps the selective plan — unless it has
    // no `.env` yet (DEST-5: the partial directory a rolled-back
    // first attempt leaves behind), which seeds like a fresh
    // destination so missing underlays are re-created.
    let destination_existed = stack_dir.symlink_metadata().is_ok();
    // Decided once before any write: only an existing destination with a
    // regular `.env` had a restorable stack. First install or a partial
    // destination without `.env` must never trigger restore-up.
    let had_restorable_stack = std::fs::symlink_metadata(stack_dir.join(".env"))
        .map(|metadata| metadata.is_file())
        .unwrap_or(false);
    let seed_destination = !destination_existed || !stack_dir.join(".env").is_file();
    // DEST-4: the destination subnet is decided once, before the plan
    // or any write (a listing failure refuses here, still unwritten).
    let dest_subnet =
        resolve_destination_subnet(ctx, stack_dir, values, &destination_subnet_source(ctx))?;
    // DEST-5: the destination ports are decided once, alongside the
    // subnet, still before the plan or any write (exhaustion refuses
    // here, still unwritten).
    let dest_ports = resolve_destination_ports(ctx, stack_dir, values)?;
    let rels = plan_production_sync(&ctx.workspace.host_root, seed_destination)?;
    let canonical_stack = canonical_stack_dir(stack_dir)?;
    // DEST-6: pre-create the source-tree dirs in the destination
    // (0755, as the hub user) before any write/rebuild/up, so the
    // daemon never creates a missing bind dir root-owned at the up.
    lock_progress(ctx).start_substep("precreate destination dirs");
    let created_dirs =
        precreate_destination_dirs(&ctx.workspace.host_root, stack_dir, &canonical_stack)?;
    let created_names = if created_dirs.is_empty() {
        "none".to_string()
    } else {
        created_dirs
            .iter()
            .map(|rel| rel.display().to_string())
            .collect::<Vec<_>>()
            .join(", ")
    };
    parts.push(format!(
        "pre-created {} destination dirs in {}: {}",
        created_dirs.len(),
        stack_dir.display(),
        created_names
    ));
    lock_progress(ctx).complete_substep("precreate destination dirs");
    lock_progress(ctx).start_substep("promote sync files");
    let writes = apply_production_sync(
        ctx,
        stack_dir,
        &canonical_stack,
        &rels,
        &dest_subnet,
        &dest_ports,
        parts,
    )?;
    lock_progress(ctx).complete_substep("promote sync files");
    // The destination `.env` just promoted (already merged with the
    // destination identity) is authoritative for the up project and the
    // hub health candidates — never the ephemeral generated values.
    let dest_values = read_run_env(&stack_dir.join(".env")).unwrap_or_else(|_| values.clone());
    // Index into `parts` where this call's bind telemetry starts, so
    // both error returns can fold exactly those lines (plus the
    // post-failure re-stat) into the returned error.
    let bind_telemetry_from = parts.len();
    let mut up_attempted = false;
    lock_progress(ctx).start_substep("rebuild hub executor");
    let mut finish = rebuild_hub_executor(ctx, stack_dir, parts);
    if finish.is_ok() {
        lock_progress(ctx).complete_substep("rebuild hub executor");
    }
    if finish.is_ok() {
        up_attempted = true;
        lock_progress(ctx).start_substep("destination up");
        finish = up_destination_stack(ctx, stack_dir, &dest_values, &canonical_stack, parts);
        if finish.is_ok() {
            lock_progress(ctx).complete_substep("destination up");
            finish = wait_for_hub_health(ctx, &dest_values, parts);
        }
    }
    if let Err(err) = finish {
        // Flatten the cause: the stage output and failure summary must name
        // which step failed, not only that the sync failed.
        let post_failure = post_failure_bind_lines(ctx, &canonical_stack, stack_dir);
        let note = rollback_writes_and_restore(
            ctx,
            &canonical_stack,
            stack_dir,
            &writes,
            up_attempted,
            had_restorable_stack,
            parts,
        );
        let telemetry = bind_telemetry_suffix(parts, bind_telemetry_from, &post_failure);
        return Err(anyhow!(
            "{err:#}\nproduction sync failed after writing {}; {}{}",
            stack_dir.display(),
            note,
            telemetry
        ));
    }
    let marker = ctx.workspace.host_root.join(SYNC_MARKER);
    let text = serde_json::json!({
        "run_id": ctx.run_id,
        "project_name": dest_values.get("COMPOSE_PROJECT_NAME").map(String::as_str).unwrap_or(ctx.project_name.as_str()),
        "synced": true,
        "stack_dir": stack_dir.to_string_lossy(),
    })
    .to_string();
    if let Err(err) = std::fs::write(&marker, format!("{text}\n")) {
        // Even the final marker failing rolls the promotion back: the run
        // must not stay half-registered as synced. The destination stack
        // was already brought up, so the restore up runs here too.
        let post_failure = post_failure_bind_lines(ctx, &canonical_stack, stack_dir);
        let note = rollback_writes_and_restore(
            ctx,
            &canonical_stack,
            stack_dir,
            &writes,
            up_attempted,
            had_restorable_stack,
            parts,
        );
        let telemetry = bind_telemetry_suffix(parts, bind_telemetry_from, &post_failure);
        return Err(anyhow!(
            "{err:#}\nwriting sync marker {}; {}{}",
            marker.display(),
            note,
            telemetry
        ));
    }
    parts.push(format!(
        "production sync complete at {}",
        stack_dir.display()
    ));
    Ok(())
}

/// Local sync act: validate the artifacts `ProvisionStack` generated in
/// the run root (`.env` with project/ports) and the generated fileset
/// through the transport; only after that validation passes, record the
/// sync marker there. Byte-for-byte the historical behavior.
fn sync_local(
    ctx: &BuiltinCtx,
    values: &BTreeMap<String, String>,
    parts: &mut Vec<String>,
) -> Result<Option<ActionOutcome>> {
    lock_progress(ctx).declare_plan(vec!["validate sync artifacts".to_string()]);
    lock_progress(ctx).start_substep("validate sync artifacts");
    let files = values
        .get("COMPOSE_FILE")
        .map(|raw| {
            raw.split(':')
                .filter(|name| !name.trim().is_empty())
                .map(PathBuf::from)
                .collect::<Vec<_>>()
        })
        .filter(|files| !files.is_empty())
        .map(Ok)
        .unwrap_or_else(|| {
            let vpn_enabled = resolve_vpn_enabled(ctx).unwrap_or(true);
            resolved_compose_files(ctx, vpn_enabled)
        })?;
    let req = ComposeRequest {
        workspace_host: ctx.workspace.host_root.clone(),
        project_name: ctx.project_name.clone(),
        files,
        args: vec!["config".to_string(), "--quiet".to_string()],
        env: compose_request_env(ctx),
    };
    let terminal = run_act(BuiltinAction::SyncStack, ctx, &req, "act", parts)?;
    if terminal.is_none() {
        // The marker is written only after the compose validation passed:
        // a failed validation or transport leaves no marker behind (the
        // failure summary from run_act still records what happened).
        let marker = ctx.workspace.host_root.join(SYNC_MARKER);
        let text = serde_json::json!({
            "run_id": ctx.run_id,
            "project_name": values.get("COMPOSE_PROJECT_NAME").map(String::as_str).unwrap_or(ctx.project_name.as_str()),
            "synced": true,
        })
        .to_string();
        std::fs::write(&marker, format!("{text}\n"))
            .with_context(|| format!("writing sync marker {}", marker.display()))?;
        parts.push(format!(
            "sync artifacts validated at {}",
            ctx.workspace.host_root.display()
        ));
        lock_progress(ctx).complete_substep("validate sync artifacts");
    }
    Ok(terminal)
}

/// `SyncStack` act: local runs validate the generated artifacts in place;
/// a production environment promotes them to its stack dir, rebuilds the
/// executor and restarts the hub with a health deadline.
fn sync_act(ctx: &BuiltinCtx, parts: &mut Vec<String>) -> Result<Option<ActionOutcome>> {
    let env_path = ctx.workspace.host_root.join(".env");
    if !env_path.is_file() {
        bail!(
            "sync_stack requires the generated .env at {} (run provision_stack first)",
            env_path.display()
        );
    }
    let values = read_run_env(&env_path)?;
    for key in ["COMPOSE_PROJECT_NAME", "NGINX_HTTP_PORT", "NGINX_ALT_PORT"] {
        let present = values
            .get(key)
            .map(|value| !value.trim().is_empty())
            .unwrap_or(false);
        if !present {
            bail!("generated .env is missing {key}; refusing to sync incomplete artifacts");
        }
    }
    match resolve_sync_target(ctx)? {
        SyncTarget::Local => sync_local(ctx, &values, parts),
        SyncTarget::Production(stack_dir) => {
            sync_production(ctx, &stack_dir, &values, parts)?;
            Ok(None)
        }
    }
}

fn persist_failure(
    ctx: &BuiltinCtx,
    action: BuiltinAction,
    section: &str,
    output: &str,
) -> Result<PathBuf> {
    FailureSummary::new(
        ctx.run_id,
        section,
        action,
        &ctx.project_name,
        ctx.http_port,
        ctx.alt_port,
        output,
        &ctx.redactions,
    )
    .write_to(&ctx.workspace.host_root)
}

/// The typed `act` stub: one compose transport call. Success continues
/// the scaffolding; failure persists the summary and ends the action
/// (non-zero exit as an outcome, transport error as an `Err` after the
/// summary is on disk).
fn run_act(
    action: BuiltinAction,
    ctx: &BuiltinCtx,
    req: &ComposeRequest,
    section: &str,
    parts: &mut Vec<String>,
) -> Result<Option<ActionOutcome>> {
    match ctx.transport.run_compose(req) {
        Ok(output) => {
            if !output.stdout.is_empty() {
                parts.push(output.stdout.clone());
            }
            if !output.stderr.is_empty() {
                parts.push(output.stderr.clone());
            }
            if output.exit_code != 0 {
                let combined = parts.join("\n");
                let path = persist_failure(ctx, action, section, &combined)?;
                return Ok(Some(ActionOutcome {
                    code: Some(output.exit_code as i32),
                    output: redact_secrets(&combined, &ctx.redactions),
                    summary_path: Some(path),
                    telemetry: Vec::new(),
                }));
            }
            Ok(None)
        }
        Err(err) => {
            parts.push(err.to_string());
            let combined = parts.join("\n");
            persist_failure(ctx, action, section, &combined)?;
            Err(anyhow!(redact_secrets(&err.to_string(), &ctx.redactions)))
        }
    }
}

fn is_secret_env_key(key: &str) -> bool {
    matches!(
        key,
        "GITHUB_TOKEN"
            | "PLEX_CLAIM"
            | "GIT_CONFIG_VALUE_0"
            | "DEPLOY_REGISTRY_TOKEN"
            | "PLAYER_TOKEN"
            | "JELLYFIN_PASSWORD"
    ) || key.contains("TOKEN")
        || key.contains("SECRET")
        || key.contains("PASSWORD")
        // Declared inputs travel as EVENT_HUB_INPUT_*; the Plex claim keeps
        // its name there and must never ride a compose process env.
        || key.contains("PLEX_CLAIM")
}

/// The generated values stripped of every secret-looking key: compose
/// reads the run `.env` from the project directory for interpolation, so a
/// token never needs to travel in the sibling's process env either.
fn compose_env_values(values: &BTreeMap<String, String>) -> BTreeMap<String, String> {
    values
        .iter()
        .filter(|(key, _)| !is_secret_env_key(key))
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect()
}

/// Env handed to a compose invocation: the generated `.env` values when
/// present, otherwise the context env — in both cases with every
/// secret-looking key stripped (the generated file is secret-free by
/// construction, but a hand-edited one must not smuggle a token through
/// this path either). Tokens such as `GITHUB_TOKEN` never reach compose.
fn compose_request_env(ctx: &BuiltinCtx) -> BTreeMap<String, String> {
    if let Ok(values) = read_run_env(&ctx.workspace.host_root.join(".env")) {
        if !values.is_empty() {
            return values
                .into_iter()
                .filter(|(key, _)| !is_secret_env_key(key))
                .collect();
        }
    }
    ctx.env
        .iter()
        .filter(|(key, _)| !is_secret_env_key(key))
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect()
}

/// Create `path` as a directory with mode 0755 when absent. An existing
/// directory is preserved untouched; an existing non-directory is a named
/// refusal (never clobbered).
fn ensure_dir_0755(path: &Path) -> Result<()> {
    match std::fs::symlink_metadata(path) {
        Ok(metadata) if metadata.is_dir() => Ok(()),
        Ok(_) => bail!(
            "bind source {} exists but is not a directory; refusing to overwrite it",
            path.display()
        ),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            std::fs::create_dir_all(path)
                .with_context(|| format!("creating bind-source dir {}", path.display()))?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o755))
                    .with_context(|| format!("setting mode 0755 on {}", path.display()))?;
            }
            Ok(())
        }
        Err(err) => Err(err).with_context(|| format!("inspecting bind source {}", path.display())),
    }
}

/// Create `path` as a regular JSON file containing `{}` when absent. An
/// existing regular file is preserved untouched. An existing empty
/// directory (the artifact a previous failed `up` leaves behind when the
/// daemon creates the bind source) is removed and replaced; a non-empty
/// directory is a named refusal.
fn ensure_json_file(path: &Path) -> Result<()> {
    match std::fs::symlink_metadata(path) {
        Ok(metadata) if metadata.is_file() => Ok(()),
        Ok(metadata) if metadata.is_dir() => {
            let empty = std::fs::read_dir(path)
                .map(|mut entries| entries.next().is_none())
                .unwrap_or(false);
            if !empty {
                bail!(
                    "bind source {} exists as a non-empty directory; refusing to replace it with a file",
                    path.display()
                );
            }
            std::fs::remove_dir(path)
                .with_context(|| format!("removing empty bind-source dir {}", path.display()))?;
            write_empty_json(path)
        }
        Ok(_) => bail!(
            "bind source {} exists but is neither a regular file nor a directory; refusing to overwrite it",
            path.display()
        ),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => write_empty_json(path),
        Err(err) => Err(err).with_context(|| format!("inspecting bind source {}", path.display())),
    }
}

fn write_empty_json(path: &Path) -> Result<()> {
    std::fs::write(path, "{}")
        .with_context(|| format!("writing empty JSON bind source {}", path.display()))
}

/// The `_events_extra` flags of the setup shell (`setup.sh:833-855`),
/// driven by the selected profile: `PTBR_SUBS=1` adds the translator
/// subscriber, a profile that runs the anime stack adds `--with anideck
/// --anime --without sonarr`, and `DEPLOY_AUTO=1` adds the deploy
/// pipeline block. The `--stack` flavor itself is the profile's declared
/// `stack_flavor`, appended by the caller.
fn events_render_extra_args(ctx: &BuiltinCtx, plan: &AniDeckPlan) -> Vec<String> {
    let mut extra: Vec<String> = Vec::new();
    if env_value(ctx, &["PTBR_SUBS"]) == Some("1") {
        extra.push("--with".to_string());
        extra.push("translator".to_string());
    }
    if plan.anime() {
        extra.push("--with".to_string());
        extra.push("anideck".to_string());
        extra.push("--anime".to_string());
        extra.push("--without".to_string());
        extra.push("sonarr".to_string());
    }
    if env_value(ctx, &["DEPLOY_AUTO"]) == Some("1") {
        let flavors = env_value(ctx, &["PIPELINE_FLAVORS"])
            .unwrap_or("anideck,media-stack,event-hub")
            .to_string();
        extra.push("--deploy".to_string());
        extra.push("--pipelines".to_string());
        extra.push(flavors);
    }
    extra
}

/// Render `./events.json` through the typed argv runner, mirroring
/// `setup.sh:856` (`python3 scripts/events-render.py scripts/events.json
/// ./events.json --stack <flavor> <extra>`). The flavor comes from the
/// selected profile, never from a fixed constant. `python3` availability
/// is pre-checked by name; a stale empty `events.json` directory from a
/// previous failed run is removed first (the script cannot write over a
/// directory — the daemon-created-directory failure of runs 21/22).
fn ensure_events_rendered(
    ctx: &BuiltinCtx,
    plan: &AniDeckPlan,
    runner: &dyn ArgvRunner,
    parts: &mut Vec<String>,
) -> Result<()> {
    let run_root = &ctx.workspace.host_root;
    let events_path = run_root.join("events.json");
    if events_path.is_dir() {
        let empty = std::fs::read_dir(&events_path)
            .map(|mut entries| entries.next().is_none())
            .unwrap_or(false);
        if !empty {
            bail!(
                "events.json at {} exists as a non-empty directory; refusing to replace it, remove it manually",
                events_path.display()
            );
        }
        std::fs::remove_dir(&events_path).with_context(|| {
            format!(
                "removing stale empty events.json directory {}",
                events_path.display()
            )
        })?;
    }
    let empty_env: BTreeMap<String, String> = BTreeMap::new();
    let version_args = vec!["--version".to_string()];
    match runner.run("python3", &version_args, run_root, &empty_env) {
        Ok(output) if output.exit_code == 0 => {}
        Ok(output) => bail!(
            "python3 is required to render events.json but `python3 --version` exited {}: {}",
            output.exit_code,
            output.stderr.trim()
        ),
        Err(err) => bail!("python3 is required to render events.json but is not available: {err}"),
    }
    let mut args = vec![
        "scripts/events-render.py".to_string(),
        "scripts/events.json".to_string(),
        "./events.json".to_string(),
        "--stack".to_string(),
        plan.stack_flavor().to_string(),
    ];
    args.extend(events_render_extra_args(ctx, plan));
    let output = runner
        .run("python3", &args, run_root, &empty_env)
        .with_context(|| {
            "rendering events.json via python3 scripts/events-render.py".to_string()
        })?;
    if output.exit_code != 0 {
        bail!(
            "rendering events.json via python3 scripts/events-render.py --stack {} failed (exit {}): {}",
            plan.stack_flavor(),
            output.exit_code,
            output.stderr.trim()
        );
    }
    if !events_path.is_file() {
        bail!(
            "events render reported success but {} is not a regular file afterwards",
            events_path.display()
        );
    }
    parts.push(format!(
        "events.json rendered (stack {}) at {}",
        plan.stack_flavor(),
        events_path.display()
    ));
    Ok(())
}

/// Resolve one bind-dir value. Absolute values are operator keys only
/// (`MEDIA_DIR`, `DOWNLOAD_DIR`, `ANIME_DATA`, `HUB_DATA` — or the
/// bootstrap dir, which is only ever checked, never created): they pass
/// through as-is. Relative values resolve against the run root and must
/// stay inside it after lexical normalization — an escape via `..` is a
/// named refusal and nothing is created.
fn resolve_bind_dir(run_root: &Path, raw: &str, key: &str) -> Result<PathBuf> {
    let path = Path::new(raw.trim());
    if path.is_absolute() {
        return Ok(path.to_path_buf());
    }
    let normalized = normalize_lexical(&run_root.join(path));
    if !normalized.starts_with(normalize_lexical(run_root)) {
        bail!(
            "bind dir {key}={raw:?} escapes the run root {} after normalization; refusing to create it",
            run_root.display()
        );
    }
    Ok(normalized)
}

fn push_bind_dir(
    dirs: &mut Vec<PathBuf>,
    run_root: &Path,
    raw: &str,
    key: &str,
) -> Result<()> {
    let resolved = resolve_bind_dir(run_root, raw, key)?;
    if !dirs.contains(&resolved) {
        dirs.push(resolved);
    }
    Ok(())
}

/// Pre-check the hub overlay's absolute bootstrap bind source: it must
/// already exist as a directory on the host. Missing is a named pre-`up`
/// error — the engine never creates directories outside the run root
/// without permission and never leaves the daemon to create it blindly.
fn ensure_executor_bootstrap_dir(
    ctx: &BuiltinCtx,
    values: &BTreeMap<String, String>,
    parts: &mut Vec<String>,
) -> Result<()> {
    let run_root = &ctx.workspace.host_root;
    // The generated value wins: it is the exact path written to `.env`
    // for the compose interpolation, so check and bind can never diverge.
    let raw = values
        .get("HUB_EXECUTOR_BOOTSTRAP_DIR")
        .map(String::as_str)
        .or_else(|| {
            env_value(
                ctx,
                &[
                    "EVENT_HUB_INPUT_HUB_EXECUTOR_BOOTSTRAP_DIR",
                    "HUB_EXECUTOR_BOOTSTRAP_DIR",
                ],
            )
        })
        .unwrap_or(EXECUTOR_BOOTSTRAP_DEFAULT);
    let path = resolve_bind_dir(run_root, raw, "HUB_EXECUTOR_BOOTSTRAP_DIR")?;
    match std::fs::symlink_metadata(&path) {
        Ok(metadata) if metadata.is_dir() => {
            parts.push(format!("executor bootstrap dir present at {}", path.display()));
            Ok(())
        }
        Ok(_) => bail!(
            "executor bootstrap dir {} exists but is not a directory; refusing to continue",
            path.display()
        ),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => bail!(
            "executor bootstrap dir {} does not exist; refusing to let the daemon create it blindly (create it on the host or set HUB_EXECUTOR_BOOTSTRAP_DIR)",
            path.display()
        ),
        Err(err) => Err(err)
            .with_context(|| format!("inspecting executor bootstrap dir {}", path.display())),
    }
}

/// Remove exactly the segments recorded as missing before creation,
/// deepest first, with `remove_dir` only. `remove_dir` succeeds solely on
/// empty directories, so content a concurrent actor (or a pre-existing
/// tree) placed in one of those paths after the walk is never deleted —
/// at worst the removal fails and is reported. Pre-existing segments are
/// never in the list, so they are never candidates. Returns the cleanup
/// failures as messages for the caller to fold into its primary error.
pub fn remove_created_bind_segments(segments: &[PathBuf]) -> Vec<String> {
    let mut errors = Vec::new();
    for segment in segments {
        match std::fs::remove_dir(segment) {
            Ok(()) => {}
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(err) => errors.push(format!("{}: {err}", segment.display())),
        }
    }
    errors
}

/// Create one bind dir under the lexical-containment rule plus its
/// canonical counterpart: for paths lexically inside the run root,
/// canonicalize the nearest existing ancestor and require it inside the
/// canonical root *before* creating anything (an intermediate symlink
/// pointing outside is a named refusal), record the exact missing
/// segments, then re-canonicalize the target after creation; on a late
/// escape only those recorded segments are removed (deepest first) and
/// cleanup failures join the error message without masking it. Absolute
/// operator paths outside the root keep their existing policy and skip
/// this check.
fn ensure_bind_dir_contained(run_root: &Path, dir: &Path) -> Result<()> {
    if !dir.starts_with(normalize_lexical(run_root)) {
        return ensure_dir_0755(dir);
    }
    let canonical_root = std::fs::canonicalize(run_root)
        .with_context(|| format!("canonicalizing run root {}", run_root.display()))?;
    let mut ancestor = dir.to_path_buf();
    let mut missing_segments: Vec<PathBuf> = Vec::new();
    loop {
        match std::fs::symlink_metadata(&ancestor) {
            Ok(_) => break,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                missing_segments.push(ancestor.clone());
                if !ancestor.pop() {
                    bail!(
                        "bind dir {} has no existing ancestor inside the run root {}; refusing to create it",
                        dir.display(),
                        run_root.display()
                    );
                }
            }
            Err(err) => {
                return Err(err).with_context(|| {
                    format!("inspecting bind dir ancestor {}", ancestor.display())
                });
            }
        }
    }
    let canonical_ancestor = std::fs::canonicalize(&ancestor).with_context(|| {
        format!(
            "canonicalizing bind dir ancestor {} (cannot prove it stays inside the run root {})",
            ancestor.display(),
            run_root.display()
        )
    })?;
    if !canonical_ancestor.starts_with(&canonical_root) {
        bail!(
            "bind dir {} escapes the run root {} through existing ancestor {} (canonical {}); refusing to create it",
            dir.display(),
            run_root.display(),
            ancestor.display(),
            canonical_ancestor.display()
        );
    }
    if std::fs::symlink_metadata(dir).is_ok_and(|metadata| !metadata.is_dir()) {
        return ensure_dir_0755(dir);
    }
    ensure_dir_0755(dir)?;
    let canonical_target = std::fs::canonicalize(dir)
        .with_context(|| format!("canonicalizing created bind dir {}", dir.display()))?;
    if !canonical_target.starts_with(&canonical_root) {
        let cleanup_errors = remove_created_bind_segments(&missing_segments);
        let cleanup_note = if cleanup_errors.is_empty() {
            String::new()
        } else {
            format!(
                "; cleanup of created segments also failed: {}",
                cleanup_errors.join(", ")
            )
        };
        bail!(
            "bind dir {} escaped the run root {} after creation (canonical {}){cleanup_note}; refusing to accept it",
            dir.display(),
            run_root.display(),
            canonical_target.display()
        );
    }
    Ok(())
}

/// Guarantee every bind source of the AniDeck fileset exists with the
/// right kind before `up`, resolved from the effective values (the
/// generated `.env` map plus ctx fallbacks), never from a fixed list:
/// `MEDIA_DIR`/`DOWNLOAD_DIR`/`ANIME_DATA` from the generated values
/// (relative values resolve against the run root), `HUB_DATA` from the
/// ctx or its `./hub-data` default, `vpn`, the JSON bind files, and the
/// absolute executor-bootstrap dir (pre-checked, not created). Directories
/// are created 0755 when absent; anything present with the right kind is
/// preserved.
fn ensure_bind_sources(
    ctx: &BuiltinCtx,
    values: &BTreeMap<String, String>,
    parts: &mut Vec<String>,
) -> Result<()> {
    let run_root = &ctx.workspace.host_root;
    let mut dirs: Vec<PathBuf> = Vec::new();
    if let Some(media_dir) = values.get("MEDIA_DIR") {
        push_bind_dir(&mut dirs, run_root, media_dir, "MEDIA_DIR")?;
    }
    if let Some(download_dir) = values.get("DOWNLOAD_DIR") {
        let resolved = resolve_bind_dir(run_root, download_dir, "DOWNLOAD_DIR")?;
        if !dirs.contains(&resolved) {
            dirs.push(resolved.clone());
        }
        // Transmission writes completed/incomplete torrents into these
        // subdirectories; they must exist as 0755 dirs before `up` or the
        // daemon creates them root-owned and downloads never land.
        for child in ["complete", "incomplete"] {
            let child_dir = resolved.join(child);
            if !dirs.contains(&child_dir) {
                dirs.push(child_dir);
            }
        }
    }
    if let Some(anime_data) = values.get("ANIME_DATA") {
        push_bind_dir(&mut dirs, run_root, anime_data, "ANIME_DATA")?;
    }
    // HUB_DATA: the generated value wins (it mirrors the ctx custom value
    // when present); otherwise the ctx value or the compose default.
    match values
        .get("HUB_DATA")
        .map(String::as_str)
        .or_else(|| env_value(ctx, &["EVENT_HUB_INPUT_HUB_DATA", "HUB_DATA"]))
    {
        Some(hub_data) => push_bind_dir(&mut dirs, run_root, hub_data, "HUB_DATA")?,
        None => push_bind_dir(&mut dirs, run_root, "./hub-data", "HUB_DATA")?,
    }
    push_bind_dir(&mut dirs, run_root, "vpn", "vpn")?;
    for dir in &dirs {
        ensure_bind_dir_contained(run_root, dir)?;
    }
    for rel in BIND_SOURCE_JSON_FILES {
        ensure_json_file(&run_root.join(rel))?;
    }
    ensure_executor_bootstrap_dir(ctx, values, parts)?;
    parts.push(format!(
        "bind sources ready ({} dirs, {} json files, executor bootstrap checked)",
        dirs.len(),
        BIND_SOURCE_JSON_FILES.join(", ")
    ));
    Ok(())
}

fn is_default_vpn_conf(value: &str) -> bool {
    use std::path::Component;
    let mut parts: Vec<Component<'_>> = Path::new(value).components().collect();
    if matches!(parts.first(), Some(Component::CurDir)) {
        parts.remove(0);
    }
    parts.len() == 2
        && matches!(&parts[0], Component::Normal(part) if *part == "vpn")
        && matches!(&parts[1], Component::Normal(part) if *part == "warp.conf")
}

/// Guarantee `vpn/warp.conf` before `up` (gluetun profile only), mirroring
/// `setup.sh:1221-1236` and `:1019-1058`: with the default `VPN_CONF` a
/// fresh WARP identity is registered through the argv runner — a conf
/// preserved from the clone is stale by definition of a fresh bootstrap
/// and is removed first, so registration always produces the identity
/// this run uses (a registration failure then fails named before `up`,
/// instead of riding a stale conf into gluetun); with a custom
/// `VPN_CONF` the named file (absolute, or relative to the run root)
/// must exist and is copied in without its content ever reaching argv,
/// requests or output.
fn ensure_vpn_warp_conf(
    ctx: &BuiltinCtx,
    plan: &AniDeckPlan,
    runner: &dyn ArgvRunner,
    parts: &mut Vec<String>,
) -> Result<()> {
    if !plan.vpn_enabled {
        return Ok(());
    }
    let run_root = &ctx.workspace.host_root;
    let dest = run_root.join(VPN_CONF_DEFAULT);
    let conf_value = plan.vpn_conf.trim();
    if !is_default_vpn_conf(conf_value) {
        // Custom VPN_CONF (setup.sh:1037-1047): when the destination file
        // already exists with different content, abort by name without
        // overwriting; identical content simply proceeds. Content is
        // compared as bytes and never printed.
        let source = PathBuf::from(conf_value);
        let source_path = if source.is_absolute() {
            source
        } else {
            run_root.join(source)
        };
        if !source_path.is_file() {
            bail!(
                "VPN_CONF={conf_value:?} does not exist (expected an existing WireGuard .conf, absolute or relative to the run root); refusing to start gluetun without a VPN config"
            );
        }
        if dest.exists() {
            if !dest.is_file() {
                bail!(
                    "{} exists at {} but is not a regular file; refusing to overwrite it",
                    VPN_CONF_DEFAULT,
                    dest.display()
                );
            }
            let source_bytes = std::fs::read(&source_path).with_context(|| {
                format!("reading VPN_CONF source {}", source_path.display())
            })?;
            let dest_bytes = std::fs::read(&dest)
                .with_context(|| format!("reading existing {}", dest.display()))?;
            if source_bytes == dest_bytes {
                parts.push(format!(
                    "{} already identical to the VPN_CONF source; preserving it",
                    VPN_CONF_DEFAULT
                ));
                return Ok(());
            }
            bail!(
                "VPN_CONF source {} diverges from existing {}; refusing to overwrite it (rename the new conf or remove the existing one)",
                source_path.display(),
                dest.display()
            );
        }
        ensure_dir_0755(&run_root.join("vpn"))?;
        std::fs::copy(&source_path, &dest).with_context(|| {
            format!(
                "copying VPN_CONF source {} into {}",
                source_path.display(),
                dest.display()
            )
        })?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&dest, std::fs::Permissions::from_mode(0o600))
                .with_context(|| {
                    format!(
                        "setting mode 0600 on copied VPN conf {} (it holds a private key)",
                        dest.display()
                    )
                })?;
        }
        parts.push(format!(
            "vpn config copied from VPN_CONF source into {}",
            dest.display()
        ));
        return Ok(());
    }
    if dest.is_file() {
        std::fs::remove_file(&dest).with_context(|| {
            format!(
                "removing stale preserved {} at {} before fresh registration",
                VPN_CONF_DEFAULT,
                dest.display()
            )
        })?;
        parts.push(format!(
            "{} stale preserved conf removed; registering fresh WARP identity",
            VPN_CONF_DEFAULT
        ));
    } else if dest.exists() {
        bail!(
            "{} exists at {} but is not a regular file; refusing to overwrite it",
            VPN_CONF_DEFAULT,
            dest.display()
        );
    }
    ensure_dir_0755(&run_root.join("vpn"))?;
    let empty_env: BTreeMap<String, String> = BTreeMap::new();
    let args = vec![
        "scripts/warp-register.py".to_string(),
        "--out".to_string(),
        VPN_CONF_DEFAULT.to_string(),
    ];
    let output = runner
        .run("python3", &args, run_root, &empty_env)
        .with_context(|| {
            "registering WARP identity via python3 scripts/warp-register.py".to_string()
        })?;
    if output.exit_code != 0 {
        bail!(
            "registering WARP identity via python3 scripts/warp-register.py --out {VPN_CONF_DEFAULT} failed (exit {}): {}",
            output.exit_code,
            output.stderr.trim()
        );
    }
    if !dest.is_file() {
        bail!(
            "WARP registration reported success but {} was not created at {}",
            VPN_CONF_DEFAULT,
            dest.display()
        );
    }
    parts.push(format!(
        "{VPN_CONF_DEFAULT} registered via scripts/warp-register.py (gluetun)"
    ));
    Ok(())
}

/// Generate `transmission/config/settings.json` from the template when
/// absent (setup §6): `__LAN_WHITELIST__` becomes the plan whitelist and
/// `__VPN_PROXY__` the profile proxy — empty under gluetun/netns (the
/// setup empties `VPN_PROXY` in that mode because traffic already exits
/// through the tunnel), otherwise the ctx `VPN_PROXY` or the setup
/// default `socks5h://vpn:1080`. An existing settings file is preserved.
fn ensure_transmission_settings(
    ctx: &BuiltinCtx,
    plan: &AniDeckPlan,
    parts: &mut Vec<String>,
) -> Result<()> {
    let run_root = &ctx.workspace.host_root;
    let config_dir = run_root.join("transmission/config");
    std::fs::create_dir_all(&config_dir)
        .with_context(|| format!("creating transmission config dir {}", config_dir.display()))?;
    let dest = config_dir.join("settings.json");
    if dest.is_file() {
        parts.push("transmission settings.json already present; preserving it".to_string());
        return Ok(());
    }
    let template_path = run_root.join("transmission/settings.template.json");
    let template = std::fs::read_to_string(&template_path).with_context(|| {
        format!(
            "reading transmission settings template {}",
            template_path.display()
        )
    })?;
    let vpn_proxy = if plan.vpn_enabled {
        String::new()
    } else {
        env_value(ctx, &["VPN_PROXY"])
            .unwrap_or("socks5h://vpn:1080")
            .to_string()
    };
    let rendered = template
        .replace("__LAN_WHITELIST__", &plan.whitelist)
        .replace("__VPN_PROXY__", &vpn_proxy);
    std::fs::write(&dest, rendered)
        .with_context(|| format!("writing transmission settings {}", dest.display()))?;
    parts.push(format!("transmission settings generated at {}", dest.display()));
    Ok(())
}

fn run_python_render(
    runner: &dyn ArgvRunner,
    run_root: &Path,
    args: &[String],
    env: &BTreeMap<String, String>,
    label: &str,
) -> Result<()> {
    let output = runner
        .run("python3", args, run_root, env)
        .with_context(|| format!("{label} via python3 {}", args[0]))?;
    if output.exit_code != 0 {
        bail!(
            "{label} via python3 {} failed (exit {}): {}",
            args[0],
            output.exit_code,
            output.stderr.trim()
        );
    }
    if let Some(out) = args.get(2) {
        let out_path = run_root.join(out);
        if !out_path.is_file() {
            bail!(
                "{label} via python3 {} reported success but {} was not created",
                args[0],
                out_path.display()
            );
        }
    }
    Ok(())
}

/// Generate `nginx/nginx.generated.conf` through the setup §5b chain:
/// the profile's declared base, optional player render (`PLAYER=1` only),
/// optional LAN-domain render (explicit empty `LAN_DOMAIN_SUFFIX` env, per
/// rollout contract), headless render only when the profile declares the
/// `headless` stack flavor (default_server moves to the anideck block),
/// then the netns upstream rewrite (`transmission:9091` → `vpn:9091`) in
/// Rust when the VPN is enabled — a plain copy otherwise. Any python
/// failure is a named error before any compose call.
fn ensure_nginx_conf(
    ctx: &BuiltinCtx,
    plan: &AniDeckPlan,
    runner: &dyn ArgvRunner,
    parts: &mut Vec<String>,
) -> Result<()> {
    let run_root = &ctx.workspace.host_root;
    let empty_env: BTreeMap<String, String> = BTreeMap::new();
    let mut src_rel = plan.nginx_base().to_string_lossy().into_owned();

    if env_value(ctx, &["EVENT_HUB_INPUT_PLAYER", "PLAYER"]) == Some("1") {
        let out = "nginx/nginx.player.conf";
        run_python_render(
            runner,
            run_root,
            &[
                "scripts/player-render-conf.py".to_string(),
                src_rel.clone(),
                out.to_string(),
            ],
            &empty_env,
            "player nginx render",
        )?;
        src_rel = out.to_string();
    }

    let lan_domain = env_value(ctx, &["EVENT_HUB_INPUT_LAN_DOMAIN", "LAN_DOMAIN"]);
    let vpn_domain = env_value(ctx, &["EVENT_HUB_INPUT_VPN_DOMAIN", "VPN_DOMAIN"]);
    if lan_domain.is_some() || vpn_domain.is_some() {
        let out = "nginx/nginx.lan.conf";
        let mut args = vec![
            "scripts/lan-domain-render.py".to_string(),
            src_rel.clone(),
            out.to_string(),
        ];
        if let Some(lan) = lan_domain {
            args.push(lan.to_string());
        }
        if let Some(vpn) = vpn_domain {
            args.push(vpn.to_string());
        }
        let mut env = BTreeMap::new();
        env.insert("LAN_DOMAIN_SUFFIX".to_string(), String::new());
        run_python_render(runner, run_root, &args, &env, "lan-domain nginx render")?;
        src_rel = out.to_string();
    }

    if plan.stack_flavor() == EVENTS_SHELL_FLAVOR {
        let out = "nginx/nginx.headless.conf";
        run_python_render(
            runner,
            run_root,
            &[
                "scripts/headless-render-conf.py".to_string(),
                src_rel.clone(),
                out.to_string(),
            ],
            &empty_env,
            "headless nginx render",
        )?;
        src_rel = out.to_string();
    }

    let generated = run_root.join("nginx/nginx.generated.conf");
    let src_abs = run_root.join(&src_rel);
    if plan.vpn_enabled {
        let content = std::fs::read_to_string(&src_abs).with_context(|| {
            format!("reading rendered nginx conf {}", src_abs.display())
        })?;
        let rewritten =
            content.replace(
                "set $tr_upstream transmission:9091;",
                "set $tr_upstream vpn:9091;",
            );
        std::fs::write(&generated, rewritten)
            .with_context(|| format!("writing generated nginx conf {}", generated.display()))?;
    } else {
        std::fs::copy(&src_abs, &generated).with_context(|| {
            format!(
                "copying rendered nginx conf {} to {}",
                src_abs.display(),
                generated.display()
            )
        })?;
    }
    parts.push(format!("nginx conf generated at {}", generated.display()));
    Ok(())
}

/// The pre-`up` artifacts the setup shell generated before bringing the
/// stack up, now owned by the engine: events render, bind sources, VPN
/// config, transmission settings, nginx conf — in this order, all before
/// `config --quiet` and `up -d`. Any failure is a named error before any
/// compose call.
fn provision_pre_up_artifacts(
    ctx: &BuiltinCtx,
    plan: &AniDeckPlan,
    values: &BTreeMap<String, String>,
    parts: &mut Vec<String>,
) -> Result<()> {
    let default_runner = SystemArgvRunner;
    let runner: &dyn ArgvRunner = ctx
        .argv_runner
        .as_deref()
        .map(|runner| runner as &dyn ArgvRunner)
        .unwrap_or(&default_runner);
    // One real substep per artifact, in execution order: the structured
    // progress names what is actually happening, never a bundled label.
    lock_progress(ctx).start_substep("events render");
    ensure_events_rendered(ctx, plan, runner, parts)?;
    lock_progress(ctx).complete_substep("events render");
    lock_progress(ctx).start_substep("bind sources");
    ensure_bind_sources(ctx, values, parts)?;
    lock_progress(ctx).complete_substep("bind sources");
    // `ensure_vpn_warp_conf` returns early without VPN: neither the plan nor
    // the markers may name a substep that did not execute.
    if plan.vpn_enabled {
        lock_progress(ctx).start_substep("vpn warp conf");
        ensure_vpn_warp_conf(ctx, plan, runner, parts)?;
        lock_progress(ctx).complete_substep("vpn warp conf");
    }
    lock_progress(ctx).start_substep("transmission settings");
    ensure_transmission_settings(ctx, plan, parts)?;
    lock_progress(ctx).complete_substep("transmission settings");
    lock_progress(ctx).start_substep("nginx conf");
    ensure_nginx_conf(ctx, plan, runner, parts)?;
    lock_progress(ctx).complete_substep("nginx conf");
    Ok(())
}

/// Wait for the VPN service container to report healthy before the
/// full stack `up`, with a named deadline. The tunnel process already
/// restarts its VPN on every failed healthcheck of its own, so this
/// wait rides that mechanism: no re-registration cycle is layered on
/// top, and a timeout here is a named failure before any dependent
/// service is brought up.
fn wait_for_vpn_health(
    ctx: &BuiltinCtx,
    values: &BTreeMap<String, String>,
    parts: &mut Vec<String>,
) -> Result<()> {
    let timeout = match env_value(ctx, &["VPN_HEALTH_TIMEOUT_SECS"]) {
        Some(raw) => raw.parse::<u64>().map_err(|_| {
            anyhow!("VPN_HEALTH_TIMEOUT_SECS must be a whole number of seconds (got {raw:?})")
        })?,
        None => VPN_HEALTH_TIMEOUT_SECS,
    };
    lock_progress(ctx).enter_wait("vpn healthy", Some(timeout));
    wait_for_service_health(ctx, values, "vpn", timeout, "vpn-health", parts)?;
    lock_progress(ctx).complete_substep("vpn healthy");
    Ok(())
}

/// Single deterministic nginx normalization after the profile's app
/// service reports healthy through the engine's own container health
/// probe: recreate ONLY the `nginx` service once (`up -d --no-deps
/// --force-recreate nginx`), then confirm the nginx container itself
/// reports healthy/running through the same probe. No loop and no
/// retry-until-it-passes: a health timeout or a failed recreate is a
/// named failure with the act evidence, never swallowed. Runs inside
/// `provision_act`, before the pipeline's `verify_stack` stage.
fn normalize_nginx_after_app_healthy(
    ctx: &BuiltinCtx,
    plan: &AniDeckPlan,
    values: &BTreeMap<String, String>,
    parts: &mut Vec<String>,
) -> Result<Option<ActionOutcome>> {
    let timeout = match env_value(ctx, &["NGINX_NORMALIZE_TIMEOUT_SECS"]) {
        Some(raw) => raw.parse::<u64>().map_err(|_| {
            anyhow!(
                "NGINX_NORMALIZE_TIMEOUT_SECS must be a whole number of seconds (got {raw:?})"
            )
        })?,
        None => NGINX_NORMALIZE_TIMEOUT_SECS,
    };
    let app_service = ctx
        .profile
        .media_server
        .as_deref()
        .map(str::trim)
        .filter(|name| !name.is_empty())
        .ok_or_else(|| {
            anyhow!("nginx normalize requires the profile media_server service name")
        })?;
    lock_progress(ctx).enter_wait("app healthy", Some(timeout));
    let app_name = wait_for_service_health(
        ctx,
        values,
        app_service,
        timeout,
        "nginx-normalize",
        parts,
    )?;
    lock_progress(ctx).complete_substep("app healthy");
    lock_progress(ctx).start_substep("nginx recreate");
    // TEL-1 (D3): the recreate `before` is the nginx entry of a project
    // sweep matched by compose service label — never a guessed
    // candidate name, which could be stale or absent.
    let before_sweep = sweep_project_telemetry(ctx, &ctx.project_name, "nginx-recreate-before");
    let before_nginx = before_sweep
        .iter()
        .find(|snapshot| snapshot.service.as_deref() == Some("nginx"))
        .cloned();
    let req = ComposeRequest {
        workspace_host: ctx.workspace.host_root.clone(),
        project_name: ctx.project_name.clone(),
        files: plan.compose_files.clone(),
        args: vec![
            "up".to_string(),
            "-d".to_string(),
            "--no-deps".to_string(),
            "--force-recreate".to_string(),
            "nginx".to_string(),
        ],
        env: compose_request_env(ctx),
    };
    if let Some(outcome) = run_act(BuiltinAction::ProvisionStack, ctx, &req, "act", parts)? {
        return Ok(Some(outcome));
    }
    lock_progress(ctx).complete_substep("nginx recreate");
    lock_progress(ctx).enter_wait("nginx healthy", Some(timeout));
    let nginx_name = wait_for_service_health(
        ctx,
        values,
        "nginx",
        timeout,
        "nginx-normalize",
        parts,
    )?;
    lock_progress(ctx).complete_substep("nginx healthy");
    if let Some(before_nginx) = &before_nginx {
        if let Some(after_nginx) = snapshot_for(ctx, &nginx_name) {
            record_diff_telemetry(
                ctx,
                "act:nginx-recreate",
                std::slice::from_ref(before_nginx),
                std::slice::from_ref(&after_nginx),
            );
        }
    }
    parts.push(format!("nginx recreated once after {app_name} healthy"));
    Ok(None)
}

/// PRE-1 sibling-image preflight: every compose call of the provision,
/// sync and verify acts runs inside a `docker:27-cli` sibling, so the
/// daemon must already carry that image. An absent (or unconfirmable) image refuses here —
/// named, with the pull next step — before any compose call, instead of
/// surfacing as a bare 404 from sibling creation mid-act.
fn preflight_sibling_image(ctx: &BuiltinCtx, parts: &mut Vec<String>) -> Result<()> {
    match ctx.transport.image_present(SIBLING_IMAGE) {
        Ok(true) => {
            parts.push(format!(
                "sibling image {SIBLING_IMAGE} present in daemon (preflight)"
            ));
            Ok(())
        }
        Ok(false) => bail!(
            "preflight: sibling image {SIBLING_IMAGE} is missing from the Docker daemon; \
             pull it first (`docker pull {SIBLING_IMAGE}`) — no compose call was made"
        ),
        Err(err) => bail!(
            "preflight: cannot confirm sibling image {SIBLING_IMAGE} in the Docker daemon \
             ({err}); pull it with `docker pull {SIBLING_IMAGE}` and retry — \
             no compose call was made"
        ),
    }
}

/// Provision act: published-image resolution + pre-`up` artifacts (events
/// render, bind sources, VPN config) → structured `.env` → compose config
/// validation of the profile fileset → `up -d`. No app checkout happens:
/// the app image comes from the manifest (or a context override), so the
/// compose siblings pull it instead of building it.
fn provision_act(
    ctx: &BuiltinCtx,
    plan: &AniDeckPlan,
    parts: &mut Vec<String>,
) -> Result<Option<ActionOutcome>> {
    // Declare the conditional plan from the real facts of this act: only
    // substeps that this execution will actually run.
    let mut substeps = vec!["events render".to_string(), "bind sources".to_string()];
    if plan.vpn_enabled {
        substeps.push("vpn warp conf".to_string());
    }
    substeps.push("transmission settings".to_string());
    substeps.push("nginx conf".to_string());
    substeps.push("run env".to_string());
    substeps.push("compose config".to_string());
    if plan.vpn_enabled {
        substeps.push("vpn up".to_string());
        substeps.push("vpn healthy".to_string());
    }
    substeps.push("stack up".to_string());
    if plan.anime() {
        substeps.push("app healthy".to_string());
        substeps.push("nginx recreate".to_string());
        substeps.push("nginx healthy".to_string());
    }
    lock_progress(ctx).declare_plan(substeps);

    // Effective env values first (bind sources resolve from them), then
    // the pre-up artifacts — the setup shell generated these before `up`;
    // without them the daemon creates empty directories at the bind paths
    // and the stack dies in a restart loop (real runs 21/22). Any failure
    // names the step and aborts before `config`/`up` below. The `.env`
    // file itself is written only after the artifacts pass.
    let values = build_anideck_env(ctx, plan)?;
    if plan.anime() {
        parts.push(format!(
            "anideck image {} (published registry image)",
            values["ANIME_IMAGE"]
        ));
    }
    provision_pre_up_artifacts(ctx, plan, &values, parts)?;

    lock_progress(ctx).start_substep("run env");
    write_run_env(&ctx.workspace.host_root, &values)?;
    parts.push(format!(
        "run env written (project {}, http {}, alt {})",
        plan.project_name, plan.http_port, plan.alt_port
    ));
    lock_progress(ctx).complete_substep("run env");

    // Only the generated values reach compose — never the raw ctx env
    // (which may carry a caller-provided token).
    lock_progress(ctx).start_substep("compose config");
    let config_req = ComposeRequest {
        workspace_host: ctx.workspace.host_root.clone(),
        project_name: ctx.project_name.clone(),
        files: plan.compose_files.clone(),
        args: vec!["config".to_string(), "--quiet".to_string()],
        env: compose_env_values(&values),
    };
    if let Some(outcome) = run_act(
        BuiltinAction::ProvisionStack,
        ctx,
        &config_req,
        "act",
        parts,
    )? {
        return Ok(Some(outcome));
    }
    lock_progress(ctx).complete_substep("compose config");
    // With the tunnel up first, wait for its own healthcheck loop to
    // report healthy within the named deadline before the full `up`
    // lets compose judge the dependency: compose otherwise aborts the
    // whole stack at the first unhealthy declaration, while the tunnel
    // process itself keeps retrying. The pre-up deliberately carries
    // no `--no-deps`: whatever the resolved compose declares as a
    // dependency of the tunnel service must come up in this same
    // invocation, or a tunnel that needs that peer to become healthy
    // can never pass the wait below.
    if plan.vpn_enabled {
        lock_progress(ctx).start_substep("vpn up");
        let vpn_req = ComposeRequest {
            workspace_host: ctx.workspace.host_root.clone(),
            project_name: ctx.project_name.clone(),
            files: plan.compose_files.clone(),
            args: vec!["up".to_string(), "-d".to_string(), "vpn".to_string()],
            env: compose_request_env(ctx),
        };
        if let Some(outcome) = run_act(BuiltinAction::ProvisionStack, ctx, &vpn_req, "act", parts)?
        {
            return Ok(Some(outcome));
        }
        lock_progress(ctx).complete_substep("vpn up");
        wait_for_vpn_health(ctx, &values, parts)?;
    }
    // The first local run actually brings the stack up after validating it.
    lock_progress(ctx).start_substep("stack up");
    let up_req = ComposeRequest {
        workspace_host: ctx.workspace.host_root.clone(),
        project_name: ctx.project_name.clone(),
        files: plan.compose_files.clone(),
        args: vec!["up".to_string(), "-d".to_string()],
        env: compose_request_env(ctx),
    };
    let pre_up = sweep_project_telemetry(ctx, &ctx.project_name, "provision-pre-up");
    let terminal = run_act(BuiltinAction::ProvisionStack, ctx, &up_req, "act", parts)?;
    if terminal.is_some() {
        sweep_project_telemetry(ctx, &ctx.project_name, "provision-final");
        return Ok(terminal);
    }
    lock_progress(ctx).complete_substep("stack up");
    if !plan.anime() {
        let post_up = sweep_project_telemetry(ctx, &ctx.project_name, "provision-final");
        record_diff_telemetry(ctx, "act:provision-up", &pre_up, &post_up);
        return Ok(None);
    }
    let outcome = normalize_nginx_after_app_healthy(ctx, plan, &values, parts)?;
    let post_up = sweep_project_telemetry(ctx, &ctx.project_name, "provision-final");
    record_diff_telemetry(ctx, "act:provision-up", &pre_up, &post_up);
    Ok(outcome)
}

/// Whether the manifest teardown policy fires for this action/outcome.
/// Teardown is the end of the flow, not of every action: on success only
/// `VerifyStack` (the last stage) tears down, exactly once, when enabled;
/// `ProvisionStack`/`SyncStack` success never tears down. On any failure
/// the policy fires only when its scope is `containers_only`.
pub fn teardown_should_run(
    policy: Option<&TeardownPolicy>,
    action: BuiltinAction,
    succeeded: bool,
) -> bool {
    let Some(policy) = policy else {
        return false;
    };
    if !policy.enabled {
        return false;
    }
    if succeeded {
        action == BuiltinAction::VerifyStack
    } else {
        policy.scope.as_deref().map(str::trim) == Some("containers_only")
    }
}

fn run_teardown(ctx: &BuiltinCtx, action: BuiltinAction, result: &mut Result<ActionOutcome>) {
    // Teardown still attempts `down` on an unparsable VPN value: it is the
    // cleanup path, never a place to block a teardown. The profile itself
    // was already validated by `execute_builtin` for every action.
    let vpn_enabled = resolve_vpn_enabled(ctx).unwrap_or(true);
    let files = match resolved_compose_files(ctx, vpn_enabled) {
        Ok(files) => files,
        Err(err) => {
            // Unreachable after the entry validation; log instead of
            // masking the primary result with a second failure.
            tracing::warn!(project = %ctx.project_name, "teardown skipped: {err}");
            return;
        }
    };
    let req = ComposeRequest {
        workspace_host: ctx.workspace.host_root.clone(),
        project_name: ctx.project_name.clone(),
        files,
        args: vec!["down".to_string(), "--remove-orphans".to_string()],
        env: compose_request_env(ctx),
    };
    let note = match ctx.transport.run_compose(&req) {
        Ok(output) if output.exit_code == 0 => "teardown down ok".to_string(),
        Ok(output) => format!("teardown down exited {}", output.exit_code),
        Err(err) => format!(
            "teardown down failed: {}",
            redact_secrets(&err.to_string(), &ctx.redactions)
        ),
    };
    match result {
        Ok(outcome) => {
            if !outcome.output.is_empty() {
                outcome.output.push('\n');
            }
            outcome.output.push_str(&note);
        }
        Err(_) => {
            // Never mask the primary error: the teardown result is only logged.
            tracing::warn!(
                action = action.as_str(),
                project = %ctx.project_name,
                "{note}"
            );
        }
    }
}

/// Execute one builtin action through its section scaffolding, then run
/// the manifest teardown policy (`down --remove-orphans`) when it fires.
/// Teardown failures are recorded in the outcome output (success path) or
/// logged (error path) — they never mask the primary result.
pub fn execute_builtin(action: BuiltinAction, ctx: &BuiltinCtx) -> Result<ActionOutcome> {
    // Resolve and validate the profile of every builtin action here, before
    // any side effect and before any teardown decision: verify/sync/down of
    // a half-declared profile must refuse by name without touching the
    // workspace, the transport or the manifest teardown.
    execution_profile(ctx)?;
    let mut result = execute_builtin_inner(action, ctx);
    match &result {
        Ok(outcome) if outcome.code != Some(0) => {
            let detail = outcome
                .output
                .lines()
                .rev()
                .find(|line| !line.trim().is_empty())
                .map(|line| line.trim().to_string())
                .unwrap_or_default();
            let cause = match (&outcome.code, detail.is_empty()) {
                (Some(code), false) => format!("step exited {code}: {detail}"),
                (Some(code), true) => format!("step exited {code}"),
                (None, false) => detail,
                (None, true) => "step failed".to_string(),
            };
            let cause = redact_secrets(&cause, &ctx.redactions);
            lock_progress(ctx).fail_step(&cause);
        }
        Err(err) => {
            let cause = redact_secrets(&err.to_string(), &ctx.redactions);
            lock_progress(ctx).fail_step(&cause);
        }
        _ => {}
    }
    let succeeded = matches!(&result, Ok(outcome) if outcome.code == Some(0));
    if teardown_should_run(ctx.teardown.as_ref(), action, succeeded) {
        run_teardown(ctx, action, &mut result);
    }
    // TEL-1 (D1ii): drain here, in the wrapper — every early `Ok`
    // terminal (compose failure, verify failure) passes through this
    // point, not only the inner function's final return. On the error
    // path the collector stays intact for the pipelines seam to drain.
    if let Ok(outcome) = &mut result {
        outcome.telemetry.extend(lock_telemetry(ctx).drain());
    }
    result
}

fn execute_builtin_inner(action: BuiltinAction, ctx: &BuiltinCtx) -> Result<ActionOutcome> {
    // Caller secrets (GitHub token, Plex claim) join the local
    // redactions, so no output, summary, plan or error from this execution
    // can leak them even if a child echoes the value back.
    let mut owned_ctx;
    let mut secrets: Vec<String> = [
        "GITHUB_TOKEN",
        "EVENT_HUB_INPUT_PLEX_CLAIM",
        "PLEX_CLAIM",
        "plex_claim",
        "PLAYER_TOKEN",
    ]
        .iter()
        .filter_map(|key| ctx.env.get(*key))
        .map(|value| value.trim())
        .filter(|value| !value.is_empty())
        .map(str::to_string)
        .collect();
    // Anime profiles always ship the player: an absent PLAYER choice
    // defaults to on for them (declared inputs still win, including an
    // explicit 0). Player on without a caller token: generate one secret
    // value (the setup shell generates it into .env with PLAYER=1) and
    // redact it like every other caller secret.
    let player_default_inject = action == BuiltinAction::ProvisionStack
        && ctx.profile.anime
        && env_value(ctx, &["EVENT_HUB_INPUT_PLAYER", "PLAYER"]).is_none();
    let player_on = env_value(ctx, &["EVENT_HUB_INPUT_PLAYER", "PLAYER"]) == Some("1")
        || player_default_inject;
    let generate_player_token = action == BuiltinAction::ProvisionStack
        && player_on
        && env_value(ctx, &["PLAYER_TOKEN"]).is_none();
    let ctx = if secrets.is_empty() && !generate_player_token && !player_default_inject {
        ctx
    } else {
        owned_ctx = ctx.clone();
        if player_default_inject {
            owned_ctx
                .env
                .insert("EVENT_HUB_INPUT_PLAYER".to_string(), "1".to_string());
        }
        if generate_player_token {
            let token = Uuid::new_v4().simple().to_string();
            owned_ctx
                .env
                .insert("PLAYER_TOKEN".to_string(), token.clone());
            secrets.push(token);
        }
        owned_ctx.redactions.extend(secrets);
        &owned_ctx
    };

    if action == BuiltinAction::SyncStack {
        // Validate the destination before the act runs (same decision the
        // act consumes): a local run may only target its own run root.
        resolve_sync_target(ctx)?;
    }

    let sections = section_labels(action, &ctx.sections);
    let total = sections.len();
    let mut parts: Vec<String> = Vec::new();
    let mut plan: Option<AniDeckPlan> = None;
    let mut acted = false;
    let mut sibling_preflighted = false;
    for (index, label) in sections.iter().enumerate() {
        emit(
            ctx,
            &mut parts,
            format!("PROGRESS {}/{total} {label}", index + 1),
        );
        match label.as_str() {
            "preflight"
                if action == BuiltinAction::ProvisionStack
                    || action == BuiltinAction::SyncStack
                    || action == BuiltinAction::VerifyStack =>
            {
                match preflight_sibling_image(ctx, &mut parts) {
                    Ok(()) => sibling_preflighted = true,
                    Err(err) => {
                        parts.push(err.to_string());
                        let combined = parts.join("\n");
                        persist_failure(ctx, action, label, &combined)?;
                        return Err(anyhow!(redact_secrets(&err.to_string(), &ctx.redactions)));
                    }
                }
            }
            "plan" if action == BuiltinAction::ProvisionStack && plan.is_none() => {
                plan = Some(plan_anideck(ctx, whitelist_for(ctx))?);
            }
            "act" if !acted => {
                acted = true;
                // Sections without a `preflight` label (caller-provided)
                // still get the sibling-image check here, at the earliest
                // point of the act — for the sync that means before
                // sync_act writes anything or rebuilds through the sibling.
                if (action == BuiltinAction::ProvisionStack
                    || action == BuiltinAction::SyncStack
                    || action == BuiltinAction::VerifyStack)
                    && !sibling_preflighted
                {
                    if let Err(err) = preflight_sibling_image(ctx, &mut parts) {
                        parts.push(err.to_string());
                        let combined = parts.join("\n");
                        persist_failure(ctx, action, label, &combined)?;
                        return Err(anyhow!(redact_secrets(&err.to_string(), &ctx.redactions)));
                    }
                    sibling_preflighted = true;
                }
                let terminal = match action {
                    BuiltinAction::ProvisionStack => {
                        // Sections without a `plan` label (caller-provided) still get a
                        // plan derived here, at the act hook.
                        let plan_owned;
                        let plan = match &plan {
                            Some(plan) => plan,
                            None => {
                                plan_owned = plan_anideck(ctx, whitelist_for(ctx))?;
                                &plan_owned
                            }
                        };
                        match provision_act(ctx, plan, &mut parts) {
                            Ok(terminal) => terminal,
                            Err(err) => {
                                parts.push(err.to_string());
                                let combined = parts.join("\n");
                                persist_failure(ctx, action, label, &combined)?;
                                return Err(anyhow!(redact_secrets(
                                    &err.to_string(),
                                    &ctx.redactions
                                )));
                            }
                        }
                    }
                    BuiltinAction::SyncStack => match sync_act(ctx, &mut parts) {
                        Ok(terminal) => terminal,
                        Err(err) => {
                            parts.push(err.to_string());
                            let combined = parts.join("\n");
                            persist_failure(ctx, action, label, &combined)?;
                            return Err(anyhow!(redact_secrets(&err.to_string(), &ctx.redactions)));
                        }
                    },
                    BuiltinAction::VerifyStack => {
                        let vpn_enabled = resolve_vpn_enabled(ctx).unwrap_or(true);
                        let req = ComposeRequest {
                            workspace_host: ctx.workspace.host_root.clone(),
                            project_name: ctx.project_name.clone(),
                            files: resolved_compose_files(ctx, vpn_enabled)?,
                            args: vec!["config".to_string(), "--quiet".to_string()],
                            env: compose_request_env(ctx),
                        };
                        run_act(action, ctx, &req, label, &mut parts)?
                    }
                };
                if let Some(outcome) = terminal {
                    return Ok(outcome);
                }
            }
            "verify" if action == BuiltinAction::VerifyStack => {
                // Prefer the Docker-namespace inspector (the hub may run in
                // a container probing itself otherwise); TCP prober is the
                // fallback when no inspector was injected.
                let outcome = match &ctx.stack_inspector {
                    Some(inspector) => verify_stack_with_inspector(ctx, inspector.as_ref())?,
                    None => verify_stack_with(ctx, &TcpHealthProber::default())?,
                };
                if !outcome.output.is_empty() {
                    parts.push(outcome.output.clone());
                }
                if outcome.code != Some(0) {
                    return Ok(outcome);
                }
            }
            _ => {}
        }
    }
    if !acted {
        // Caller-provided sections without an `act` label still run the
        // transport hook once, under the last section's name.
        let section = sections.last().map(String::as_str).unwrap_or("act");
        // The provision/sync/verify fallback still reaches compose
        // through the sibling, so the PRE-1 check applies here too when
        // neither the `preflight` label nor the act arm ran it.
        if (action == BuiltinAction::ProvisionStack
            || action == BuiltinAction::SyncStack
            || action == BuiltinAction::VerifyStack)
            && !sibling_preflighted
        {
            if let Err(err) = preflight_sibling_image(ctx, &mut parts) {
                parts.push(err.to_string());
                let combined = parts.join("\n");
                persist_failure(ctx, action, section, &combined)?;
                return Err(anyhow!(redact_secrets(&err.to_string(), &ctx.redactions)));
            }
            sibling_preflighted = true;
        }
        let vpn_enabled = resolve_vpn_enabled(ctx).unwrap_or(true);
        let req = ComposeRequest {
            workspace_host: ctx.workspace.host_root.clone(),
            project_name: ctx.project_name.clone(),
            files: resolved_compose_files(ctx, vpn_enabled)?,
            args: vec!["config".to_string(), "--quiet".to_string()],
            env: compose_request_env(ctx),
        };
        if let Some(outcome) = run_act(action, ctx, &req, section, &mut parts)? {
            return Ok(outcome);
        }
    }
    Ok(ActionOutcome {
        code: Some(0),
        output: redact_secrets(&parts.join("\n"), &ctx.redactions),
        summary_path: None,
        telemetry: Vec::new(),
    })
}

/// Dispatch seam used by the pipelines runner: a builtin command runs the
/// engine, a legacy command returns `Ok(None)` untouched, and an unknown
/// builtin-looking command errors before any transport call.
pub fn execute_for_command(command: &str, ctx: &BuiltinCtx) -> Result<Option<ActionOutcome>> {
    match builtin_action_for_command(command)? {
        Some(action) => Ok(Some(execute_builtin(action, ctx)?)),
        None => Ok(None),
    }
}

/// Dispatch decision preferring the explicit stage `action` field and
/// falling back to the exact builtin name in `command` (compatibility
/// with manifests written before the field existed). An unknown explicit
/// action is a named error, never a silent legacy fallthrough.
pub fn builtin_action_for_stage(
    action: Option<&str>,
    command: &str,
) -> Result<Option<BuiltinAction>> {
    if let Some(action) = action.map(str::trim).filter(|action| !action.is_empty()) {
        return BuiltinAction::parse(action).map(Some);
    }
    builtin_action_for_command(command)
}

/// Load the Docker-published host ports into the context, failing
/// closed: a source error is a named failure before any port is
/// allocated or any compose request is sent (never a silent empty set,
/// which could hand out a port another stack already published).
pub fn apply_published_ports(ctx: &mut BuiltinCtx, source: &dyn PublishedPortSource) -> Result<()> {
    match source.published_ports() {
        Ok(ports) => {
            ctx.published_ports = ports;
            Ok(())
        }
        Err(err) => Err(anyhow!(
            "listing Docker-published ports failed (failing closed, refusing to allocate without the daemon view): {}",
            redact_secrets(&err.to_string(), &ctx.redactions)
        )),
    }
}

/// Resolve the per-run media network `/<prefix>` subnet before the plan.
/// Reuse comes first: when the run `.env` already carries
/// `MEDIA_NET_SUBNET` (provision stage ran earlier in this run), that
/// subnet is kept without listing Docker networks or allocating another,
/// so sync/verify/teardown share the provision's subnet. Absent in the
/// `.env`, allocate from the daemon view, failing closed: a source error
/// is a named failure before any plan or compose request (never a silent
/// fallback that could collide with an existing Docker network).
pub fn apply_media_net_subnet(
    ctx: &mut BuiltinCtx,
    source: &dyn NetworkSubnetSource,
) -> Result<()> {
    let env_path = ctx.workspace.host_root.join(".env");
    if env_path.is_file() {
        let values = read_run_env(&env_path)?;
        if let Some(raw) = values
            .get("MEDIA_NET_SUBNET")
            .map(|value| value.trim())
            .filter(|value| !value.is_empty())
        {
            let reused = CidrV4::parse(raw).with_context(|| {
                format!("generated .env MEDIA_NET_SUBNET {raw:?} is not a valid IPv4 CIDR")
            })?;
            ctx.media_net_subnet = Some(reused);
            return Ok(());
        }
    }
    match source.existing_subnets() {
        Ok(subnets) => {
            let allocated = allocate_media_subnet(&subnets)?;
            ctx.media_net_subnet = Some(allocated);
            Ok(())
        }
        Err(err) => Err(anyhow!(
            "listing Docker network subnets failed (failing closed, refusing to allocate MEDIA_NET_SUBNET without the daemon view): {}",
            redact_secrets(&err.to_string(), &ctx.redactions)
        )),
    }
}

/// Run blocking builtin work under the stage timeout. On timeout the
/// error names action and project; the blocking task itself is not
/// abortable and may keep running detached to completion.
pub async fn run_timed_blocking<F>(
    action: BuiltinAction,
    project_name: &str,
    timeout: Duration,
    work: F,
) -> Result<ActionOutcome>
where
    F: FnOnce() -> Result<ActionOutcome> + Send + 'static,
{
    let project = project_name.to_string();
    match tokio::time::timeout(timeout, tokio::task::spawn_blocking(work)).await {
        Ok(joined) => joined.map_err(|err| anyhow!("builtin provision task failed: {err}"))?,
        Err(_) => bail!(
            "builtin action {} for project {project} timed out after {}ms",
            action.as_str(),
            timeout.as_millis()
        ),
    }
}

/// Seam-side resolution of one builtin stage: the validation clone's
/// project name (ALWAYS the ephemeral `media-stack-<run_id>` — a selected
/// production environment never names the clone that validates its
/// artifacts), the destination identity of the selected environment
/// (`environment_project_name`/`environment_stack_dir`, consumed only by
/// the production sync/verify against the real stack), manifest port
/// preferences, teardown policy and the resolved user inputs.
#[derive(Debug, Clone, PartialEq)]
pub struct SeamPlan {
    pub project_name: String,
    pub http_preference: u16,
    pub alt_preference: u16,
    pub teardown: Option<TeardownPolicy>,
    pub media_dir: PathBuf,
    pub product: Product,
    pub lan_domain: Option<String>,
    /// Declared profile of `product`: the fileset base, events flavor,
    /// nginx base and anime flag travel from the manifest to the engine
    /// here, resolved by [`resolve_profile_execution`] at plan time.
    pub profile: Profile,
    /// `stack_dir` of the selected environment: the production sync
    /// destination. `None` keeps `SyncStack` local (run root only).
    pub environment_stack_dir: Option<PathBuf>,
    /// Compose project name declared by the selected environment: the
    /// destination stack's identity for the production up/verify. `None`
    /// when no environment is selected or it declares none. Never used
    /// to name the ephemeral validation clone (`project_name` above).
    pub environment_project_name: Option<String>,
}

pub fn resolve_seam_plan(
    spec: &ProvisionSpec,
    environment_name: Option<&str>,
    run_id: i64,
    inputs: &BTreeMap<String, String>,
    cwd: &Path,
) -> Result<SeamPlan> {
    // The legacy STACK input name maps onto the canonical product key
    // when no product input was provided.
    let mut provided = inputs.clone();
    let has_product_key = provided.keys().any(|key| {
        matches!(
            key.as_str(),
            "PRODUCT" | "product" | "EVENT_HUB_INPUT_PRODUCT"
        )
    });
    if !has_product_key {
        if let Some(stack) = provided
            .get("EVENT_HUB_INPUT_STACK")
            .or_else(|| provided.get("STACK"))
            .or_else(|| provided.get("stack"))
        {
            provided.insert("product".to_string(), stack.clone());
        }
    }
    let mut resolved = resolve_inputs(spec, &provided, cwd)?;
    let profile = spec
        .profiles
        .get(&resolved.product)
        .cloned()
        .ok_or_else(|| {
            anyhow!(
                "no profile declared for product {:?}",
                resolved.product.as_str()
            )
        })?;
    // Fail closed at the seam, before the caller prepares a run workspace:
    // an incomplete profile must not create a workspace or reach a
    // transport for ANY builtin action (provision, sync, verify).
    resolve_profile_execution(resolved.product, &profile)?;
    // Fail closed on a named environment the manifest does not declare:
    // silently degrading to a local run would validate and sync the
    // wrong target. An absent/blank selection is the historical local
    // run (no environment).
    let environment = match environment_name {
        Some(name) if !name.trim().is_empty() => Some(
            spec.environments.get(name).ok_or_else(|| {
                anyhow!(
                    "unknown environment {name:?}: manifest declares {}",
                    spec.environments
                        .keys()
                        .cloned()
                        .collect::<Vec<_>>()
                        .join(", ")
                )
            })?,
        ),
        _ => None,
    };
    let mut environment_stack_dir = environment.and_then(|environment| environment.stack_dir.clone());
    let mut environment_project_name = environment
        .and_then(|environment| environment.project_name.as_deref())
        .map(str::trim)
        .filter(|name| !name.is_empty())
        .map(str::to_string);
    // A manifest may declare its destination template in `execution.stack_dir`
    // (used only when no named environment was selected) so a fresh install
    // creates `<base>/media-stack-<uuid8>` without environments in provision.yaml.
    // The template renders identically at every stage of the same run because
    // `run_id` and the resolved `MEDIA_DIR` are stable across provision/sync/verify.
    if environment.is_none() {
        if let Some(template) = spec
            .execution
            .stack_dir
            .as_deref()
            .map(str::trim)
            .filter(|t| !t.is_empty())
        {
            let media_dir = normalize_lexical(&resolved.media_dir);
            let isolation = spec
                .execution
                .isolation
                .as_deref()
                .map(str::trim)
                .unwrap_or("per-run");
            let new_instance = inputs
                .get("NEW_INSTANCE")
                .map(|v| v.trim().to_ascii_lowercase())
                .map(|v| matches!(v.as_str(), "1" | "true" | "yes" | "on"))
                .unwrap_or(false);
            let per_run = isolation == "per-run" || new_instance;
            let uuid8 = if per_run {
                destination_uuid8(run_id, &media_dir)
            } else {
                // in-place: stable destination (no per-run suffix)
                String::new()
            };
            let render = |raw: &str| {
                let rendered = raw
                    .replace("{media_dir}", &media_dir.to_string_lossy())
                    .replace("{run_id}", &run_id.to_string());
                if per_run {
                    rendered.replace("{uuid8}", &uuid8)
                } else {
                    rendered
                        .replace("-{uuid8}", "")
                        .replace("{uuid8}", "")
                }
            };
            let rendered_dir = render(template);
            let destination = PathBuf::from(rendered_dir.trim());
            if !destination.is_absolute() {
                bail!(
                    "rendered execution stack_dir {} must be absolute (check MEDIA_DIR and the manifest template)",
                    destination.display()
                );
            }
            // The chosen Directory is the parent of the stack dir; the media
            // library lives inside the stack dir (`<stack>/media`), alongside
            // the config dirs promoted by sync.
            resolved.media_dir = destination.join("media");
            environment_stack_dir = Some(destination);
            environment_project_name = spec
                .execution
                .project_name
                .as_deref()
                .map(str::trim)
                .filter(|name| !name.is_empty())
                .map(render)
                .filter(|name| !name.is_empty());
        }
    }
    Ok(SeamPlan {
        // The validation clone is ALWAYS the ephemeral per-run project,
        // whatever environment was selected for the destination.
        project_name: crate::run_workspace::local_project_name(run_id),
        http_preference: spec.execution.ports.http.preferred.unwrap_or(80),
        alt_preference: spec.execution.ports.alt.preferred.unwrap_or(32560),
        teardown: Some(spec.execution.teardown.clone()),
        media_dir: resolved.media_dir,
        product: resolved.product,
        lan_domain: resolved.lan_domain,
        profile,
        environment_stack_dir,
        environment_project_name,
    })
}

/// Load `provision.yaml` from the (source) clone root and resolve the
/// seam plan for one builtin stage. Missing/unparseable manifest is a
/// named error: builtin stages only run against a declared manifest.
pub fn load_seam_plan(
    source_root: &Path,
    environment_name: Option<&str>,
    run_id: i64,
    inputs: &BTreeMap<String, String>,
) -> Result<SeamPlan> {
    let path = source_root.join("provision.yaml");
    let text = std::fs::read_to_string(&path).with_context(|| {
        format!(
            "reading provision manifest {} for builtin stage",
            path.display()
        )
    })?;
    let spec = ProvisionSpec::parse(&text)?;
    let cwd = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."));
    resolve_seam_plan(&spec, environment_name, run_id, inputs, &cwd)
}
