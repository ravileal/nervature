pub mod command;
pub mod webhook;

use crate::cache::CachedSubscriber;
use crate::models::Event;

/// How a subscriber receives: an HTTP webhook, or a disposable container running a command.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DestinationKind {
    Webhook,
    Command,
}

impl DestinationKind {
    /// Reads the `kind` column: `command` means command, anything else is a webhook.
    pub fn from_db(value: &str) -> Self {
        match value {
            "command" => DestinationKind::Command,
            _ => DestinationKind::Webhook,
        }
    }

    /// Writes back in the same shape the column uses.
    pub fn as_db_str(self) -> &'static str {
        match self {
            DestinationKind::Webhook => "webhook",
            DestinationKind::Command => "command",
        }
    }
}

/// Outcome of one delivery attempt.
#[derive(Debug, Clone, Default)]
pub struct Outcome {
    pub ok: bool,
    pub code: Option<i32>,
    pub detail: String,
    pub ms: u64,
    /// stdout bruto do command, sem stderr e sem o corte de 2 KiB do histórico: é o que o
    /// `output_kind` declarado consome (uma mensagem ou um lote). `None` para webhook.
    pub stdout: Option<String>,
}

/// Where the disposable container sees the commands directory.
///
/// It is a contract shared with `executor/runner.py` (whose default `EVENT_HUB_SCRIPTS_DIR` is
/// this same path), so the hub never has to pass an environment variable around.
pub const EXECUTOR_SCRIPTS_TARGET: &str = "/scripts";

/// Where the subscriber/stage-declared HOST data directory appears inside the disposable
/// executor container, mounted READ-WRITE. Paired with `EVENT_HUB_DATA_DIR` in the container
/// environment pointing at this same path (on the Local executor it points at the host path).
pub const EXECUTOR_DATA_TARGET: &str = "/data";

/// Where the writable clone root appears inside the disposable executor container,
/// mounted READ-WRITE for docker stages in pipeline mode (spec 12): the stage works on
/// this copy instead of the read-only `/stack`. Paired with `EXECUTOR_WRITABLE_ROOT`
/// (this path) and `EXECUTOR_WRITABLE_ROOT_HOST` (the same clone on the host) in the
/// stage environment.
pub const EXECUTOR_WRITABLE_TARGET: &str = "/work";

/// Runtime-editable resource limits for disposable executor containers.
#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
pub struct ExecutorLimits {
    /// Hard memory limit in MB. `None` = no limit.
    pub memory_mb: Option<u64>,
    /// CPU limit (1.0 = 1 CPU). `None` = no limit.
    pub cpus: Option<f64>,
}

impl ExecutorLimits {
    pub fn memory_bytes(&self) -> Option<i64> {
        self.memory_mb
            .filter(|v| *v > 0)
            .map(|mb| (mb as i64).saturating_mul(1024 * 1024))
    }

    pub fn nano_cpus(&self) -> Option<i64> {
        self.cpus
            .filter(|v| *v > 0.0)
            .map(|c| (c * 1_000_000_000.0) as i64)
    }
}

/// Everything the command executor needs to build its disposable container.
#[derive(Debug, Clone)]
pub struct ExecutorConfig {
    pub socket: String,
    pub image: String,
    pub network: String,
    pub timeout_ms: u64,
    /// Names of hub environment variables forwarded into the command container.
    pub env: Vec<String>,
    /// HOST directory mounted read-only at `EXECUTOR_SCRIPTS_TARGET`. Empty = no mount: the
    /// container dispatches only what its image carries.
    pub scripts: String,
    /// Shared hub/host cache directory for executor clones (see `executor_bootstrap`):
    /// identical path inside the hub container and on the host. Empty = no bootstrap, and
    /// a pipeline that declares an executor source then fails by name before any stage.
    pub bootstrap_dir: String,
    /// HOST directory of the compose stack, mounted read-only at `/stack` for subscribers that
    /// declare `docker: true`. Empty = no mount.
    pub stack_dir: String,
    /// HOST path of the writable bootstrap clone root for this run, mounted READ-WRITE at
    /// `EXECUTOR_WRITABLE_TARGET` for docker stages (per-run override; empty at boot = no
    /// writable mount, legacy behaviour).
    pub writable_root: String,
    /// Teto do `timeout_ms` de uma execução síncrona (`POST /run`). Um pedido acima disto é
    /// limitado, não recusado; o default de um run sem `timeout_ms` é o menor entre este teto e
    /// `timeout_ms`.
    pub run_timeout_max_ms: u64,
    /// Rotas de peer do complete-tracing (`<ip>=<hub_ip> ...`). Vazio = captura
    /// off: executor sem NET_ADMIN e sem `GATEWAY_PEER_ROUTES`.
    pub peer_routes: String,
    /// Mutable runtime limits (editable via API/UI); initial values come from CLI.
    pub limits: std::sync::Arc<std::sync::RwLock<ExecutorLimits>>,
}

#[derive(Clone)]
pub enum Executor {
    Docker(bollard::Docker),
    /// Runs the command straight on the host, no container. Only used by the tests;
    /// the binary never enables this mode.
    Local,
    Unavailable(String),
}

/// Shared context handed to every delivery.
pub struct DeliveryContext {
    pub http: reqwest::Client,
    pub executor: Executor,
    pub config: ExecutorConfig,
    /// Canal ao vivo: é para onde vai o stdout de um command que declara `output_kind=stream`.
    /// Fire-and-forget — publicar aqui nunca muda o status da entrega.
    pub stream: crate::stream::StreamHub,
    /// Host-group gate (opt-in). `None` = no group mode: claiming is never
    /// gated (legacy behavior for tests and plain nodes).
    pub group: Option<std::sync::Arc<crate::mesh_group::GroupGate>>,
}

impl DeliveryContext {
    /// Whether this node may claim/execute work right now under the group
    /// gate. Always true when no gate is wired.
    pub fn group_allows_execution(&self) -> bool {
        self.group
            .as_ref()
            .is_none_or(|gate| gate.allows_execution())
    }

    /// Atomically admit one unit of work under the gate (see
    /// `GroupGate::begin_work`): claim paths must use this instead of
    /// checking `group_allows_execution()` and registering work separately,
    /// so an idle transition can never slip between check and increment.
    pub fn group_begin_work(&self) -> GroupWorkPermit {
        match &self.group {
            None => GroupWorkPermit::Ungated,
            Some(gate) => gate
                .begin_work()
                .map_or(GroupWorkPermit::Blocked, GroupWorkPermit::Gated),
        }
    }
}

/// Outcome of `DeliveryContext::group_begin_work`.
pub enum GroupWorkPermit {
    /// No gate wired: proceed unconditionally (legacy behavior).
    Ungated,
    /// Gate admitted the work; hold the guard until the work drains.
    Gated(crate::mesh_group::WorkGuard),
    /// Gate refused (electing/idle): claim nothing this round.
    Blocked,
}

impl GroupWorkPermit {
    pub fn is_blocked(&self) -> bool {
        matches!(self, Self::Blocked)
    }

    /// The in-flight guard, if gated (`None` for ungated/blocked permits).
    pub fn into_guard(self) -> Option<crate::mesh_group::WorkGuard> {
        match self {
            Self::Gated(guard) => Some(guard),
            _ => None,
        }
    }
}

pub async fn dispatch(
    ctx: &DeliveryContext,
    event: &Event,
    subscriber: &CachedSubscriber,
    attempt_number: i64,
) -> Outcome {
    match subscriber.kind {
        DestinationKind::Webhook => {
            webhook::deliver(&ctx.http, event, subscriber, attempt_number).await
        }
        DestinationKind::Command => command::deliver(ctx, event, subscriber, attempt_number).await,
    }
}
