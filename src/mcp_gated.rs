//! Gated write actions for the Nervature MCP server (P2).
//!
//! Every action in this module is refused by default. An action is sent to
//! the hub only when BOTH conditions hold:
//!
//! 1. the process environment carries `NERV_MCP_ENABLE_WRITE_ACTIONS=1`
//!     (exactly `"1"`; see [`GatePolicy::from_env_value`]), and
//! 2. the caller passes `confirm: true` for that specific call.
//!
//! `dry_run: true` short-circuits before the gate: it returns the plan
//! ([`PlannedRequest`]) and never touches the transport, even when both
//! conditions above hold. Validation always runs first, so an invalid
//! action is an error in every mode and also sends nothing.
//!
//! The hub surface mapped here was discovered in the hub code itself:
//! pipeline trigger/approve/reject/cancel (`src/api_pipelines.rs`), pipeline
//! events subscriptions (`spec/49`), config
//! apply/plan/rollback/sync (`src/api.rs`), the executor `POST /run`
//! (`src/api.rs`, `src/destinations/command.rs`) and the nginx plugin apply
//! (`src/nginx_plugin.rs`, whose recreate goes through
//! `crate::docker_plugin::DockerControl`). There is no distinct deploy
//! endpoint in the hub — a deploy is a pipeline — so `pipeline.deploy`
//! plans to the same trigger route with its own action name. There is also
//! no HTTP route for a generic docker restart/recreate; that stays blocked
//! (see `spec/nerv-mcp-p2.md`).

use std::fmt;
use std::future::Future;
use std::pin::Pin;

use serde_json::{json, Value};

use crate::routes::{comando_valido, slug_valido};

/// Segredo de uma inscrição de eventos (`pipeline_events.subscribe`). Viaja apenas
/// dentro do corpo da requisição; `Debug` é mascarado de propósito para que nenhuma
/// derivação/log acidental imprima o valor. O ponto único de redação da saída MCP
/// é o `gated_call` de `crate::mcp_hub` (plano `dry_run`).
#[derive(Clone, PartialEq, Eq)]
pub struct Secret(String);

impl Secret {
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }

    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for Secret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Secret(<redacted>)")
    }
}

/// Environment variable that enables write actions. Only the exact value
/// `"1"` enables them.
pub const WRITE_ACTIONS_ENV: &str = "NERV_MCP_ENABLE_WRITE_ACTIONS";

/// One gated write action, mapped 1:1 to a real hub route.
#[derive(Debug, Clone, PartialEq)]
pub enum GatedAction {
    /// `POST /pipelines/{slug}/run`
    PipelineTrigger { slug: String, input: Value },
    /// Same route as the trigger; deploys are pipelines in the hub.
    PipelineDeploy { slug: String, input: Value },
    /// `POST /pipeline-runs/{id}/approve`
    PipelineApprove { run_id: i64 },
    /// `POST /pipeline-runs/{id}/reject`
    PipelineReject { run_id: i64 },
    /// `POST /config/apply`
    ConfigApply {
        namespace: String,
        config: String,
        prune: bool,
    },
    /// `POST /config/plan` (the hub always plans as dry-run)
    ConfigPlan { namespace: String, config: String },
    /// `POST /config/rollback`
    ConfigRollback { namespace: String },
    /// `POST /config/sync/github` (payload is the hub webhook shape)
    ConfigSyncGithub { payload: Value },
    /// `POST /run` — docker ops through the hub executor mechanism: a bare
    /// command name (never a shell string) run in the disposable container.
    ExecutorRun {
        command: String,
        event: Value,
        timeout_ms: Option<u64>,
    },
    /// `POST /nginx/apply` — the only HTTP surface that reaches a docker
    /// recreate (inside the nginx plugin, host-docker mode only).
    NginxApply { peer: Option<String> },
    /// `POST /activities/{id_or_slug}/run` (manual fire, no body).
    ActivityRun { activity: String },
    /// `POST /activities/{id_or_slug}/pause` (no body).
    ActivityPause { activity: String },
    /// `POST /activities/{id_or_slug}/resume` (no body; finished -> hub 400).
    ActivityResume { activity: String },
    /// `POST /deliveries/{id}/retry` (no body).
    DeliveryRetry { delivery_id: i64 },
    /// `POST /deliveries/retry-falhas?confirmar=1&limite=&subscriber=&topic=`
    /// (the hub itself only executes with `confirmar=1`; the plan always
    /// carries it so the MCP gate is the single confirmation layer).
    DeliveryRetryFailed {
        subscriber: Option<String>,
        topic: Option<String>,
        limite: Option<i64>,
    },
    /// `POST /ingest` — publish one event payload through hub routing
    /// (any non-null JSON; topic resolution is the hub's job).
    EventsPublish {
        payload: Value,
        origem: Option<String>,
    },
    /// `POST /group/events/{topic}` — publish to the topic owners inside
    /// the mesh group (raw body forwarded by the hub).
    GroupEventsPublish { topic: String, payload: Value },
    /// `POST /mesh/sync` — trigger one mesh sync round (no body).
    MeshSync,
    /// `POST /mesh/group/promote/{node_id}` (no body).
    MeshGroupPromote { node_id: String },
    /// `POST /mesh/group/wake` (`WakeRequest`: epoch is required by the
    /// hub struct; reason/responsibility/request_id have hub defaults).
    MeshGroupWake {
        epoch: u64,
        reason: Option<String>,
        responsibility: Option<String>,
        request_id: Option<String>,
    },
    /// `POST /mesh/group/sleep` (`SleepRequest{epoch}`).
    MeshGroupSleep { epoch: u64 },
    /// `POST /mesh/group/heartbeat` — opaque heartbeat object, validated
    /// only on the fields the hub struct/handler require (see `plan`).
    MeshGroupHeartbeat { heartbeat: Value },
    /// `POST /mesh/namespaces/{ns}/propose` — manifest optional; without
    /// one the hub derives it from its loaded routes config.
    MeshNamespacesPropose {
        namespace: String,
        manifest: Option<Value>,
    },
    /// `POST /mesh/namespaces/{ns}/resolve` (`accept`|`reject`).
    MeshNamespacesResolve {
        namespace: String,
        revision_id: String,
        action: String,
    },
    /// `PUT /mesh/release` — publish the desired release row. This is the
    /// one non-POST route in the gated surface; the transport honors the
    /// planned method.
    MeshRelease {
        version: String,
        image: String,
        sha256: String,
        notes: String,
        url: String,
    },
    /// `POST /group/pipelines/{slug}/run` — trigger a pipeline through the
    /// mesh group (body forwarded raw to `/pipelines/{slug}/run`, so the
    /// same input rule as `PipelineTrigger` applies).
    GroupPipelineTrigger { slug: String, input: Value },
    /// `POST /pipeline-runs/{id}/cancel` — cooperative cancel of a queued,
    /// blocked or running pipeline run (spec/46 + spec/50).
    PipelineCancel { run_id: i64 },
    /// `POST /pipeline-events/subscriptions` — create a chat/http events
    /// subscription (spec/49 contract; the secret, when present, travels only
    /// in the body and is redacted from the dry-run plan).
    PipelineEventSubscribe {
        channel_kind: String,
        channel: String,
        filters: Option<Value>,
        secret: Option<Secret>,
        name: Option<String>,
        idempotency_key: Option<String>,
    },
    /// `DELETE /pipeline-events/subscriptions/{id}` — remove one subscription
    /// and its pending deliveries (spec/49).
    PipelineEventUnsubscribe { id: i64 },
}

impl GatedAction {
    /// Stable MCP-facing action name.
    pub fn name(&self) -> &'static str {
        match self {
            Self::PipelineTrigger { .. } => "pipeline.trigger",
            Self::PipelineDeploy { .. } => "pipeline.deploy",
            Self::PipelineApprove { .. } => "pipeline.approve",
            Self::PipelineReject { .. } => "pipeline.reject",
            Self::ConfigApply { .. } => "config.apply",
            Self::ConfigPlan { .. } => "config.plan",
            Self::ConfigRollback { .. } => "config.rollback",
            Self::ConfigSyncGithub { .. } => "config.sync_github",
            Self::ExecutorRun { .. } => "executor.run",
            Self::NginxApply { .. } => "docker.nginx_apply",
            Self::ActivityRun { .. } => "activities.run",
            Self::ActivityPause { .. } => "activities.pause",
            Self::ActivityResume { .. } => "activities.resume",
            Self::DeliveryRetry { .. } => "deliveries.retry",
            Self::DeliveryRetryFailed { .. } => "deliveries.retry_failed",
            Self::EventsPublish { .. } => "events.publish",
            Self::GroupEventsPublish { .. } => "group.events.publish",
            Self::MeshSync => "mesh.sync",
            Self::MeshGroupPromote { .. } => "mesh.group_promote",
            Self::MeshGroupWake { .. } => "mesh.group.wake",
            Self::MeshGroupSleep { .. } => "mesh.group.sleep",
            Self::MeshGroupHeartbeat { .. } => "mesh.group.heartbeat",
            Self::MeshNamespacesPropose { .. } => "mesh.namespaces_propose",
            Self::MeshNamespacesResolve { .. } => "mesh.namespaces_resolve",
            Self::MeshRelease { .. } => "mesh.release",
            Self::GroupPipelineTrigger { .. } => "group.pipeline.trigger",
            Self::PipelineCancel { .. } => "pipeline.cancel",
            Self::PipelineEventSubscribe { .. } => "pipeline_events.subscribe",
            Self::PipelineEventUnsubscribe { .. } => "pipeline_events.unsubscribe",
        }
    }
}

/// A fully-formed hub request that has not been sent yet.
#[derive(Debug, Clone, PartialEq)]
pub struct PlannedRequest {
    pub action: &'static str,
    pub method: &'static str,
    pub path: String,
    pub body: Value,
}

/// Response returned by a [`GateTransport`].
#[derive(Debug, Clone, PartialEq)]
pub struct TransportResponse {
    pub status: u16,
    pub body: Value,
}

/// Boxed future returned by [`GateTransport::send`] (keeps the trait
/// dyn-compatible without any new dependency).
pub type GateFuture<'a> =
    Pin<Box<dyn Future<Output = Result<TransportResponse, String>> + Send + 'a>>;

/// Injectable transport: production uses [`HttpGateTransport`], tests use a
/// recording fake. The gate logic never builds HTTP itself.
pub trait GateTransport: Send + Sync {
    fn send<'a>(&'a self, request: &'a PlannedRequest) -> GateFuture<'a>;
}

/// Real transport over `reqwest`. The token, when configured, travels only
/// in the `x-mesh-token` header — never in the URL and never in logs.
pub struct HttpGateTransport {
    base_url: String,
    token: Option<String>,
    client: reqwest::Client,
}

impl HttpGateTransport {
    pub fn new(base_url: impl Into<String>, token: Option<String>) -> Self {
        let base_url = base_url.into().trim_end_matches('/').to_string();
        let token = token
            .map(|t| t.trim().to_string())
            .filter(|t| !t.is_empty());
        Self {
            base_url,
            token,
            client: reqwest::Client::new(),
        }
    }
}

impl GateTransport for HttpGateTransport {
    fn send<'a>(&'a self, request: &'a PlannedRequest) -> GateFuture<'a> {
        Box::pin(async move {
            let url = format!("{}{}", self.base_url, request.path);
            // Honor the planned method: every gated route is POST except
            // `PUT /mesh/release`. An unparseable method falls back to POST
            // (all planned methods are internal constants, never caller text).
            let method = reqwest::Method::from_bytes(request.method.as_bytes())
                .unwrap_or(reqwest::Method::POST);
            let mut builder = self.client.request(method, &url).json(&request.body);
            if let Some(token) = &self.token {
                builder = builder.header("x-mesh-token", token);
            }
            let response = builder.send().await.map_err(|e| e.to_string())?;
            let status = response.status().as_u16();
            let text = response.text().await.map_err(|e| e.to_string())?;
            let body = serde_json::from_str(&text).unwrap_or(Value::Null);
            Ok(TransportResponse { status, body })
        })
    }
}

/// Whether write actions are enabled for this process.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GatePolicy {
    pub write_actions_enabled: bool,
}

impl GatePolicy {
    pub fn new(write_actions_enabled: bool) -> Self {
        Self {
            write_actions_enabled,
        }
    }

    /// Only the exact value `"1"` enables write actions.
    pub fn from_env_value(value: Option<&str>) -> Self {
        Self::new(matches!(value, Some("1")))
    }

    pub fn from_env() -> Self {
        Self::from_env_value(std::env::var(WRITE_ACTIONS_ENV).ok().as_deref())
    }
}

/// One call to [`execute`]: the action plus its two per-call switches.
#[derive(Debug, Clone, PartialEq)]
pub struct GatedCall {
    pub action: GatedAction,
    pub confirm: bool,
    pub dry_run: bool,
}

/// Outcome of a call that was allowed to proceed (or was only planned).
#[derive(Debug, Clone, PartialEq)]
pub enum GatedOutcome {
    /// Dry-run: the plan that would have been sent. Nothing was sent.
    DryRun(PlannedRequest),
    /// Sent exactly once; the hub answered 2xx.
    Executed {
        status: u16,
        body: Value,
        request: PlannedRequest,
    },
}

/// Explicit refusal/failure codes. Every variant is loud: nothing in this
/// module fails silently or sends on a refusal path.
#[derive(Debug, Clone, PartialEq)]
pub enum GateError {
    InvalidArgument(String),
    WriteActionsDisabled,
    ConfirmRequired,
    HubRejected { status: u16, body: Value },
    Transport(String),
}

impl GateError {
    pub fn code(&self) -> &'static str {
        match self {
            Self::InvalidArgument(_) => "invalid_argument",
            Self::WriteActionsDisabled => "write_actions_disabled",
            Self::ConfirmRequired => "confirm_required",
            Self::HubRejected { .. } => "hub_rejected",
            Self::Transport(_) => "transport_error",
        }
    }
}

impl fmt::Display for GateError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidArgument(msg) => write!(f, "invalid_argument: {msg}"),
            Self::WriteActionsDisabled => write!(
                f,
                "write_actions_disabled: set {WRITE_ACTIONS_ENV}=1 to enable write actions"
            ),
            Self::ConfirmRequired => {
                write!(f, "confirm_required: this action requires confirm=true")
            }
            Self::HubRejected { status, body } => {
                write!(f, "hub_rejected (status {status}): {body}")
            }
            Self::Transport(msg) => write!(f, "transport_error: {msg}"),
        }
    }
}

impl std::error::Error for GateError {}

fn invalid(message: impl Into<String>) -> GateError {
    GateError::InvalidArgument(message.into())
}

fn require_slug(slug: &str) -> Result<(), GateError> {
    // Single canonical slug rule, owned by `routes`.
    if slug_valido(slug) {
        Ok(())
    } else {
        Err(invalid(format!(
            "invalid slug {slug:?}: use ^[a-z0-9][a-z0-9-]{{0,63}}$"
        )))
    }
}

/// One safe path segment (activity id-or-slug, node id, topic, namespace):
/// non-empty, never `.`/`..`, and only `[A-Za-z0-9._-]` — nothing that needs
/// encoding or could change the path structure reaches the hub.
fn require_segment(field: &str, value: &str) -> Result<(), GateError> {
    let ok = !value.is_empty()
        && value != "."
        && value != ".."
        && value
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'));
    if ok {
        Ok(())
    } else {
        Err(invalid(format!(
            "invalid {field} {value:?}: use one segment of [A-Za-z0-9._-]"
        )))
    }
}

/// RFC 3986 unreserved percent-encoding for query values.
fn query_encode(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for b in value.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(b as char)
            }
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

fn require_non_empty(field: &str, value: &str) -> Result<(), GateError> {
    if value.trim().is_empty() {
        Err(invalid(format!("{field} is required")))
    } else {
        Ok(())
    }
}

fn pipeline_body(input: &Value) -> Result<Value, GateError> {
    // The hub trigger accepts an empty body (null input) or a JSON object.
    match input {
        Value::Null => Ok(json!({})),
        Value::Object(_) => Ok(input.clone()),
        _ => Err(invalid("pipeline input must be a JSON object or null")),
    }
}

/// Build (and validate) the hub request for `action` without sending it.
pub fn plan(action: &GatedAction) -> Result<PlannedRequest, GateError> {
    let planned = |method, path, body| PlannedRequest {
        action: action.name(),
        method,
        path,
        body,
    };
    match action {
        GatedAction::PipelineTrigger { slug, input } => {
            require_slug(slug)?;
            Ok(planned(
                "POST",
                format!("/pipelines/{slug}/run"),
                pipeline_body(input)?,
            ))
        }
        GatedAction::PipelineDeploy { slug, input } => {
            require_slug(slug)?;
            Ok(planned(
                "POST",
                format!("/pipelines/{slug}/run"),
                pipeline_body(input)?,
            ))
        }
        GatedAction::PipelineApprove { run_id } => {
            if *run_id <= 0 {
                return Err(invalid("run_id must be positive"));
            }
            Ok(planned(
                "POST",
                format!("/pipeline-runs/{run_id}/approve"),
                json!({}),
            ))
        }
        GatedAction::PipelineReject { run_id } => {
            if *run_id <= 0 {
                return Err(invalid("run_id must be positive"));
            }
            Ok(planned(
                "POST",
                format!("/pipeline-runs/{run_id}/reject"),
                json!({}),
            ))
        }
        GatedAction::ConfigApply {
            namespace,
            config,
            prune,
        } => {
            require_non_empty("namespace", namespace)?;
            require_non_empty("config", config)?;
            Ok(planned(
                "POST",
                "/config/apply".to_string(),
                json!({
                    "namespace": namespace,
                    "config": config,
                    "dry_run": false,
                    "prune": prune,
                }),
            ))
        }
        GatedAction::ConfigPlan { namespace, config } => {
            require_non_empty("namespace", namespace)?;
            require_non_empty("config", config)?;
            Ok(planned(
                "POST",
                "/config/plan".to_string(),
                json!({ "namespace": namespace, "config": config }),
            ))
        }
        GatedAction::ConfigRollback { namespace } => {
            require_non_empty("namespace", namespace)?;
            Ok(planned(
                "POST",
                "/config/rollback".to_string(),
                json!({ "namespace": namespace }),
            ))
        }
        GatedAction::ConfigSyncGithub { payload } => {
            if !payload.is_object() {
                return Err(invalid("payload must be a JSON object"));
            }
            Ok(planned(
                "POST",
                "/config/sync/github".to_string(),
                payload.clone(),
            ))
        }
        GatedAction::ExecutorRun {
            command,
            event,
            timeout_ms,
        } => {
            // Single canonical command rule, owned by `routes` and shared
            // with the hub's POST /run validation.
            if !comando_valido(command) {
                return Err(invalid(format!(
                    "invalid command {command:?}: use 1..64 chars matching ^[a-z0-9][a-z0-9._-]*$"
                )));
            }
            if !event.is_object() {
                return Err(invalid("event must be a JSON object"));
            }
            if matches!(timeout_ms, Some(0)) {
                return Err(invalid("timeout_ms must be positive"));
            }
            let mut body = json!({ "command": command, "event": event });
            if let Some(timeout) = timeout_ms {
                body["timeout_ms"] = json!(timeout);
            }
            Ok(planned("POST", "/run".to_string(), body))
        }
        GatedAction::NginxApply { peer } => {
            let body = match peer {
                Some(peer) => {
                    require_non_empty("peer", peer)?;
                    json!({ "peer": peer })
                }
                None => json!({}),
            };
            Ok(planned("POST", "/nginx/apply".to_string(), body))
        }
        GatedAction::ActivityRun { activity } => {
            require_segment("activity", activity)?;
            Ok(planned(
                "POST",
                format!("/activities/{activity}/run"),
                json!({}),
            ))
        }
        GatedAction::ActivityPause { activity } => {
            require_segment("activity", activity)?;
            Ok(planned(
                "POST",
                format!("/activities/{activity}/pause"),
                json!({}),
            ))
        }
        GatedAction::ActivityResume { activity } => {
            require_segment("activity", activity)?;
            Ok(planned(
                "POST",
                format!("/activities/{activity}/resume"),
                json!({}),
            ))
        }
        GatedAction::DeliveryRetry { delivery_id } => {
            if *delivery_id <= 0 {
                return Err(invalid("delivery_id must be positive"));
            }
            Ok(planned(
                "POST",
                format!("/deliveries/{delivery_id}/retry"),
                json!({}),
            ))
        }
        GatedAction::DeliveryRetryFailed {
            subscriber,
            topic,
            limite,
        } => {
            if let Some(s) = subscriber {
                require_non_empty("subscriber", s)?;
            }
            if let Some(t) = topic {
                require_non_empty("topic", t)?;
            }
            let limite = match limite {
                Some(n) if *n >= 1 => *n,
                Some(_) => return Err(invalid("limite must be >= 1")),
                None => 100,
            };
            let mut path = format!("/deliveries/retry-falhas?confirmar=1&limite={limite}");
            if let Some(s) = subscriber {
                path.push_str(&format!("&subscriber={}", query_encode(s)));
            }
            if let Some(t) = topic {
                path.push_str(&format!("&topic={}", query_encode(t)));
            }
            Ok(planned("POST", path, json!({})))
        }
        GatedAction::EventsPublish { payload, origem } => {
            if payload.is_null() {
                return Err(invalid("payload is required and must not be null"));
            }
            let path = match origem {
                Some(o) => {
                    require_non_empty("origem", o)?;
                    format!("/ingest?origem={}", query_encode(o))
                }
                None => "/ingest".to_string(),
            };
            Ok(planned("POST", path, payload.clone()))
        }
        GatedAction::GroupEventsPublish { topic, payload } => {
            require_segment("topic", topic)?;
            if payload.is_null() {
                return Err(invalid("payload is required and must not be null"));
            }
            Ok(planned(
                "POST",
                format!("/group/events/{topic}"),
                payload.clone(),
            ))
        }
        GatedAction::MeshSync => Ok(planned("POST", "/mesh/sync".to_string(), json!({}))),
        GatedAction::MeshGroupPromote { node_id } => {
            require_segment("node_id", node_id)?;
            Ok(planned(
                "POST",
                format!("/mesh/group/promote/{node_id}"),
                json!({}),
            ))
        }
        GatedAction::MeshGroupWake {
            epoch,
            reason,
            responsibility,
            request_id,
        } => {
            if let Some(r) = reason {
                if !matches!(r.as_str(), "ingress" | "schedule" | "config" | "manual") {
                    return Err(invalid(format!(
                        "invalid wake reason {r:?}: use ingress|schedule|config|manual"
                    )));
                }
            }
            let mut body = json!({ "epoch": epoch });
            if let Some(r) = reason {
                body["reason"] = json!(r);
            }
            if let Some(r) = responsibility {
                body["responsibility"] = json!(r);
            }
            if let Some(r) = request_id {
                body["request_id"] = json!(r);
            }
            Ok(planned("POST", "/mesh/group/wake".to_string(), body))
        }
        GatedAction::MeshGroupSleep { epoch } => Ok(planned(
            "POST",
            "/mesh/group/sleep".to_string(),
            json!({ "epoch": epoch }),
        )),
        GatedAction::MeshGroupHeartbeat { heartbeat } => {
            let obj = heartbeat
                .as_object()
                .ok_or_else(|| invalid("heartbeat must be a JSON object"))?;
            // Fields the hub serde struct requires present, with the
            // non-empty rule the handler itself enforces (400 otherwise).
            for field in ["node_id", "name", "namespace", "group_id"] {
                match obj.get(field).and_then(Value::as_str) {
                    Some(s) if !s.trim().is_empty() => {}
                    _ => {
                        return Err(invalid(format!(
                            "heartbeat.{field} is required and must be a non-empty string"
                        )))
                    }
                }
            }
            if !obj.get("public_url").is_some_and(Value::is_string) {
                return Err(invalid(
                    "heartbeat.public_url is required and must be a string",
                ));
            }
            if !obj.get("priority").is_some_and(Value::is_i64) {
                return Err(invalid(
                    "heartbeat.priority is required and must be an integer",
                ));
            }
            if !obj.get("epoch").is_some_and(|v| v.as_u64().is_some()) {
                return Err(invalid(
                    "heartbeat.epoch is required and must be an unsigned integer",
                ));
            }
            Ok(planned(
                "POST",
                "/mesh/group/heartbeat".to_string(),
                heartbeat.clone(),
            ))
        }
        GatedAction::MeshNamespacesPropose {
            namespace,
            manifest,
        } => {
            require_segment("namespace", namespace)?;
            let body = match manifest {
                Some(m) => {
                    if !m.is_object() {
                        return Err(invalid("manifest must be a JSON object"));
                    }
                    json!({ "manifest": m })
                }
                None => json!({}),
            };
            Ok(planned(
                "POST",
                format!("/mesh/namespaces/{namespace}/propose"),
                body,
            ))
        }
        GatedAction::MeshNamespacesResolve {
            namespace,
            revision_id,
            action,
        } => {
            require_segment("namespace", namespace)?;
            require_non_empty("revision_id", revision_id)?;
            let action = action.trim().to_lowercase();
            if !matches!(action.as_str(), "accept" | "reject") {
                return Err(invalid(format!(
                    "invalid action {action:?}: use accept|reject"
                )));
            }
            Ok(planned(
                "POST",
                format!("/mesh/namespaces/{namespace}/resolve"),
                json!({ "revision_id": revision_id, "action": action }),
            ))
        }
        GatedAction::MeshRelease {
            version,
            image,
            sha256,
            notes,
            url,
        } => {
            require_non_empty("version", version)?;
            Ok(planned(
                "PUT",
                "/mesh/release".to_string(),
                json!({
                    "version": version,
                    "image": image,
                    "sha256": sha256,
                    "notes": notes,
                    "url": url,
                }),
            ))
        }
        GatedAction::GroupPipelineTrigger { slug, input } => {
            require_slug(slug)?;
            Ok(planned(
                "POST",
                format!("/group/pipelines/{slug}/run"),
                pipeline_body(input)?,
            ))
        }
        GatedAction::PipelineCancel { run_id } => {
            if *run_id <= 0 {
                return Err(invalid("run_id must be positive"));
            }
            Ok(planned(
                "POST",
                format!("/pipeline-runs/{run_id}/cancel"),
                json!({}),
            ))
        }
        GatedAction::PipelineEventSubscribe {
            channel_kind,
            channel,
            filters,
            secret,
            name,
            idempotency_key,
        } => {
            // O hub é o dono das regras de canal (URL http/https, tipos conhecidos);
            // aqui só o contrato de forma do argumento (spec/49).
            if !matches!(channel_kind.as_str(), "chat" | "http") {
                return Err(invalid(format!(
                    "channel_kind must be one of chat, http (got {channel_kind:?})"
                )));
            }
            require_non_empty("channel", channel)?;
            if let Some(filters) = filters {
                if !filters.is_object() {
                    return Err(invalid("filters must be a JSON object"));
                }
            }
            if let Some(secret) = secret {
                if secret.expose().trim().is_empty() {
                    return Err(invalid("secret must be a non-empty string"));
                }
            }
            if let Some(name) = name {
                require_non_empty("name", name)?;
            }
            if let Some(key) = idempotency_key {
                require_non_empty("idempotency_key", key)?;
            }
            let mut body = json!({ "channel_kind": channel_kind, "channel": channel });
            if let Some(filters) = filters {
                body["filters"] = filters.clone();
            }
            if let Some(secret) = secret {
                body["secret"] = json!(secret.expose().trim());
            }
            if let Some(name) = name {
                body["name"] = json!(name);
            }
            if let Some(key) = idempotency_key {
                body["idempotency_key"] = json!(key);
            }
            Ok(planned(
                "POST",
                "/pipeline-events/subscriptions".to_string(),
                body,
            ))
        }
        GatedAction::PipelineEventUnsubscribe { id } => {
            if *id <= 0 {
                return Err(invalid("id must be positive"));
            }
            Ok(planned(
                "DELETE",
                format!("/pipeline-events/subscriptions/{id}"),
                json!({}),
            ))
        }
    }
}

/// Execute one gated call. Order is part of the contract:
///
/// 1. validate + plan (invalid input never reaches the transport);
/// 2. dry-run returns the plan (never reaches the transport);
/// 3. the gate refuses without env or without `confirm` (never reaches
///    the transport);
/// 4. otherwise exactly one transport send happens.
pub async fn execute(
    policy: &GatePolicy,
    transport: &dyn GateTransport,
    call: GatedCall,
) -> Result<GatedOutcome, GateError> {
    let planned = plan(&call.action)?;

    if call.dry_run {
        return Ok(GatedOutcome::DryRun(planned));
    }
    if !policy.write_actions_enabled {
        return Err(GateError::WriteActionsDisabled);
    }
    if !call.confirm {
        return Err(GateError::ConfirmRequired);
    }

    let response = transport
        .send(&planned)
        .await
        .map_err(GateError::Transport)?;
    if (200..300).contains(&response.status) {
        Ok(GatedOutcome::Executed {
            status: response.status,
            body: response.body,
            request: planned,
        })
    } else {
        Err(GateError::HubRejected {
            status: response.status,
            body: response.body,
        })
    }
}
