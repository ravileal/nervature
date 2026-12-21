//! Read-only GET tools for the remaining hub surface (lote leitura).
//!
//! Every tool here maps 1:1 to a real GET route audited handler by
//! handler in `spec/nerv-mcp-read-tools.md` (base `f89c0ca`). This module
//! is pure planning, in the same cut as `crate::mcp_gated::plan`: it
//! extracts and validates the arguments and builds the exact request
//! path; the binary (`crate::mcp_hub`) executes it through the existing
//! `hub_get` (or `hub_get_text` for the one text endpoint). Validation
//! runs before any HTTP, so an invalid call is an explicit
//! `invalid_arguments` error with zero requests.
//!
//! Deliberately absent (documented in the spec, never invented):
//! `events.get` and `topics.subscribers` have no GET route (POST only),
//! `mesh.peer` has no single-peer GET (PATCH only), and `GET /status`
//! probes destinations live instead of answering a pure snapshot. The
//! SSE `GET /stream` and the `/agent-chat` websocket stay out by design:
//! `stream.stats` is only the in-memory presence snapshot at
//! `GET /stream/stats`, and no tool here opens a listener.

use std::fmt;

use serde_json::{json, Value};

use crate::mcp_hub::percent_encode;

/// How the hub answers one read tool.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResponseKind {
    /// JSON body, through the existing `hub_get`.
    Json,
    /// Plain text body (`metrics.prometheus`), through `hub_get_text`.
    Text,
}

/// One planned read: validated tool name, exact path (with query), and
/// how its response must be read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlannedGet {
    pub tool: &'static str,
    pub path: String,
    pub response: ResponseKind,
}

/// Why a name/arguments pair cannot be planned. Codes match the P1
/// `ToolError` codes so the binary maps them without inventing new ones.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReadError {
    /// No read tool with this name; the binary keeps its `unknown_tool`.
    UnknownTool(String),
    /// Missing, mistyped or out-of-range argument (zero HTTP).
    InvalidArguments(String),
}

impl ReadError {
    pub fn code(&self) -> &'static str {
        match self {
            Self::UnknownTool(_) => "unknown_tool",
            Self::InvalidArguments(_) => "invalid_arguments",
        }
    }
}

impl fmt::Display for ReadError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnknownTool(name) => write!(f, "unknown tool: {name}"),
            Self::InvalidArguments(msg) => write!(f, "{msg}"),
        }
    }
}

impl std::error::Error for ReadError {}

fn invalid(message: String) -> ReadError {
    ReadError::InvalidArguments(message)
}

/// Required non-empty string argument (trimmed), mirror of the P1
/// `req_str` rule owned by the binary's read arms.
fn req_string(args: &Value, field: &str) -> Result<String, ReadError> {
    match args.get(field) {
        Some(Value::String(s)) => {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                Err(invalid(format!("{field} must be a non-empty string")))
            } else {
                Ok(trimmed.to_string())
            }
        }
        _ => Err(invalid(format!("{field} is required and must be a string"))),
    }
}

/// Optional non-empty string argument (trimmed); absent/null is fine.
fn opt_string(args: &Value, field: &str) -> Result<Option<String>, ReadError> {
    match args.get(field) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) => {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                Err(invalid(format!("{field} must be a non-empty string")))
            } else {
                Ok(Some(trimmed.to_string()))
            }
        }
        Some(_) => Err(invalid(format!("{field} must be a string"))),
    }
}

/// Optional integer argument with a floor (`limit`-style >= 1, `offset`
/// >= 0); a float or string is rejected, never coerced.
fn opt_int(args: &Value, field: &str, min: i64) -> Result<Option<i64>, ReadError> {
    match args.get(field) {
        None | Some(Value::Null) => Ok(None),
        Some(v) => match v.as_i64() {
            Some(n) if v.is_i64() && n >= min => Ok(Some(n)),
            _ => Err(invalid(format!("{field} must be an integer >= {min}"))),
        },
    }
}

/// Query string from `(name, value)` pairs in caller order; keys are
/// static literals from this module, values are percent-encoded with the
/// crate's single `percent_encode`.
fn query_string(params: Vec<(&'static str, String)>) -> String {
    if params.is_empty() {
        return String::new();
    }
    let joined: Vec<String> = params
        .into_iter()
        .map(|(key, value)| format!("{key}={}", percent_encode(&value)))
        .collect();
    format!("?{}", joined.join("&"))
}

fn planned(tool: &'static str, path: String) -> PlannedGet {
    PlannedGet {
        tool,
        path,
        response: ResponseKind::Json,
    }
}

/// Build (and validate) the GET path for one read tool. Unknown names
/// are `UnknownTool`; known names with bad arguments are
/// `InvalidArguments` and produce no path.
pub fn plan_get(name: &str, arguments: &Value) -> Result<PlannedGet, ReadError> {
    if !arguments.is_object() {
        return Err(invalid("arguments must be an object".to_string()));
    }
    match name {
        // --- activities -------------------------------------------------
        "activities.list" => {
            let mut params: Vec<(&'static str, String)> = Vec::new();
            if let Some(q) = opt_string(arguments, "q")? {
                params.push(("q", q));
            }
            if let Some(status) = opt_string(arguments, "status")? {
                // Same enum the hub enforces (`STATUSES` in api_activities).
                if !matches!(status.as_str(), "active" | "paused" | "finished") {
                    return Err(invalid(
                        "status must be one of active, paused, finished".to_string(),
                    ));
                }
                params.push(("status", status));
            }
            if let Some(tag) = opt_string(arguments, "tag")? {
                params.push(("tag", tag));
            }
            if let Some(limit) = opt_int(arguments, "limit", 1)? {
                params.push(("limit", limit.to_string()));
            }
            if let Some(offset) = opt_int(arguments, "offset", 0)? {
                params.push(("offset", offset.to_string()));
            }
            Ok(planned(
                "activities.list",
                format!("/activities{}", query_string(params)),
            ))
        }
        "activities.runs" => {
            let id_or_slug = req_string(arguments, "id_or_slug")?;
            let mut params: Vec<(&'static str, String)> = Vec::new();
            if let Some(limit) = opt_int(arguments, "limit", 1)? {
                params.push(("limit", limit.to_string()));
            }
            if let Some(offset) = opt_int(arguments, "offset", 0)? {
                params.push(("offset", offset.to_string()));
            }
            Ok(planned(
                "activities.runs",
                format!(
                    "/activities/{}/runs{}",
                    percent_encode(&id_or_slug),
                    query_string(params)
                ),
            ))
        }
        // --- deliveries / topics / flow ---------------------------------
        "deliveries.list" => {
            let mut params: Vec<(&'static str, String)> = Vec::new();
            if let Some(status) = opt_string(arguments, "status")? {
                params.push(("status", status));
            }
            if let Some(topic) = opt_string(arguments, "topic")? {
                params.push(("topic", topic));
            }
            if let Some(limite) = opt_int(arguments, "limite", 1)? {
                params.push(("limite", limite.to_string()));
            }
            Ok(planned(
                "deliveries.list",
                format!("/deliveries{}", query_string(params)),
            ))
        }
        "topics.list" => Ok(planned("topics.list", "/topics".to_string())),
        "flow.get" => {
            let mut params: Vec<(&'static str, String)> = Vec::new();
            if let Some(per_topic) = opt_int(arguments, "per_topic", 1)? {
                params.push(("per_topic", per_topic.to_string()));
            }
            if let Some(topic) = opt_string(arguments, "topic")? {
                params.push(("topic", topic));
            }
            Ok(planned(
                "flow.get",
                format!("/flow{}", query_string(params)),
            ))
        }
        // --- mesh ---------------------------------------------------------
        "mesh.peers" => Ok(planned("mesh.peers", "/mesh/peers".to_string())),
        "mesh.status" => Ok(planned("mesh.status", "/mesh/status".to_string())),
        "mesh.identity" => Ok(planned("mesh.identity", "/mesh/identity".to_string())),
        "mesh.group" => Ok(planned("mesh.group", "/mesh/group".to_string())),
        "mesh.subscriptions" => Ok(planned(
            "mesh.subscriptions",
            "/mesh/subscriptions".to_string(),
        )),
        "mesh.namespaces.head" => {
            let namespace = req_string(arguments, "namespace")?;
            Ok(planned(
                "mesh.namespaces.head",
                format!("/mesh/namespaces/{}/head", percent_encode(&namespace)),
            ))
        }
        // --- config -------------------------------------------------------
        "config.status" => Ok(planned("config.status", "/config/status".to_string())),
        "config.sync_runs" => {
            let mut params: Vec<(&'static str, String)> = Vec::new();
            if let Some(limit) = opt_int(arguments, "limit", 1)? {
                params.push(("limit", limit.to_string()));
            }
            if let Some(namespace) = opt_string(arguments, "namespace")? {
                params.push(("namespace", namespace));
            }
            if let Some(repo) = opt_string(arguments, "repo")? {
                params.push(("repo", repo));
            }
            Ok(planned(
                "config.sync_runs",
                format!("/config/sync-runs{}", query_string(params)),
            ))
        }
        // --- metrics --------------------------------------------------------
        "metrics.get" => Ok(planned("metrics.get", "/metrics".to_string())),
        "metrics.prometheus" => Ok(PlannedGet {
            tool: "metrics.prometheus",
            path: "/metrics/prometheus".to_string(),
            response: ResponseKind::Text,
        }),
        // --- ephemeral / stream snapshot / proxied / mdns -------------------
        "ephemeral.list" => Ok(planned("ephemeral.list", "/ephemeral/services".to_string())),
        // Snapshot of in-memory stream presence only; the SSE stream
        // itself (`GET /stream`) is never opened by a tool.
        "stream.stats" => Ok(planned("stream.stats", "/stream/stats".to_string())),
        "proxied.list" => {
            let mut params: Vec<(&'static str, String)> = Vec::new();
            if let Some(source) = opt_string(arguments, "source")? {
                params.push(("source", source));
            }
            if let Some(destination) = opt_string(arguments, "destination")? {
                params.push(("destination", destination));
            }
            if let Some(limite) = opt_int(arguments, "limite", 1)? {
                params.push(("limite", limite.to_string()));
            }
            Ok(planned(
                "proxied.list",
                format!("/proxied{}", query_string(params)),
            ))
        }
        "mdns.address" => {
            let name = req_string(arguments, "name")?;
            Ok(planned(
                "mdns.address",
                format!("/mdns/address{}", query_string(vec![("name", name)])),
            ))
        }
        // --- pipeline queue / events (spec/50) --------------------------------
        "pipelines.queue" => Ok(planned(
            "pipelines.queue",
            "/pipeline-queue".to_string(),
        )),
        "pipeline_events.list" => {
            let mut params: Vec<(&'static str, String)> = Vec::new();
            if let Some(since) = opt_int(arguments, "since", 0)? {
                params.push(("since", since.to_string()));
            }
            if let Some(limit) = opt_int(arguments, "limit", 1)? {
                params.push(("limit", limit.to_string()));
            }
            for field in ["pipeline", "service", "stack", "environment"] {
                if let Some(value) = opt_string(arguments, field)? {
                    params.push((field, value));
                }
            }
            if let Some(run_id) = opt_int(arguments, "run_id", 1)? {
                params.push(("run_id", run_id.to_string()));
            }
            if let Some(status) = opt_string(arguments, "status")? {
                params.push(("status", status));
            }
            if let Some(r#type) = opt_string(arguments, "type")? {
                params.push(("type", r#type));
            }
            if let Some(stage) = opt_string(arguments, "stage")? {
                params.push(("stage", stage));
            }
            Ok(planned(
                "pipeline_events.list",
                format!("/pipeline-events{}", query_string(params)),
            ))
        }
        "pipeline_events.subscriptions" => Ok(planned(
            "pipeline_events.subscriptions",
            "/pipeline-events/subscriptions".to_string(),
        )),
        other => Err(ReadError::UnknownTool(other.to_string())),
    }
}

/// `tools/list` definitions for every read tool in this module.
pub fn tool_definitions() -> Vec<Value> {
    fn schema(props: Value, required: &[&str]) -> Value {
        let mut s = json!({"type": "object", "properties": props});
        if !required.is_empty() {
            s["required"] = json!(required);
        }
        s
    }
    vec![
        json!({
            "name": "activities.list",
            "description": "List hub activities via GET /activities (optional q, status active|paused|finished, tag, limit, offset). Read-only.",
            "inputSchema": schema(json!({
                "q": {"type": "string"},
                "status": {"type": "string", "enum": ["active", "paused", "finished"]},
                "tag": {"type": "string"},
                "limit": {"type": "integer", "minimum": 1},
                "offset": {"type": "integer", "minimum": 0}
            }), &[])
        }),
        json!({
            "name": "activities.runs",
            "description": "List runs of one activity via GET /activities/{id_or_slug}/runs (optional limit, offset). Read-only.",
            "inputSchema": schema(json!({
                "id_or_slug": {"type": "string"},
                "limit": {"type": "integer", "minimum": 1},
                "offset": {"type": "integer", "minimum": 0}
            }), &["id_or_slug"])
        }),
        json!({
            "name": "deliveries.list",
            "description": "List hub deliveries via GET /deliveries (optional status, topic, limite). Read-only.",
            "inputSchema": schema(json!({
                "status": {"type": "string"},
                "topic": {"type": "string"},
                "limite": {"type": "integer", "minimum": 1}
            }), &[])
        }),
        json!({
            "name": "topics.list",
            "description": "List hub topics via GET /topics. Read-only.",
            "inputSchema": schema(json!({}), &[])
        }),
        json!({
            "name": "flow.get",
            "description": "Recent events per topic with their deliveries via GET /flow (optional per_topic, topic). Read-only snapshot.",
            "inputSchema": schema(json!({
                "per_topic": {"type": "integer", "minimum": 1},
                "topic": {"type": "string"}
            }), &[])
        }),
        json!({
            "name": "mesh.peers",
            "description": "List mesh peers via GET /mesh/peers. Read-only.",
            "inputSchema": schema(json!({}), &[])
        }),
        json!({
            "name": "mesh.status",
            "description": "Mesh node status via GET /mesh/status. Read-only.",
            "inputSchema": schema(json!({}), &[])
        }),
        json!({
            "name": "mesh.identity",
            "description": "Public mesh node identity via GET /mesh/identity. Read-only.",
            "inputSchema": schema(json!({}), &[])
        }),
        json!({
            "name": "mesh.group",
            "description": "Mesh group discovery view via GET /mesh/group. Read-only.",
            "inputSchema": schema(json!({}), &[])
        }),
        json!({
            "name": "mesh.subscriptions",
            "description": "List mesh namespace subscriptions via GET /mesh/subscriptions. Read-only.",
            "inputSchema": schema(json!({}), &[])
        }),
        json!({
            "name": "mesh.namespaces.head",
            "description": "Current head revision of one mesh namespace via GET /mesh/namespaces/{namespace}/head. Read-only.",
            "inputSchema": schema(json!({"namespace": {"type": "string"}}), &["namespace"])
        }),
        json!({
            "name": "config.status",
            "description": "Config sync counts and last runs per target via GET /config/status. Read-only.",
            "inputSchema": schema(json!({}), &[])
        }),
        json!({
            "name": "config.sync_runs",
            "description": "Recent config sync runs via GET /config/sync-runs (optional limit, namespace, repo). Read-only.",
            "inputSchema": schema(json!({
                "limit": {"type": "integer", "minimum": 1},
                "namespace": {"type": "string"},
                "repo": {"type": "string"}
            }), &[])
        }),
        json!({
            "name": "metrics.get",
            "description": "Hub counters as JSON via GET /metrics. Read-only.",
            "inputSchema": schema(json!({}), &[])
        }),
        json!({
            "name": "metrics.prometheus",
            "description": "Hub counters in Prometheus text exposition via GET /metrics/prometheus; reply is {content: <text>}. Read-only.",
            "inputSchema": schema(json!({}), &[])
        }),
        json!({
            "name": "ephemeral.list",
            "description": "Ephemeral services status via GET /ephemeral/services. Read-only.",
            "inputSchema": schema(json!({}), &[])
        }),
        json!({
            "name": "stream.stats",
            "description": "In-memory stream presence snapshot via GET /stream/stats (not the SSE stream). Read-only.",
            "inputSchema": schema(json!({}), &[])
        }),
        json!({
            "name": "proxied.list",
            "description": "Intercepted proxied transactions metadata via GET /proxied (optional source, destination, limite). Read-only.",
            "inputSchema": schema(json!({
                "source": {"type": "string"},
                "destination": {"type": "string"},
                "limite": {"type": "integer", "minimum": 1}
            }), &[])
        }),
        json!({
            "name": "mdns.address",
            "description": "mDNS address of one named block via GET /mdns/address?name=. Read-only.",
            "inputSchema": schema(json!({"name": {"type": "string"}}), &["name"])
        }),
        json!({
            "name": "pipelines.queue",
            "description": "Pipeline queue view via GET /pipeline-queue: configured pipelines (service/stack/locks/depends_on), non-terminal runs with status/blocker/commit and current locks with holder/expiry. Read-only.",
            "inputSchema": schema(json!({}), &[])
        }),
        json!({
            "name": "pipeline_events.list",
            "description": "Durable pipeline events via GET /pipeline-events (optional since cursor, limit, pipeline, service, stack, environment, run_id, status, type, stage); returns events plus next_since/has_more. Read-only.",
            "inputSchema": schema(json!({
                "since": {"type": "integer", "minimum": 0},
                "limit": {"type": "integer", "minimum": 1},
                "pipeline": {"type": "string"},
                "service": {"type": "string"},
                "stack": {"type": "string"},
                "environment": {"type": "string"},
                "run_id": {"type": "integer", "minimum": 1},
                "status": {"type": "string"},
                "type": {"type": "string"},
                "stage": {"type": "string"}
            }), &[])
        }),
        json!({
            "name": "pipeline_events.subscriptions",
            "description": "List pipeline events subscriptions via GET /pipeline-events/subscriptions (never includes secrets). Read-only.",
            "inputSchema": schema(json!({}), &[])
        }),
    ]
}
