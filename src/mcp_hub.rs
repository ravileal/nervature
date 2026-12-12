//! nerv-mcp: núcleo do servidor MCP (specs `nerv-mcp-p1.md`,
//! `nerv-mcp-p2.md` e `nerv-mcp-integration.md`).
//!
//! Protocolo newline JSON-RPC sobre stdio (`handle_line`/`handle_request`).
//! As tools read-only do P1 mapeiam para GETs no hub e skills sao lidas do
//! filesystem (fallback) ou servidas embutidas (`nervature-hub-context`).
//! As escritas do P2 existem atras do gate de `mcp_gated` (env
//! `NERV_MCP_ENABLE_WRITE_ACTIONS=1` + `confirm=true` por chamada): sem o
//! gate, nenhuma escrita e montada nem enviada; `tools/list` so expoe as
//! tools gated com a env ligada. Nenhuma escrita em disco acontece aqui.

use serde_json::{json, Map, Value};
use std::path::PathBuf;

use crate::mcp_gated::{
    execute as gated_execute, GateError, GatePolicy, GatedAction, GatedCall, GatedOutcome,
    HttpGateTransport, WRITE_ACTIONS_ENV,
};
use crate::mcp_hub_skill::{list_hub_skills, serve_hub_skill, HUB_CONTEXT_SKILL_NAME};
use crate::mcp_read::{plan_get, tool_definitions, ReadError as ReadPlanError, ResponseKind};

pub const DEFAULT_PROTOCOL_VERSION: &str = "2024-11-05";
pub const SERVER_NAME: &str = "nerv-mcp";
const DEFAULT_HUB_URL: &str = "http://127.0.0.1:8095";

#[derive(Debug, Clone)]
pub struct McpConfig {
    pub hub_url: String,
    pub hub_token: Option<String>,
    pub skills_dir: PathBuf,
}

impl McpConfig {
    pub fn new(hub_url: String, hub_token: Option<String>, skills_dir: PathBuf) -> Self {
        let hub_url = hub_url.trim().trim_end_matches('/').to_string();
        let hub_token = hub_token
            .map(|t| t.trim().to_string())
            .filter(|t| !t.is_empty());
        Self {
            hub_url,
            hub_token,
            skills_dir,
        }
    }

    pub fn from_env() -> Self {
        let hub_url = std::env::var("NERV_MCP_HUB_URL")
            .ok()
            .filter(|v| !v.trim().is_empty())
            .unwrap_or_else(|| DEFAULT_HUB_URL.to_string());
        let hub_token = std::env::var("NERV_MCP_HUB_TOKEN").ok();
        let skills_dir = std::env::var_os("NERV_MCP_SKILLS_DIR")
            .filter(|v| !v.is_empty())
            .map(PathBuf::from)
            .unwrap_or_else(default_skills_dir);
        Self::new(hub_url, hub_token, skills_dir)
    }
}

fn default_skills_dir() -> PathBuf {
    match std::env::var_os("HOME") {
        Some(home) if !home.is_empty() => PathBuf::from(home).join(".config/opencode/skills"),
        _ => PathBuf::from(".config/opencode/skills"),
    }
}

/// Erro de domínio de uma tool: volta como `result.isError=true`, nunca panic.
#[derive(Debug, Clone)]
pub struct ToolError {
    pub code: String,
    pub message: String,
    pub hub_status: Option<u16>,
}

impl ToolError {
    fn new(code: &str, message: impl Into<String>) -> Self {
        Self {
            code: code.to_string(),
            message: message.into(),
            hub_status: None,
        }
    }
    fn invalid(message: impl Into<String>) -> Self {
        Self::new("invalid_arguments", message)
    }
    pub fn to_json(&self) -> Value {
        let mut obj = Map::new();
        obj.insert("error".to_string(), json!(self.code));
        obj.insert("message".to_string(), json!(self.message));
        if let Some(status) = self.hub_status {
            obj.insert("hub_status".to_string(), json!(status));
        }
        Value::Object(obj)
    }
}

fn invalid(message: impl Into<String>) -> ToolError {
    ToolError::invalid(message)
}

/// Percent-encode de um segmento/valores de query (unreserved de RFC 3986 passam).
pub(crate) fn percent_encode(value: &str) -> String {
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

fn req_str(args: &Value, field: &str) -> Result<String, ToolError> {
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

fn opt_str(args: &Value, field: &str) -> Result<Option<String>, ToolError> {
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

fn opt_pos_int(args: &Value, field: &str) -> Result<Option<i64>, ToolError> {
    match args.get(field) {
        None | Some(Value::Null) => Ok(None),
        Some(v) => match v.as_i64() {
            Some(n) if n >= 1 && v.is_i64() => Ok(Some(n)),
            _ => Err(invalid(format!("{field} must be an integer >= 1"))),
        },
    }
}

/// Segmento de path seguro (slug): sem separadores nem dot-segments.
fn valid_path_segment(value: &str) -> bool {
    !value.is_empty()
        && value != "."
        && value != ".."
        && !value.contains('/')
        && !value.contains('\\')
        && !value.contains('\0')
        && !value.chars().any(|c| c.is_control())
}

async fn hub_get(cfg: &McpConfig, http: &reqwest::Client, path: &str) -> Result<Value, ToolError> {
    let url = format!(
        "{}/{}",
        cfg.hub_url.trim_end_matches('/'),
        path.trim_start_matches('/')
    );
    let mut req = http.get(&url);
    if let Some(token) = &cfg.hub_token {
        req = req.header("x-mesh-token", token.as_str());
    }
    let resp = req
        .send()
        .await
        .map_err(|e| ToolError::new("hub_unavailable", format!("hub request failed: {e}")))?;
    let status = resp.status();
    let text = resp.text().await.map_err(|e| {
        ToolError::new(
            "hub_invalid_response",
            format!("failed to read hub response: {e}"),
        )
    })?;
    let body: Value = serde_json::from_str(&text).unwrap_or(Value::Null);
    if status.is_success() {
        if body.is_null() && !text.trim().is_empty() {
            return Err(ToolError::new(
                "hub_invalid_response",
                "hub response is not valid JSON",
            ));
        }
        Ok(body)
    } else {
        let code = match status.as_u16() {
            404 => "not_found",
            400 => "hub_bad_request",
            401 | 403 => "hub_unauthorized",
            _ => "hub_error",
        };
        let detail = body
            .get("error")
            .and_then(Value::as_str)
            .map(|s| s.to_string())
            .unwrap_or_else(|| format!("hub returned HTTP {}", status.as_u16()));
        let mut err = ToolError::new(code, detail);
        err.hub_status = Some(status.as_u16());
        Err(err)
    }
}

/// GET de resposta texto puro (ex.: `GET /metrics/prometheus`), espelhando
/// os codes de erro do `hub_get` JSON: sucesso vira `{"content": <texto>}`.
async fn hub_get_text(
    cfg: &McpConfig,
    http: &reqwest::Client,
    path: &str,
) -> Result<Value, ToolError> {
    let url = format!(
        "{}/{}",
        cfg.hub_url.trim_end_matches('/'),
        path.trim_start_matches('/')
    );
    let mut req = http.get(&url);
    if let Some(token) = &cfg.hub_token {
        req = req.header("x-mesh-token", token.as_str());
    }
    let resp = req
        .send()
        .await
        .map_err(|e| ToolError::new("hub_unavailable", format!("hub request failed: {e}")))?;
    let status = resp.status();
    let text = resp.text().await.map_err(|e| {
        ToolError::new(
            "hub_invalid_response",
            format!("failed to read hub response: {e}"),
        )
    })?;
    if status.is_success() {
        Ok(json!({"content": text}))
    } else {
        let code = match status.as_u16() {
            404 => "not_found",
            400 => "hub_bad_request",
            401 | 403 => "hub_unauthorized",
            _ => "hub_error",
        };
        let detail = serde_json::from_str::<Value>(&text)
            .ok()
            .and_then(|b| b.get("error").and_then(Value::as_str).map(str::to_string))
            .unwrap_or_else(|| format!("hub returned HTTP {}", status.as_u16()));
        let mut err = ToolError::new(code, detail);
        err.hub_status = Some(status.as_u16());
        Err(err)
    }
}

fn list_skills(skills_dir: &std::path::Path) -> Result<Value, ToolError> {
    // Dir ausente/ilegivel (ex.: dentro do container do hub) nao derruba a
    // lista: segue so com as skills embutidas.
    let mut names = Vec::new();
    if let Ok(entries) = std::fs::read_dir(skills_dir) {
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() && path.join("SKILL.md").is_file() {
                names.push(entry.file_name().to_string_lossy().into_owned());
            }
        }
    }
    names.sort();
    // Integracao (spec/nerv-mcp-integration.md): a lista composta pelo
    // fallback ganha os nomes embutidos sem duplicar; `embedded_skills`
    // nomeia a proveniencia e `skills`/`source` mantem o formato do P1.
    let embedded: Vec<String> = list_hub_skills()
        .into_iter()
        .map(|d| d.name.to_string())
        .collect();
    for name in &embedded {
        if !names.contains(name) {
            names.push(name.clone());
        }
    }
    names.sort();
    Ok(json!({
        "source": "filesystem_fallback",
        "skills": names,
        "embedded_skills": embedded,
    }))
}

fn valid_skill_name(name: &str) -> bool {
    !name.is_empty()
        && name != "."
        && name != ".."
        && !name.contains('/')
        && !name.contains('\\')
        && !name.contains('\0')
        && std::path::Path::new(name).components().count() == 1
}

fn get_skill(skills_dir: &std::path::Path, name: &str) -> Result<Value, ToolError> {
    // Guarda anti-traversal ANTES de qualquer acesso ao filesystem além do root.
    if !valid_skill_name(name) {
        return Err(invalid(format!("invalid skill name: {name:?}")));
    }
    let root = std::fs::canonicalize(skills_dir).map_err(|e| {
        ToolError::new(
            "skills_dir_unreadable",
            format!("cannot read skills dir {}: {e}", skills_dir.display()),
        )
    })?;
    let target = root.join(name).join("SKILL.md");
    let canonical = std::fs::canonicalize(&target)
        .map_err(|_| ToolError::new("skill_not_found", format!("skill not found: {name}")))?;
    if !canonical.starts_with(&root) {
        return Err(invalid(format!("skill escapes skills dir: {name:?}")));
    }
    let content = std::fs::read_to_string(&canonical).map_err(|e| {
        ToolError::new("skill_unreadable", format!("cannot read skill {name}: {e}"))
    })?;
    Ok(json!({
        "name": name,
        "source": "filesystem_fallback",
        "content": content,
    }))
}

pub fn tools_list() -> Value {
    // A env e lida a cada chamada: com o gate desligado a lista e
    // exatamente a do P1; as tools gated so aparecem com a env ligada
    // (spec/nerv-mcp-integration.md, aceite 3).
    tools_list_with_write_actions(GatePolicy::from_env().write_actions_enabled)
}

fn tools_list_with_write_actions(write_actions_enabled: bool) -> Value {
    fn schema(props: Value, required: &[&str]) -> Value {
        let mut s = json!({"type": "object", "properties": props});
        if !required.is_empty() {
            s["required"] = json!(required);
        }
        s
    }
    fn gated_props(extra: Value) -> Value {
        let mut props = extra.as_object().cloned().unwrap_or_default();
        props.insert("confirm".to_string(), json!({"type": "boolean"}));
        props.insert("dry_run".to_string(), json!({"type": "boolean"}));
        Value::Object(props)
    }
    let gated_desc = |what: &str| {
        format!(
            "Gated write: {what}. Requires {WRITE_ACTIONS_ENV}=1 in the server environment and confirm=true on the call (dry_run=true only returns the plan and sends nothing)."
        )
    };
    let mut tools = vec![
        json!({
            "name": "skills.list",
            "description": "List skills available in the local skills directory (filesystem fallback; the hub has no skills endpoint) plus the embedded nervature-hub-context skill. Read-only.",
            "inputSchema": schema(json!({}), &[])
        }),
        json!({
            "name": "skills.get",
            "description": "Read one SKILL.md by name: the embedded nervature-hub-context skill takes precedence, otherwise the local skills directory (filesystem fallback). Read-only.",
            "inputSchema": schema(json!({"name": {"type": "string"}}), &["name"])
        }),
        json!({
            "name": "pipelines.list",
            "description": "List hub pipelines via GET /pipelines. Read-only.",
            "inputSchema": schema(json!({}), &[])
        }),
        json!({
            "name": "pipelines.get",
            "description": "Get one hub pipeline by slug via GET /pipelines/{slug}. Read-only.",
            "inputSchema": schema(json!({"slug": {"type": "string"}}), &["slug"])
        }),
        json!({
            "name": "traces.list",
            "description": "Search traces by exactly one anchor (tvdb, tmdb, imdb, torrent or path) via GET /trace. Read-only.",
            "inputSchema": schema(json!({
                "tvdb": {"type": "string"}, "tmdb": {"type": "string"},
                "imdb": {"type": "string"}, "torrent": {"type": "string"},
                "path": {"type": "string"}
            }), &[])
        }),
        json!({
            "name": "traces.get",
            "description": "Get spans of one trace by trace_id via GET /trace/{trace_id}/spans. Read-only.",
            "inputSchema": schema(json!({
                "trace_id": {"type": "string"},
                "limit": {"type": "integer", "minimum": 1}
            }), &["trace_id"])
        }),
        json!({
            "name": "flame.get",
            "description": "Get the aggregated flame tree via GET /trace/flame (window and/or limit). Read-only.",
            "inputSchema": schema(json!({
                "window": {"type": "string"},
                "limit": {"type": "integer", "minimum": 1}
            }), &[])
        }),
        json!({
            "name": "health.get",
            "description": "Hub health check via GET /health. Read-only.",
            "inputSchema": schema(json!({}), &[])
        }),
    ];
    // Lote leitura (`spec/nerv-mcp-read-tools.md`): tools GET restantes do
    // hub, definidas em `mcp_read`; leitura nao e gated, entram nos dois modos.
    tools.extend(tool_definitions());
    if write_actions_enabled {
        tools.extend([
            json!({
                "name": "pipeline.trigger",
                "description": gated_desc("trigger pipeline run via POST /pipelines/{slug}/run"),
                "inputSchema": schema(gated_props(json!({
                    "slug": {"type": "string"}, "input": {"type": "object"}
                })), &["slug"])
            }),
            json!({
                "name": "pipeline.deploy",
                "description": gated_desc("deploy by triggering a pipeline via POST /pipelines/{slug}/run (the hub has no distinct deploy endpoint)"),
                "inputSchema": schema(gated_props(json!({
                    "slug": {"type": "string"}, "input": {"type": "object"}
                })), &["slug"])
            }),
            json!({
                "name": "pipeline.approve",
                "description": gated_desc("approve a pipeline run via POST /pipeline-runs/{run_id}/approve"),
                "inputSchema": schema(gated_props(json!({
                    "run_id": {"type": "integer", "minimum": 1}
                })), &["run_id"])
            }),
            json!({
                "name": "pipeline.reject",
                "description": gated_desc("reject a pipeline run via POST /pipeline-runs/{run_id}/reject"),
                "inputSchema": schema(gated_props(json!({
                    "run_id": {"type": "integer", "minimum": 1}
                })), &["run_id"])
            }),
            json!({
                "name": "config.apply",
                "description": gated_desc("apply versioned config via POST /config/apply"),
                "inputSchema": schema(gated_props(json!({
                    "namespace": {"type": "string"}, "config": {"type": "string"},
                    "prune": {"type": "boolean"}
                })), &["namespace", "config"])
            }),
            json!({
                "name": "config.plan",
                "description": gated_desc("plan a config apply via POST /config/plan"),
                "inputSchema": schema(gated_props(json!({
                    "namespace": {"type": "string"}, "config": {"type": "string"}
                })), &["namespace", "config"])
            }),
            json!({
                "name": "config.rollback",
                "description": gated_desc("roll back config via POST /config/rollback"),
                "inputSchema": schema(gated_props(json!({
                    "namespace": {"type": "string"}
                })), &["namespace"])
            }),
            json!({
                "name": "config.sync_github",
                "description": gated_desc("sync config from a GitHub payload via POST /config/sync/github"),
                "inputSchema": schema(gated_props(json!({
                    "payload": {"type": "object"}
                })), &["payload"])
            }),
            json!({
                "name": "executor.run",
                "description": gated_desc("run one command in the hub executor via POST /run"),
                "inputSchema": schema(gated_props(json!({
                    "command": {"type": "string"}, "event": {"type": "object"},
                    "timeout_ms": {"type": "integer", "minimum": 1}
                })), &["command", "event"])
            }),
            json!({
                "name": "docker.nginx_apply",
                "description": gated_desc("apply the nginx plugin via POST /nginx/apply (the only HTTP surface that reaches a docker recreate)"),
                "inputSchema": schema(gated_props(json!({
                    "peer": {"type": "string"}
                })), &[])
            }),
        ]);
    }
    Value::Array(tools)
}

/// Despacho gated unico (regras 1-2 da nota do spec P2): toda tool de
/// escrita passa por aqui, que le a policy do ambiente a cada chamada e
/// deixa o `plan()` do P2 validar antes de qualquer envio. Erro do gate
/// vira `ToolError` com `code()`, `message` = Display e `hub_status` so
/// no ramo `HubRejected`.
async fn gated_call(
    cfg: &McpConfig,
    action: GatedAction,
    arguments: &Value,
) -> Result<Value, ToolError> {
    let confirm = arguments
        .get("confirm")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let dry_run = arguments
        .get("dry_run")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let transport = HttpGateTransport::new(cfg.hub_url.clone(), cfg.hub_token.clone());
    match gated_execute(
        &GatePolicy::from_env(),
        &transport,
        GatedCall {
            action,
            confirm,
            dry_run,
        },
    )
    .await
    {
        Ok(GatedOutcome::DryRun(p)) => Ok(json!({
            "dry_run": true, "action": p.action, "method": p.method, "path": p.path, "body": p.body
        })),
        Ok(GatedOutcome::Executed { body, .. }) => Ok(body),
        Err(e) => Err(ToolError {
            code: e.code().to_string(),
            message: e.to_string(),
            hub_status: match &e {
                GateError::HubRejected { status, .. } => Some(*status),
                _ => None,
            },
        }),
    }
}

fn req_run_id(arguments: &Value) -> Result<i64, ToolError> {
    opt_pos_int(arguments, "run_id")?
        .ok_or_else(|| invalid("run_id is required and must be an integer >= 1"))
}

/// Executa uma tool. Sucesso devolve o payload (corpo do hub / objeto montado);
/// qualquer falha vira `ToolError` explícito, sem tocar na rede quando o erro
/// é de validação de argumentos.
pub async fn call_tool(
    name: &str,
    arguments: &Value,
    cfg: &McpConfig,
    http: &reqwest::Client,
) -> Result<Value, ToolError> {
    if !arguments.is_object() {
        return Err(invalid("arguments must be an object"));
    }
    match name {
        "health.get" => hub_get(cfg, http, "/health").await,
        "pipelines.list" => hub_get(cfg, http, "/pipelines").await,
        "pipelines.get" => {
            let slug = req_str(arguments, "slug")?;
            if !valid_path_segment(&slug) {
                return Err(invalid(format!("invalid slug: {slug:?}")));
            }
            hub_get(cfg, http, &format!("/pipelines/{}", percent_encode(&slug))).await
        }
        "traces.list" => {
            let mut chosen: Vec<(&str, String)> = Vec::new();
            for anchor in ["tvdb", "tmdb", "imdb", "torrent", "path"] {
                if let Some(v) = opt_str(arguments, anchor)? {
                    chosen.push((anchor, v));
                }
            }
            match chosen.len() {
                1 => {
                    let (anchor, value) = &chosen[0];
                    hub_get(
                        cfg,
                        http,
                        &format!("/trace?{}={}", anchor, percent_encode(value)),
                    )
                    .await
                }
                _ => Err(invalid(
                    "traces.list requires exactly one anchor: tvdb, tmdb, imdb, torrent or path",
                )),
            }
        }
        "traces.get" => {
            let trace_id = req_str(arguments, "trace_id")?;
            if !crate::spanstore::is_valid_trace_id(&trace_id) {
                return Err(invalid("invalid trace_id"));
            }
            let limit = opt_pos_int(arguments, "limit")?;
            let path = match limit {
                Some(n) => format!("/trace/{}/spans?limit={}", percent_encode(&trace_id), n),
                None => format!("/trace/{}/spans", percent_encode(&trace_id)),
            };
            hub_get(cfg, http, &path).await
        }
        "flame.get" => {
            let window = opt_str(arguments, "window")?;
            let limit = opt_pos_int(arguments, "limit")?;
            let mut query: Vec<String> = Vec::new();
            if let Some(w) = window {
                query.push(format!("window={}", percent_encode(&w)));
            }
            if let Some(n) = limit {
                query.push(format!("limit={n}"));
            }
            let path = if query.is_empty() {
                "/trace/flame".to_string()
            } else {
                format!("/trace/flame?{}", query.join("&"))
            };
            hub_get(cfg, http, &path).await
        }
        "skills.list" => list_skills(&cfg.skills_dir),
        "skills.get" => {
            let name = req_str(arguments, "name")?;
            // A embutida tem precedencia; erro do modulo embutido so vira
            // ToolError para o nome embutido exato. Qualquer outro nome
            // segue o caminho do P1, dono unico da regra anti-traversal.
            match serve_hub_skill(&name) {
                Ok(skill) => Ok(json!({
                    "name": skill.name,
                    "source": skill.source,
                    "content": skill.content,
                })),
                Err(e) if name == HUB_CONTEXT_SKILL_NAME => {
                    Err(ToolError::new(e.code(), e.to_string()))
                }
                Err(_) => get_skill(&cfg.skills_dir, &name),
            }
        }
        "pipeline.trigger" => {
            gated_call(
                cfg,
                GatedAction::PipelineTrigger {
                    slug: req_str(arguments, "slug")?,
                    input: arguments.get("input").cloned().unwrap_or(Value::Null),
                },
                arguments,
            )
            .await
        }
        "pipeline.deploy" => {
            gated_call(
                cfg,
                GatedAction::PipelineDeploy {
                    slug: req_str(arguments, "slug")?,
                    input: arguments.get("input").cloned().unwrap_or(Value::Null),
                },
                arguments,
            )
            .await
        }
        "pipeline.approve" => {
            gated_call(
                cfg,
                GatedAction::PipelineApprove {
                    run_id: req_run_id(arguments)?,
                },
                arguments,
            )
            .await
        }
        "pipeline.reject" => {
            gated_call(
                cfg,
                GatedAction::PipelineReject {
                    run_id: req_run_id(arguments)?,
                },
                arguments,
            )
            .await
        }
        "config.apply" => {
            gated_call(
                cfg,
                GatedAction::ConfigApply {
                    namespace: req_str(arguments, "namespace")?,
                    config: req_str(arguments, "config")?,
                    prune: arguments
                        .get("prune")
                        .and_then(Value::as_bool)
                        .unwrap_or(false),
                },
                arguments,
            )
            .await
        }
        "config.plan" => {
            gated_call(
                cfg,
                GatedAction::ConfigPlan {
                    namespace: req_str(arguments, "namespace")?,
                    config: req_str(arguments, "config")?,
                },
                arguments,
            )
            .await
        }
        "config.rollback" => {
            gated_call(
                cfg,
                GatedAction::ConfigRollback {
                    namespace: req_str(arguments, "namespace")?,
                },
                arguments,
            )
            .await
        }
        "config.sync_github" => {
            gated_call(
                cfg,
                GatedAction::ConfigSyncGithub {
                    payload: arguments.get("payload").cloned().unwrap_or(Value::Null),
                },
                arguments,
            )
            .await
        }
        "executor.run" => {
            gated_call(
                cfg,
                GatedAction::ExecutorRun {
                    command: req_str(arguments, "command")?,
                    event: arguments.get("event").cloned().unwrap_or(Value::Null),
                    timeout_ms: opt_pos_int(arguments, "timeout_ms")?.map(|n| n as u64),
                },
                arguments,
            )
            .await
        }
        "docker.nginx_apply" => {
            gated_call(
                cfg,
                GatedAction::NginxApply {
                    peer: opt_str(arguments, "peer")?,
                },
                arguments,
            )
            .await
        }
        other => match plan_get(other, arguments) {
            // Lote leitura: plano puro do `mcp_read`, executado pelo
            // `hub_get`/`hub_get_text` existente (validacao antes de HTTP).
            Ok(planned) => match planned.response {
                ResponseKind::Json => hub_get(cfg, http, &planned.path).await,
                ResponseKind::Text => hub_get_text(cfg, http, &planned.path).await,
            },
            Err(ReadPlanError::UnknownTool(_)) => Err(ToolError::new(
                "unknown_tool",
                format!("unknown tool: {other}"),
            )),
            Err(e) => Err(ToolError::new(e.code(), e.to_string())),
        },
    }
}

fn result_response(id: Value, result: Value) -> Value {
    json!({"jsonrpc": "2.0", "id": id, "result": result})
}

fn error_response(id: Value, code: i64, message: &str) -> Value {
    json!({"jsonrpc": "2.0", "id": id, "error": {"code": code, "message": message}})
}

fn tool_result(payload: &Result<Value, ToolError>) -> Value {
    match payload {
        Ok(v) => json!({
            "content": [{"type": "text", "text": v.to_string()}],
            "isError": false
        }),
        Err(e) => json!({
            "content": [{"type": "text", "text": e.to_json().to_string()}],
            "isError": true
        }),
    }
}

/// Trata UMA requisição JSON-RPC já parseada. Notificações (sem `id`) não
/// geram resposta (`None`).
pub async fn handle_request(req: &Value, cfg: &McpConfig, http: &reqwest::Client) -> Option<Value> {
    let id = req.get("id")?.clone();
    let method = req.get("method").and_then(Value::as_str).unwrap_or("");
    let params = req.get("params").cloned().unwrap_or(Value::Null);
    match method {
        "initialize" => {
            let version = params
                .get("protocolVersion")
                .and_then(Value::as_str)
                .unwrap_or(DEFAULT_PROTOCOL_VERSION);
            Some(result_response(
                id,
                json!({
                    "protocolVersion": version,
                    "capabilities": {"tools": {}},
                    "serverInfo": {"name": SERVER_NAME, "version": env!("CARGO_PKG_VERSION")},
                    "instructions": "Nervature hub tools: read-only tools, plus gated write actions that stay disabled unless NERV_MCP_ENABLE_WRITE_ACTIONS=1 and each call passes confirm=true (dry_run=true only plans)."
                }),
            ))
        }
        "ping" => Some(result_response(id, json!({}))),
        "tools/list" => Some(result_response(id, json!({"tools": tools_list()}))),
        "tools/call" => {
            let name = params.get("name").and_then(Value::as_str).unwrap_or("");
            let arguments = params
                .get("arguments")
                .cloned()
                .unwrap_or_else(|| json!({}));
            let outcome = if name.is_empty() {
                Err(invalid("tools/call requires a tool name"))
            } else {
                call_tool(name, &arguments, cfg, http).await
            };
            Some(result_response(id, tool_result(&outcome)))
        }
        other => Some(error_response(
            id,
            -32601,
            &format!("method not found: {other}"),
        )),
    }
}

/// Trata UMA linha do stdin (newline JSON-RPC). Linha vazia não gera resposta;
/// linha inválida gera erro JSON-RPC `-32700` com `id: null`.
pub async fn handle_line(line: &str, cfg: &McpConfig, http: &reqwest::Client) -> Option<Value> {
    if line.trim().is_empty() {
        return None;
    }
    match serde_json::from_str::<Value>(line) {
        Ok(req) => handle_request(&req, cfg, http).await,
        Err(_) => Some(error_response(Value::Null, -32700, "parse error")),
    }
}
