//! Builtin provision actions (Task 4): typed skeleton dispatching the
//! closed catalog from `provision_spec` through the docker adapter.
//!
//! Section scaffolding runs preflight → plan → act → verify hooks with
//! `PROGRESS n/total label` lines emitted through the existing live
//! output sink (`destinations::command::LiveSink`, the same channel the
//! pipeline forwarder redacts and persists). The `act` hook is a typed
//! stub calling [`ComposeTransport`] with a compose `config` validation
//! request; real AniDeck semantics arrive in Task 6. On any act failure a
//! [`FailureSummary`] (section, action, project, ports, redacted tail) is
//! persisted at `<run_root>/.provision-failure.json` before the failure
//! propagates, so the run artifact always shows what broke.
//!
//! Dispatch: a pipeline stage whose command is exactly a builtin action
//! name (`provision_stack`, `sync_stack`, `verify_stack`) is executed by
//! this engine; a builtin-looking but unknown name fails before any
//! transport call; anything else is legacy and untouched. The pipelines
//! seam owns building the context (run id, workspace, live sink,
//! redactions) — this module owns the catalog decision and execution.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{bail, Context, Result};
use serde::Serialize;

use crate::destinations::command::LiveSink;
use crate::docker_adapter::{ComposeRequest, ComposeTransport};
use crate::pipelines::redact_secrets;
use crate::provision_spec::{is_builtin_action, BUILTIN_ACTIONS};
use crate::run_workspace::RunWorkspace;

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
        let text = serde_json::to_string_pretty(self)
            .context("serializing failure summary")?;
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
}

/// Everything a builtin execution needs. Built by the pipelines seam from
/// the run/stage context; the engine itself reads no globals.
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
    pub compose_files: Vec<PathBuf>,
    pub env: BTreeMap<String, String>,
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
                let summary = FailureSummary::new(
                    ctx.run_id,
                    section,
                    action,
                    &ctx.project_name,
                    ctx.http_port,
                    ctx.alt_port,
                    &combined,
                    &ctx.redactions,
                );
                let path = summary.write_to(&ctx.workspace.host_root)?;
                return Ok(Some(ActionOutcome {
                    code: Some(output.exit_code as i32),
                    output: redact_secrets(&combined, &ctx.redactions),
                    summary_path: Some(path),
                }));
            }
            Ok(None)
        }
        Err(err) => {
            parts.push(err.to_string());
            let combined = parts.join("\n");
            let summary = FailureSummary::new(
                ctx.run_id,
                section,
                action,
                &ctx.project_name,
                ctx.http_port,
                ctx.alt_port,
                &combined,
                &ctx.redactions,
            );
            summary.write_to(&ctx.workspace.host_root)?;
            Err(anyhow!(redact_secrets(&err.to_string(), &ctx.redactions)))
        }
    }
}

/// Execute one builtin action through its section scaffolding.
pub fn execute_builtin(action: BuiltinAction, ctx: &BuiltinCtx) -> Result<ActionOutcome> {
    let req = ComposeRequest {
        workspace_host: ctx.workspace.host_root.clone(),
        project_name: ctx.project_name.clone(),
        files: ctx.compose_files.clone(),
        args: vec!["config".to_string(), "--quiet".to_string()],
        env: ctx.env.clone(),
    };
    let sections = section_labels(action, &ctx.sections);
    let total = sections.len();
    let mut parts: Vec<String> = Vec::new();
    let mut acted = false;
    for (index, label) in sections.iter().enumerate() {
        emit(ctx, &mut parts, format!("PROGRESS {}/{total} {label}", index + 1));
        if label == "act" && !acted {
            acted = true;
            if let Some(outcome) = run_act(action, ctx, &req, label, &mut parts)? {
                return Ok(outcome);
            }
        }
    }
    if !acted {
        let section = sections.last().map(String::as_str).unwrap_or("act");
        if let Some(outcome) = run_act(action, ctx, &req, section, &mut parts)? {
            return Ok(outcome);
        }
    }
    Ok(ActionOutcome {
        code: Some(0),
        output: redact_secrets(&parts.join("\n"), &ctx.redactions),
        summary_path: None,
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
