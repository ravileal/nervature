//! Declarative queue config helpers: lock normalization and dependency graph validation.
//!
//! This module owns the canonical decisions for queue configuration. The DB layer and the
//! future scheduler/API consume these helpers instead of reimplementing them.

use std::collections::HashMap;
use std::fmt;

use serde::{Deserialize, Serialize};

use crate::routes::{ExecutorSourceConfig, PipelineConfig, PipelineDependency};

/// Queue-relevant slice of a `PipelineConfig`, persisted with the pipeline row so the scheduler
/// and the run API read one canonical copy instead of re-parsing manifests.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PipelineQueueConfig {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub service: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stack: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub locks: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub depends_on: Vec<PipelineDependency>,
}

fn trimmed(value: &Option<String>) -> Option<String> {
    value
        .as_deref()
        .map(str::trim)
        .filter(|text| !text.is_empty())
        .map(str::to_string)
}

impl PipelineQueueConfig {
    /// Extracts and normalizes the queue fields of a declared pipeline config.
    pub fn from_config(cfg: &PipelineConfig) -> Self {
        Self {
            service: trimmed(&cfg.service),
            stack: trimmed(&cfg.stack),
            locks: normalize_locks(&cfg.locks),
            depends_on: cfg
                .depends_on
                .iter()
                .filter(|dep| !dep.pipeline.trim().is_empty())
                .map(|dep| PipelineDependency {
                    pipeline: dep.pipeline.trim().to_string(),
                    service: trimmed(&dep.service),
                    health_url: trimmed(&dep.health_url),
                    health_timeout_ms: dep.health_timeout_ms,
                })
                .collect(),
        }
    }

    pub fn from_json(text: Option<&str>) -> Self {
        text.and_then(|raw| serde_json::from_str(raw).ok())
            .unwrap_or_default()
    }

    pub fn to_json(&self) -> String {
        serde_json::to_string(self).unwrap_or_else(|_| "{}".to_string())
    }

    /// Service label for blockers/events: declared `service` or the pipeline slug.
    pub fn service_or<'a>(&'a self, slug: &'a str) -> &'a str {
        self.service.as_deref().unwrap_or(slug)
    }
}

/// Canonical lock names: trimmed, empty entries dropped, duplicates removed while preserving the
/// first occurrence order (deterministic for a given input).
pub fn normalize_locks(locks: &[String]) -> Vec<String> {
    let mut normalized: Vec<String> = Vec::new();
    for raw in locks {
        let name = raw.trim();
        if name.is_empty() || normalized.iter().any(|seen| seen == name) {
            continue;
        }
        normalized.push(name.to_string());
    }
    normalized
}

/// Named configuration errors. `Display` is part of the contract:
/// - missing/disabled prerequisite: `dependency_missing: <slug>`
/// - dependency cycle: `dependency_cycle: a -> b -> a` (full path)
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum QueueConfigError {
    Missing {
        pipeline: String,
        required_by: String,
    },
    Cycle(String),
}

impl fmt::Display for QueueConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            QueueConfigError::Missing {
                pipeline,
                required_by,
            } => write!(
                f,
                "dependency_missing: {pipeline} (required by pipeline '{required_by}')"
            ),
            QueueConfigError::Cycle(path) => write!(f, "dependency_cycle: {path}"),
        }
    }
}

impl std::error::Error for QueueConfigError {}

/// Validates the enabled pipeline dependency graph.
///
/// `entries` carries `(slug, enabled, config)`. Disabled pipelines are not part of the active
/// graph: their own dependencies are ignored, and depending on a disabled (or absent) pipeline is
/// reported as `dependency_missing: <slug>`. Cycles are reported with the complete path, including
/// self-dependencies (`a -> a`).
pub fn validate_dependency_graph(
    entries: &[(String, bool, PipelineConfig)],
) -> Result<(), QueueConfigError> {
    let active: HashMap<String, &PipelineConfig> = entries
        .iter()
        .filter(|(_, enabled, _)| *enabled)
        .map(|(slug, _, cfg)| (slug.clone(), cfg))
        .collect();

    // Missing/disabled prerequisites first, deterministic in declaration order.
    for (slug, enabled, cfg) in entries {
        if !*enabled {
            continue;
        }
        for dep in &cfg.depends_on {
            if !active.contains_key(&dep.pipeline) {
                return Err(QueueConfigError::Missing {
                    pipeline: dep.pipeline.clone(),
                    required_by: slug.clone(),
                });
            }
        }
    }

    // DFS cycle detection with the current path on the stack; deterministic entry/dependency order.
    #[derive(Clone, Copy, PartialEq, Eq)]
    enum State {
        Visiting,
        Visited,
    }
    fn visit(
        node: &str,
        active: &HashMap<String, &PipelineConfig>,
        state: &mut HashMap<String, State>,
        path: &mut Vec<String>,
    ) -> Result<(), QueueConfigError> {
        if state.get(node) == Some(&State::Visited) {
            return Ok(());
        }
        state.insert(node.to_string(), State::Visiting);
        path.push(node.to_string());
        if let Some(cfg) = active.get(node) {
            for dep in &cfg.depends_on {
                let next = dep.pipeline.as_str();
                match state.get(next) {
                    Some(State::Visiting) => {
                        let start = path.iter().position(|p| p == next).unwrap_or(0);
                        let mut chain: Vec<String> = path[start..].to_vec();
                        chain.push(next.to_string());
                        return Err(QueueConfigError::Cycle(chain.join(" -> ")));
                    }
                    Some(State::Visited) => {}
                    None => visit(next, active, state, path)?,
                }
            }
        }
        path.pop();
        state.insert(node.to_string(), State::Visited);
        Ok(())
    }

    let mut state: HashMap<String, State> = HashMap::new();
    let mut path: Vec<String> = Vec::new();
    for (slug, enabled, _) in entries {
        if !*enabled {
            continue;
        }
        if !state.contains_key(slug) {
            visit(slug, &active, &mut state, &mut path)?;
        }
    }
    Ok(())
}

/// Convenience wrapper over `validate_dependency_graph`.
pub fn validate_pipeline_dependencies(
    entries: &[(String, bool, PipelineConfig)],
) -> Result<(), QueueConfigError> {
    validate_dependency_graph(entries)
}

// ---------------------------------------------------------------------------------------------
// Commit pinning (single owner). Request and worker/claim both use these helpers so ref/commit
// resolution never diverges across code paths.
// ---------------------------------------------------------------------------------------------

/// Named error when an explicit commit is present but not a valid 40/64-hex SHA.
pub const ERR_INVALID_COMMIT: &str = "invalid_commit";
/// Named error when a URL+ref was intended but could not be resolved to a commit.
pub const ERR_COMMIT_RESOLUTION_FAILED: &str = "commit_resolution_failed";
/// Named error when a checked-out HEAD does not match the pinned commit.
pub const ERR_PINNED_COMMIT_MISMATCH: &str = "pinned_commit_mismatch";

/// True for a full commit SHA (40 or 64 hex chars).
pub fn is_commit_sha(value: &str) -> bool {
    matches!(value.len(), 40 | 64) && value.chars().all(|c| c.is_ascii_hexdigit())
}

/// Validates and normalizes an explicit commit (lowercase). Empty/absent is `Ok(None)`.
pub fn normalize_commit_hex(raw: &str) -> Result<String, String> {
    let trimmed = raw.trim();
    if !is_commit_sha(trimmed) {
        return Err(format!(
            "{ERR_INVALID_COMMIT}: expected 40 or 64 hex chars, got {:?}",
            raw
        ));
    }
    Ok(trimmed.to_ascii_lowercase())
}

/// Extracts the explicit `input.commit` (priority). Absent/null/empty => Ok(None).
/// Present but invalid => Err(named).
pub fn explicit_input_commit(input: &serde_json::Value) -> Result<Option<String>, String> {
    let Some(raw) = input.get("commit") else {
        return Ok(None);
    };
    match raw {
        serde_json::Value::Null => Ok(None),
        serde_json::Value::String(s) => {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                return Ok(None);
            }
            normalize_commit_hex(trimmed).map(Some)
        }
        other => Err(format!(
            "{ERR_INVALID_COMMIT}: expected string commit, got {other}"
        )),
    }
}

fn non_empty_str(value: Option<&serde_json::Value>) -> Option<String> {
    value
        .and_then(serde_json::Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

fn input_str(input: &serde_json::Value, key: &str) -> Option<String> {
    non_empty_str(input.get(key))
}

/// Decides (source_url, source_ref) for commit resolution from the run input and the
/// pipeline executor source. Priority is defined by spec 47 (single owner).
pub fn commit_source_from_input(
    input: &serde_json::Value,
    executor_source: Option<&ExecutorSourceConfig>,
) -> (Option<String>, Option<String>) {
    let url = input_str(input, "repo_url")
        .or_else(|| input_str(input, "source_url"))
        .or_else(|| input_str(input, "url"))
        .or_else(|| {
            executor_source
                .map(|s| s.url.trim().to_string())
                .filter(|s| !s.is_empty())
        });
    let git_ref = input_str(input, "ref")
        .or_else(|| input_str(input, "PIPELINE_RELEASE_REF"))
        .or_else(|| input_str(input, "SOURCE_REF"))
        .or_else(|| {
            executor_source
                .and_then(|s| s.git_ref.as_deref())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
        });
    (url, git_ref)
}

/// Decides (source_url, source_ref) from the executor source / persisted source when the
/// request carried no explicit resolvable info. Used by the worker claim fallback.
pub fn commit_source_from_executor(
    declared: Option<&ExecutorSourceConfig>,
    persisted_ref: Option<&str>,
) -> (Option<String>, Option<String>) {
    let url = declared
        .map(|s| s.url.trim().to_string())
        .filter(|s| !s.is_empty());
    let git_ref = declared
        .and_then(|s| s.git_ref.as_deref())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .or_else(|| {
            persisted_ref
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
        });
    (url, git_ref)
}

/// Resolves a git ref (branch/tag/SHA) to a commit SHA using `git ls-remote`.
/// Accepts branch/tag and peels annotated tags. Never invents an empty SHA.
pub fn resolve_ref_commit(url: &str, git_ref: &str) -> Result<String, String> {
    use crate::executor_bootstrap::RepoCloner;
    let cloner = crate::executor_bootstrap::GitCloner::default();
    cloner
        .resolve_ref(url, git_ref)
        .map_err(|err| format!("{ERR_COMMIT_RESOLUTION_FAILED}: {url}@{git_ref}: {err}"))
}

/// Resolves a commit when a (url, ref) source is intended. If both are present, resolves the
/// ref to a pinned SHA; if either is missing, returns `Ok(None)` (caller may resolve later).
/// Resolution failure is a named `ERR_COMMIT_RESOLUTION_FAILED` error.
pub fn resolve_commit_for_source(
    url: Option<String>,
    git_ref: Option<String>,
) -> Result<Option<String>, String> {
    match (url, git_ref) {
        (Some(url), Some(git_ref)) => resolve_ref_commit(&url, &git_ref).map(Some),
        _ => Ok(None),
    }
}

/// Resolves the commit for a run request. Priority: explicit input.commit, else resolve
/// (url,ref) derived from input + executor source. If no URL/ref is resolvable, returns
/// Ok(None) (worker will resolve at claim). If URL+ref intended but resolution fails,
/// returns Err(named).
pub fn resolve_commit_for_request(
    input: &serde_json::Value,
    executor_source: Option<&ExecutorSourceConfig>,
) -> Result<Option<String>, String> {
    if let Some(commit) = explicit_input_commit(input)? {
        return Ok(Some(commit));
    }
    let (url, git_ref) = commit_source_from_input(input, executor_source);
    resolve_commit_for_source(url, git_ref)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalize_locks_keeps_first_occurrence_order() {
        let input = vec![
            " b ".to_string(),
            "a".to_string(),
            "b".to_string(),
            "".to_string(),
        ];
        assert_eq!(
            normalize_locks(&input),
            vec!["b".to_string(), "a".to_string()]
        );
    }
}
