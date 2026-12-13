//! Per-run workspace isolation and typed paths (Task 2).
//!
//! The SHA-keyed bootstrap clone produced by `ensure_executor_scripts` is
//! immutable and shared between runs. Each run gets its own writable copy
//! under `<base>/runs/<project_name>`; nothing ever writes back into the
//! source clone, so a same-SHA rerun cannot see a previous run's `.env`,
//! failure summary, network or containers.
//!
//! Paths are typed by role ([`PathKind`]): a container-only path such as
//! `/work/executor/scripts` is never a valid host bind source —
//! [`translate_for_bind`] rejects it explicitly instead of letting Docker
//! resolve a path that does not exist on the host. Destination policy
//! ([`assert_destination_allowed`]) keeps local runs off the production
//! stack dir; only the selected production environment, supplying its own
//! `stack_dir`, may target it.
//!
//! Copying is plain recursive `std::fs` — no shell anywhere in this module.

use anyhow::{bail, Context, Result};
use std::path::{Component, Path, PathBuf};

use crate::provision_spec::EnvironmentSpec;

/// Path of the workspace root inside sibling/executor containers.
pub const CONTAINER_ROOT: &str = "/work";

/// The production stack destination. Reachable only through
/// [`assert_destination_allowed`] with the selected environment's own
/// `stack_dir`; never a default and never a user input.
pub const PRODUCTION_STACK_DIR: &str = "/opt/stacks/anime2";

/// Isolated-run project name: `media-stack-<run_id>`.
pub fn local_project_name(run_id: i64) -> String {
    format!("media-stack-{run_id}")
}

/// The one owner of project naming: the selected environment's value when
/// it supplies a non-empty one, otherwise the isolated local name. No
/// other code compares against a literal stack name.
pub fn project_name_for(env: Option<&EnvironmentSpec>, run_id: i64) -> String {
    if let Some(name) = env
        .and_then(|env| env.project_name.as_deref())
        .map(str::trim)
        .filter(|name| !name.is_empty())
    {
        return name.to_string();
    }
    local_project_name(run_id)
}

/// A prepared, run-isolated workspace.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunWorkspace {
    /// Host path of the writable run root (bind source for containers).
    pub host_root: PathBuf,
    /// The same root inside a container (`/work`).
    pub container_root: PathBuf,
    pub project_name: String,
}

/// Role of a path relative to a workspace.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PathKind {
    /// Absolute host path outside the run root (media dir, docker socket).
    Host,
    /// Inside the container root (`/work/...`): valid only inside a
    /// container, never as a host bind source.
    Container,
    /// The run root itself, a path under it, or a path relative to it.
    RunRoot,
}

impl RunWorkspace {
    /// Copy the immutable source tree into `base_dir/runs/<project_name>`
    /// and return the typed workspace. The destination must be absent or
    /// an empty directory; an existing non-empty destination is an error
    /// (a run root is never silently reused). `run_id` is part of the
    /// interface for symmetry with [`project_name_for`]; the caller has
    /// already folded it into `project_name`. The source tree is only
    /// read, never written.
    pub fn prepare(
        source_root: &Path,
        base_dir: &Path,
        _run_id: i64,
        project_name: &str,
    ) -> Result<Self> {
        validate_project_name(project_name)?;
        if !source_root.is_dir() {
            bail!("source root {} is not a directory", source_root.display());
        }
        let host_root = base_dir.join("runs").join(project_name);
        if host_root.exists() {
            if !host_root.is_dir() {
                bail!("run workspace {} exists and is not a directory", host_root.display());
            }
            if std::fs::read_dir(&host_root)?.next().is_some() {
                bail!(
                    "run workspace {} already exists and is not empty; refusing to reuse it",
                    host_root.display()
                );
            }
        }
        copy_tree(source_root, source_root, &host_root)?;
        Ok(Self {
            host_root,
            container_root: PathBuf::from(CONTAINER_ROOT),
            project_name: project_name.to_string(),
        })
    }
}

fn validate_project_name(project_name: &str) -> Result<()> {
    let path = Path::new(project_name);
    let mut components = path.components();
    match (components.next(), components.next()) {
        (Some(Component::Normal(_)), None) if !project_name.trim().is_empty() => Ok(()),
        _ => bail!(
            "invalid project name {project_name:?}: must be a single path component"
        ),
    }
}

/// Lexically normalize a path (no filesystem access): resolve `.` and
/// `..` components against preceding normal components. A leading `..` of
/// a relative path is preserved (it still escapes); at the root of an
/// absolute path `..` clamps, matching POSIX lexical resolution.
fn normalize_lexical(path: &Path) -> PathBuf {
    let mut absolute = false;
    let mut parts: Vec<std::ffi::OsString> = Vec::new();
    for component in path.components() {
        match component {
            Component::RootDir => absolute = true,
            Component::CurDir => {}
            Component::ParentDir => {
                let last_is_normal = parts
                    .last()
                    .is_some_and(|last| last.as_os_str() != std::ffi::OsStr::new(".."));
                if last_is_normal {
                    parts.pop();
                } else if !absolute {
                    parts.push(std::ffi::OsString::from(".."));
                }
            }
            Component::Normal(name) => parts.push(name.to_os_string()),
            Component::Prefix(prefix) => parts.push(prefix.as_os_str().to_os_string()),
        }
    }
    let mut normalized = PathBuf::new();
    if absolute {
        normalized.push("/");
    }
    for part in parts {
        normalized.push(part);
    }
    if normalized.as_os_str().is_empty() {
        normalized.push(".");
    }
    normalized
}

/// Read a symlink and prove it resolves (lexically, and through its full
/// existing chain via canonicalization) inside the source tree. Fails
/// closed whenever that proof cannot be made: a link resolving outside
/// the source, a link whose parent is unknown, a failed `canonicalize`
/// of the link or of the source root, and a dangling link whose target
/// does not exist all abort the copy before anything is recreated — the
/// workspace copy must never smuggle host paths into a run root.
fn checked_symlink_target(link: &Path, source_root: &Path) -> Result<PathBuf> {
    let raw_target = std::fs::read_link(link)
        .with_context(|| format!("reading symlink {}", link.display()))?;
    let lexical = if raw_target.is_absolute() {
        normalize_lexical(&raw_target)
    } else {
        let parent = link
            .parent()
            .ok_or_else(|| anyhow::anyhow!("symlink {} has no parent directory", link.display()))?;
        normalize_lexical(&parent.join(&raw_target))
    };
    if !lexical.starts_with(normalize_lexical(source_root)) {
        bail!(
            "symlink {} resolves outside the source root {}; refusing to copy it",
            link.display(),
            source_root.display()
        );
    }
    let canonical_root = std::fs::canonicalize(source_root).with_context(|| {
        format!(
            "cannot prove symlink {} stays inside the source root {} (canonicalizing the source root failed)",
            link.display(),
            source_root.display()
        )
    })?;
    let canonical_link = std::fs::canonicalize(link).with_context(|| {
        format!(
            "cannot prove symlink {} resolves inside the source root {} (canonicalizing the link failed; dangling or missing target)",
            link.display(),
            source_root.display()
        )
    })?;
    if !canonical_link.starts_with(&canonical_root) {
        bail!(
            "symlink {} resolves outside the source root {}; refusing to copy it",
            link.display(),
            source_root.display()
        );
    }
    Ok(raw_target)
}

fn copy_tree(source_root: &Path, source: &Path, dest: &Path) -> Result<()> {
    std::fs::create_dir_all(dest)
        .with_context(|| format!("creating run workspace {}", dest.display()))?;
    let mut entries: Vec<PathBuf> = Vec::new();
    for entry in std::fs::read_dir(source)
        .with_context(|| format!("reading source directory {}", source.display()))?
    {
        entries.push(entry?.path());
    }
    entries.sort();
    for entry_path in entries {
        let file_name = entry_path
            .file_name()
            .ok_or_else(|| anyhow::anyhow!("source entry {} has no file name", entry_path.display()))?;
        let target = dest.join(file_name);
        let file_type = std::fs::symlink_metadata(&entry_path)?.file_type();
        if file_type.is_symlink() {
            let link_target = checked_symlink_target(&entry_path, source_root)?;
            #[cfg(unix)]
            std::os::unix::fs::symlink(&link_target, &target)
                .with_context(|| format!("creating symlink {}", target.display()))?;
            #[cfg(not(unix))]
            bail!("symlink {} is not supported on this platform", entry_path.display());
        } else if file_type.is_dir() {
            copy_tree(source_root, &entry_path, &target)?;
        } else if file_type.is_file() {
            std::fs::copy(&entry_path, &target)
                .with_context(|| format!("copying {} into the run workspace", entry_path.display()))?;
        } else {
            bail!("unsupported file type at {}", entry_path.display());
        }
    }
    Ok(())
}

/// Classify a path against a workspace.
pub fn classify_path(path: &Path, ws: &RunWorkspace) -> PathKind {
    if path.starts_with(&ws.container_root) {
        PathKind::Container
    } else if path.is_relative() || path.starts_with(&ws.host_root) {
        PathKind::RunRoot
    } else {
        PathKind::Host
    }
}

/// Resolve the host path to use as a bind-mount source.
///
/// Container-only paths (`/work/...`) are rejected: Docker resolves bind
/// sources on the host, where `/work` does not mean the run root. Callers
/// must express container-side locations as run-relative paths instead,
/// which resolve under the run's host root. `..` traversal out of the run
/// root and empty paths are rejected as well.
pub fn translate_for_bind(path: &Path, ws: &RunWorkspace) -> Result<PathBuf> {
    if path.as_os_str().is_empty() {
        bail!("empty path cannot be used as a bind source");
    }
    let normalized = normalize_lexical(path);
    if normalized.starts_with(normalize_lexical(&ws.container_root)) {
        bail!(
            "container path {} cannot be used as a host bind source; use a run-relative path instead",
            path.display()
        );
    }
    match classify_path(path, ws) {
        PathKind::Container => bail!(
            "container path {} cannot be used as a host bind source; use a run-relative path instead",
            path.display()
        ),
        PathKind::RunRoot if path.is_relative() => {
            for component in path.components() {
                match component {
                    Component::Normal(_) | Component::CurDir => {}
                    other => bail!(
                        "run-relative path {} escapes the run root ({other:?})",
                        path.display()
                    ),
                }
            }
            Ok(ws.host_root.join(path))
        }
        PathKind::RunRoot => {
            // Absolute path claimed under the run root: after lexical
            // normalization (`..` resolved without touching the FS) it
            // must still be inside the root, or it escapes the workspace.
            if !normalized.starts_with(normalize_lexical(&ws.host_root)) {
                bail!(
                    "path {} escapes the run root {} after normalization",
                    path.display(),
                    ws.host_root.display()
                );
            }
            Ok(normalized)
        }
        PathKind::Host => Ok(normalized),
    }
}

/// Destination policy for anything about to write to a stack directory.
///
/// `environment_stack_dir` is the `stack_dir` supplied by the selected
/// environment (`EnvironmentSpec::stack_dir`), or `None` for a local run.
/// The production destination — and any descendant of it, after lexical
/// normalization — is allowed only when the selected environment supplies
/// exactly that dir as its own; local runs target their run root and are
/// refused the production path outright. Other (non-production) targets
/// are run roots owned by the caller.
pub fn assert_destination_allowed(
    target: &Path,
    environment_stack_dir: Option<&str>,
) -> Result<()> {
    let production = normalize_lexical(Path::new(PRODUCTION_STACK_DIR));
    let normalized_target = normalize_lexical(target);
    if normalized_target != production && !normalized_target.starts_with(&production) {
        return Ok(());
    }
    match environment_stack_dir {
        Some(dir) if normalize_lexical(Path::new(dir)) == production => Ok(()),
        Some(dir) => bail!(
            "production destination {} is allowed only when the selected environment supplies exactly the production stack_dir; it supplies {dir}",
            target.display()
        ),
        None => bail!(
            "production destination {} requires a selected production environment; local runs target the run root",
            target.display()
        ),
    }
}
