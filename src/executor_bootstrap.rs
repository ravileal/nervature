//! Generic executor bootstrap: before the first stage of a run, clone the public repo
//! declared by the manifest (`executor_source`) — or, when the manifest declares none,
//! derive it from the persisted manifest source — and hand the worker the HOST path of
//! `<clone>/<scripts_path>` to mount read-only at `/scripts`.
//!
//! Single owner of this decision: the worker calls [`ensure_executor_scripts`] once per
//! run and only swaps `ExecutorConfig.scripts` with the returned path; `scripts_mount`
//! stays the single owner of the `/scripts` contract. The bootstrap directory is a path
//! that is identical inside the hub container and on the host (shared volume wired by
//! the deployment) — the hub clones there and the Docker daemon resolves the same path
//! as the bind-mount source, exactly like `--executor-scripts`.
//!
//! Failure is named and happens before any stage (never the runner's silent exit 64):
//! a declared source without a configured bootstrap directory, a failed clone, a clone
//! without the scripts directory, or a stage command that does not resolve inside the
//! clone all abort the run. No declared source and no derivable fallback keeps the
//! legacy behaviour (whatever is already mounted at `/scripts`).

use std::path::{Path, PathBuf};
use std::time::Duration;

use crate::db::nerv_sources::NervSource;
use crate::routes::{
    executor_ref_valid, executor_scripts_path_valid, parse_nerv_source, ExecutorSourceConfig,
};

/// Outcome of one bootstrap resolution for a run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BootstrapOutcome {
    /// Nothing declared and nothing derivable: keep the boot-configured `/scripts`.
    Legacy,
    /// The bootstrap produced a clone: HOST path of its scripts directory, the clone
    /// root (the writable copy the stage works on, spec 12), the resolved source URL
    /// and ref name, and the clone HEAD commit (empty when the clone carries no
    /// readable `.git`).
    Scripts {
        scripts: PathBuf,
        root: PathBuf,
        url: String,
        git_ref: String,
        commit: String,
    },
}

/// How a repo gets cloned. Production uses [`GitCloner`] (argv, never a shell); tests
/// inject a fake so the production validation is never loosened to fit a local fixture.
pub trait RepoCloner: Send + Sync {
    fn clone_repo(&self, url: &str, git_ref: &str, dest: &Path) -> Result<(), String>;
}

/// `git clone --depth 1 --branch <ref> <url> <dest>` with a wall-clock timeout.
pub struct GitCloner {
    pub timeout: Duration,
}

impl Default for GitCloner {
    fn default() -> Self {
        Self {
            timeout: Duration::from_secs(300),
        }
    }
}

impl RepoCloner for GitCloner {
    fn clone_repo(&self, url: &str, git_ref: &str, dest: &Path) -> Result<(), String> {
        let mut cmd = std::process::Command::new("git");
        cmd.args([
            "clone", "--quiet", "--depth", "1", "--branch", git_ref, "--", url,
        ])
        .arg(dest)
        .env("GIT_TERMINAL_PROMPT", "0")
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::piped());
        let mut child = cmd
            .spawn()
            .map_err(|err| format!("cannot spawn git clone: {err}"))?;
        let deadline = std::time::Instant::now() + self.timeout;
        loop {
            match child
                .try_wait()
                .map_err(|err| format!("git clone: {err}"))?
            {
                Some(status) => {
                    if status.success() {
                        return Ok(());
                    }
                    let stderr = child
                        .wait_with_output()
                        .map(|out| String::from_utf8_lossy(&out.stderr).trim().to_string())
                        .unwrap_or_default();
                    return Err(format!("git clone exited {status}: {stderr}"));
                }
                None => {
                    if std::time::Instant::now() >= deadline {
                        let _ = child.kill();
                        let _ = child.wait();
                        return Err(format!("git clone timed out after {:?}", self.timeout));
                    }
                    std::thread::sleep(Duration::from_millis(50));
                }
            }
        }
    }
}

/// Extensions the runner dispatches, in its resolution order (`executor/runner.py`).
const COMMAND_EXTENSIONS: [&str; 6] = [".sh", ".bash", ".py", ".js", ".cjs", ".mjs"];

/// True when `command` resolves inside `scripts_dir` exactly like the runner resolves it:
/// `<command><ext>` for a known extension, or an executable extensionless file — always
/// staying inside the directory (a symlink escaping it does not count).
pub fn command_resolves(scripts_dir: &Path, command: &str) -> bool {
    let Ok(canonical_dir) = std::fs::canonicalize(scripts_dir) else {
        return false;
    };
    let inside = |path: &Path| {
        std::fs::canonicalize(path)
            .map(|real| real.parent() == Some(canonical_dir.as_path()))
            .unwrap_or(false)
    };
    for ext in COMMAND_EXTENSIONS {
        if inside(&scripts_dir.join(format!("{command}{ext}"))) {
            return true;
        }
    }
    let plain = scripts_dir.join(command);
    inside(&plain)
        && plain
            .metadata()
            .map(|meta| {
                #[cfg(unix)]
                {
                    use std::os::unix::fs::PermissionsExt;
                    meta.permissions().mode() & 0o111 != 0
                }
                #[cfg(not(unix))]
                {
                    !meta.is_dir()
                }
            })
            .unwrap_or(false)
}

/// Canonical boot-time resolution of the bootstrap directory, in precedence order:
/// explicit `--executor-bootstrap-dir` flag, then `HUB_EXECUTOR_BOOTSTRAP_DIR`, then
/// derived as `<db parent>/executor-bootstrap` (e.g. `--db /data/nervature.db` ->
/// `/data/executor-bootstrap`). Blank flag/env values count as absent. `None` only when
/// no path is derivable (empty db path, or a db path with no file name) — the named
/// refusal in [`ensure_executor_scripts`] stays for that case.
pub fn resolve_bootstrap_dir(flag: &str, env: Option<&str>, db: &Path) -> Option<PathBuf> {
    let flag = flag.trim();
    if !flag.is_empty() {
        return Some(PathBuf::from(flag));
    }
    if let Some(env) = env.map(str::trim).filter(|env| !env.is_empty()) {
        return Some(PathBuf::from(env));
    }
    if db.file_name().is_none() {
        return None;
    }
    match db.parent().filter(|parent| !parent.as_os_str().is_empty()) {
        Some(parent) => Some(parent.join("executor-bootstrap")),
        None => Some(PathBuf::from("executor-bootstrap")),
    }
}

/// Builds the `Scripts` outcome for a validated clone, reading its HEAD commit.
fn scripts_outcome(
    scripts: PathBuf,
    root: PathBuf,
    url: String,
    git_ref: String,
) -> BootstrapOutcome {
    BootstrapOutcome::Scripts {
        commit: clone_head_commit(&root),
        scripts,
        root,
        url,
        git_ref,
    }
}

/// HEAD commit of a clone, read with `git rev-parse` (argv, never a shell). Any failure
/// (fixture clones without `.git`, missing git) degrades to an empty commit — the
/// seeded artifact still carries kind/ref and never invents a hash.
fn clone_head_commit(dest: &Path) -> String {
    std::process::Command::new("git")
        .args(["-C", dest.to_str().unwrap_or_default(), "rev-parse", "HEAD"])
        .output()
        .ok()
        .filter(|output| output.status.success())
        .map(|output| String::from_utf8_lossy(&output.stdout).trim().to_string())
        .unwrap_or_default()
}

/// Resolve the executor scripts source for one run and make sure it is cloned.
///
/// `declared` is the manifest's `executor_source`; `persisted` is the hub's stored
/// manifest source for this pipeline (fallback). `bootstrap_dir` is the shared
/// hub/host cache directory. Returns the HOST scripts path, `Legacy` when there is
/// nothing to bootstrap, or a named error that aborts the run before any stage.
pub fn ensure_executor_scripts(
    declared: Option<&ExecutorSourceConfig>,
    persisted: Option<&NervSource>,
    stage_commands: &[String],
    bootstrap_dir: Option<&Path>,
    cloner: &dyn RepoCloner,
) -> Result<BootstrapOutcome, String> {
    let resolved = match resolve_source(declared, persisted)? {
        Some(resolved) => resolved,
        None => return Ok(BootstrapOutcome::Legacy),
    };
    let bootstrap_dir = bootstrap_dir
        .filter(|dir| !dir.as_os_str().is_empty())
        .ok_or_else(|| {
            "executor bootstrap: pipeline declares an executor source but no bootstrap \
             directory is available (set --executor-bootstrap-dir or \
             HUB_EXECUTOR_BOOTSTRAP_DIR, or a --db path to derive one from); refusing to \
             run stages without their commands"
                .to_string()
        })?;
    let ResolvedSource {
        url,
        git_ref,
        scripts_path,
    } = resolved;

    std::fs::create_dir_all(bootstrap_dir).map_err(|err| {
        format!(
            "executor bootstrap: cannot create {}: {err}",
            bootstrap_dir.display()
        )
    })?;
    let key = cache_key(&url, &git_ref);
    let dest = bootstrap_dir.join(&key);

    if dest.is_dir() {
        let scripts_dir = scripts_dir_in(&dest, &scripts_path, &url, &git_ref)?;
        check_commands(&scripts_dir, stage_commands, &url, &git_ref)?;
        return Ok(scripts_outcome(scripts_dir, dest, url, git_ref));
    }

    // Unique per clone attempt: pid distinguishes processes, the process-wide
    // counter distinguishes concurrent threads cloning the same source — a shared
    // staging dir would let one thread's cleanup delete the other's clone.
    static CLONE_ATTEMPT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let attempt = CLONE_ATTEMPT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let staging = bootstrap_dir.join(format!(".cloning-{key}-{}-{attempt}", std::process::id()));
    let _ = std::fs::remove_dir_all(&staging);
    let clone_result = cloner.clone_repo(&url, &git_ref, &staging);
    if let Err(err) = clone_result {
        let _ = std::fs::remove_dir_all(&staging);
        return Err(format!(
            "executor bootstrap: clone failed for {url}@{git_ref}: {err}"
        ));
    }
    if let Err(err) = scripts_dir_in(&staging, &scripts_path, &url, &git_ref)
        .and_then(|dir| check_commands(&dir, stage_commands, &url, &git_ref))
    {
        let _ = std::fs::remove_dir_all(&staging);
        return Err(err);
    }
    // Atomic publish: a concurrent run that won the rename keeps its clone. The
    // returned path is always under the cache destination, never the staging dir.
    match std::fs::rename(&staging, &dest) {
        Ok(()) => Ok(scripts_outcome(
            dest.join(&scripts_path),
            dest,
            url,
            git_ref,
        )),
        Err(_) if dest.is_dir() => {
            let _ = std::fs::remove_dir_all(&staging);
            let scripts_dir = scripts_dir_in(&dest, &scripts_path, &url, &git_ref)?;
            check_commands(&scripts_dir, stage_commands, &url, &git_ref)?;
            Ok(scripts_outcome(scripts_dir, dest, url, git_ref))
        }
        Err(err) => {
            let _ = std::fs::remove_dir_all(&staging);
            Err(format!(
                "executor bootstrap: cannot publish clone of {url}@{git_ref} into {}: {err}",
                dest.display()
            ))
        }
    }
}

struct ResolvedSource {
    url: String,
    git_ref: String,
    scripts_path: String,
}

/// Declared source wins; otherwise derive from the persisted manifest source. `None`
/// only when neither exists (legacy behaviour). A declared url without any ref is a
/// named error: cloning an unpinned ref would make the run non-deterministic.
fn resolve_source(
    declared: Option<&ExecutorSourceConfig>,
    persisted: Option<&NervSource>,
) -> Result<Option<ResolvedSource>, String> {
    if let Some(declared) = declared {
        let git_ref = declared
            .git_ref
            .as_deref()
            .map(str::trim)
            .filter(|r| !r.is_empty())
            .map(str::to_string)
            .or_else(|| {
                persisted
                    .and_then(|p| p.git_ref.trim().to_string().into())
                    .filter(|r: &String| !r.is_empty())
            })
            .ok_or_else(|| {
                format!(
                    "executor bootstrap: executor_source for {} declares no ref and no persisted source pins one",
                    declared.url
                )
            })?;
        return Ok(Some(ResolvedSource {
            url: declared.url.trim().to_string(),
            git_ref,
            scripts_path: declared.scripts_path_or_default().to_string(),
        }));
    }
    let Some(persisted) = persisted else {
        return Ok(None);
    };
    let Ok(spec) = parse_nerv_source(&persisted.source) else {
        return Ok(None);
    };
    let Some(url) = spec.github_logical_url() else {
        return Ok(None);
    };
    let git_ref = persisted.git_ref.trim().to_string();
    if git_ref.is_empty() || !executor_ref_valid(&git_ref) {
        return Ok(None);
    }
    Ok(Some(ResolvedSource {
        url,
        git_ref,
        scripts_path: crate::routes::EXECUTOR_SCRIPTS_PATH_DEFAULT.to_string(),
    }))
}

/// `<clone>/<scripts_path>` with the traversal rules re-checked at resolve time (the
/// manifest validation owns the shape; this owns the join) and the scripts directory
/// proven to exist inside the clone.
fn scripts_dir_in(
    clone_dir: &Path,
    scripts_path: &str,
    url: &str,
    git_ref: &str,
) -> Result<PathBuf, String> {
    if !executor_scripts_path_valid(scripts_path) {
        return Err(format!(
            "executor bootstrap: scripts_path {scripts_path:?} escapes the clone of {url}@{git_ref}"
        ));
    }
    let scripts_dir = clone_dir.join(scripts_path);
    if !scripts_dir.is_dir() {
        return Err(format!(
            "executor bootstrap: clone of {url}@{git_ref} has no scripts directory at {scripts_path} ({})",
            scripts_dir.display()
        ));
    }
    Ok(scripts_dir)
}

fn check_commands(
    scripts_dir: &Path,
    stage_commands: &[String],
    url: &str,
    git_ref: &str,
) -> Result<(), String> {
    let missing: Vec<&String> = stage_commands
        .iter()
        .filter(|command| !command_resolves(scripts_dir, command))
        .collect();
    if missing.is_empty() {
        return Ok(());
    }
    let names: Vec<&str> = missing.iter().map(|c| c.as_str()).collect();
    Err(format!(
        "executor bootstrap: clone of {url}@{git_ref} does not provide stage command(s) {} in {}",
        names.join(", "),
        scripts_dir.display()
    ))
}

fn cache_key(url: &str, git_ref: &str) -> String {
    let material = format!("{url}\0{git_ref}");
    crate::mesh::sha256_hex(material.as_bytes())[..32].to_string()
}
