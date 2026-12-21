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

impl BootstrapOutcome {
    /// The immutable SHA-keyed clone root to copy a per-run workspace from
    /// (see `run_workspace::RunWorkspace::prepare`). `None` for the legacy
    /// outcome, where nothing was cloned. This only exposes the cached
    /// clone the cache semantics already produced; it changes nothing
    /// about how the clone is resolved or stored.
    pub fn source_root(&self) -> Option<PathBuf> {
        match self {
            BootstrapOutcome::Legacy => None,
            BootstrapOutcome::Scripts { root, .. } => Some(root.clone()),
        }
    }
}

/// How a repo gets cloned. Production uses [`GitCloner`] (argv, never a shell); tests
/// inject a fake so the production validation is never loosened to fit a local fixture.
pub trait RepoCloner: Send + Sync {
    /// Clone `url` into `dest`, checked out exactly at `resolved_sha` (the
    /// commit `git_ref` resolved to via [`RepoCloner::resolve_ref`]).
    fn clone_repo(
        &self,
        url: &str,
        git_ref: &str,
        resolved_sha: &str,
        dest: &Path,
    ) -> Result<(), String>;
    /// Resolve `git_ref` to the commit SHA it currently points at. A full
    /// 40-hex SHA resolves to itself; a mutable branch/tag name is resolved
    /// against the remote on every call, so an advanced ref is never served
    /// from a stale cache entry keyed by the ref name.
    fn resolve_ref(&self, url: &str, git_ref: &str) -> Result<String, String>;
}

/// Timeout for `git ls-remote`: a single round trip against a public remote,
/// far below the 300s clone timeout — a hung resolve must fail the run by
/// name quickly instead of stalling it like a clone would.
const RESOLVE_TIMEOUT: Duration = Duration::from_secs(30);

/// Run one git argv (never a shell) under a wall-clock timeout, returning
/// trimmed stdout. Error strings keep the historical `git <label>` naming
/// (`cannot spawn git clone:`, `git clone exited`, `git clone timed out`)
/// that callers and tests already match on.
fn run_git_timed(
    cmd: &mut std::process::Command,
    label: &str,
    timeout: Duration,
) -> Result<String, String> {
    cmd.env("GIT_TERMINAL_PROMPT", "0")
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped());
    let mut child = cmd
        .spawn()
        .map_err(|err| format!("cannot spawn git {label}: {err}"))?;
    let deadline = std::time::Instant::now() + timeout;
    loop {
        match child
            .try_wait()
            .map_err(|err| format!("git {label}: {err}"))?
        {
            Some(_) => {
                let output = child
                    .wait_with_output()
                    .map_err(|err| format!("git {label}: {err}"))?;
                if output.status.success() {
                    return Ok(String::from_utf8_lossy(&output.stdout).trim().to_string());
                }
                let stderr = String::from_utf8_lossy(&output.stderr).trim().to_string();
                return Err(format!("git {label} exited {}: {stderr}", output.status));
            }
            None => {
                if std::time::Instant::now() >= deadline {
                    let _ = child.kill();
                    let _ = child.wait();
                    return Err(format!("git {label} timed out after {timeout:?}"));
                }
                std::thread::sleep(Duration::from_millis(50));
            }
        }
    }
}

/// `git clone --depth 1 [--branch <ref>] <url> <dest>`, then fetch + checkout
/// of the resolved SHA, with wall-clock timeouts.
pub struct GitCloner {
    pub timeout: Duration,
    pub resolve_timeout: Duration,
}

impl Default for GitCloner {
    fn default() -> Self {
        Self {
            timeout: Duration::from_secs(300),
            resolve_timeout: RESOLVE_TIMEOUT,
        }
    }
}

impl RepoCloner for GitCloner {
    fn clone_repo(
        &self,
        url: &str,
        git_ref: &str,
        resolved_sha: &str,
        dest: &Path,
    ) -> Result<(), String> {
        let mut cmd = std::process::Command::new("git");
        cmd.args(["clone", "--quiet", "--depth", "1"]);
        // --branch cannot name a full SHA (git: "Remote branch <sha> not
        // found"), and HEAD needs no branch either; the fetch below pulls
        // the exact resolved commit in both cases.
        if !is_full_sha(git_ref) && git_ref != "HEAD" {
            cmd.args(["--branch", git_ref]);
        }
        cmd.args(["--", url]).arg(dest);
        run_git_timed(&mut cmd, "clone", self.timeout)?;

        // The shallow clone tip can lag the resolution (the ref moved
        // between ls-remote and clone), and an ancestor SHA is not present
        // in a depth-1 clone at all — fetch the exact commit, then check
        // it out and verify HEAD is that commit and nothing else.
        let dest_str = dest.to_str().unwrap_or_default();
        let mut fetch = std::process::Command::new("git");
        fetch.args([
            "-C",
            dest_str,
            "fetch",
            "--quiet",
            "--depth",
            "1",
            "origin",
            resolved_sha,
        ]);
        run_git_timed(&mut fetch, "fetch", self.timeout)?;
        let mut checkout = std::process::Command::new("git");
        checkout.args(["-C", dest_str, "checkout", "--quiet", "FETCH_HEAD"]);
        run_git_timed(&mut checkout, "checkout", self.timeout)?;
        let mut rev_parse = std::process::Command::new("git");
        rev_parse.args(["-C", dest_str, "rev-parse", "HEAD"]);
        let head = run_git_timed(&mut rev_parse, "rev-parse", self.timeout)?;
        if !head.eq_ignore_ascii_case(resolved_sha) {
            return Err(format!(
                "git clone checked out {head} instead of resolved {resolved_sha} for {url}@{git_ref}"
            ));
        }
        Ok(())
    }

    fn resolve_ref(&self, url: &str, git_ref: &str) -> Result<String, String> {
        if is_full_sha(git_ref) {
            return Ok(git_ref.to_ascii_lowercase());
        }
        let mut cmd = std::process::Command::new("git");
        cmd.args(["ls-remote", "--", url])
            .arg(format!("refs/heads/{git_ref}"))
            .arg(format!("refs/tags/{git_ref}"))
            .arg(format!("refs/tags/{git_ref}^{{}}"))
            .arg("HEAD")
            // Verbatim last: also matches a ref already spelled in full
            // (`refs/heads/develop`); parsing below keys on the full
            // refname the remote answers with, so duplicates are harmless.
            .arg(git_ref);
        let out = run_git_timed(&mut cmd, "ls-remote", self.resolve_timeout)?;
        let (mut heads, mut peeled, mut tags, mut head) = (None, None, None, None);
        for line in out.lines() {
            let mut parts = line.split_whitespace();
            let (Some(sha), Some(name)) = (parts.next(), parts.next()) else {
                continue;
            };
            if name == format!("refs/heads/{git_ref}") {
                heads = Some(sha.to_string());
            } else if name == format!("refs/tags/{git_ref}^{{}}") {
                peeled = Some(sha.to_string());
            } else if name == format!("refs/tags/{git_ref}") {
                tags = Some(sha.to_string());
            } else if name == "HEAD" {
                head = Some(sha.to_string());
            }
        }
        // Branch wins over a same-named tag; an annotated tag resolves to
        // its peeled commit (`^{}`), never the tag object. `HEAD` as a ref
        // name resolves to the remote's default-branch tip.
        let chosen = heads
            .or(peeled)
            .or(tags)
            .or_else(|| if git_ref == "HEAD" { head } else { None });
        chosen.ok_or_else(|| format!("git ls-remote found no ref {git_ref} at {url}"))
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
///
/// When `pinned_commit` is `Some`, the run is pinned: the ref is NOT re-resolved and the
/// clone/checkout must be exactly that commit; HEAD divergence fails with
/// `pinned_commit_mismatch`. When `None`, the ref is resolved to its current commit SHA on
/// every call and the cache destination is keyed by that SHA (never by the ref name).
pub fn ensure_executor_scripts(
    declared: Option<&ExecutorSourceConfig>,
    persisted: Option<&NervSource>,
    stage_commands: &[String],
    bootstrap_dir: Option<&Path>,
    cloner: &dyn RepoCloner,
    pinned_commit: Option<&str>,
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
    let pinned = pinned_commit
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| s.to_ascii_lowercase());
    let resolved_sha = match pinned.as_deref() {
        Some(commit) => {
            if !is_full_sha(commit) {
                return Err(format!(
                    "{}: invalid pinned commit {:?}",
                    crate::pipeline_queue::ERR_INVALID_COMMIT,
                    commit
                ));
            }
            commit.to_string()
        }
        None => cloner
            .resolve_ref(&url, &git_ref)
            .map_err(|err| format!("executor bootstrap: clone failed for {url}@{git_ref}: {err}"))?,
    };
    let key = cache_key(&url, &resolved_sha);
    let dest = bootstrap_dir.join(&key);

    if dest.is_dir() {
        let head = clone_head_commit(&dest);
        if let Some(expected) = pinned.as_deref() {
            if !head.eq_ignore_ascii_case(expected) {
                return Err(format!(
                    "{}: cached clone HEAD {} != pinned {} for {}@{}",
                    crate::pipeline_queue::ERR_PINNED_COMMIT_MISMATCH,
                    head,
                    expected,
                    url,
                    git_ref
                ));
            }
        }
        let scripts_dir = scripts_dir_in(&dest, &scripts_path, &url, &git_ref)?;
        check_commands(&scripts_dir, stage_commands, &url, &git_ref)?;
        return Ok(BootstrapOutcome::Scripts {
            commit: if head.is_empty() { resolved_sha.clone() } else { head },
            scripts: scripts_dir,
            root: dest,
            url,
            git_ref,
        });
    }

    // Unique per clone attempt: pid distinguishes processes, the process-wide
    // counter distinguishes concurrent threads cloning the same source — a shared
    // staging dir would let one thread's cleanup delete the other's clone.
    static CLONE_ATTEMPT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let attempt = CLONE_ATTEMPT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let staging = bootstrap_dir.join(format!(".cloning-{key}-{}-{attempt}", std::process::id()));
    let _ = std::fs::remove_dir_all(&staging);
    let clone_result = cloner.clone_repo(&url, &git_ref, &resolved_sha, &staging);
    if let Err(err) = clone_result {
        let _ = std::fs::remove_dir_all(&staging);
        let msg = format!(
            "executor bootstrap: clone failed for {url}@{git_ref}: {err}"
        );
        if pinned.is_some() && err.to_ascii_lowercase().contains("instead of resolved") {
            return Err(format!("{}: {msg}", crate::pipeline_queue::ERR_PINNED_COMMIT_MISMATCH));
        }
        return Err(msg);
    }
    let head = clone_head_commit(&staging);
    if let Some(expected) = pinned.as_deref() {
        if !head.eq_ignore_ascii_case(expected) {
            let _ = std::fs::remove_dir_all(&staging);
            return Err(format!(
                "{}: clone HEAD {} != pinned {} for {}@{}",
                crate::pipeline_queue::ERR_PINNED_COMMIT_MISMATCH,
                head,
                expected,
                url,
                git_ref
            ));
        }
    }
    if let Err(err) = scripts_dir_in(&staging, &scripts_path, &url, &git_ref)
        .and_then(|dir| check_commands(&dir, stage_commands, &url, &git_ref))
    {
        let _ = std::fs::remove_dir_all(&staging);
        return Err(err);
    }
    // Atomic publish: a concurrent run that won the rename keeps its clone. The
    // returned path is always under the cache destination, never the staging dir.
    let publish = |dest: PathBuf| -> Result<BootstrapOutcome, String> {
        let scripts_dir = scripts_dir_in(&dest, &scripts_path, &url, &git_ref)?;
        check_commands(&scripts_dir, stage_commands, &url, &git_ref)?;
        let head = clone_head_commit(&dest);
        if let Some(expected) = pinned.as_deref() {
            if !head.eq_ignore_ascii_case(expected) {
                return Err(format!(
                    "{}: clone HEAD {} != pinned {} for {}@{}",
                    crate::pipeline_queue::ERR_PINNED_COMMIT_MISMATCH,
                    head,
                    expected,
                    url,
                    git_ref
                ));
            }
        }
        Ok(BootstrapOutcome::Scripts {
            commit: if head.is_empty() { resolved_sha.clone() } else { head },
            scripts: scripts_dir,
            root: dest,
            url: url.clone(),
            git_ref: git_ref.clone(),
        })
    };
    match std::fs::rename(&staging, &dest) {
        Ok(()) => publish(dest),
        Err(_) if dest.is_dir() => {
            let _ = std::fs::remove_dir_all(&staging);
            publish(dest)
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

/// True iff `value` is a full commit SHA (40 or 64 hex) — immutable by construction
/// (a branch/tag name, however tag-like, can move and must be re-resolved per run).
pub fn is_full_sha(value: &str) -> bool {
    matches!(value.len(), 40 | 64) && value.chars().all(|c| c.is_ascii_hexdigit())
}

fn cache_key(url: &str, git_ref: &str) -> String {
    let material = format!("{url}\0{git_ref}");
    crate::mesh::sha256_hex(material.as_bytes())[..32].to_string()
}
