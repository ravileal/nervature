//! Tray launcher menu: `GET /tray/menu`.
//!
//! The hub owns the labels (`events.json` block `tray`); the desktop client only renders what
//! this route returns. The route is read-only and shares the fail-closed guard of `/nginx/*`:
//! without a configured mesh token, or with a wrong/absent `x-mesh-token`, it answers `401`
//! before the handler runs. The token is never read from the query, logged or echoed.
//!
//! Existence filter (builder ruling): only when the directory captured from `--executor-scripts`
//! exists in this process's filesystem is the declared list filtered against the scripts that
//! actually exist. A container hub cannot see the host directory, so it serves the declared items
//! and lets `POST /run` fail with its own clear error. Only `NotFound` is "absent": any other
//! metadata/read error fails closed (empty menu) and is logged without any secret, as does a path
//! that exists but is not a directory.

use axum::extract::State;
use axum::routing::get;
use axum::{Json, Router};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::io::ErrorKind;
use std::path::Path;

use crate::api::AppState;

/// Extensions the executor resolves to an interpreter, in the same order as `runner.py`.
///
/// `runner.py` owns the rule; the hub keeps its copy only because the executor is Python and the
/// hub is Rust. `tests/tray_api.rs` parses the executor file and fails if the two lists diverge.
pub const INTERPRETER_EXTENSIONS: [&str; 6] = [".sh", ".bash", ".py", ".js", ".cjs", ".mjs"];

/// One entry of the menu, exactly what the client renders and forwards to `POST /run`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct TrayMenuItem {
    pub command: String,
    pub label: String,
    pub timeout_ms: Option<u64>,
}

pub fn router() -> Router<AppState> {
    Router::new().route("/tray/menu", get(menu))
}

/// `GET /tray/menu` — the enabled menu after the local existence filter, `[]` otherwise.
///
/// Auth is a layer wired in [`crate::api::router`], not a check here: the response is only
/// reached with a configured and valid token.
pub async fn menu(State(state): State<AppState>) -> Json<Vec<TrayMenuItem>> {
    Json(menu_items(&state))
}

fn menu_items(state: &AppState) -> Vec<TrayMenuItem> {
    let config = match state.routes.read() {
        Ok(guard) => guard.clone(),
        Err(_) => {
            tracing::warn!("tray: routes lock poisoned; serving an empty menu");
            return Vec::new();
        }
    };
    let Some(config) = config else {
        return Vec::new();
    };
    if !config.tray.enabled {
        return Vec::new();
    }

    let declared = || {
        config
            .tray
            .items
            .iter()
            .map(|item| TrayMenuItem {
                command: item.command.clone(),
                label: item.label.clone(),
                timeout_ms: item.timeout_ms,
            })
            .collect()
    };

    let dir = state.executor_scripts.as_path();
    if dir.as_os_str().is_empty() {
        // No `--executor-scripts` at boot: no local view, serve what the config declares.
        return declared();
    }
    // Only `NotFound` means "this process cannot see the directory" (container hub). Any other
    // metadata error means the check itself failed: fail closed instead of serving an unfiltered
    // menu as if the directory were absent.
    match std::fs::metadata(dir) {
        Ok(metadata) if metadata.is_dir() => {}
        Ok(_) => {
            tracing::warn!(
                dir = %dir.display(),
                "tray: executor scripts path is not a directory; serving an empty menu"
            );
            return Vec::new();
        }
        Err(err) if err.kind() == ErrorKind::NotFound => return declared(),
        Err(err) => {
            tracing::warn!(
                error = %err,
                dir = %dir.display(),
                "tray: cannot stat the executor scripts directory; serving an empty menu"
            );
            return Vec::new();
        }
    }

    filter_items(dir, &config.tray.items, available_scripts(dir))
}

/// Maps the declared items to the menu, keeping declaration order and dropping every item whose
/// script is not in `scripts`. A read error fails closed: the menu is empty rather than the
/// unfiltered declaration. This function is the single decision point for that rule, and the
/// error is injectable so the EACCES branch is measured even when the test runs as root.
fn filter_items(
    dir: &Path,
    declared: &[crate::routes::TrayItem],
    scripts: std::io::Result<BTreeSet<String>>,
) -> Vec<TrayMenuItem> {
    match scripts {
        Ok(names) => declared
            .iter()
            .filter(|item| names.contains(&item.command))
            .map(|item| TrayMenuItem {
                command: item.command.clone(),
                label: item.label.clone(),
                timeout_ms: item.timeout_ms,
            })
            .collect(),
        Err(err) => {
            tracing::warn!(
                error = %err,
                dir = %dir.display(),
                "tray: cannot read the executor scripts directory; serving an empty menu"
            );
            Vec::new()
        }
    }
}

/// Names dispatchable by the executor from `dir`, following `runner.py`'s allowlist shape:
/// a known interpreter extension contributes the stem; on Linux anything else contributes its
/// file name only when the executable bit is set. Other targets accept the name by existence —
/// the executor remains the authority that refuses a non-executable file at run time.
///
/// Symlinks are followed while they resolve; a broken link is not a file and drops out. The menu
/// does not canonicalize targets: a symlink that resolves outside the directory may be listed and
/// the executor will refuse it, which keeps the route declarative and read-only.
fn available_scripts(dir: &Path) -> std::io::Result<BTreeSet<String>> {
    let mut names = BTreeSet::new();
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        let path = entry.path();
        if !path.is_file() {
            continue;
        }
        let file_name = entry.file_name().to_string_lossy().into_owned();
        let extension = path
            .extension()
            .and_then(|ext| ext.to_str())
            .map(|ext| format!(".{ext}"));
        match extension {
            Some(extension) if INTERPRETER_EXTENSIONS.contains(&extension.as_str()) => {
                if let Some(stem) = path.file_stem() {
                    names.insert(stem.to_string_lossy().into_owned());
                }
            }
            _ => {
                #[cfg(target_os = "linux")]
                {
                    use std::os::unix::fs::PermissionsExt;
                    let executable = std::fs::metadata(&path)?.permissions().mode() & 0o111 != 0;
                    if !executable {
                        continue;
                    }
                }
                names.insert(file_name);
            }
        }
    }
    Ok(names)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::routes::TrayItem;

    fn declared() -> Vec<TrayItem> {
        vec![
            TrayItem {
                command: "hello".to_string(),
                label: "Ping".to_string(),
                timeout_ms: Some(1500),
            },
            TrayItem {
                command: "ghost".to_string(),
                label: "Fantasma".to_string(),
                timeout_ms: None,
            },
        ]
    }

    /// The EACCES branch cannot be produced from an integration test when the process runs as
    /// root (root bypasses permission bits). This seam injects the exact `read_dir` error so the
    /// fail-closed mapping is measured deterministically on every host, root included.
    #[test]
    fn a_directory_read_error_serves_an_empty_menu() {
        let items = filter_items(
            Path::new("/executor/scripts"),
            &declared(),
            Err(std::io::Error::from(ErrorKind::PermissionDenied)),
        );
        assert!(
            items.is_empty(),
            "EACCES must fail closed instead of serving the declared items: {items:?}"
        );
    }

    #[test]
    fn only_scripts_present_on_disk_are_served_in_declaration_order() {
        let available: BTreeSet<String> = ["hello".to_string()].into_iter().collect();
        let items = filter_items(Path::new("/executor/scripts"), &declared(), Ok(available));
        assert_eq!(
            items,
            vec![TrayMenuItem {
                command: "hello".to_string(),
                label: "Ping".to_string(),
                timeout_ms: Some(1500),
            }],
            "the missing script must be omitted and the label/timeout preserved"
        );
    }
}
