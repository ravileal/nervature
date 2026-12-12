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
//! and lets `POST /run` fail with its own clear error. If the directory exists but cannot be read,
//! the menu fails closed (empty) and the error is logged without any secret.

use axum::extract::State;
use axum::routing::get;
use axum::{Json, Router};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::path::Path;

use crate::api::AppState;

/// Extensions the executor resolves to an interpreter, in the same order as `runner.py`.
const INTERPRETER_EXTENSIONS: [&str; 6] = [".sh", ".bash", ".py", ".js", ".cjs", ".mjs"];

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
    if dir.as_os_str().is_empty() || !dir.is_dir() {
        // No local view of the executor directory (container hub): serve what the config declares.
        return declared();
    }

    match available_scripts(dir) {
        Ok(names) => config
            .tray
            .items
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
/// a known interpreter extension contributes the stem, anything else contributes its file name.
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
                names.insert(file_name);
            }
        }
    }
    Ok(names)
}
