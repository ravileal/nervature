//! Online reload of the `--config` file: `POST /config/reload`.
//!
//! The route re-reads the same path the hub booted with, validates it (including a dry-run of the
//! DB reconcile, which catches what `validate()` alone cannot), and applies the declarative
//! sections in place. The reload never prunes and never rewrites a section that did not change.
//!
//! Auth is the fail-closed layer of `/nginx/*` and `/nerv/*`: the route is wired with
//! [`crate::api::require_configured_token_layer`] in [`crate::api::router`], so a hub without a
//! configured mesh token answers `401` before any body extractor runs. The token is never read
//! from the query, never logged and never echoed.
//!
//! Partial failure semantics: a section that fails after the pre-flight is reported in `failed`
//! while the sections that already applied stay applied (same contract as `apply_text`). A
//! pre-flight failure is different: the manifest is invalid, nothing was mutated, and the handler
//! returns `400 invalid_config`.

use axum::extract::State;
use axum::http::StatusCode;
use axum::routing::post;
use axum::{Json, Router};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::path::Path;
use std::sync::Arc;

use crate::api::AppState;
use crate::mdns::{AddressBackend, MdnsManager};
use crate::provision;
use crate::routes::{EventsConfig, MdnsConfig};

/// Sections that only change on boot (`argv`/binary) and therefore can never be reloaded here.
const RESTART_SECTIONS: [&str; 3] = ["mesh", "token", "dashboard"];

/// Section-level outcome of one reload.
///
/// `applied`, `unchanged` and `failed` carry short section names (`db`, and later `mdns`,
/// `nginx`). The reserved name `config` in `failed` means the pre-flight rejected the manifest:
/// the handler turns that case into `400 invalid_config`; every other failure is a `200` with a
/// best-effort report.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReloadReport {
    pub applied: Vec<String>,
    pub unchanged: Vec<String>,
    pub failed: Vec<String>,
    pub requires_restart: Vec<String>,
}

impl ReloadReport {
    /// `true` when the manifest was rejected before any mutation (load/validate/dry-run).
    pub fn config_rejected(&self) -> bool {
        self.failed.len() == 1 && self.failed[0] == "config"
    }
}

/// Re-reads `state.config_path` and applies every section this build can hot-swap.
///
/// Serialized by `state.reload_lock`, held across the DB `.await`s: two reloads never interleave
/// and the dry-run+real apply pair is atomic from the caller's point of view.
pub async fn reload(state: &AppState) -> ReloadReport {
    reload_with(state, EventsConfig::load_with_document).await
}

/// Same as [`reload`] with the file loader injected: the loader returns exactly one snapshot
/// (parsed config + raw document) and every section decision uses that snapshot.
#[doc(hidden)]
pub async fn reload_with<F>(state: &AppState, load: F) -> ReloadReport
where
    F: FnOnce(&Path) -> anyhow::Result<(EventsConfig, Value)>,
{
    let _reload = state.reload_lock.lock().await;
    let mut report = ReloadReport::default();

    // One read for the whole reload: the parsed sections and the `nginx` presence come from the
    // same bytes, so a concurrent write cannot make the decision disagree with the loaded block.
    let (config, document) = match load(&state.config_path) {
        Ok(snapshot) => snapshot,
        Err(_) => {
            report.failed.push("config".to_string());
            return report;
        }
    };
    if config.validate().is_err() {
        report.failed.push("config".to_string());
        return report;
    }

    // A plugin-only file (mdns/nginx) declares no topology: provisioning it would be a no-op, so
    // it is reported as unchanged instead of touching the DB.
    let mut db_apply_failed = false;
    if config.has_declarative_section() {
        // Dry-run first: `validate()` does not catch duplicate activity slugs nor outputs that
        // only fail against the DB, and the real apply would already have created topics.
        if provision::aplicar(&state.pool, &config, true, false)
            .await
            .is_err()
        {
            report.failed.push("config".to_string());
            return report;
        }
        match provision::aplicar(&state.pool, &config, false, false).await {
            Ok(summary) => {
                if summary.mudou() {
                    report.applied.push("db".to_string());
                } else {
                    report.unchanged.push("db".to_string());
                }
                // After the DB is committed: wake the subscriber cache on its next tick.
                state.sinalizar_recarga();
            }
            Err(_) => {
                report.failed.push("db".to_string());
                db_apply_failed = true;
            }
        }
    } else {
        report.unchanged.push("db".to_string());
    }

    // Ephemeral lives in memory as well as in the DB: `provision::aplicar` only reconciles rows,
    // so a service added by the file would have no gate and a removed one would stay active.
    // Reconcile runs after the apply (the manager upserts the same rows with its runtime state)
    // and a failure is reported on the same `db` section, exactly once.
    //
    // A failed apply skips the reconcile: the DB is the source of truth and half-applied, so
    // touching the runtime would mutate state behind a `failed` section (and the disabled count
    // would wrongly promote `db` to `applied`).
    if !db_apply_failed {
        if let Some(ephemeral) = state.ephemeral.as_ref() {
            match ephemeral
                .reconcile_replacing(&config.ephemeral_services)
                .await
            {
                Ok(disabled) if disabled > 0 => {
                    // Services left the file: the in-memory/DB state changed even when the file
                    // declared no topology at all, so `db` is an applied section.
                    report.unchanged.retain(|item| item != "db");
                    if !report.applied.iter().any(|item| item == "db") {
                        report.applied.push("db".to_string());
                    }
                }
                Ok(_) => {}
                Err(err) => {
                    tracing::warn!(error = %err, "ephemeral reconcile on config reload failed");
                    mark_failed(&mut report, "db");
                }
            }
        }
    }

    // --- mdns: create/withdraw the managed manager and reconcile the A records in place.
    let previous_mdns = state
        .mdns_config
        .read()
        .map(|config| config.clone())
        .unwrap_or_default();
    let has_manager = state
        .mdns
        .read()
        .map(|slot| slot.is_some())
        .unwrap_or(false);
    // A failed handback leaves the legacy publisher down while the file already says off:
    // the next reload must retry it even when the block value did not change.
    let legacy_pending = !config.mdns.enabled
        && state
            .legacy_mdns
            .read()
            .ok()
            .and_then(|slot| slot.clone())
            .map(|legacy| legacy.manager.state() != crate::mdns::State::Active)
            .unwrap_or(false);
    if previous_mdns != config.mdns || has_manager != config.mdns.enabled || legacy_pending {
        if apply_mdns_block(state, &config.mdns) {
            report.applied.push("mdns".to_string());
        } else {
            report.failed.push("mdns".to_string());
        }
    } else {
        report.unchanged.push("mdns".to_string());
    }

    report.requires_restart = RESTART_SECTIONS
        .iter()
        .map(|section| section.to_string())
        .collect();
    // --- nginx: reaplica **somente quando o bloco mudou** em relação à cópia do runtime. O bloco
    // mora no runtime, não no `state.routes`; um reload de mDNS não pode derrubar o container.
    // A presença vem do mesmo snapshot carregado acima (sem segunda leitura do arquivo).
    if let Some(runtime) = state.nginx.as_ref() {
        if document.get("nginx").is_none() || runtime.requires_restart_for(&config.nginx) {
            // Bloco removido, `mode`/`render.stack`/`host_mode`: o runtime do boot não pode
            // assumir outro dono sem restart.
            report.requires_restart.push("nginx".to_string());
        } else {
            match runtime.apply_if_changed(&config.nginx).await {
                Ok(true) => report.applied.push("nginx".to_string()),
                Ok(false) => report.unchanged.push("nginx".to_string()),
                Err(err) => {
                    tracing::warn!(error = %err, "nginx apply on config reload failed");
                    report.failed.push("nginx".to_string());
                }
            }
        }
    }
    // --- routes: the final swap. Every section above used the parsed snapshot; later requests
    // read this slot (`/nerv/*` allowlist, `/ingest` routing). A section that failed does not undo
    // the swap: the file stays the source of truth and `failed` names what did not apply.
    let changed = state
        .routes
        .read()
        .ok()
        .and_then(|guard| guard.clone())
        .map(|current| {
            serde_json::to_value(current.as_ref()).ok() != serde_json::to_value(&config).ok()
        })
        .unwrap_or(true);
    match state.routes.write() {
        Ok(mut slot) => {
            *slot = Some(Arc::new(config));
            if changed {
                report.applied.push("routes".to_string());
            } else {
                report.unchanged.push("routes".to_string());
            }
        }
        Err(_) => report.failed.push("routes".to_string()),
    }
    report
}

/// Applies `cfg` as the runtime `mdns` block and records it in `AppState.mdns_config` only on
/// success. Single owner of the "apply, then expose to `/mdns/address`" pair, shared by the
/// local reload and the mesh owner path.
pub(crate) fn apply_mdns_block(state: &AppState, cfg: &MdnsConfig) -> bool {
    let previous = state
        .mdns_config
        .read()
        .map(|config| config.clone())
        .unwrap_or_default();
    if !apply_mdns(state, cfg, &previous) {
        return false;
    }
    // The route `/mdns/address` reads the domain from this slot: keep it in sync.
    if let Ok(mut slot) = state.mdns_config.write() {
        *slot = cfg.clone();
    }
    true
}

/// Moves `section` to `failed` without listing it twice (it may already be in `applied`).
fn mark_failed(report: &mut ReloadReport, section: &str) {
    report.applied.retain(|item| item != section);
    report.unchanged.retain(|item| item != section);
    if !report.failed.iter().any(|item| item == section) {
        report.failed.push(section.to_string());
    }
}

/// Applies the `mdns` block. Returns `false` when the section failed (already logged).
///
/// Ownership is a single decision: while `enabled`, the managed manager owns the records (the
/// legacy flags are withdrawn the first time it takes over); when `enabled` turns off, the
/// managed manager is withdrawn and the legacy publisher captured at boot resumes, if any.
///
/// `previous` is the last block that was successfully applied (the runtime copy that feeds
/// `/mdns/address`). A transient reconcile failure republishes it before falling back to the
/// legacy publisher: a failed reload must not leave every name offline until the next one.
///
/// Callers that only have the desired block use [`apply_mdns_block`], which reads `previous`
/// from the runtime slot and records the new block on success.
pub(crate) fn apply_mdns(state: &AppState, cfg: &MdnsConfig, previous: &MdnsConfig) -> bool {
    let legacy = state.legacy_mdns.read().ok().and_then(|slot| slot.clone());

    if !cfg.enabled {
        let managed = state.mdns.write().ok().and_then(|mut slot| slot.take());
        if let Some(managed) = managed {
            managed.withdraw();
        }
        // Runs even when the slot was already empty: a failed handback left the legacy
        // publisher down, and this retry is what makes the next reload recover it.
        if let Some(legacy) = &legacy {
            if let Err(err) = resume_legacy(legacy) {
                tracing::warn!(
                    backend = legacy.kind.as_str(),
                    name = %legacy.name,
                    error = err.message(),
                    "mdns legacy handback failed"
                );
                return false;
            }
        }
        return true;
    }

    let current = state.mdns.read().ok().and_then(|slot| slot.clone());
    let (manager, created) = match current {
        Some(manager) => (manager, false),
        None => {
            if let Some(legacy) = &legacy {
                legacy.manager.withdraw();
            }
            let manager =
                std::sync::Arc::new(MdnsManager::with_backend(Box::new(AddressBackend::new())));
            (manager, true)
        }
    };

    if let Err(err) = manager.reconcile_addresses(cfg) {
        tracing::warn!(error = err.message(), "mdns reconcile on reload failed");
        // Transient failure: the backend already dropped the partial publishers and the manager
        // is terminal `Failed`. Reset and republish the last valid block in place, so names stay
        // resolvable while the section is reported as failed.
        if previous.enabled {
            match manager.restore_after_failure(previous) {
                Ok(()) => {
                    if created {
                        if let Ok(mut slot) = state.mdns.write() {
                            *slot = Some(manager.clone());
                        }
                    }
                    return false;
                }
                Err(rollback) => {
                    tracing::warn!(
                        error = rollback.message(),
                        "mdns rollback to the last valid state failed"
                    );
                }
            }
        }
        // Not restored: drop the failed manager so the next reload retries with a clean one.
        if let Ok(mut slot) = state.mdns.write() {
            let _ = slot.take();
        }
        // Worst case, hand mDNS back to the legacy publisher instead of leaving the host
        // with no publisher at all (the section is still reported as failed).
        if let Some(legacy) = &legacy {
            if let Err(rollback) = resume_legacy(legacy) {
                tracing::warn!(
                    backend = legacy.kind.as_str(),
                    name = %legacy.name,
                    error = rollback.message(),
                    "mdns legacy rollback failed"
                );
            }
        }
        return false;
    }

    if created {
        if let Ok(mut slot) = state.mdns.write() {
            *slot = Some(manager);
        }
    }
    true
}

/// Reanuncia o publisher legado. No-op quando ele já está `Active`; um `Failed` de tentativa
/// anterior é resetado antes (o cleanup já aconteceu) para o retry ser possível.
fn resume_legacy(legacy: &crate::mdns::LegacyMdns) -> Result<(), crate::mdns::MdnsError> {
    if legacy.manager.state() == crate::mdns::State::Active {
        return Ok(());
    }
    legacy.manager.reset_after_failure();
    legacy.manager.announce(&legacy.name, legacy.port)
}

/// Handler of `POST /config/reload` (empty body).
pub async fn route(State(state): State<AppState>) -> (StatusCode, Json<Value>) {
    let report = reload(&state).await;
    if report.config_rejected() {
        let mut body = serde_json::to_value(&report).unwrap_or_else(|_| json!({}));
        body["error"] = json!("invalid_config");
        return (StatusCode::BAD_REQUEST, Json(body));
    }
    (
        StatusCode::OK,
        Json(serde_json::to_value(report).unwrap_or_else(|_| json!({}))),
    )
}

/// Routes of the reload surface; the caller attaches the fail-closed auth layer.
pub fn router() -> Router<AppState> {
    Router::new().route("/config/reload", post(route))
}
