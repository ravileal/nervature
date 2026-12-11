//! Plugin Nginx: rotas `/nginx/*` (`status`, `plan`, `apply`) com token fail closed.
//!
//! O plugin é o dono único das decisões de Nginx: a config versionada (`EventsConfig.nginx`,
//! T1) diz o modo/instâncias/inputs de render, o [`DockerControl`](crate::docker_plugin::DockerControl)
//! (T2) executa o lifecycle no host e este módulo expõe o contrato HTTP consumido pelo
//! `nrv nginx` (T5). O render é injetado via [`ConfRenderer`] para o T6 plugar o render
//! determinístico sem relocar a decisão.
//!
//! Regra de segurança: **token obrigatório e fail closed**. Sem `mesh.token` configurado as
//! rotas respondem `401` (diferente do legado mesh, que fica aberto); o token nunca é aceito em
//! query e nunca aparece em log/stdout.

use std::sync::{Arc, Mutex};

use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::routing::{get, post};
use axum::{Json, Router};
use chrono::Utc;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::api::AppState;
use crate::docker_plugin::{DockerControl, DockerError};
use crate::routes::{NginxConfig, NginxMode};

/// Header do token da mesh: única credencial aceita por `/nginx/*`.
const MESH_TOKEN_HEADER: &str = "x-mesh-token";

/// Render determinístico do conf a partir dos inputs do schema (T6 liga a implementação real).
///
/// O plugin não lê `.env` do stack: o renderer recebe exatamente o bloco `nginx.render`.
pub trait ConfRenderer: Send + Sync {
    fn render(&self, config: &NginxConfig) -> Result<String, String>;
}

/// Default até o T6: recusa com erro claro em vez de renderizar com valores implícitos.
#[derive(Debug, Clone, Copy, Default)]
pub struct UnavailableRenderer;

impl ConfRenderer for UnavailableRenderer {
    fn render(&self, _config: &NginxConfig) -> Result<String, String> {
        Err("render is not wired yet (ConfRenderer not provided)".to_string())
    }
}

/// Último `apply` bem-sucedido, exposto em `GET /nginx/status`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct LastApply {
    pub instance: String,
    pub hash: String,
    pub at: String,
}

/// Estado do plugin no processo: config versionada + backend + gate + último apply.
pub struct NginxRuntime {
    config: NginxConfig,
    backend: Arc<dyn DockerControl>,
    host_mode: bool,
    renderer: Arc<dyn ConfRenderer>,
    last_apply: Mutex<Option<LastApply>>,
}

impl NginxRuntime {
    pub fn new(
        config: NginxConfig,
        backend: Arc<dyn DockerControl>,
        host_mode: bool,
        renderer: Arc<dyn ConfRenderer>,
    ) -> Self {
        Self {
            config,
            backend,
            host_mode,
            renderer,
            last_apply: Mutex::new(None),
        }
    }

    pub fn config(&self) -> &NginxConfig {
        &self.config
    }

    /// `true` somente quando o gate host-only ligou o backend Docker real.
    pub fn host_mode(&self) -> bool {
        self.host_mode
    }

    fn record_apply(&self, instance: &str, hash: &str) {
        let mut guard = match self.last_apply.lock() {
            Ok(guard) => guard,
            // Um panic de outro handler não pode derrubar o status: recupera o valor.
            Err(poisoned) => poisoned.into_inner(),
        };
        *guard = Some(LastApply {
            instance: instance.to_string(),
            hash: hash.to_string(),
            at: Utc::now().to_rfc3339(),
        });
    }

    fn last_apply(&self) -> Option<LastApply> {
        match self.last_apply.lock() {
            Ok(guard) => guard.clone(),
            Err(poisoned) => poisoned.into_inner().clone(),
        }
    }
}

/// Router das rotas `/nginx/*` (mesmo `AppState` do resto da API).
pub fn router() -> Router<AppState> {
    Router::new()
        .route("/nginx/status", get(nginx_status))
        .route("/nginx/plan", post(nginx_plan))
        .route("/nginx/apply", post(nginx_apply))
}

/// Corpo aceito por `plan`/`apply`. `peer` é do modo `remote-nerv` (T4): aqui ele só trafega,
/// sem ser usado, para o CLI (T5) já falar o shape final.
#[derive(Debug, Default, Deserialize)]
struct NginxActionRequest {
    /// Alvo do modo `remote-nerv` (T4); aqui o T3 só aceita o shape final do corpo.
    #[serde(default)]
    #[allow(dead_code)]
    peer: Option<String>,
}

fn unauthorized(message: &str) -> (StatusCode, Json<Value>) {
    (StatusCode::UNAUTHORIZED, Json(json!({ "error": message })))
}

fn error(status: StatusCode, message: impl std::fmt::Display) -> (StatusCode, Json<Value>) {
    (status, Json(json!({ "error": message.to_string() })))
}

/// Guard fail closed: token configurado **e** header válido, senão `401`.
///
/// Nunca lê query: `?token=` não autentica (o token não vaza em URL/log).
fn nginx_guard(state: &AppState, headers: &HeaderMap) -> Result<(), (StatusCode, Json<Value>)> {
    let Some(expected) = state
        .mesh
        .token
        .as_deref()
        .map(str::trim)
        .filter(|token| !token.is_empty())
    else {
        return Err(unauthorized(
            "nginx: mesh token is not configured; /nginx/* stays closed",
        ));
    };
    let provided = headers
        .get(MESH_TOKEN_HEADER)
        .and_then(|value| value.to_str().ok())
        .unwrap_or("");
    if provided == expected {
        Ok(())
    } else {
        Err(unauthorized("nginx: invalid or missing mesh token"))
    }
}

fn mode_wire(mode: NginxMode) -> &'static str {
    match mode {
        NginxMode::HostDocker => "host-docker",
        NginxMode::Container => "container",
        NginxMode::RemoteNerv => "remote-nerv",
    }
}

async fn current_hash(path: &str) -> Option<String> {
    let bytes = tokio::fs::read(path).await.ok()?;
    Some(crate::mesh::sha256_hex(&bytes))
}

async fn nginx_status(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> (StatusCode, Json<Value>) {
    if let Err(err) = nginx_guard(&state, &headers) {
        return err;
    }
    let Some(runtime) = state.nginx.as_ref() else {
        return error(
            StatusCode::SERVICE_UNAVAILABLE,
            "nginx: plugin is not configured in this process",
        );
    };

    let mut instances = Vec::with_capacity(runtime.config().instances.len());
    for instance in &runtime.config().instances {
        instances.push(json!({
            "name": instance.name,
            "hash": current_hash(&instance.config_path).await,
            // Sonda HTTP pós-recreate entra no T6; até lá não inventa health.
            "health": Value::Null,
        }));
    }

    (
        StatusCode::OK,
        Json(json!({
            "mode": mode_wire(runtime.config().mode),
            "host_mode": runtime.host_mode(),
            "instances": instances,
            "last_apply": runtime.last_apply(),
        })),
    )
}

/// Diff posicional de linhas (preview de plano, não patch aplicável): mostra até 40 linhas
/// alteradas para o operador decidir antes do `apply`.
fn diff_text(current: &str, desired: &str) -> String {
    if current == desired {
        return String::new();
    }
    let current_lines: Vec<&str> = current.lines().collect();
    let desired_lines: Vec<&str> = desired.lines().collect();
    let mut out = Vec::new();
    let mut changed = 0usize;
    for index in 0..current_lines.len().max(desired_lines.len()) {
        let old = current_lines.get(index).copied().unwrap_or("");
        let new = desired_lines.get(index).copied().unwrap_or("");
        if old == new {
            continue;
        }
        out.push(format!("- {old}"));
        out.push(format!("+ {new}"));
        changed += 1;
        if changed >= 40 {
            out.push("... (truncated)".to_string());
            break;
        }
    }
    out.join("\n")
}

async fn nginx_plan(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(_request): Json<NginxActionRequest>,
) -> (StatusCode, Json<Value>) {
    if let Err(err) = nginx_guard(&state, &headers) {
        return err;
    }
    let Some(runtime) = state.nginx.as_ref() else {
        return error(
            StatusCode::SERVICE_UNAVAILABLE,
            "nginx: plugin is not configured in this process",
        );
    };
    let config = runtime.config();

    // Compatibility mode: setup.sh owns the conf, nothing to render or write here.
    if config.mode != NginxMode::HostDocker {
        return (
            StatusCode::OK,
            Json(json!({ "changed": false, "diff": "" })),
        );
    }

    let desired = match runtime.renderer.render(config) {
        Ok(rendered) => rendered,
        Err(err) => {
            return error(
                StatusCode::SERVICE_UNAVAILABLE,
                format!("nginx: render unavailable: {err}"),
            )
        }
    };

    let mut changed = false;
    let mut diff = Vec::new();
    for instance in &config.instances {
        let current = tokio::fs::read_to_string(&instance.config_path)
            .await
            .unwrap_or_default();
        let instance_diff = diff_text(&current, &desired);
        if !instance_diff.is_empty() {
            changed = true;
            diff.push(format!("[{}]\n{}", instance.name, instance_diff));
        }
    }

    (
        StatusCode::OK,
        Json(json!({
            "changed": changed,
            "diff": diff.join("\n"),
        })),
    )
}

/// Erro do Docker plugin -> status HTTP estável para o CLI.
fn docker_status(err: &DockerError) -> StatusCode {
    match err {
        DockerError::Disabled => StatusCode::SERVICE_UNAVAILABLE,
        DockerError::PathNotAllowed(_) => StatusCode::BAD_REQUEST,
        DockerError::NotFound { .. } => StatusCode::NOT_FOUND,
        DockerError::ConfigTest(_) => StatusCode::UNPROCESSABLE_ENTITY,
        DockerError::Write(_)
        | DockerError::Recreate(_)
        | DockerError::Inspect(_)
        | DockerError::Exec(_) => StatusCode::INTERNAL_SERVER_ERROR,
    }
}

async fn nginx_apply(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(_request): Json<NginxActionRequest>,
) -> (StatusCode, Json<Value>) {
    if let Err(err) = nginx_guard(&state, &headers) {
        return err;
    }
    let Some(runtime) = state.nginx.as_ref() else {
        return error(
            StatusCode::SERVICE_UNAVAILABLE,
            "nginx: plugin is not configured in this process",
        );
    };
    let config = runtime.config();

    // Só o dono `host-docker` escreve. `container`/`remote-nerv` nunca ganham escrita aqui
    // (remote é proxy no T4; container é o setup.sh).
    if config.mode != NginxMode::HostDocker {
        return error(
            StatusCode::CONFLICT,
            format!(
                "nginx: mode {} does not allow apply (no write owner)",
                mode_wire(config.mode)
            ),
        );
    }
    if !runtime.host_mode() {
        return error(
            StatusCode::SERVICE_UNAVAILABLE,
            "nginx: docker plugin disabled (start the host nerv with --nginx-host-mode and --docker-socket)",
        );
    }

    let rendered = match runtime.renderer.render(config) {
        Ok(rendered) => rendered,
        Err(err) => {
            return error(
                StatusCode::SERVICE_UNAVAILABLE,
                format!("nginx: render unavailable: {err}"),
            )
        }
    };
    let hash = crate::mesh::sha256_hex(rendered.as_bytes());

    for instance in &config.instances {
        let result = crate::docker_plugin::apply_bind_conf(
            runtime.backend.as_ref(),
            &instance.compose_project,
            &instance.service,
            std::path::Path::new(&instance.config_path),
            &rendered,
            &["nginx", "-t"],
        )
        .await;
        if let Err(err) = result {
            return error(docker_status(&err), err);
        }
        runtime.record_apply(&instance.name, &hash);
    }

    (
        StatusCode::OK,
        Json(json!({
            "applied": true,
            "hash": hash,
            // `nginx -t` já passou no fluxo; a sonda HTTP é o T6.
            "health": "unverified",
        })),
    )
}
