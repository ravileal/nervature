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

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use axum::extract::{Query, Request, State};
use axum::http::{HeaderMap, StatusCode};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use chrono::Utc;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::api::constant_time_eq;
use crate::api::AppState;
use crate::docker_plugin::{DockerControl, DockerError};
use crate::nginx_health::{backup_conf, decide_rollback, probe_health, restore_conf, Backup};
use crate::routes::{dns_label_valid, http_url_valid, NginxConfig, NginxInstanceConfig, NginxMode};

/// Header do token da mesh: única credencial aceita por `/nginx/*`.
const MESH_TOKEN_HEADER: &str = "x-mesh-token";

/// Render determinístico do conf a partir dos inputs do schema (T6 liga a implementação real).
///
/// O plugin não lê `.env` do stack: o renderer recebe exatamente o bloco `nginx.render`.
pub trait ConfRenderer: Send + Sync {
    fn render(&self, config: &NginxConfig) -> Result<String, String>;
}

/// Renderer real: ponte para o módulo determinístico do T6a. O render é função pura do bloco
/// `nginx.render` (nenhum `.env` implícito do stack).
#[derive(Debug, Clone, Copy, Default)]
pub struct RenderEngine;

impl ConfRenderer for RenderEngine {
    fn render(&self, config: &NginxConfig) -> Result<String, String> {
        crate::nginx_render::render(config).map_err(|err| err.to_string())
    }
}

/// Default para testes/embedders que não exercitam render: recusa com erro claro em vez de
/// renderizar com valores implícitos.
#[derive(Debug, Clone, Copy, Default)]
pub struct UnavailableRenderer;

impl ConfRenderer for UnavailableRenderer {
    fn render(&self, _config: &NginxConfig) -> Result<String, String> {
        Err("render is not wired yet (ConfRenderer not provided)".to_string())
    }
}

/// Timeout da sonda HTTP no `status` (leitura barata, não pode segurar a resposta).
const STATUS_PROBE_TIMEOUT: Duration = Duration::from_secs(3);
/// Timeout da sonda HTTP depois do recreate no `apply`.
const APPLY_PROBE_TIMEOUT: Duration = Duration::from_secs(5);

/// Último `apply` bem-sucedido, exposto em `GET /nginx/status`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct LastApply {
    pub instance: String,
    pub hash: String,
    pub at: String,
}

/// Estado do plugin no processo: config versionada + backend + gate + último apply.
///
/// `config` é `RwLock` para o reload online trocar o bloco sem recriar o processo: `/nginx/status`
/// e `/nginx/plan` leem a cópia corrente, e `apply_if_changed` só reescreve o conf quando o
/// bloco realmente mudou.
pub struct NginxRuntime {
    config: RwLock<NginxConfig>,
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
            config: RwLock::new(config),
            backend,
            host_mode,
            renderer,
            last_apply: Mutex::new(None),
        }
    }

    /// Cópia da config corrente (o lock nunca é segurado por quem chama).
    pub fn config(&self) -> NginxConfig {
        match self.config.read() {
            Ok(guard) => guard.clone(),
            Err(poisoned) => poisoned.into_inner().clone(),
        }
    }

    fn replace_config(&self, config: NginxConfig) {
        match self.config.write() {
            Ok(mut guard) => *guard = config,
            Err(poisoned) => *poisoned.into_inner() = config,
        }
    }

    /// `true` quando o bloco novo difere em algo que só muda no boot: `mode`, `render.stack`,
    /// ou uma mudança em `host-docker` sem o gate `--nginx-host-mode` ligado. Bloco idêntico
    /// nunca exige restart.
    pub fn requires_restart_for(&self, config: &NginxConfig) -> bool {
        let current = self.config();
        if current == *config {
            return false;
        }
        if current.mode != config.mode || current.render.stack != config.render.stack {
            return true;
        }
        config.mode == NginxMode::HostDocker && !self.host_mode
    }

    /// Reaplica **somente se o bloco mudou** em relação à cópia corrente.
    ///
    /// `Ok(false)` = nada a aplicar: bloco idêntico, ou `remote-nerv`, cujo bloco só registra o
    /// destino das chamadas futuras (o reload não envia config ao hub remoto; o `peer` continua
    /// viajando na própria chamada `/nginx/*`). `Ok(true)` = reaplicou o conf (ou, em `container`,
    /// só trocou a cópia em memória, já que o `setup.sh` é o dono). `Err` = render/apply falhou;
    /// a cópia anterior é preservada para `/nginx/status` refletir o que está no disco.
    pub async fn apply_if_changed(&self, config: &NginxConfig) -> Result<bool, String> {
        let current = self.config();
        if current == *config {
            return Ok(false);
        }
        if self.requires_restart_for(config) {
            return Err("nginx: the block changed a field that requires a restart".to_string());
        }
        if config.mode == NginxMode::HostDocker {
            self.apply_config(config)
                .await
                .map_err(|failure| failure.text())?;
        }
        // Sem dono de escrita (`container`/`remote-nerv`) não há conf a reescrever, mas a cópia
        // nova alimenta `/nginx/status` e `/nginx/plan`.
        self.replace_config(config.clone());
        if config.mode == NginxMode::RemoteNerv {
            // O reload não aplica config no hub remoto: só o destino das próximas chamadas muda,
            // então o report é `unchanged` (nunca `applied`, que prometeria um apply inexistente).
            return Ok(false);
        }
        Ok(true)
    }

    /// `true` somente quando o gate host-only ligou o backend Docker real.
    pub fn host_mode(&self) -> bool {
        self.host_mode
    }

    /// Renderiza e aplica todas as instâncias, registrando o último apply bem-sucedido.
    async fn apply_config(&self, config: &NginxConfig) -> Result<String, ApplyFailure> {
        let rendered = self.renderer.render(config).map_err(ApplyFailure::render)?;
        let hash = crate::nginx_render::render_hash(&rendered);

        let mut applied: Vec<String> = Vec::new();
        for instance in &config.instances {
            match apply_instance(self.backend.as_ref(), config, instance, &rendered).await {
                Ok(()) => {
                    self.record_apply(&instance.name, &hash);
                    applied.push(instance.name.clone());
                }
                Err((status, Json(body))) => {
                    return Err(ApplyFailure {
                        status,
                        message: body.get("error").cloned().unwrap_or(Value::Null),
                        applied,
                        failed: Some(instance.name.clone()),
                    });
                }
            }
        }
        Ok(hash)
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
    /// Alvo do modo `remote-nerv`: nome lógico (resolvido em `mesh_peers`) ou URL absoluta.
    #[serde(default)]
    peer: Option<String>,
}

/// `GET /nginx/status?peer=<nome|url>`: mesmo alvo do corpo de `plan`/`apply`.
#[derive(Debug, Default, Deserialize)]
struct NginxPeerQuery {
    #[serde(default)]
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
    if constant_time_eq(expected, provided) {
        Ok(())
    } else {
        Err(unauthorized("nginx: invalid or missing mesh token"))
    }
}

/// Layer de auth das rotas `/nginx/*`: roda **antes** dos extractors de body, então `POST`
/// sem token responde `401` mesmo sem corpo (`415`) ou com JSON quebrado (`400`).
pub async fn auth_layer(State(state): State<AppState>, request: Request, next: Next) -> Response {
    if let Err((status, Json(body))) = nginx_guard(&state, request.headers()) {
        return (status, Json(body)).into_response();
    }
    next.run(request).await
}

fn mode_wire(mode: NginxMode) -> &'static str {
    match mode {
        NginxMode::HostDocker => "host-docker",
        NginxMode::Container => "container",
        NginxMode::RemoteNerv => "remote-nerv",
    }
}

async fn current_hash(path: &str) -> Option<String> {
    let bytes = tokio::fs::read(path.trim()).await.ok()?;
    Some(crate::mesh::sha256_hex(&bytes))
}

/// Sonda HTTP do `status`: `"ok"` em 2xx/3xx, `"down"` em erro/timeout/4xx/5xx.
async fn instance_health(instance: &NginxInstanceConfig, timeout: Duration) -> &'static str {
    match probe_health(instance.health_url.trim(), timeout).await {
        Ok(_) => "ok",
        Err(_) => "down",
    }
}

/// Confinamento do `apply`: só se escreve abaixo do `render.stack` declarado no schema.
///
/// Não é circular (não deriva do próprio `config_path`): a raiz vem do bloco `render`, e é a
/// mesma raiz passada ao `HostDockerPlugin` como `allowed_roots` no wiring.
fn write_allowed(path: &Path, stack: &str) -> bool {
    let stack = stack.trim();
    if stack.is_empty() {
        return false;
    }
    crate::docker_plugin::validate_bind_path(path, &[PathBuf::from(stack)]).is_ok()
}

/// Restaura o conf anterior. Sem backup (primeira instalação), remove o arquivo que acabamos
/// de escrever: o host volta ao estado em que estava, não fica com um conf rejeitado no disco.
///
/// A falha é propagada: quem chama responde `restore_failed` e nunca alega recuperação.
fn restore_previous(backup: &Option<Backup>, path: &Path) -> Result<(), String> {
    match backup {
        Some(backup) => restore_conf(backup).map_err(|err| err.to_string()),
        None => match std::fs::remove_file(path) {
            Ok(()) => Ok(()),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(err) => Err(format!("{}: {err}", path.display())),
        },
    }
}

/// Rollback do apply: restaura/remover o conf e, quando o container já foi recriado e existe
/// conf anterior, recria de novo para reler o restaurado. Primeira instalação (sem backup)
/// nunca recria: não há o que restaurar e um recreate sem conf só pioraria o estado.
async fn rollback_conf(
    backend: &dyn DockerControl,
    backup: &Option<Backup>,
    path: &Path,
    project: &str,
    service: &str,
    recreate: bool,
) -> Result<(), String> {
    restore_previous(backup, path)?;
    if recreate && backup.is_some() {
        backend
            .recreate(project, service)
            .await
            .map_err(|err| err.to_string())?;
    }
    Ok(())
}

fn restore_failed(detail: impl std::fmt::Display) -> (StatusCode, Json<Value>) {
    error(
        StatusCode::INTERNAL_SERVER_ERROR,
        format!("nginx: restore_failed: {detail}"),
    )
}

/// Falha de um passe de apply: o status HTTP, a mensagem, as instâncias já aplicadas e a que
/// falhou (ausente quando o render nem chegou a rodar).
struct ApplyFailure {
    status: StatusCode,
    message: Value,
    applied: Vec<String>,
    failed: Option<String>,
}

impl ApplyFailure {
    fn render(err: impl std::fmt::Display) -> Self {
        Self {
            status: StatusCode::SERVICE_UNAVAILABLE,
            message: json!(format!("nginx: render unavailable: {err}")),
            applied: Vec::new(),
            failed: None,
        }
    }

    fn text(&self) -> String {
        self.message
            .as_str()
            .unwrap_or("nginx: apply failed")
            .to_string()
    }
}

/// Aplica uma instância com backup + `nginx -t` + recreate + sonda HTTP + rollback.
///
/// Ordem: inspect -> backup -> write -> `nginx -t` -> recreate -> `nginx -t` -> probe.
/// Qualquer falha depois da escrita restaura o conf anterior; falha depois do recreate também
/// recria o container com o conf restaurado.
async fn apply_instance(
    backend: &dyn DockerControl,
    config: &NginxConfig,
    instance: &NginxInstanceConfig,
    rendered: &str,
) -> Result<(), (StatusCode, Json<Value>)> {
    let project = instance.compose_project.as_str();
    let service = instance.service.as_str();
    let path = Path::new(instance.config_path.trim());
    if !write_allowed(path, &config.render.stack) {
        return Err(error(
            StatusCode::BAD_REQUEST,
            format!(
                "nginx: instance {:?} has `config_path` outside `render.stack` (refusing to write)",
                instance.name
            ),
        ));
    }

    backend
        .inspect(project, service)
        .await
        .map_err(|err| error(docker_status(&err), err))?;

    let backup = if path.exists() {
        match backup_conf(path) {
            Ok(backup) => Some(backup),
            Err(err) => {
                return Err(error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    format!("nginx: backup failed: {err}"),
                ))
            }
        }
    } else {
        None
    };

    if let Err(err) = backend.write_bind_file(path, rendered).await {
        if let Err(detail) = rollback_conf(backend, &backup, path, project, service, false).await {
            return Err(restore_failed(format!(
                "{detail} (after write error: {err})"
            )));
        }
        return Err(error(docker_status(&err), err));
    }

    let test_before = match backend.exec_ok(project, service, &["nginx", "-t"]).await {
        Ok(ok) => ok,
        Err(err) => {
            if let Err(detail) =
                rollback_conf(backend, &backup, path, project, service, false).await
            {
                return Err(restore_failed(format!(
                    "{detail} (after nginx -t error: {err})"
                )));
            }
            return Err(error(docker_status(&err), err));
        }
    };
    if !test_before {
        if let Err(detail) = rollback_conf(backend, &backup, path, project, service, false).await {
            return Err(restore_failed(format!(
                "{detail} (nginx -t failed before recreate)"
            )));
        }
        let outcome = if backup.is_some() {
            "conf restored"
        } else {
            "written conf removed"
        };
        return Err(error(
            StatusCode::UNPROCESSABLE_ENTITY,
            format!("nginx: `nginx -t` failed before recreate ({outcome})"),
        ));
    }

    if let Err(err) = backend.recreate(project, service).await {
        if let Err(detail) = rollback_conf(backend, &backup, path, project, service, false).await {
            return Err(restore_failed(format!(
                "{detail} (after recreate error: {err})"
            )));
        }
        return Err(error(docker_status(&err), err));
    }

    let test_after = match backend.exec_ok(project, service, &["nginx", "-t"]).await {
        Ok(ok) => ok,
        Err(err) => {
            if let Err(detail) = rollback_conf(backend, &backup, path, project, service, true).await
            {
                return Err(restore_failed(format!(
                    "{detail} (after nginx -t error: {err})"
                )));
            }
            return Err(error(docker_status(&err), err));
        }
    };
    let probe = probe_health(instance.health_url.trim(), APPLY_PROBE_TIMEOUT).await;
    if decide_rollback(test_after, &probe) {
        if let Err(detail) = rollback_conf(backend, &backup, path, project, service, true).await {
            return Err(restore_failed(format!("{detail} (health rollback)")));
        }
        let detail = if !test_after {
            "`nginx -t` failed after recreate".to_string()
        } else {
            match probe {
                Err(err) => format!("health probe failed: {err}"),
                Ok(_) => "health probe failed".to_string(),
            }
        };
        let outcome = if backup.is_some() {
            "conf restored"
        } else {
            "written conf removed"
        };
        return Err(error(
            StatusCode::UNPROCESSABLE_ENTITY,
            format!("nginx: {detail} ({outcome})"),
        ));
    }

    Ok(())
}

/// Cliente das chamadas de proxy: timeout de apply/recreate e sem seguir redirect (um 3xx do
/// peer significa "não é uma rota de plugin", não um novo alvo).
fn peer_client() -> Result<reqwest::Client, reqwest::Error> {
    reqwest::Client::builder()
        .timeout(Duration::from_secs(120))
        .redirect(reqwest::redirect::Policy::none())
        .build()
}

/// Token do proxy: o guard já garantiu que existe e não é vazio.
fn peer_token(state: &AppState) -> Result<&str, (StatusCode, Json<Value>)> {
    state
        .mesh
        .token
        .as_deref()
        .map(str::trim)
        .filter(|token| !token.is_empty())
        .ok_or_else(|| {
            error(
                StatusCode::SERVICE_UNAVAILABLE,
                "nginx: mesh token is not configured; remote-nerv is closed",
            )
        })
}

/// Resolve o alvo: URL absoluta explícita ou nome lógico na mesma fonte do `GET /mesh/peers`
/// (`mesh_peers`), aceitando também o `node_id` como identificador estável.
async fn resolve_peer(state: &AppState, peer: &str) -> Result<String, (StatusCode, Json<Value>)> {
    let peer = peer.trim();
    if peer.is_empty() {
        return Err(error(StatusCode::BAD_REQUEST, "nginx: `peer` is empty"));
    }
    let peers = crate::db::mesh::list_peers(&state.pool)
        .await
        .map_err(|err| {
            error(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("nginx: listing mesh peers: {err}"),
            )
        })?;
    if http_url_valid(peer) {
        // URL explícita só é aceita se for o `base_url` de um peer registrado: o secret único
        // da mesh nunca é enviado a um endereço arbitrário do chamador (SSRF/exfiltração).
        let normalized = peer.trim_end_matches('/');
        let registered = peers
            .iter()
            .any(|row| row.base_url.trim().trim_end_matches('/') == normalized);
        if !registered {
            return Err(error(
                StatusCode::BAD_REQUEST,
                format!("nginx: peer URL {normalized} is not a registered mesh peer"),
            ));
        }
        return Ok(normalized.to_string());
    }
    if !dns_label_valid(peer) {
        return Err(error(
            StatusCode::BAD_REQUEST,
            format!("nginx: invalid peer {peer:?} (mesh name or absolute http(s) URL)"),
        ));
    }
    let found = peers
        .iter()
        .find(|row| row.name == peer)
        .or_else(|| peers.iter().find(|row| row.node_id == peer));
    let Some(row) = found else {
        return Err(error(
            StatusCode::BAD_REQUEST,
            format!("nginx: unknown mesh peer {peer:?}"),
        ));
    };
    let base = row.base_url.trim().trim_end_matches('/');
    if !http_url_valid(base) {
        return Err(error(
            StatusCode::BAD_REQUEST,
            format!("nginx: mesh peer {peer:?} has no valid `base_url`"),
        ));
    }
    Ok(base.to_string())
}

/// Antes de repassar escrita, o peer precisa ser dono `host-docker` de verdade: `mode` e
/// `host_mode=true` no `/nginx/status` remoto, senão `400` sem qualquer chamada de escrita.
async fn require_host_docker_peer(
    client: &reqwest::Client,
    base: &str,
    token: &str,
) -> Result<(), (StatusCode, Json<Value>)> {
    let url = format!("{base}/nginx/status");
    let response = client
        .get(&url)
        .header(MESH_TOKEN_HEADER, token)
        .send()
        .await
        .map_err(|err| {
            error(
                StatusCode::BAD_GATEWAY,
                format!("nginx: peer {base} unreachable: {err}"),
            )
        })?;
    let status = response.status();
    if status == StatusCode::UNAUTHORIZED || status == StatusCode::FORBIDDEN {
        return Err(error(
            StatusCode::BAD_REQUEST,
            format!("nginx: peer {base} rejected the mesh token"),
        ));
    }
    if !status.is_success() {
        return Err(error(
            StatusCode::BAD_REQUEST,
            format!("nginx: peer {base} does not expose the nginx plugin ({status})"),
        ));
    }
    let body: Value = response.json().await.map_err(|_| {
        error(
            StatusCode::BAD_REQUEST,
            format!("nginx: peer {base} status is not JSON"),
        )
    })?;
    let mode_ok = body.get("mode").and_then(Value::as_str) == Some("host-docker");
    let host_ok = body.get("host_mode").and_then(Value::as_bool) == Some(true);
    if !(mode_ok && host_ok) {
        return Err(error(
            StatusCode::BAD_REQUEST,
            format!(
                "nginx: peer {base} is not a host-docker nginx owner (mode={}, host_mode={})",
                body.get("mode")
                    .map(Value::to_string)
                    .unwrap_or_else(|| "missing".to_string()),
                body.get("host_mode")
                    .map(Value::to_string)
                    .unwrap_or_else(|| "missing".to_string()),
            ),
        ));
    }
    Ok(())
}

/// Repassa `plan`/`apply` ao peer dono. O corpo vai limpo (`{}`) para o peer não interpretar
/// o próprio `peer` e entrar em recursão; o token viaja só no header.
async fn proxy_action(state: &AppState, peer: &str, action: &str) -> (StatusCode, Json<Value>) {
    let base = match resolve_peer(state, peer).await {
        Ok(base) => base,
        Err(err) => return err,
    };
    let token = match peer_token(state) {
        Ok(token) => token,
        Err(err) => return err,
    };
    let client = match peer_client() {
        Ok(client) => client,
        Err(err) => {
            return error(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("nginx: building peer client: {err}"),
            )
        }
    };
    if let Err(err) = require_host_docker_peer(&client, &base, token).await {
        return err;
    }

    let url = format!("{base}/nginx/{action}");
    let response = match client
        .post(&url)
        .header(MESH_TOKEN_HEADER, token)
        .json(&json!({}))
        .send()
        .await
    {
        Ok(response) => response,
        Err(err) => {
            return error(
                StatusCode::BAD_GATEWAY,
                format!("nginx: peer {base} unreachable: {err}"),
            )
        }
    };
    let status = response.status();
    let body: Value = response
        .json()
        .await
        .unwrap_or_else(|_| json!({ "error": "nginx: peer returned a non-JSON body" }));
    if status == StatusCode::UNAUTHORIZED || status == StatusCode::FORBIDDEN {
        return error(
            StatusCode::BAD_GATEWAY,
            format!("nginx: peer {base} rejected the mesh token ({status})"),
        );
    }
    (status, Json(body))
}

/// `GET /nginx/status?peer=`: devolve o status do peer como está (é o próprio probe de
/// capability); rede fora vira `502`, token recusado vira `502`.
async fn proxy_status(state: &AppState, peer: &str) -> (StatusCode, Json<Value>) {
    let base = match resolve_peer(state, peer).await {
        Ok(base) => base,
        Err(err) => return err,
    };
    let token = match peer_token(state) {
        Ok(token) => token,
        Err(err) => return err,
    };
    let client = match peer_client() {
        Ok(client) => client,
        Err(err) => {
            return error(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("nginx: building peer client: {err}"),
            )
        }
    };
    let url = format!("{base}/nginx/status");
    let response = match client
        .get(&url)
        .header(MESH_TOKEN_HEADER, token)
        .send()
        .await
    {
        Ok(response) => response,
        Err(err) => {
            return error(
                StatusCode::BAD_GATEWAY,
                format!("nginx: peer {base} unreachable: {err}"),
            )
        }
    };
    let status = response.status();
    let body: Value = response
        .json()
        .await
        .unwrap_or_else(|_| json!({ "error": "nginx: peer returned a non-JSON body" }));
    if status == StatusCode::UNAUTHORIZED || status == StatusCode::FORBIDDEN {
        return error(
            StatusCode::BAD_GATEWAY,
            format!("nginx: peer {base} rejected the mesh token ({status})"),
        );
    }
    (status, Json(body))
}

async fn nginx_status(
    State(state): State<AppState>,
    Query(query): Query<NginxPeerQuery>,
) -> (StatusCode, Json<Value>) {
    if let Some(peer) = query.peer.as_deref() {
        return proxy_status(&state, peer).await;
    }
    let Some(runtime) = state.nginx.as_ref() else {
        return error(
            StatusCode::SERVICE_UNAVAILABLE,
            "nginx: plugin is not configured in this process",
        );
    };

    let config = runtime.config();
    let mut instances = Vec::with_capacity(config.instances.len());
    for instance in &config.instances {
        instances.push(json!({
            "name": instance.name,
            "hash": current_hash(&instance.config_path).await,
            "health": instance_health(instance, STATUS_PROBE_TIMEOUT).await,
        }));
    }

    (
        StatusCode::OK,
        Json(json!({
            "mode": mode_wire(config.mode),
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
    Json(request): Json<NginxActionRequest>,
) -> (StatusCode, Json<Value>) {
    if let Some(peer) = request.peer.as_deref() {
        return proxy_action(&state, peer, "plan").await;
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

    let desired = match runtime.renderer.render(&config) {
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
        let current = tokio::fs::read_to_string(instance.config_path.trim())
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
    Json(request): Json<NginxActionRequest>,
) -> (StatusCode, Json<Value>) {
    if let Some(peer) = request.peer.as_deref() {
        return proxy_action(&state, peer, "apply").await;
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

    match runtime.apply_config(&config).await {
        Ok(hash) => (
            StatusCode::OK,
            Json(json!({
                "applied": true,
                "hash": hash,
                // `nginx -t` e a sonda HTTP passaram; qualquer falha teria feito rollback.
                "health": "ok",
            })),
        ),
        Err(failure) => {
            // Aplicação sequencial: o erro diz quais instâncias já mudaram (`applied`) e qual
            // falhou (`failed`); falha de render não chegou a tocar nenhuma instância.
            let mut body = json!({ "error": failure.message });
            if let Some(failed) = failure.failed {
                body["applied"] = json!(failure.applied);
                body["failed"] = json!(failed);
            }
            (failure.status, Json(body))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::constant_time_eq;

    #[test]
    fn constant_time_eq_matches_equality_semantics() {
        assert!(constant_time_eq("secret", "secret"));
        assert!(!constant_time_eq("secret", "secreT"));
        assert!(!constant_time_eq("secret", "secret "));
        assert!(!constant_time_eq("", "x"));
        assert!(constant_time_eq("", ""));
    }
}
