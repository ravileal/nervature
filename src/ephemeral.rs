use anyhow::{Context, Result};
use axum::body::Body;
use axum::extract::State;
use axum::http::{HeaderMap, Method, Request, StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use axum::Router;
use bollard::query_parameters::{
    InspectContainerOptionsBuilder, StartContainerOptions, StopContainerOptions,
};
use bollard::Docker;
use chrono::Utc;
use serde::Serialize;
use sqlx::SqlitePool;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{Mutex, Notify};

use crate::db;
use crate::routes::EphemeralServiceConfig;

#[derive(Debug, Clone, Copy, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum EphemeralState {
    Idle,
    Starting,
    Running,
    Stopping,
    Error,
    Disabled,
}

/// Grace window after the last access during which a reaper-initiated sleep aborts: `touch_name`
/// records the access before `ensure_running` sets `Starting`, so a fresh instant means a wake
/// was requested and the reaper must not stop the service underneath it.
pub const WAKE_GRACE: Duration = Duration::from_secs(5);

/// Pure decision for the reaper's idle-container branch: an `Idle` service whose container is
/// still running (e.g. `compose up` restarted the stack) must be stopped so it does not stay up
/// 24h. `Running` keeps its `last_access`/`idle_after_seconds` rule; `Starting`, `Stopping`,
/// `Error` and `Disabled` are never touched by this branch.
pub fn idle_container_should_stop(state: EphemeralState, container_running: bool) -> bool {
    matches!(state, EphemeralState::Idle) && container_running
}

/// Pure guard for `sleep_if_idle`: only `Idle` with no access inside the wake grace window may
/// be put to sleep by the reaper.
pub fn should_sleep_if_idle(state: EphemeralState, since_last_access: Option<Duration>) -> bool {
    state == EphemeralState::Idle && !matches!(since_last_access, Some(age) if age < WAKE_GRACE)
}

/// Pure guard for `sleep_if_expired`: only `Running` past both `idle_after_seconds` and the wake
/// grace window may be put to sleep by the reaper.
pub fn should_sleep_if_expired(
    state: EphemeralState,
    since_last_access: Option<Duration>,
    idle_after_seconds: u64,
) -> bool {
    state == EphemeralState::Running
        && match since_last_access {
            Some(age) => age >= Duration::from_secs(idle_after_seconds) && age >= WAKE_GRACE,
            None => true, // never accessed => eligible to sleep
        }
}

impl EphemeralState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Idle => "idle",
            Self::Starting => "starting",
            Self::Running => "running",
            Self::Stopping => "stopping",
            Self::Error => "error",
            Self::Disabled => "disabled",
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct EphemeralStatus {
    pub name: String,
    pub namespace: String,
    pub state: EphemeralState,
    pub target_url: String,
    pub gate_port: u16,
    pub containers: Vec<String>,
    pub idle_after_seconds: u64,
    pub last_access_at: Option<String>,
    pub last_error: Option<String>,
}

#[derive(Debug)]
struct ServiceRuntime {
    cfg: EphemeralServiceConfig,
    state: EphemeralState,
    last_access_at: Option<chrono::DateTime<Utc>>,
    last_access_instant: Option<Instant>,
    last_error: Option<String>,
    wake_lock: Arc<Mutex<()>>,
    changed: Arc<Notify>,
}

#[derive(Clone)]
pub struct EphemeralManager {
    inner: Arc<Inner>,
}

struct Inner {
    pool: SqlitePool,
    docker: Option<Docker>,
    http: reqwest::Client,
    services: Mutex<HashMap<String, ServiceRuntime>>,
    spawned_gate_ports: Mutex<std::collections::HashSet<u16>>,
}

impl EphemeralManager {
    pub fn new(pool: SqlitePool, docker: Option<Docker>) -> Self {
        // Sem timeout total no client: o proxy repassa corpos SSE infinitos e um
        // timeout de 30 s transformava o stream em `proxy body error`/502 (~30 s).
        // Restam dois limites, nenhum deles sobre a duração do corpo: o de conexão
        // aqui e o `wake_timeout_ms` por serviço, aplicado em `wait_ready`.
        let http = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(10))
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .expect("reqwest client");
        Self {
            inner: Arc::new(Inner {
                pool,
                docker,
                http,
                services: Mutex::new(HashMap::new()),
                spawned_gate_ports: Mutex::new(std::collections::HashSet::new()),
            }),
        }
    }

    pub async fn load_from_db(&self) -> Result<()> {
        let rows = db::ephemeral::list_services(&self.inner.pool).await?;
        let mut map = self.inner.services.lock().await;
        for row in rows {
            if let Ok(cfg) = serde_json::from_str::<EphemeralServiceConfig>(&row.config_json) {
                let state = parse_state(&row.state);
                let last_access_at = row
                    .last_access_at
                    .as_deref()
                    .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
                    .map(|d| d.with_timezone(&Utc));
                map.insert(
                    row.name.clone(),
                    ServiceRuntime {
                        cfg,
                        state,
                        last_access_at,
                        // unknown on boot; treat as now to avoid immediate stop before first access
                        last_access_instant: last_access_at.map(|_| Instant::now()),
                        last_error: row.last_error,
                        wake_lock: Arc::new(Mutex::new(())),
                        changed: Arc::new(Notify::new()),
                    },
                );
            }
        }
        Ok(())
    }

    pub async fn reconcile(&self, configs: &[EphemeralServiceConfig]) -> Result<()> {
        // Boot: an empty list means "this file does not manage ephemeral", not "disable all".
        // The reload path uses `reconcile_replacing`, where the file is the complete truth.
        self.reconcile_with(configs, !configs.is_empty())
            .await
            .map(|_| ())
    }

    /// Reload variant: `configs` is the complete desired set, so an empty list disables every
    /// service that was active. The boot guard (empty = section absent) must not apply here.
    /// Returns how many services transitioned to `disabled`.
    pub async fn reconcile_replacing(&self, configs: &[EphemeralServiceConfig]) -> Result<usize> {
        self.reconcile_with(configs, true).await
    }

    async fn reconcile_with(
        &self,
        configs: &[EphemeralServiceConfig],
        disable_missing: bool,
    ) -> Result<usize> {
        let mut map = self.inner.services.lock().await;
        let mut seen = std::collections::HashSet::new();
        for cfg in configs {
            seen.insert(cfg.name.clone());
            let config_json = serde_json::to_string(cfg)?;
            let existing = map.get(&cfg.name).map(|runtime| runtime.state);
            let mut state = existing.unwrap_or(EphemeralState::Idle);
            // Reload is the complete truth: a service present again must leave the terminal
            // `disabled` state and be wakeable. The boot guard keeps the row state instead
            // (an empty list there means "this file does not manage ephemeral").
            let reactivated = disable_missing && state == EphemeralState::Disabled;
            if reactivated {
                state = EphemeralState::Idle;
            }
            db::ephemeral::upsert_service(
                &self.inner.pool,
                &cfg.name,
                &cfg.namespace,
                &config_json,
                state.as_str(),
            )
            .await?;
            if let Some(rt) = map.get_mut(&cfg.name) {
                rt.cfg = cfg.clone();
                if reactivated {
                    rt.state = EphemeralState::Idle;
                    rt.last_error = None;
                    rt.last_access_at = None;
                    rt.last_access_instant = None;
                }
            } else {
                map.insert(
                    cfg.name.clone(),
                    ServiceRuntime {
                        cfg: cfg.clone(),
                        state: EphemeralState::Idle,
                        last_access_at: None,
                        last_access_instant: None,
                        last_error: None,
                        wake_lock: Arc::new(Mutex::new(())),
                        changed: Arc::new(Notify::new()),
                    },
                );
            }
        }
        if disable_missing {
            let mut disabled = 0usize;
            let names: Vec<String> = map.keys().cloned().collect();
            for name in names {
                if !seen.contains(&name) {
                    if let Some(rt) = map.get_mut(&name) {
                        if rt.state != EphemeralState::Disabled {
                            rt.state = EphemeralState::Disabled;
                            disabled += 1;
                        }
                    }
                    let _ = db::ephemeral::mark_disabled(&self.inner.pool, &name).await;
                }
            }
            return Ok(disabled);
        }
        Ok(0)
    }

    pub async fn list_status(&self) -> Vec<EphemeralStatus> {
        let map = self.inner.services.lock().await;
        let mut out: Vec<EphemeralStatus> = map
            .values()
            .map(|rt| EphemeralStatus {
                name: rt.cfg.name.clone(),
                namespace: rt.cfg.namespace.clone(),
                state: rt.state,
                target_url: rt.cfg.target_url.clone(),
                gate_port: rt.cfg.gate_port,
                containers: rt.cfg.containers.clone(),
                idle_after_seconds: rt.cfg.idle_after_seconds,
                last_access_at: rt.last_access_at.map(|d| d.to_rfc3339()),
                last_error: rt.last_error.clone(),
            })
            .collect();
        out.sort_by(|a, b| a.name.cmp(&b.name));
        out
    }

    pub async fn touch_name(&self, name: &str) -> Result<()> {
        let now = Utc::now();
        let now_inst = Instant::now();
        let should_wake = {
            let mut map = self.inner.services.lock().await;
            let Some(rt) = map.get_mut(name) else {
                return Ok(());
            };
            rt.last_access_at = Some(now);
            rt.last_access_instant = Some(now_inst);
            matches!(
                rt.state,
                EphemeralState::Idle | EphemeralState::Error | EphemeralState::Stopping
            )
        };
        let _ = db::ephemeral::touch_access(&self.inner.pool, name).await;
        if should_wake {
            let mgr = self.clone();
            let name = name.to_string();
            tokio::spawn(async move {
                let _ = mgr.ensure_running(&name).await;
            });
        }
        Ok(())
    }

    pub async fn touch_namespace(&self, namespace: &str) {
        let names: Vec<String> = {
            let map = self.inner.services.lock().await;
            map.values()
                .filter(|rt| rt.cfg.namespace == namespace && rt.state != EphemeralState::Disabled)
                .map(|rt| rt.cfg.name.clone())
                .collect()
        };
        for name in names {
            let _ = self.touch_name(&name).await;
        }
    }

    pub async fn ensure_running(&self, name: &str) -> Result<()> {
        let (cfg, wake_lock, docker) = {
            let map = self.inner.services.lock().await;
            let Some(rt) = map.get(name) else {
                anyhow::bail!("unknown ephemeral service {name}");
            };
            if rt.state == EphemeralState::Running {
                return Ok(());
            }
            (
                rt.cfg.clone(),
                rt.wake_lock.clone(),
                self.inner.docker.clone(),
            )
        };
        let _guard = wake_lock.lock().await;
        // recheck
        {
            let map = self.inner.services.lock().await;
            if let Some(rt) = map.get(name) {
                if rt.state == EphemeralState::Running {
                    return Ok(());
                }
            }
        }
        self.set_state(name, EphemeralState::Starting, None).await;
        let result = async {
            let docker = docker.context("docker client unavailable (configure --docker-socket)")?;
            for container in &cfg.containers {
                docker
                    .start_container(container, None::<StartContainerOptions>)
                    .await
                    .with_context(|| format!("starting container {container}"))?;
            }
            self.wait_ready(&cfg).await?;
            Ok::<(), anyhow::Error>(())
        }
        .await;
        match result {
            Ok(()) => {
                self.set_state(name, EphemeralState::Running, None).await;
                Ok(())
            }
            Err(e) => {
                let msg = e.to_string();
                self.set_state(name, EphemeralState::Error, Some(&msg))
                    .await;
                Err(e)
            }
        }
    }

    async fn wait_ready(&self, cfg: &EphemeralServiceConfig) -> Result<()> {
        let deadline = Instant::now() + Duration::from_millis(cfg.wake_timeout_ms);
        let path = cfg.health_path.clone().unwrap_or_else(|| "/".to_string());
        let url = format!("{}{}", cfg.target_url.trim_end_matches('/'), path);
        loop {
            // O timeout de wake continua sendo `cfg.wake_timeout_ms`: cada sonda
            // fica limitada ao tempo restante do orçamento, para uma health check
            // travada não impedir o deadline de ser aplicado.
            let remaining = deadline.saturating_duration_since(Instant::now());
            let resp = self.inner.http.get(&url).timeout(remaining).send().await;
            if let Ok(r) = resp {
                if r.status().is_success()
                    || r.status().is_redirection()
                    || r.status().as_u16() == 404
                {
                    return Ok(());
                }
            }
            if Instant::now() >= deadline {
                anyhow::bail!("timeout waiting for {} to become ready", cfg.name);
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    }

    /// Explicit API sleep (`POST /ephemeral/services/{name}/sleep`): allowed from any known
    /// non-disabled state (an `Idle` service may still have an orphan container; `Running`,
    /// `Error` and `Stopping` retry/force the stop). `Disabled` is terminal and rejected.
    pub async fn sleep(&self, name: &str) -> Result<()> {
        let slept = self
            .sleep_guarded(name, |state, _, _| state != EphemeralState::Disabled, false)
            .await?;
        if !slept {
            anyhow::bail!("ephemeral service {name} is disabled");
        }
        Ok(())
    }

    /// Reaper idle-branch sleep: stops only when the service is still `Idle` and was not touched
    /// inside the wake grace window, re-checked under `wake_lock` after acquiring it. Best
    /// effort: without a Docker client (or on any guard rejection) the state stays untouched.
    /// Returns `true` when the stop ran.
    pub async fn sleep_if_idle(&self, name: &str) -> Result<bool> {
        self.sleep_guarded(name, |state, age, _| should_sleep_if_idle(state, age), true)
            .await
    }

    /// Reaper expired-branch sleep: stops only when the service is still `Running` and the
    /// access is older than both `idle_after_seconds` and the wake grace window, re-checked
    /// under `wake_lock`. Returns `true` when the stop ran.
    pub async fn sleep_if_expired(&self, name: &str, idle_after_seconds: u64) -> Result<bool> {
        self.sleep_guarded(
            name,
            |state, age, _| should_sleep_if_expired(state, age, idle_after_seconds),
            false,
        )
        .await
    }

    /// Shared sleep path serialized with `ensure_running` on the per-service `wake_lock`. The
    /// expected-state/freshness guard runs under the services lock only after `wake_lock` is
    /// held, so a wake that landed meanwhile either makes this abort or waits for the stop to
    /// finish before starting the containers again.
    async fn sleep_guarded<F>(
        &self,
        name: &str,
        allow: F,
        best_effort_no_docker: bool,
    ) -> Result<bool>
    where
        F: FnOnce(EphemeralState, Option<Duration>, u64) -> bool,
    {
        let wake_lock = {
            let map = self.inner.services.lock().await;
            let Some(rt) = map.get(name) else {
                anyhow::bail!("unknown ephemeral service {name}");
            };
            rt.wake_lock.clone()
        };
        let _guard = wake_lock.lock().await;
        let (cfg, docker, allowed) = {
            let map = self.inner.services.lock().await;
            let Some(rt) = map.get(name) else {
                anyhow::bail!("unknown ephemeral service {name}");
            };
            (
                rt.cfg.clone(),
                self.inner.docker.clone(),
                allow(
                    rt.state,
                    rt.last_access_instant.map(|inst| inst.elapsed()),
                    rt.cfg.idle_after_seconds,
                ),
            )
        };
        if !allowed {
            return Ok(false);
        }
        let docker = match docker {
            Some(docker) => docker,
            None if best_effort_no_docker => return Ok(false),
            None => anyhow::bail!("docker client unavailable (configure --docker-socket)"),
        };
        self.set_state(name, EphemeralState::Stopping, None).await;
        for container in &cfg.containers {
            // ignore "not running" errors? best effort
            let _ = docker
                .stop_container(container, None::<StopContainerOptions>)
                .await;
        }
        self.set_state(name, EphemeralState::Idle, None).await;
        Ok(true)
    }

    async fn set_state(&self, name: &str, state: EphemeralState, err: Option<&str>) {
        {
            let mut map = self.inner.services.lock().await;
            if let Some(rt) = map.get_mut(name) {
                rt.state = state;
                rt.last_error = err.map(|s| s.to_string());
            }
        }
        let _ = db::ephemeral::set_state(&self.inner.pool, name, state.as_str(), err).await;
    }

    pub async fn reap_once(&self) {
        let docker = self.inner.docker.clone();
        let candidates: Vec<(String, u64, Option<Instant>, EphemeralState, Vec<String>)> = {
            let map = self.inner.services.lock().await;
            map.values()
                .map(|rt| {
                    (
                        rt.cfg.name.clone(),
                        rt.cfg.idle_after_seconds,
                        rt.last_access_instant,
                        rt.state,
                        rt.cfg.containers.clone(),
                    )
                })
                .collect()
        };
        for (name, idle_after, last, state, containers) in candidates {
            if state == EphemeralState::Idle {
                // An `Idle` service is expected to be stopped, but a stack restart (`compose up`)
                // can bring its container back while the hub still believes it is asleep. Stop it
                // again; inspect/stop failures are best effort and never flip the state to `Error`.
                let Some(docker) = docker.as_ref() else {
                    tracing::debug!(service=%name, "reaper: docker unavailable, skipping idle container check");
                    continue;
                };
                let mut any_running = false;
                for container in &containers {
                    match docker
                        .inspect_container(
                            container,
                            Some(InspectContainerOptionsBuilder::new().build()),
                        )
                        .await
                    {
                        Ok(info) => {
                            let running = info.state.and_then(|s| s.running).unwrap_or(false);
                            if running {
                                any_running = true;
                                break;
                            }
                        }
                        Err(e) => {
                            tracing::debug!(service=%name, container=%container, error=%e, "reaper: inspect container failed");
                        }
                    }
                }
                // Fast-path skip after the inspect await; the authoritative guard (state still
                // `Idle` and no fresh access) runs inside `sleep_if_idle` under `wake_lock`, so a
                // wake landing between this read and the stop aborts it instead of racing.
                let still_should_stop = {
                    let map = self.inner.services.lock().await;
                    map.get(&name)
                        .map(|rt| idle_container_should_stop(rt.state, any_running))
                        .unwrap_or(false)
                };
                if still_should_stop {
                    tracing::debug!(service=%name, "reaper: stopping idle service with running container");
                    let mgr = self.clone();
                    tokio::spawn(async move {
                        let _ = mgr.sleep_if_idle(&name).await;
                    });
                }
                continue;
            }
            if state != EphemeralState::Running {
                continue;
            }
            let expired = match last {
                Some(inst) => inst.elapsed() >= Duration::from_secs(idle_after),
                None => true, // never accessed => eligible to sleep
            };
            if expired {
                // `sleep_if_expired` re-checks state and freshness under `wake_lock`.
                let mgr = self.clone();
                tokio::spawn(async move {
                    let _ = mgr.sleep_if_expired(&name, idle_after).await;
                });
            }
        }
    }

    pub fn spawn_reaper(&self) {
        let this = self.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(15)).await;
                this.reap_once().await;
            }
        });
    }

    pub async fn spawn_gates(&self) {
        let services: Vec<EphemeralServiceConfig> = {
            let map = self.inner.services.lock().await;
            map.values()
                .filter(|rt| rt.state != EphemeralState::Disabled)
                .map(|rt| rt.cfg.clone())
                .collect()
        };
        for cfg in services {
            let mut spawned = self.inner.spawned_gate_ports.lock().await;
            if !spawned.insert(cfg.gate_port) {
                continue;
            }
            drop(spawned);
            let mgr = self.clone();
            tokio::spawn(async move {
                if let Err(e) = run_gate(mgr.clone(), cfg.clone()).await {
                    tracing::error!(service=%cfg.name, port=cfg.gate_port, error=%e, "ephemeral gate failed");
                    mgr.set_state(&cfg.name, EphemeralState::Error, Some(&e.to_string()))
                        .await;
                }
            });
        }
    }
}

fn parse_state(s: &str) -> EphemeralState {
    match s {
        "running" => EphemeralState::Running,
        "starting" => EphemeralState::Starting,
        "stopping" => EphemeralState::Stopping,
        "error" => EphemeralState::Error,
        "disabled" => EphemeralState::Disabled,
        _ => EphemeralState::Idle,
    }
}

#[derive(Clone)]
struct GateState {
    mgr: EphemeralManager,
    cfg: EphemeralServiceConfig,
}

async fn run_gate(mgr: EphemeralManager, cfg: EphemeralServiceConfig) -> Result<()> {
    let state = GateState {
        mgr,
        cfg: cfg.clone(),
    };
    let app = Router::new().fallback(proxy_handler).with_state(state);
    let addr = std::net::SocketAddr::from(([0, 0, 0, 0], cfg.gate_port));
    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .with_context(|| format!("binding gate port {}", cfg.gate_port))?;
    tracing::info!(service=%cfg.name, port=cfg.gate_port, "ephemeral gate listening");
    axum::serve(listener, app).await.context("serving gate")?;
    Ok(())
}

async fn proxy_handler(State(state): State<GateState>, req: Request<Body>) -> Response {
    let name = state.cfg.name.clone();
    if let Err(e) = state.mgr.touch_name(&name).await {
        return (StatusCode::BAD_GATEWAY, format!("touch error: {e}")).into_response();
    }
    let running = {
        let map = state.mgr.inner.services.lock().await;
        map.get(&name)
            .map(|rt| rt.state == EphemeralState::Running)
            .unwrap_or(false)
    };
    if !running {
        let mgr = state.mgr.clone();
        let n = name.clone();
        tokio::spawn(async move {
            let _ = mgr.ensure_running(&n).await;
        });
        let html = format!(
            "<!doctype html><html><head><meta charset=\"utf-8\"><meta http-equiv=\"refresh\" content=\"2\"><title>Starting {name}</title><style>body{{font-family:system-ui,sans-serif;display:grid;place-items:center;height:100vh;margin:0;background:#111;color:#eee}}.box{{text-align:center}}.muted{{color:#aaa}}</style></head><body><div class=\"box\"><h2>Starting {name}…</h2><p class=\"muted\">Aguardando o serviço acordar. Esta página atualiza sozinha.</p></div></body></html>"
        );
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            [
                ("content-type", "text/html; charset=utf-8"),
                ("retry-after", "2"),
            ],
            html,
        )
            .into_response();
    }

    let method = req.method().clone();
    let uri = req.uri().clone();
    let headers = req.headers().clone();
    let body_bytes = match axum::body::to_bytes(req.into_body(), 10 * 1024 * 1024).await {
        Ok(b) => b,
        Err(e) => {
            return (StatusCode::BAD_REQUEST, format!("body read error: {e}")).into_response()
        }
    };

    let target = build_target_url(&state.cfg.target_url, &uri);
    let client = &state.mgr.inner.http;
    let mut rb = client.request(method, &target);
    // copy headers except host/hop-by-hop
    for (k, v) in headers.iter() {
        let name = k.as_str().to_ascii_lowercase();
        if matches!(
            name.as_str(),
            "host" | "connection" | "content-length" | "transfer-encoding"
        ) {
            continue;
        }
        rb = rb.header(k, v);
    }
    rb = rb.body(body_bytes);

    let resp = match rb.send().await {
        Ok(r) => r,
        Err(e) => return (StatusCode::BAD_GATEWAY, format!("proxy error: {e}")).into_response(),
    };
    let status = StatusCode::from_u16(resp.status().as_u16()).unwrap_or(StatusCode::BAD_GATEWAY);
    let mut out = Response::builder().status(status);
    for (k, v) in resp.headers().iter() {
        let n = k.as_str().to_ascii_lowercase();
        if matches!(n.as_str(), "connection" | "transfer-encoding") {
            continue;
        }
        out = out.header(k, v);
    }
    // Repassa o corpo em chunks: `bytes().await` agregaria um stream infinito
    // (SSE) até estourar o timeout e virar 502. Com `bytes_stream()` os headers
    // saem imediatamente e cada chunk do upstream segue para o cliente.
    out.body(Body::from_stream(resp.bytes_stream()))
        .unwrap_or_else(|_| StatusCode::BAD_GATEWAY.into_response())
}

fn build_target_url(base: &str, uri: &Uri) -> String {
    let base = base.trim_end_matches('/');
    let path_and_query = uri.path_and_query().map(|pq| pq.as_str()).unwrap_or("/");
    format!("{base}{path_and_query}")
}
