#![allow(deprecated)]

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bollard::container::{
    Config, CreateContainerOptions, KillContainerOptions, LogsOptions, RemoveContainerOptions,
    StartContainerOptions, WaitContainerOptions,
};
use bollard::errors::Error as ErrorDocker;
use bollard::models::{HostConfig, Mount, MountTypeEnum};
use bollard::Docker;
use futures_util::StreamExt;
use std::process::Stdio;
use tokio::io::AsyncReadExt;
use tokio::process::Command;

use super::{DeliveryContext, Executor, ExecutorConfig, Outcome};
use crate::cache::CachedSubscriber;
use crate::models::Event;
use crate::pipelines::redact_secrets;
use crate::stream::STDOUT_LIMIT;

/// Tamanho maximo of stdout+stderr persistido in `attempts.output`.
pub const OUTPUT_LIMIT: usize = 2000;

/// Which log streams an execution captures.
///
/// `combined` is the historical `attempts.output`: stdout and stderr interleaved exactly as the
/// container wrote them. `stdout`/`stderr` are the separate streams; the synchronous `POST /run`
/// asks for both, the delivery path only asks for stdout when the subscriber declared an output.
#[derive(Debug, Clone, Copy, Default)]
pub struct Capture {
    pub stdout: bool,
    pub stderr: bool,
    pub combined: bool,
}

/// Optional live-output sink: raw captured chunks are forwarded as they are
/// produced (in memory only — a consumer must redact before persisting, see
/// the pipeline forwarder). `None` keeps the historical buffered behavior.
pub type LiveSink = tokio::sync::mpsc::Sender<String>;

/// One execution of the disposable container, with the delivery detail already computed.
///
/// `detail` keeps the exact text `deliver()` used to persist in `attempts.output`; the sync path
/// ignores it and takes the raw `stdout`/`stderr` instead.
#[derive(Debug, Clone, Default)]
pub struct ExecRun {
    pub code: Option<i32>,
    pub stdout: String,
    pub stderr: String,
    pub detail: String,
    pub ms: u64,
    pub timed_out: bool,
    /// Transport failure (create/start/wait/spawn). `None` when the command itself ran, whatever
    /// its exit code. `detail` already carries the human-readable version.
    pub error: Option<String>,
    /// TEL-1 structured container telemetry as serialized JSON, when the
    /// builtin act observed any. Kept out of `stdout` so the artifact
    /// `kind` detection and the text-output contract stay untouched.
    pub telemetry_json: Option<String>,
}

/// The one lifecycle both `/run` and the delivery path use: create → start → wait/timeout → read
/// the requested logs → remove. The only thing that differs is `Capture`.
pub async fn execute(
    executor: &Executor,
    config: &ExecutorConfig,
    command: &str,
    env: &[(String, String)],
    timeout: Duration,
    capture: Capture,
) -> ExecRun {
    execute_with_access(
        executor, config, command, env, timeout, capture, false, None,
    )
    .await
}

/// Same lifecycle as `execute`, plus the `docker_access` flag that decides whether the container
/// gets the Docker socket and the stack directory. The sync `POST /run` never sets it; pipeline
/// stages take the value from their stored `docker` setting. `deliver()` keeps its historical
/// per-subscriber flag and its own semantics — this entry point only exposes the shared executor.
pub async fn execute_with_access(
    executor: &Executor,
    config: &ExecutorConfig,
    command: &str,
    env: &[(String, String)],
    timeout: Duration,
    capture: Capture,
    docker_access: bool,
    data_dir: Option<&str>,
) -> ExecRun {
    execute_with_access_redacted(
        executor,
        config,
        command,
        env,
        timeout,
        capture,
        docker_access,
        data_dir,
        &[],
        None,
    )
    .await
}

/// Same as [`execute_with_access`], redacting `redactions` from the captured log **before** the
/// history limit cuts it. Redacting after `truncate` would persist a prefix of a secret that
/// crosses the boundary.
#[allow(clippy::too_many_arguments)]
pub async fn execute_with_access_redacted(
    executor: &Executor,
    config: &ExecutorConfig,
    command: &str,
    env: &[(String, String)],
    timeout: Duration,
    capture: Capture,
    docker_access: bool,
    data_dir: Option<&str>,
    redactions: &[String],
    live: Option<LiveSink>,
) -> ExecRun {
    execute_with_access_redacted_cancellable(
        executor,
        config,
        command,
        env,
        timeout,
        capture,
        docker_access,
        data_dir,
        redactions,
        live,
        None,
    )
    .await
}

/// Like [`execute_with_access_redacted`] but aborts when `cancel` becomes `true`.
#[allow(clippy::too_many_arguments)]
pub async fn execute_with_access_redacted_cancellable(
    executor: &Executor,
    config: &ExecutorConfig,
    command: &str,
    env: &[(String, String)],
    timeout: Duration,
    capture: Capture,
    docker_access: bool,
    data_dir: Option<&str>,
    redactions: &[String],
    live: Option<LiveSink>,
    cancel: Option<tokio::sync::watch::Receiver<bool>>,
) -> ExecRun {
    // Provision-engine dispatch guard: a builtin-looking but unknown action
    // name fails here, before anything is spawned. Known builtin names are
    // executed by the pipelines seam (which owns run/workspace context);
    // every other command keeps the legacy path below byte-for-byte.
    if let Err(err) = crate::provision_engine::builtin_action_for_command(command) {
        let detail = err.to_string();
        return ExecRun {
            detail: detail.clone(),
            error: Some(detail),
            ..Default::default()
        };
    }
    match executor {
        Executor::Docker(docker) => {
            let env_owned = data_dir
                .map(str::trim)
                .filter(|dir| !dir.is_empty())
                .map(|_| {
                    env_com_event_hub_data_dir(env, crate::destinations::EXECUTOR_DATA_TARGET)
                });
            docker_run(
                docker,
                config,
                command,
                env_owned.as_deref().unwrap_or(env),
                timeout,
                capture,
                docker_access,
                data_dir,
                redactions,
                live,
                cancel,
            )
            .await
        }
        Executor::Local => {
            let env_owned = data_dir
                .map(str::trim)
                .filter(|dir| !dir.is_empty())
                .map(|dir| env_com_event_hub_data_dir(env, dir));
            local_run(
                command,
                env_owned.as_deref().unwrap_or(env),
                timeout,
                capture,
                redactions,
                live,
                cancel,
            )
            .await
        }
        Executor::Unavailable(motivo) => ExecRun {
            detail: format!("docker unavailable: {motivo}"),
            error: Some(format!("docker unavailable: {motivo}")),
            ..Default::default()
        },
    }
}

pub async fn deliver(
    ctx: &DeliveryContext,
    event: &Event,
    subscriber: &CachedSubscriber,
    attempt_number: i64,
) -> Outcome {
    let command = subscriber.command.as_deref().unwrap_or("").trim().to_string();
    if command.is_empty() {
        return failure("subscriber kind=command without command definido");
    }

    let timeout = duracao_timeout(subscriber.timeout_ms, ctx.config.timeout_ms);
    // Só quem declarou um output paga a segunda leitura do log (stdout puro) no caminho Docker.
    let wants_stdout = !subscriber.sinks().is_empty();
    let mut env = montar_env(event, attempt_number);
    env.extend(env_do_executor(&ctx.config, &subscriber.env));

    let capture = Capture {
        stdout: wants_stdout,
        stderr: false,
        combined: true,
    };
    let run = execute_with_access(
        &ctx.executor,
        &ctx.config,
        &command,
        &env,
        timeout,
        capture,
        subscriber.docker,
        subscriber.data_dir.as_deref(),
    )
    .await;

    Outcome {
        ok: run.error.is_none() && !run.timed_out && run.code == Some(0),
        code: run.code,
        detail: run.detail,
        ms: run.ms,
        // O caminho histórico só expõe stdout quando a execução terminou sem erro nem timeout.
        stdout: (wants_stdout && run.error.is_none() && !run.timed_out)
            .then(|| truncate_stdout(&run.stdout)),
    }
}

/// Repassa ao executor as variáveis pedidas em `--executor-env` (global) e no `env` do
/// subscriber (M2d). Ausente no ambiente do hub não entra na execução; fica o aviso.
pub fn env_do_executor(config: &ExecutorConfig, subscriber_env: &[String]) -> Vec<(String, String)> {
    let mut names: Vec<String> = config.env.clone();
    for name in subscriber_env {
        if !names.iter().any(|existing| existing == name) {
            names.push(name.clone());
        }
    }
    let names = crate::models::normalize_env(&names);
    let (extras, ausentes) =
        coletar_env_executor(&names, |name| std::env::var(name).ok());
    for name in ausentes {
        tracing::warn!(
            "executor-env: {name} missing in environment of hub; not repassada to executor"
        );
    }
    extras
}

/// Id de uma execução síncrona (UUID v4), usado como `EVENT_HUB_EVENT_ID`.
///
/// Não existe linha em `events`: o id é só a identidade daquela execução para quem a pediu.
pub fn novo_id_run() -> String {
    use std::io::Read;

    let mut bytes = [0u8; 16];
    if let Ok(mut arquivo) = std::fs::File::open("/dev/urandom") {
        if arquivo.read_exact(&mut bytes).is_ok() {
            bytes[6] = (bytes[6] & 0x0f) | 0x40;
            bytes[8] = (bytes[8] & 0x3f) | 0x80;
            return format!(
                "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-\
                 {:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
                bytes[0],
                bytes[1],
                bytes[2],
                bytes[3],
                bytes[4],
                bytes[5],
                bytes[6],
                bytes[7],
                bytes[8],
                bytes[9],
                bytes[10],
                bytes[11],
                bytes[12],
                bytes[13],
                bytes[14],
                bytes[15]
            );
        }
    }

    // Sem /dev/urandom (não é o caso do Linux em produção): ainda assim um id único o bastante
    // para correlacionar a execução no log.
    use std::sync::atomic::{AtomicU64, Ordering};
    static SEQ: AtomicU64 = AtomicU64::new(0);
    let agora = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or_default();
    let seq = SEQ.fetch_add(1, Ordering::Relaxed);
    format!(
        "{:08x}-{:04x}-4{:03x}-8{:03x}-{:012x}",
        (agora >> 32) as u32,
        (agora >> 16) as u16,
        (agora & 0xfff) as u16,
        (seq & 0xfff) as u16,
        agora & 0xffff_ffff_ffff
    )
}

/// Rotulo that the hub poe in every container of the executor — and the that the faxina of the boot filtra.
///
/// Filtrar by rotulo (and not by the image) importa: the image of the executor also roda outside
/// of the hub, and the filtro by image levaria container alheio junto.
pub const ROTULO_EXECUTOR: &str = "event-hub.executor";

/// Bind mount of the configured scripts directory into the disposable container, read-only.
///
/// The commands live OUTSIDE the image on purpose: a new script is a new file in this
/// directory, picked up by the next delivery — no `docker build`, no restart. Empty config
/// means "no mount", and then the container dispatches only what its image carries.
///
/// `source` must be an absolute path of the HOST: the Docker daemon resolves it, not the hub.
fn scripts_mount(dir: &str) -> Option<Mount> {
    let source = dir.trim();
    if source.is_empty() {
        return None;
    }
    Some(Mount {
        typ: Some(MountTypeEnum::BIND),
        source: Some(source.to_string()),
        target: Some(crate::destinations::EXECUTOR_SCRIPTS_TARGET.to_string()),
        read_only: Some(true),
        ..Default::default()
    })
}

/// Where the Docker socket appears inside the executor container.
const EXECUTOR_DOCKER_SOCKET_TARGET: &str = "/var/run/docker.sock";

/// Where the compose stack directory appears inside the executor container.
const EXECUTOR_STACK_TARGET: &str = "/stack";

/// Mounts of the disposable container: `/scripts` (read-only) is always there when configured.
///
/// A subscriber that declares `docker: true` additionally gets the Docker socket (read-write,
/// with source `config.socket`) and, when `stack_dir` is configured, the stack directory
/// read-only at `/stack`. A declared `data_dir` (HOST absolute path) is bound READ-WRITE at
/// `/data`, always as the last mount; absent/blank keeps the historical mounts byte-identical.
fn executor_mounts(
    config: &ExecutorConfig,
    docker: bool,
    data_dir: Option<&str>,
) -> Option<Vec<Mount>> {
    let mut mounts: Vec<Mount> = scripts_mount(&config.scripts).into_iter().collect();

    if docker {
        mounts.push(Mount {
            typ: Some(MountTypeEnum::BIND),
            source: Some(config.socket.clone()),
            target: Some(EXECUTOR_DOCKER_SOCKET_TARGET.to_string()),
            read_only: Some(false),
            ..Default::default()
        });

        let stack = config.stack_dir.trim();
        if !stack.is_empty() {
            mounts.push(Mount {
                typ: Some(MountTypeEnum::BIND),
                source: Some(stack.to_string()),
                target: Some(EXECUTOR_STACK_TARGET.to_string()),
                read_only: Some(true),
                ..Default::default()
            });
        }

        // Writable clone root (spec 12): only for docker stages of a pipeline run whose
        // bootstrap produced a clone; the stage works on this copy, never on the
        // read-only /stack. Absent/blank keeps the historical mounts byte-identical.
        let writable = config.writable_root.trim();
        if !writable.is_empty() {
            mounts.push(Mount {
                typ: Some(MountTypeEnum::BIND),
                source: Some(writable.to_string()),
                target: Some(crate::destinations::EXECUTOR_WRITABLE_TARGET.to_string()),
                read_only: Some(false),
                ..Default::default()
            });
        }
    }

    if let Some(data_dir) = data_dir.map(str::trim).filter(|dir| !dir.is_empty()) {
        mounts.push(Mount {
            typ: Some(MountTypeEnum::BIND),
            source: Some(data_dir.to_string()),
            target: Some(crate::destinations::EXECUTOR_DATA_TARGET.to_string()),
            read_only: Some(false),
            ..Default::default()
        });
    }

    if mounts.is_empty() {
        None
    } else {
        Some(mounts)
    }
}

fn executor_env_strings(env: &[(String, String)], peer_routes: &str) -> Vec<String> {
    let mut out: Vec<String> = env.iter().map(|(k, v)| format!("{k}={v}")).collect();
    let routes = peer_routes.trim();
    if !routes.is_empty() {
        out.push(format!("GATEWAY_PEER_ROUTES={routes}"));
    }
    out
}

fn executor_host_config(config: &ExecutorConfig, docker_access: bool, data_dir: Option<&str>) -> HostConfig {
    let limits = config.limits.read().unwrap_or_else(|e| e.into_inner()).clone();
    HostConfig {
        auto_remove: Some(false),
        network_mode: if config.network.is_empty() {
            None
        } else {
            Some(config.network.clone())
        },
        // Captura east-west opt-in: o entrypoint injeta rotas /32 no proprio netns.
        cap_add: (!config.peer_routes.trim().is_empty()).then(|| vec!["NET_ADMIN".to_string()]),
        mounts: executor_mounts(config, docker_access, data_dir),
        memory: limits.memory_bytes(),
        nano_cpus: limits.nano_cpus(),
        ..Default::default()
    }
}

async fn docker_run(
    docker: &Docker,
    config: &ExecutorConfig,
    command: &str,
    env: &[(String, String)],
    timeout: Duration,
    capture: Capture,
    docker_access: bool,
    data_dir: Option<&str>,
    redactions: &[String],
    live: Option<LiveSink>,
    mut cancel: Option<tokio::sync::watch::Receiver<bool>>,
) -> ExecRun {
    let start = Instant::now();

    let host_config = executor_host_config(config, docker_access, data_dir);
    let body = Config {
        image: Some(config.image.clone()),
        cmd: Some(vec![command.to_string()]),
        env: Some(executor_env_strings(env, &config.peer_routes)),
        attach_stdout: Some(true),
        attach_stderr: Some(true),
        labels: Some(std::collections::HashMap::from([(
            ROTULO_EXECUTOR.to_string(),
            "1".to_string(),
        )])),
        host_config: Some(host_config),
        ..Default::default()
    };

    let id = match docker
        .create_container(None::<CreateContainerOptions<String>>, body)
        .await
    {
        Ok(response) => response.id,
        Err(e) => {
            let detail = format!("docker create: {e}");
            return ExecRun {
                detail: detail.clone(),
                ms: start.elapsed().as_millis() as u64,
                error: Some(detail),
                ..Default::default()
            };
        }
    };

    // Live follow (best-effort): replay + stream chunks while the container
    // runs. The authoritative final logs are still read after the wait below.
    let live_handle = live.map(|sink| {
        let docker = docker.clone();
        let id = id.clone();
        tokio::spawn(async move {
            let opcoes = LogsOptions::<String> {
                stdout: true,
                stderr: true,
                follow: true,
                tail: "all".to_string(),
                ..Default::default()
            };
            let mut stream = docker.logs(&id, Some(opcoes));
            while let Some(item) = stream.next().await {
                match item {
                    Ok(bloco) => {
                        if sink
                            .send(String::from_utf8_lossy(bloco.as_ref()).into_owned())
                            .await
                            .is_err()
                        {
                            break;
                        }
                    }
                    Err(_) => break,
                }
            }
        })
    });

    let wait = async {
        docker
            .start_container(&id, None::<StartContainerOptions<String>>)
            .await?;

        let mut stream = docker.wait_container(&id, None::<WaitContainerOptions<String>>);
        if let Some(item) = stream.next().await {
            match item {
                Ok(response) => return Ok::<Option<i64>, anyhow::Error>(Some(response.status_code)),
                Err(ErrorDocker::DockerContainerWaitError { code, .. }) => return Ok(Some(code)),
                Err(e) => return Err(e.into()),
            }
        }
        Ok(None)
    };

    enum DockerWait {
        Done(Result<Option<i64>, anyhow::Error>),
        Timeout,
        Cancelled,
    }
    let wait_out = if let Some(mut rx) = cancel.take() {
        if *rx.borrow() {
            DockerWait::Cancelled
        } else {
            let timeout_fut = tokio::time::sleep(timeout);
            tokio::pin!(timeout_fut);
            let mut wait_fut = Box::pin(wait);
            loop {
                tokio::select! {
                    res = &mut wait_fut => break DockerWait::Done(res),
                    _ = &mut timeout_fut => break DockerWait::Timeout,
                    changed = rx.changed() => {
                        if changed.is_err() || *rx.borrow() {
                            break DockerWait::Cancelled;
                        }
                    }
                }
            }
        }
    } else {
        match tokio::time::timeout(timeout, wait).await {
            Ok(res) => DockerWait::Done(res),
            Err(_) => DockerWait::Timeout,
        }
    };

    let (code, estourou, cancelado, error) = match wait_out {
        DockerWait::Done(Ok(Some(code))) => (Some(code), false, false, None),
        DockerWait::Done(Ok(None)) => (None, false, false, None),
        DockerWait::Done(Err(e)) => (None, false, false, Some(e.to_string())),
        DockerWait::Timeout => {
            let _ = docker
                .kill_container(&id, Some(KillContainerOptions { signal: "SIGKILL" }))
                .await;
            (None, true, false, None)
        }
        DockerWait::Cancelled => {
            let _ = docker
                .kill_container(&id, Some(KillContainerOptions { signal: "SIGKILL" }))
                .await;
            (None, false, true, None)
        }
    };

    if cancelado {
        if let Some(handle) = live_handle {
            handle.abort();
        }
        let _ = docker
            .remove_container(
                &id,
                Some(RemoveContainerOptions {
                    force: true,
                    ..Default::default()
                }),
            )
            .await;
        return ExecRun {
            code: None,
            detail: "cancelled".to_string(),
            ms: start.elapsed().as_millis() as u64,
            timed_out: false,
            error: Some("cancelled".to_string()),
            ..Default::default()
        };
    }

    // Tudo é lido ANTES de remover. `combined` é o texto histórico de `attempts.output`;
    // `stdout`/`stderr` puros só são lidos quando quem chamou os pediu (um run síncrono).
    let logs = if capture.combined {
        docker_logs(docker, &id, true, true).await
    } else {
        String::new()
    };
    // Redact before the history limit slices the text: a secret crossing the boundary would
    // otherwise be persisted as a prefix.
    let logs = redact_secrets(&logs, redactions);
    let stdout = if capture.stdout {
        docker_logs(docker, &id, true, false).await
    } else {
        String::new()
    };
    let stderr = if capture.stderr {
        docker_logs(docker, &id, false, true).await
    } else {
        String::new()
    };

    if let Some(handle) = live_handle {
        handle.abort();
    }

    let _ = docker
        .remove_container(
            &id,
            Some(RemoveContainerOptions {
                force: true,
                ..Default::default()
            }),
        )
        .await;

    let ms = start.elapsed().as_millis() as u64;

    if estourou {
        return ExecRun {
            code: None,
            stdout,
            stderr,
            detail: format!("timeout of {}ms{}", timeout.as_millis(), suffix(&logs)),
            ms,
            timed_out: true,
            error: None,
            telemetry_json: None,
        };
    }
    if let Some(error) = error {
        return ExecRun {
            code: None,
            stdout,
            stderr,
            detail: format!("docker: {error}{}", suffix(&logs)),
            ms,
            timed_out: false,
            error: Some(error),
            telemetry_json: None,
        };
    }

    ExecRun {
        code: code.map(|c| c as i32),
        stdout,
        stderr,
        detail: truncate(&logs),
        ms,
        timed_out: false,
        error: None,
        telemetry_json: None,
    }
}

async fn docker_logs(docker: &Docker, id: &str, stdout: bool, stderr: bool) -> String {
    let opcoes = LogsOptions::<String> {
        stdout,
        stderr,
        tail: "all".to_string(),
        ..Default::default()
    };

    let mut stream = docker.logs(id, Some(opcoes));
    let mut buffer = String::new();
    while let Some(item) = stream.next().await {
        match item {
            Ok(bloco) => buffer.push_str(&String::from_utf8_lossy(bloco.as_ref())),
            Err(_) => break,
        }
    }
    buffer
}

fn kill_local_process_group(child: &mut tokio::process::Child) {
    #[cfg(unix)]
    if let Some(pid) = child.id() {
        // Targeted kill of this run's process group only (pgid == pid because process_group(0)).
        let _ = std::process::Command::new("kill")
            .args(["-TERM", &format!("-{pid}")])
            .status();
        let _ = std::process::Command::new("kill")
            .args(["-KILL", &format!("-{pid}")])
            .status();
    }
    let _ = child.start_kill();
}

async fn local_run(
    command: &str,
    env: &[(String, String)],
    timeout: Duration,
    capture: Capture,
    redactions: &[String],
    live: Option<LiveSink>,
    cancel: Option<tokio::sync::watch::Receiver<bool>>,
) -> ExecRun {
    let start = Instant::now();

    let mut cmd = Command::new(command);
    for (key, value) in env {
        cmd.env(key, value);
    }
    cmd.stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        cmd.process_group(0);
    }

    let mut filho = match cmd.spawn() {
        Ok(filho) => filho,
        Err(e) => {
            let detail = format!("executando command local: {e}");
            return ExecRun {
                detail: detail.clone(),
                ms: start.elapsed().as_millis() as u64,
                error: Some(detail),
                ..Default::default()
            };
        }
    };

    // Live/manual path: drain pipes while watching timeout/cancel.
    let stdout_buf = Arc::new(Mutex::new(String::new()));
    let stderr_buf = Arc::new(Mutex::new(String::new()));
    let mut readers = Vec::new();
    if let Some(mut pipe) = filho.stdout.take() {
        let buf = Arc::clone(&stdout_buf);
        let sink = live.clone();
        readers.push(tokio::spawn(async move {
            let mut chunk = [0u8; 8192];
            let mut live_on = sink.is_some();
            loop {
                match pipe.read(&mut chunk).await {
                    Ok(0) | Err(_) => break,
                    Ok(n) => {
                        let text = String::from_utf8_lossy(&chunk[..n]).into_owned();
                        if let Ok(mut guard) = buf.lock() {
                            guard.push_str(&text);
                        }
                        if live_on {
                            if let Some(s) = &sink {
                                if s.send(text).await.is_err() {
                                    live_on = false;
                                }
                            }
                        }
                    }
                }
            }
        }));
    }
    if let Some(mut pipe) = filho.stderr.take() {
        let buf = Arc::clone(&stderr_buf);
        let sink = live.clone();
        readers.push(tokio::spawn(async move {
            let mut chunk = [0u8; 8192];
            let mut live_on = sink.is_some();
            loop {
                match pipe.read(&mut chunk).await {
                    Ok(0) | Err(_) => break,
                    Ok(n) => {
                        let text = String::from_utf8_lossy(&chunk[..n]).into_owned();
                        if let Ok(mut guard) = buf.lock() {
                            guard.push_str(&text);
                        }
                        if live_on {
                            if let Some(s) = &sink {
                                if s.send(text).await.is_err() {
                                    live_on = false;
                                }
                            }
                        }
                    }
                }
            }
        }));
    }
    drop(live);

    let mut cancel_rx = cancel;
    let wait_status = async {
        let status_fut = filho.wait();
        tokio::pin!(status_fut);
        loop {
            if let Some(rx) = cancel_rx.as_mut() {
                if *rx.borrow() {
                    return Err("cancelled".to_string());
                }
                tokio::select! {
                    res = &mut status_fut => {
                        return res.map_err(|e| format!("executando command local: {e}"));
                    }
                    changed = rx.changed() => {
                        if changed.is_err() || *rx.borrow() {
                            return Err("cancelled".to_string());
                        }
                    }
                }
            } else {
                return status_fut.await.map_err(|e| format!("executando command local: {e}"));
            }
        }
    };

    match tokio::time::timeout(timeout, wait_status).await {
        Ok(Ok(status)) => {
            for reader in readers {
                let _ = tokio::time::timeout(Duration::from_secs(5), reader).await;
            }
            let ms = start.elapsed().as_millis() as u64;
            let stdout_full = stdout_buf.lock().map(|g| g.clone()).unwrap_or_default();
            let stderr_full = stderr_buf.lock().map(|g| g.clone()).unwrap_or_default();
            let mut text = stdout_full.clone();
            if !stderr_full.is_empty() {
                if !text.is_empty() {
                    text.push('\n');
                }
                text.push_str(&stderr_full);
            }
            let code = status.code();
            let text = redact_secrets(&text, redactions);
            let mut detail = truncate(&text);
            if code != Some(0) && detail.trim().is_empty() {
                detail = match code {
                    Some(code) => format!("exit {code}"),
                    None => "encerrado by sinal".to_string(),
                };
            }
            ExecRun {
                code,
                stdout: if capture.stdout { stdout_full } else { String::new() },
                stderr: if capture.stderr { stderr_full } else { String::new() },
                detail,
                ms,
                timed_out: false,
                error: None,
                telemetry_json: None,
            }
        }
        Ok(Err(msg)) if msg == "cancelled" => {
            kill_local_process_group(&mut filho);
            for reader in readers { reader.abort(); }
            ExecRun {
                code: None,
                detail: "cancelled".to_string(),
                ms: start.elapsed().as_millis() as u64,
                timed_out: false,
                error: Some("cancelled".to_string()),
                ..Default::default()
            }
        }
        Ok(Err(msg)) => {
            kill_local_process_group(&mut filho);
            for reader in readers { reader.abort(); }
            ExecRun {
                detail: msg.clone(),
                ms: start.elapsed().as_millis() as u64,
                error: Some(msg),
                ..Default::default()
            }
        }
        Err(_) => {
            kill_local_process_group(&mut filho);
            for reader in readers { reader.abort(); }
            ExecRun {
                code: None,
                detail: format!("timeout of {}ms", timeout.as_millis()),
                ms: start.elapsed().as_millis() as u64,
                timed_out: true,
                ..Default::default()
            }
        }
    }
}

/// Live local execution: piped readers forward chunks to the sink as they are
/// produced and keep the full stdout/stderr for the final detail, preserving
/// the buffered path's semantics (concat order, redact, truncate, timeout
/// string). Partial output on timeout exists only in the live chunks.
async fn local_run_live(
    mut child: tokio::process::Child,
    timeout: Duration,
    capture: Capture,
    redactions: &[String],
    sink: LiveSink,
    start: Instant,
) -> ExecRun {
    let stdout_buf = Arc::new(Mutex::new(String::new()));
    let stderr_buf = Arc::new(Mutex::new(String::new()));
    let mut readers = Vec::new();
    if let Some(mut pipe) = child.stdout.take() {
        let buf = Arc::clone(&stdout_buf);
        let sink = sink.clone();
        readers.push(tokio::spawn(async move {
            let mut chunk = [0u8; 8192];
            let mut live_on = true;
            loop {
                match pipe.read(&mut chunk).await {
                    Ok(0) | Err(_) => break,
                    Ok(n) => {
                        let text = String::from_utf8_lossy(&chunk[..n]).into_owned();
                        if let Ok(mut guard) = buf.lock() {
                            guard.push_str(&text);
                        }
                        if live_on && sink.send(text).await.is_err() {
                            live_on = false;
                        }
                    }
                }
            }
        }));
    }
    if let Some(mut pipe) = child.stderr.take() {
        let buf = Arc::clone(&stderr_buf);
        let sink = sink.clone();
        readers.push(tokio::spawn(async move {
            let mut chunk = [0u8; 8192];
            let mut live_on = true;
            loop {
                match pipe.read(&mut chunk).await {
                    Ok(0) | Err(_) => break,
                    Ok(n) => {
                        let text = String::from_utf8_lossy(&chunk[..n]).into_owned();
                        if let Ok(mut guard) = buf.lock() {
                            guard.push_str(&text);
                        }
                        if live_on && sink.send(text).await.is_err() {
                            live_on = false;
                        }
                    }
                }
            }
        }));
    }
    drop(sink);

    match tokio::time::timeout(timeout, child.wait()).await {
        Ok(Ok(status)) => {
            for reader in readers {
                let _ = tokio::time::timeout(Duration::from_secs(5), reader).await;
            }
            let ms = start.elapsed().as_millis() as u64;
            let stdout_full = stdout_buf.lock().map(|g| g.clone()).unwrap_or_default();
            let stderr_full = stderr_buf.lock().map(|g| g.clone()).unwrap_or_default();
            let mut text = stdout_full.clone();
            if !stderr_full.is_empty() {
                if !text.is_empty() {
                    text.push('\n');
                }
                text.push_str(&stderr_full);
            }
            let code = status.code();
            let text = redact_secrets(&text, redactions);
            let mut detail = truncate(&text);
            if code != Some(0) && detail.trim().is_empty() {
                detail = match code {
                    Some(code) => format!("exit {code}"),
                    None => "encerrado by sinal".to_string(),
                };
            }
            ExecRun {
                code,
                stdout: if capture.stdout {
                    stdout_full
                } else {
                    String::new()
                },
                stderr: if capture.stderr {
                    stderr_full
                } else {
                    String::new()
                },
                detail,
                ms,
                timed_out: false,
                error: None,
                telemetry_json: None,
            }
        }
        Ok(Err(e)) => {
            for reader in readers {
                reader.abort();
            }
            let detail = format!("executando command local: {e}");
            ExecRun {
                detail: detail.clone(),
                ms: start.elapsed().as_millis() as u64,
                error: Some(detail),
                ..Default::default()
            }
        }
        Err(_) => {
            let _ = child.kill().await;
            for reader in readers {
                reader.abort();
            }
            ExecRun {
                code: None,
                detail: format!("timeout of {}ms", timeout.as_millis()),
                ms: start.elapsed().as_millis() as u64,
                timed_out: true,
                ..Default::default()
            }
        }
    }
}

fn duracao_timeout(do_subscriber: Option<i64>, default: u64) -> Duration {
    let ms = match do_subscriber {
        Some(value) if value > 0 => value as u64,
        _ => default,
    };
    Duration::from_millis(ms.max(1))
}

fn montar_env(event: &Event, attempt_number: i64) -> Vec<(String, String)> {
    vec![
        ("EVENT_HUB_EVENT_ID".to_string(), event.id.to_string()),
        ("EVENT_HUB_ATTEMPT".to_string(), attempt_number.to_string()),
        ("EVENT_HUB_EVENT".to_string(), event.payload.clone()),
    ]
}

/// `EVENT_HUB_DATA_DIR` for one execution: any pre-existing entry is replaced, never duplicated
/// (a stale value forwarded from the hub environment must not shadow the declared mount).
fn env_com_event_hub_data_dir(env: &[(String, String)], valor: &str) -> Vec<(String, String)> {
    let mut ajustado: Vec<(String, String)> = env
        .iter()
        .filter(|(name, _)| name != "EVENT_HUB_DATA_DIR")
        .cloned()
        .collect();
    ajustado.push(("EVENT_HUB_DATA_DIR".to_string(), valor.to_string()));
    ajustado
}

/// Repassa of the environment of the hub the variables pedidas in `--executor-env`
/// (same contrato of `docker run -e NOME`). Name without value in the hub not enters
/// in the delivery; the ausencia and devolvida for ser registrada in the log.
fn coletar_env_executor(
    names: &[String],
    obter: impl Fn(&str) -> Option<String>,
) -> (Vec<(String, String)>, Vec<String>) {
    let mut presentes = Vec::new();
    let mut ausentes = Vec::new();
    for name in names {
        match obter(name) {
            Some(value) => presentes.push((name.clone(), value)),
            None => ausentes.push(name.clone()),
        }
    }
    (presentes, ausentes)
}

fn truncate(text: &str) -> String {
    if text.chars().count() <= OUTPUT_LIMIT {
        return text.to_string();
    }
    let cortado: String = text.chars().take(OUTPUT_LIMIT).collect();
    format!("{cortado}...[truncado]")
}

/// Corte do stdout que vira mensagem de stream. Teto maior que o do histórico porque aqui o dado
/// é o produto (um lote de N mensagens), não um resumo de log.
fn truncate_stdout(text: &str) -> String {
    if text.chars().count() <= STDOUT_LIMIT {
        return text.to_string();
    }
    let cortado: String = text.chars().take(STDOUT_LIMIT).collect();
    format!("{cortado}...[truncado]")
}

fn suffix(output: &str) -> String {
    if output.trim().is_empty() {
        String::new()
    } else {
        format!(": {}", truncate(output))
    }
}

fn failure(motivo: &str) -> Outcome {
    Outcome {
        ok: false,
        code: None,
        detail: motivo.to_string(),
        ms: 0,
        stdout: None,
    }
}

#[cfg(test)]
mod tests {
    use super::{
        coletar_env_executor, executor_env_strings, executor_host_config, executor_mounts,
        scripts_mount, ExecutorConfig,
    };
    use bollard::models::MountTypeEnum;

    fn executor_config(scripts: &str, stack_dir: &str, socket: &str) -> ExecutorConfig {
        ExecutorConfig {
            socket: socket.to_string(),
            image: "hub-executor:local".to_string(),
            network: String::new(),
            timeout_ms: 60000,
            env: Vec::new(),
            peer_routes: String::new(),
            scripts: scripts.to_string(),
            bootstrap_dir: String::new(),
            stack_dir: stack_dir.to_string(),
            writable_root: String::new(),
            run_timeout_max_ms: 60000,
            limits: std::sync::Arc::new(std::sync::RwLock::new(
                crate::destinations::ExecutorLimits::default(),
            )),
        }
    }

    #[test]
    fn executor_env_repassa_presentes_e_lista_ausentes() {
        let names = vec!["SONARR_API_KEY".to_string(), "FALTA".to_string()];
        let (presentes, ausentes) =
            coletar_env_executor(&names, |n| (n == "SONARR_API_KEY").then(|| "secret".to_string()));

        assert_eq!(
            presentes,
            vec![("SONARR_API_KEY".to_string(), "secret".to_string())]
        );
        assert_eq!(ausentes, vec!["FALTA".to_string()]);
    }

    #[test]
    fn executor_env_empty_forwards_nothing() {
        let (presentes, ausentes) = coletar_env_executor(&[], |_| Some("x".to_string()));
        assert!(presentes.is_empty());
        assert!(ausentes.is_empty());
    }

    #[test]
    fn peer_routes_adicionam_cap_net_admin_e_env() {
        let mut config = executor_config("", "", "");
        config.peer_routes = " 172.23.0.9=172.23.0.2 ".to_string();
        let host = executor_host_config(&config, false, None);
        assert_eq!(host.cap_add, Some(vec!["NET_ADMIN".to_string()]));
        assert_eq!(
            executor_env_strings(&[], &config.peer_routes),
            vec!["GATEWAY_PEER_ROUTES=172.23.0.9=172.23.0.2".to_string()]
        );
        let sem = executor_config("", "", "");
        assert!(executor_host_config(&sem, false, None).cap_add.is_none());
        assert!(executor_env_strings(&[], &sem.peer_routes).is_empty());
    }

    #[test]
    fn scripts_dir_becomes_read_only_bind_mount_at_scripts() {
        let mount = scripts_mount("  /srv/commands  ").expect("mount");

        assert_eq!(mount.source.as_deref(), Some("/srv/commands"));
        assert_eq!(mount.target.as_deref(), Some("/scripts"));
        assert_eq!(mount.typ, Some(MountTypeEnum::BIND));
        assert_eq!(mount.read_only, Some(true));
    }

    #[test]
    fn empty_scripts_dir_mounts_nothing() {
        assert!(scripts_mount("").is_none());
        assert!(scripts_mount("   ").is_none());
    }

    #[test]
    fn executor_mounts_without_docker_keeps_only_scripts() {
        let config = executor_config("/srv/commands", "/srv/stack", "/var/run/docker.sock");
        let mounts = executor_mounts(&config, false, None).expect("scripts mount");

        assert_eq!(mounts.len(), 1);
        assert_eq!(mounts[0].source.as_deref(), Some("/srv/commands"));
        assert_eq!(mounts[0].target.as_deref(), Some("/scripts"));
        assert_eq!(mounts[0].typ, Some(MountTypeEnum::BIND));
        assert_eq!(mounts[0].read_only, Some(true));
    }

    #[test]
    fn executor_mounts_without_docker_and_empty_scripts_mounts_nothing() {
        let config = executor_config("", "/srv/stack", "/var/run/docker.sock");
        assert!(executor_mounts(&config, false, None).is_none());
    }

    #[test]
    fn executor_mounts_with_docker_adds_socket_rw_and_stack_ro() {
        let config = executor_config("/srv/commands", "/srv/stack", "/run/host-docker.sock");
        let mounts = executor_mounts(&config, true, None).expect("mounts");

        assert_eq!(mounts.len(), 3);

        assert_eq!(mounts[0].source.as_deref(), Some("/srv/commands"));
        assert_eq!(mounts[0].target.as_deref(), Some("/scripts"));
        assert_eq!(mounts[0].read_only, Some(true));

        assert_eq!(mounts[1].source.as_deref(), Some("/run/host-docker.sock"));
        assert_eq!(mounts[1].target.as_deref(), Some("/var/run/docker.sock"));
        assert_eq!(mounts[1].typ, Some(MountTypeEnum::BIND));
        assert_eq!(mounts[1].read_only, Some(false));

        assert_eq!(mounts[2].source.as_deref(), Some("/srv/stack"));
        assert_eq!(mounts[2].target.as_deref(), Some("/stack"));
        assert_eq!(mounts[2].typ, Some(MountTypeEnum::BIND));
        assert_eq!(mounts[2].read_only, Some(true));
    }

    #[test]
    fn executor_mounts_with_writable_root_adds_rw_work_only_for_docker() {
        let mut config = executor_config("/srv/commands", "/srv/stack", "/run/host-docker.sock");
        config.writable_root = "/srv/clone-root".to_string();
        let mounts = executor_mounts(&config, true, Some("/srv/data")).expect("mounts");

        // scripts ro, socket rw, stack ro, writable rw at /work, data_dir rw last.
        assert_eq!(mounts.len(), 5);
        let work = &mounts[3];
        assert_eq!(work.source.as_deref(), Some("/srv/clone-root"));
        assert_eq!(
            work.target.as_deref(),
            Some(crate::destinations::EXECUTOR_WRITABLE_TARGET)
        );
        assert_eq!(work.read_only, Some(false));
        assert_eq!(
            mounts[4].target.as_deref(),
            Some(crate::destinations::EXECUTOR_DATA_TARGET)
        );

        // Without docker the writable root is never mounted (host stages run on the host fs).
        let local = executor_mounts(&config, false, None).expect("mounts");
        assert_eq!(local.len(), 1);
        assert!(local
            .iter()
            .all(|mount| mount.target.as_deref()
                != Some(crate::destinations::EXECUTOR_WRITABLE_TARGET)));
    }

    #[test]
    fn executor_host_config_applies_resource_limits_when_set() {
        let config = executor_config("/srv/commands", "/srv/stack", "/var/run/docker.sock");
        *config.limits.write().unwrap() = crate::destinations::ExecutorLimits {
            memory_mb: Some(512),
            cpus: Some(1.5),
        };

        let host = executor_host_config(&config, false, None);

        assert_eq!(host.memory, Some(512 * 1024 * 1024));
        assert_eq!(host.nano_cpus, Some(1_500_000_000));
        assert_eq!(host.auto_remove, Some(false));
    }

    #[test]
    fn executor_host_config_omits_limits_when_unset() {
        let config = executor_config("/srv/commands", "/srv/stack", "/var/run/docker.sock");

        let host = executor_host_config(&config, false, None);

        assert_eq!(host.memory, None);
        assert_eq!(host.nano_cpus, None);
    }

    #[test]
    fn executor_mounts_with_docker_and_empty_stack_adds_only_socket() {
        let config = executor_config("/srv/commands", "", "/var/run/docker.sock");
        let mounts = executor_mounts(&config, true, None).expect("mounts");

        assert_eq!(mounts.len(), 2);
        assert_eq!(mounts[0].target.as_deref(), Some("/scripts"));
        assert_eq!(mounts[1].target.as_deref(), Some("/var/run/docker.sock"));
        assert_eq!(mounts[1].read_only, Some(false));
        assert!(mounts
            .iter()
            .all(|mount| mount.target.as_deref() != Some("/stack")));
    }

    #[test]
    fn executor_mounts_with_data_dir_adds_rw_bind_at_data_last() {
        let config = executor_config("/srv/commands", "/srv/stack", "/var/run/docker.sock");
        let mounts = executor_mounts(&config, true, Some("/srv/hub-data")).expect("mounts");

        assert_eq!(mounts.len(), 4);
        let data = mounts.last().expect("last mount");
        assert_eq!(data.source.as_deref(), Some("/srv/hub-data"));
        assert_eq!(data.target.as_deref(), Some("/data"));
        assert_eq!(data.typ, Some(MountTypeEnum::BIND));
        assert_eq!(data.read_only, Some(false));
    }

    #[test]
    fn executor_mounts_with_data_dir_without_scripts_mounts_only_data() {
        let config = executor_config("", "", "/var/run/docker.sock");
        let mounts = executor_mounts(&config, false, Some("  /srv/hub-data  ")).expect("mounts");

        assert_eq!(mounts.len(), 1);
        assert_eq!(mounts[0].source.as_deref(), Some("/srv/hub-data"));
        assert_eq!(mounts[0].target.as_deref(), Some("/data"));
        assert_eq!(mounts[0].read_only, Some(false));
    }

    #[test]
    fn executor_mounts_without_data_dir_keeps_historical_mounts() {
        let config = executor_config("/srv/commands", "/srv/stack", "/var/run/docker.sock");
        for data_dir in [None, Some(""), Some("   ")] {
            let mounts = executor_mounts(&config, true, data_dir).expect("mounts");
            assert_eq!(mounts.len(), 3, "data_dir={data_dir:?}");
            assert!(mounts
                .iter()
                .all(|mount| mount.target.as_deref() != Some("/data")));
        }
    }

    #[test]
    fn env_data_dir_substitui_entrada_existente_sem_duplicar() {
        let env = vec![
            ("EVENT_HUB_DATA_DIR".to_string(), "/stale".to_string()),
            ("OTHER".to_string(), "1".to_string()),
        ];
        let ajustado = super::env_com_event_hub_data_dir(&env, "/data");

        assert_eq!(
            ajustado
                .iter()
                .filter(|(name, _)| name == "EVENT_HUB_DATA_DIR")
                .count(),
            1
        );
        assert!(ajustado.contains(&("EVENT_HUB_DATA_DIR".to_string(), "/data".to_string())));
        assert!(ajustado.contains(&("OTHER".to_string(), "1".to_string())));
        assert!(!ajustado.contains(&("EVENT_HUB_DATA_DIR".to_string(), "/stale".to_string())));
    }

    #[tokio::test]
    async fn local_live_sink_delivers_chunks_during_run() {
        // DURANTE: com sink vivo, chunk chega enquanto o processo ainda roda
        // (script dorme 2x1s); o ExecRun final mantem a semantica de hoje.
        let secret = "SEGREDO-LIVE-xyz";
        let dir = std::env::temp_dir().join(format!("nrv-live-sink-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("tmp dir");
        let script = dir.join("stub.sh");
        std::fs::write(
            &script,
            "#!/bin/sh\nprintf 'PROGRESS 1/17 primeira secao\\n'\nsleep 1\nprintf 'token=%s\\n' 'SEGREDO-LIVE-xyz'\nprintf 'PROGRESS 2/17 segunda secao\\n'\nsleep 1\nprintf 'PROGRESS 3/17 terceira secao\\n'\n",
        )
        .expect("script");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755));
        }
        let (tx, mut rx) = tokio::sync::mpsc::channel::<String>(64);
        let started = std::time::Instant::now();
        let script_str = script.to_str().expect("path").to_string();
        let redactions = vec![secret.to_string()];
        let handle = tokio::spawn(async move {
            super::local_run(
                &script_str,
                &[],
                std::time::Duration::from_secs(30),
                super::Capture {
                    stdout: true,
                    stderr: false,
                    combined: true,
                },
                &redactions,
                Some(tx),
                None,
            )
            .await
        });
        let first = tokio::time::timeout(std::time::Duration::from_millis(900), rx.recv())
            .await
            .expect("primeiro chunk DURANTE o run")
            .expect("sink aberto");
        assert!(first.contains("PROGRESS 1/17"), "primeiro chunk durante: {first}");
        assert!(
            started.elapsed() < std::time::Duration::from_millis(1900),
            "chunk so chegou depois do fim: {:?}",
            started.elapsed()
        );
        let result = handle.await.expect("join local_run");
        assert_eq!(result.code, Some(0));
        assert!(result.detail.contains("PROGRESS 3/17"), "detail final: {}", result.detail);
        assert!(!result.detail.contains(secret), "segredo vazou no detail: {}", result.detail);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
