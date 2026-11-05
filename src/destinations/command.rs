#![allow(deprecated)]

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
use tokio::process::Command;

use super::{DeliveryContext, Executor, ExecutorConfig, Outcome};
use crate::cache::CachedSubscriber;
use crate::models::Event;
use crate::stream::STDOUT_LIMIT;

/// Tamanho maximo of stdout+stderr persistido in `attempts.output`.
pub const OUTPUT_LIMIT: usize = 2000;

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
    let wants_stdout = subscriber.stream_topic().is_some();
    let mut env = montar_env(event, attempt_number);
    let (extras, ausentes) =
        coletar_env_executor(&ctx.config.env, |name| std::env::var(name).ok());
    for name in ausentes {
        tracing::warn!(
            "executor-env: {name} missing in environment of hub; not repassada to executor"
        );
    }
    env.extend(extras);

    match &ctx.executor {
        Executor::Docker(docker) => {
            docker_deliver(docker, &ctx.config, &command, &env, timeout, wants_stdout).await
        }
        Executor::Local => local_deliver(&command, &env, timeout, wants_stdout).await,
        Executor::Unavailable(motivo) => failure(&format!("docker unavailable: {motivo}")),
    }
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

async fn docker_deliver(
    docker: &Docker,
    config: &ExecutorConfig,
    command: &str,
    env: &[(String, String)],
    timeout: Duration,
    wants_stdout: bool,
) -> Outcome {
    let start = Instant::now();

    let host_config = HostConfig {
        auto_remove: Some(false),
        network_mode: if config.network.is_empty() {
            None
        } else {
            Some(config.network.clone())
        },
        mounts: scripts_mount(&config.scripts).map(|mount| vec![mount]),
        ..Default::default()
    };
    let body = Config {
        image: Some(config.image.clone()),
        cmd: Some(vec![command.to_string()]),
        env: Some(
            env.iter()
                .map(|(key, value)| format!("{key}={value}"))
                .collect(),
        ),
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
        Err(e) => return failure_ms(&format!("docker create: {e}"), start),
    };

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

    let (code, estourou, error) = match tokio::time::timeout(timeout, wait).await {
        Ok(Ok(Some(code))) => (Some(code), false, None),
        Ok(Ok(None)) => (None, false, None),
        Ok(Err(e)) => (None, false, Some(e.to_string())),
        Err(_) => {
            let _ = docker
                .kill_container(&id, Some(KillContainerOptions { signal: "SIGKILL" }))
                .await;
            (None, true, None)
        }
    };

    let logs = docker_logs(docker, &id, true).await;

    // stdout puro (sem stderr): é o que vira mensagem no stream. Lido antes de remover.
    let stdout = if wants_stdout {
        Some(truncate_stdout(&docker_logs(docker, &id, false).await))
    } else {
        None
    };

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
        return Outcome {
            ok: false,
            code: None,
            detail: format!("timeout of {}ms{}", timeout.as_millis(), suffix(&logs)),
            ms,
            stdout: None,
        };
    }
    if let Some(error) = error {
        return Outcome {
            ok: false,
            code: None,
            detail: format!("docker: {error}{}", suffix(&logs)),
            ms,
            stdout: None,
        };
    }

    Outcome {
        ok: code == Some(0),
        code: code.map(|c| c as i32),
        detail: truncate(&logs),
        ms,
        stdout,
    }
}

async fn docker_logs(docker: &Docker, id: &str, stderr: bool) -> String {
    let opcoes = LogsOptions::<String> {
        stdout: true,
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

async fn local_deliver(
    command: &str,
    env: &[(String, String)],
    timeout: Duration,
    wants_stdout: bool,
) -> Outcome {
    let start = Instant::now();

    let mut cmd = Command::new(command);
    for (key, value) in env {
        cmd.env(key, value);
    }
    cmd.stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);

    let filho = match cmd.spawn() {
        Ok(filho) => filho,
        Err(e) => return failure_ms(&format!("executando command local: {e}"), start),
    };

    match tokio::time::timeout(timeout, filho.wait_with_output()).await {
        Ok(Ok(output)) => {
            let ms = start.elapsed().as_millis() as u64;
            let mut text = String::from_utf8_lossy(&output.stdout).to_string();
            let error = String::from_utf8_lossy(&output.stderr);
            if !error.is_empty() {
                if !text.is_empty() {
                    text.push('\n');
                }
                text.push_str(&error);
            }

            let code = output.status.code();
            let mut detail = truncate(&text);
            if code != Some(0) && detail.trim().is_empty() {
                detail = match code {
                    Some(code) => format!("exit {code}"),
                    None => "encerrado by sinal".to_string(),
                };
            }

            let stdout = wants_stdout
                .then(|| truncate_stdout(String::from_utf8_lossy(&output.stdout).as_ref()));

            Outcome {
                ok: code == Some(0),
                code,
                detail,
                ms,
                stdout,
            }
        }
        Ok(Err(e)) => failure_ms(&format!("executando command local: {e}"), start),
        Err(_) => Outcome {
            ok: false,
            code: None,
            detail: format!("timeout of {}ms", timeout.as_millis()),
            ms: start.elapsed().as_millis() as u64,
            stdout: None,
        },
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

fn failure_ms(motivo: &str, start: Instant) -> Outcome {
    Outcome {
        ok: false,
        code: None,
        detail: motivo.to_string(),
        ms: start.elapsed().as_millis() as u64,
        stdout: None,
    }
}

#[cfg(test)]
mod tests {
    use super::{coletar_env_executor, scripts_mount};
    use bollard::models::MountTypeEnum;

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
}
