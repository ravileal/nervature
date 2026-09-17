#![allow(deprecated)]

use std::time::{Duration, Instant};

use bollard::container::{
    Config, CreateContainerOptions, KillContainerOptions, LogsOptions, RemoveContainerOptions,
    StartContainerOptions, WaitContainerOptions,
};
use bollard::errors::Error as ErrorDocker;
use bollard::models::HostConfig;
use bollard::Docker;
use futures_util::StreamExt;
use std::process::Stdio;
use tokio::process::Command;

use super::{ExecutorConfig, DeliveryContext, Executor, Outcome};
use crate::cache::CachedSubscriber;
use crate::models::Event;

/// Tamanho maximo of stdout+stderr persistido in `attempts.output`.
pub const LIMITE_SAIDA: usize = 2000;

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
            docker_deliver(docker, &ctx.config, &command, &env, timeout).await
        }
        Executor::Local => local_deliver(&command, &env, timeout).await,
        Executor::Unavailable(motivo) => failure(&format!("docker unavailable: {motivo}")),
    }
}

/// Rotulo that the hub poe in every container of_the executor — and the that the faxina of_the boot filtra.
///
/// Filtrar by rotulo (and not by_the image) importa: the image of_the executor also roda outside
/// of_the hub, and the filtro by image levaria container alheio junto.
pub const ROTULO_EXECUTOR: &str = "webhook-bus.executor";

async fn docker_deliver(
    docker: &Docker,
    config: &ExecutorConfig,
    command: &str,
    env: &[(String, String)],
    timeout: Duration,
) -> Outcome {
    let inicio = Instant::now();

    let host_config = HostConfig {
        auto_remove: Some(false),
        network_mode: if config.network.is_empty() {
            None
        } else {
            Some(config.network.clone())
        },
        ..Default::default()
    };
    let body = Config {
        image: Some(config.image.clone()),
        cmd: Some(vec![command.to_string()]),
        env: Some(
            env.iter()
                .map(|(key, valor)| format!("{key}={valor}"))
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
        Ok(resposta) => resposta.id,
        Err(e) => return failure_ms(&format!("docker create: {e}"), inicio),
    };

    let espera = async {
        docker
            .start_container(&id, None::<StartContainerOptions<String>>)
            .await?;

        let mut stream = docker.wait_container(&id, None::<WaitContainerOptions<String>>);
        while let Some(item) = stream.next().await {
            match item {
                Ok(resposta) => return Ok::<Option<i64>, anyhow::Error>(Some(resposta.status_code)),
                Err(ErrorDocker::DockerContainerWaitError { code, .. }) => return Ok(Some(code)),
                Err(e) => return Err(e.into()),
            }
        }
        Ok(None)
    };

    let (code, estourou, error) = match tokio::time::timeout(timeout, espera).await {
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

    let logs = docker_logs(docker, &id).await;

    let _ = docker
        .remove_container(
            &id,
            Some(RemoveContainerOptions {
                force: true,
                ..Default::default()
            }),
        )
        .await;

    let ms = inicio.elapsed().as_millis() as u64;

    if estourou {
        return Outcome {
            ok: false,
            code: None,
            detail: format!("timeout of {}ms{}", timeout.as_millis(), suffix(&logs)),
            ms,
        };
    }
    if let Some(error) = error {
        return Outcome {
            ok: false,
            code: None,
            detail: format!("docker: {error}{}", suffix(&logs)),
            ms,
        };
    }

    Outcome {
        ok: code == Some(0),
        code: code.map(|c| c as i32),
        detail: truncate(&logs),
        ms,
    }
}

async fn docker_logs(docker: &Docker, id: &str) -> String {
    let opcoes = LogsOptions::<String> {
        stdout: true,
        stderr: true,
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

async fn local_deliver(command: &str, env: &[(String, String)], timeout: Duration) -> Outcome {
    let inicio = Instant::now();

    let mut cmd = Command::new(command);
    for (key, valor) in env {
        cmd.env(key, valor);
    }
    cmd.stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);

    let filho = match cmd.spawn() {
        Ok(filho) => filho,
        Err(e) => return failure_ms(&format!("executando command local: {e}"), inicio),
    };

    match tokio::time::timeout(timeout, filho.wait_with_output()).await {
        Ok(Ok(output)) => {
            let ms = inicio.elapsed().as_millis() as u64;
            let mut texto = String::from_utf8_lossy(&output.stdout).to_string();
            let error = String::from_utf8_lossy(&output.stderr);
            if !error.is_empty() {
                if !texto.is_empty() {
                    texto.push('\n');
                }
                texto.push_str(&error);
            }

            let code = output.status.code();
            let mut detail = truncate(&texto);
            if code != Some(0) && detail.trim().is_empty() {
                detail = match code {
                    Some(code) => format!("exit {code}"),
                    None => "encerrado by sinal".to_string(),
                };
            }

            Outcome {
                ok: code == Some(0),
                code,
                detail,
                ms,
            }
        }
        Ok(Err(e)) => failure_ms(&format!("executando command local: {e}"), inicio),
        Err(_) => Outcome {
            ok: false,
            code: None,
            detail: format!("timeout of {}ms", timeout.as_millis()),
            ms: inicio.elapsed().as_millis() as u64,
        },
    }
}

fn duracao_timeout(do_subscriber: Option<i64>, padrao: u64) -> Duration {
    let ms = match do_subscriber {
        Some(valor) if valor > 0 => valor as u64,
        _ => padrao,
    };
    Duration::from_millis(ms.max(1))
}

fn montar_env(event: &Event, attempt_number: i64) -> Vec<(String, String)> {
    vec![
        ("WEBHOOK_BUS_AndVENTO_ID".to_string(), event.id.to_string()),
        ("WEBHOOK_BUS_TENTATIVA".to_string(), attempt_number.to_string()),
        ("WEBHOOK_BUS_AndVENTO".to_string(), event.payload.clone()),
    ]
}

/// Repassa of_the environment of_the hub the variables pedidas in `--executor-env`
/// (same contrato of `docker run -and NOME`). Name without valor in_the hub not enters
/// in_the delivery; the ausencia and devolvida for ser registrada in_the log.
fn coletar_env_executor(
    nomes: &[String],
    obter: impl Fn(&str) -> Option<String>,
) -> (Vec<(String, String)>, Vec<String>) {
    let mut presentes = Vec::new();
    let mut ausentes = Vec::new();
    for name in nomes {
        match obter(name) {
            Some(valor) => presentes.push((name.clone(), valor)),
            None => ausentes.push(name.clone()),
        }
    }
    (presentes, ausentes)
}

fn truncate(texto: &str) -> String {
    if texto.chars().count() <= LIMITE_SAIDA {
        return texto.to_string();
    }
    let cortado: String = texto.chars().take(LIMITE_SAIDA).collect();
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
    }
}

fn failure_ms(motivo: &str, inicio: Instant) -> Outcome {
    Outcome {
        ok: false,
        code: None,
        detail: motivo.to_string(),
        ms: inicio.elapsed().as_millis() as u64,
    }
}

#[cfg(test)]
mod tests {
    use super::coletar_env_executor;

    #[test]
    fn executor_env_repassa_presentes_e_lista_ausentes() {
        let nomes = vec!["SONARR_API_KEY".to_string(), "FALTA".to_string()];
        let (presentes, ausentes) =
            coletar_env_executor(&nomes, |n| (n == "SONARR_API_KEY").then(|| "secret".to_string()));

        assert_eq!(
            presentes,
            vec![("SONARR_API_KEY".to_string(), "secret".to_string())]
        );
        assert_eq!(ausentes, vec!["FALTA".to_string()]);
    }

    #[test]
    fn executor_env_empty_nao_repassa_nada() {
        let (presentes, ausentes) = coletar_env_executor(&[], |_| Some("x".to_string()));
        assert!(presentes.is_empty());
        assert!(ausentes.is_empty());
    }
}
