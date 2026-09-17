#![allow(deprecated)]

use std::time::{Duration, Instant};

use bollard::container::{
    Config, CreateContainerOptions, KillContainerOptions, LogsOptions, RemoveContainerOptions,
    StartContainerOptions, WaitContainerOptions,
};
use bollard::errors::Error as ErroDocker;
use bollard::models::HostConfig;
use bollard::Docker;
use futures_util::StreamExt;
use std::process::Stdio;
use tokio::process::Command;

use super::{ConfigExecutor, Contexto, Executor, Resultado};
use crate::cache::AssinanteCache;
use crate::modelos::Evento;

/// Tamanho maximo de stdout+stderr persistido em `tentativas.saida`.
pub const LIMITE_SAIDA: usize = 2000;

pub async fn entregar(
    ctx: &Contexto,
    evento: &Evento,
    assinante: &AssinanteCache,
    numero: i64,
) -> Resultado {
    let comando = assinante.comando.as_deref().unwrap_or("").trim().to_string();
    if comando.is_empty() {
        return falha("assinante tipo=comando sem comando definido");
    }

    let timeout = duracao_timeout(assinante.timeout_ms, ctx.config.timeout_ms);
    let mut env = montar_env(evento, numero);
    let (extras, ausentes) =
        coletar_env_executor(&ctx.config.env, |nome| std::env::var(nome).ok());
    for nome in ausentes {
        tracing::warn!(
            "executor-env: {nome} ausente no ambiente do hub; nao repassada ao executor"
        );
    }
    env.extend(extras);

    match &ctx.executor {
        Executor::Docker(docker) => {
            docker_entregar(docker, &ctx.config, &comando, &env, timeout).await
        }
        Executor::Local => local_entregar(&comando, &env, timeout).await,
        Executor::Indisponivel(motivo) => falha(&format!("docker indisponivel: {motivo}")),
    }
}

/// Rotulo que o hub poe em todo container do executor — e o que a faxina do boot filtra.
///
/// Filtrar por rotulo (e nao pela imagem) importa: a imagem do executor tambem roda fora
/// do hub, e um filtro por imagem levaria container alheio junto.
pub const ROTULO_EXECUTOR: &str = "webhook-bus.executor";

async fn docker_entregar(
    docker: &Docker,
    config: &ConfigExecutor,
    comando: &str,
    env: &[(String, String)],
    timeout: Duration,
) -> Resultado {
    let inicio = Instant::now();

    let host_config = HostConfig {
        auto_remove: Some(false),
        network_mode: if config.rede.is_empty() {
            None
        } else {
            Some(config.rede.clone())
        },
        ..Default::default()
    };
    let corpo = Config {
        image: Some(config.imagem.clone()),
        cmd: Some(vec![comando.to_string()]),
        env: Some(
            env.iter()
                .map(|(chave, valor)| format!("{chave}={valor}"))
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
        .create_container(None::<CreateContainerOptions<String>>, corpo)
        .await
    {
        Ok(resposta) => resposta.id,
        Err(e) => return falha_ms(&format!("docker create: {e}"), inicio),
    };

    let espera = async {
        docker
            .start_container(&id, None::<StartContainerOptions<String>>)
            .await?;

        let mut stream = docker.wait_container(&id, None::<WaitContainerOptions<String>>);
        while let Some(item) = stream.next().await {
            match item {
                Ok(resposta) => return Ok::<Option<i64>, anyhow::Error>(Some(resposta.status_code)),
                Err(ErroDocker::DockerContainerWaitError { code, .. }) => return Ok(Some(code)),
                Err(e) => return Err(e.into()),
            }
        }
        Ok(None)
    };

    let (codigo, estourou, erro) = match tokio::time::timeout(timeout, espera).await {
        Ok(Ok(Some(codigo))) => (Some(codigo), false, None),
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
        return Resultado {
            ok: false,
            codigo: None,
            detalhe: format!("timeout de {}ms{}", timeout.as_millis(), sufixo(&logs)),
            ms,
        };
    }
    if let Some(erro) = erro {
        return Resultado {
            ok: false,
            codigo: None,
            detalhe: format!("docker: {erro}{}", sufixo(&logs)),
            ms,
        };
    }

    Resultado {
        ok: codigo == Some(0),
        codigo: codigo.map(|c| c as i32),
        detalhe: truncar(&logs),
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

async fn local_entregar(comando: &str, env: &[(String, String)], timeout: Duration) -> Resultado {
    let inicio = Instant::now();

    let mut cmd = Command::new(comando);
    for (chave, valor) in env {
        cmd.env(chave, valor);
    }
    cmd.stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);

    let filho = match cmd.spawn() {
        Ok(filho) => filho,
        Err(e) => return falha_ms(&format!("executando comando local: {e}"), inicio),
    };

    match tokio::time::timeout(timeout, filho.wait_with_output()).await {
        Ok(Ok(saida)) => {
            let ms = inicio.elapsed().as_millis() as u64;
            let mut texto = String::from_utf8_lossy(&saida.stdout).to_string();
            let erro = String::from_utf8_lossy(&saida.stderr);
            if !erro.is_empty() {
                if !texto.is_empty() {
                    texto.push('\n');
                }
                texto.push_str(&erro);
            }

            let codigo = saida.status.code();
            let mut detalhe = truncar(&texto);
            if codigo != Some(0) && detalhe.trim().is_empty() {
                detalhe = match codigo {
                    Some(codigo) => format!("exit {codigo}"),
                    None => "encerrado por sinal".to_string(),
                };
            }

            Resultado {
                ok: codigo == Some(0),
                codigo,
                detalhe,
                ms,
            }
        }
        Ok(Err(e)) => falha_ms(&format!("executando comando local: {e}"), inicio),
        Err(_) => Resultado {
            ok: false,
            codigo: None,
            detalhe: format!("timeout de {}ms", timeout.as_millis()),
            ms: inicio.elapsed().as_millis() as u64,
        },
    }
}

fn duracao_timeout(do_assinante: Option<i64>, padrao: u64) -> Duration {
    let ms = match do_assinante {
        Some(valor) if valor > 0 => valor as u64,
        _ => padrao,
    };
    Duration::from_millis(ms.max(1))
}

fn montar_env(evento: &Evento, numero: i64) -> Vec<(String, String)> {
    vec![
        ("WEBHOOK_BUS_EVENTO_ID".to_string(), evento.id.to_string()),
        ("WEBHOOK_BUS_TENTATIVA".to_string(), numero.to_string()),
        ("WEBHOOK_BUS_EVENTO".to_string(), evento.payload.clone()),
    ]
}

/// Repassa do ambiente do hub as variaveis pedidas em `--executor-env`
/// (mesmo contrato de `docker run -e NOME`). Nome sem valor no hub nao entra
/// na entrega; a ausencia e devolvida para ser registrada no log.
fn coletar_env_executor(
    nomes: &[String],
    obter: impl Fn(&str) -> Option<String>,
) -> (Vec<(String, String)>, Vec<String>) {
    let mut presentes = Vec::new();
    let mut ausentes = Vec::new();
    for nome in nomes {
        match obter(nome) {
            Some(valor) => presentes.push((nome.clone(), valor)),
            None => ausentes.push(nome.clone()),
        }
    }
    (presentes, ausentes)
}

fn truncar(texto: &str) -> String {
    if texto.chars().count() <= LIMITE_SAIDA {
        return texto.to_string();
    }
    let cortado: String = texto.chars().take(LIMITE_SAIDA).collect();
    format!("{cortado}...[truncado]")
}

fn sufixo(saida: &str) -> String {
    if saida.trim().is_empty() {
        String::new()
    } else {
        format!(": {}", truncar(saida))
    }
}

fn falha(motivo: &str) -> Resultado {
    Resultado {
        ok: false,
        codigo: None,
        detalhe: motivo.to_string(),
        ms: 0,
    }
}

fn falha_ms(motivo: &str, inicio: Instant) -> Resultado {
    Resultado {
        ok: false,
        codigo: None,
        detalhe: motivo.to_string(),
        ms: inicio.elapsed().as_millis() as u64,
    }
}

#[cfg(test)]
mod testes {
    use super::coletar_env_executor;

    #[test]
    fn executor_env_repassa_presentes_e_lista_ausentes() {
        let nomes = vec!["SONARR_API_KEY".to_string(), "FALTA".to_string()];
        let (presentes, ausentes) =
            coletar_env_executor(&nomes, |n| (n == "SONARR_API_KEY").then(|| "segredo".to_string()));

        assert_eq!(
            presentes,
            vec![("SONARR_API_KEY".to_string(), "segredo".to_string())]
        );
        assert_eq!(ausentes, vec!["FALTA".to_string()]);
    }

    #[test]
    fn executor_env_vazio_nao_repassa_nada() {
        let (presentes, ausentes) = coletar_env_executor(&[], |_| Some("x".to_string()));
        assert!(presentes.is_empty());
        assert!(ausentes.is_empty());
    }
}
