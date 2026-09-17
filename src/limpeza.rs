//! Faxina dos containers orfaos do executor, no boot.
//!
//! O container do comando e descartavel: o hub cria, roda, le a saida e remove. Se o hub
//! morre no meio (restart, kill, queda), o container fica pra tras — ja achamos 3 orfaos
//! assim, parados com exit 0 e sem ninguem pra remove-los.
//!
//! Filtra pelo **rotulo** `webhook-bus.executor=1` (nao pela imagem: a imagem tambem roda
//! fora do hub) e so remove o que **nao esta rodando**. Um container em execucao pode ser
//! de outro hub subindo em paralelo; de qualquer forma ele tem teto proprio (o timeout do
//! comando), entao no proximo boot ele ja estara parado e cai na faxina.
use anyhow::Result;
use bollard::container::{ListContainersOptions, RemoveContainerOptions};
use bollard::Docker;
use std::collections::HashMap;
use tracing::{info, warn};

use crate::destinos::comando::ROTULO_EXECUTOR;

/// Remove os containers do executor que ficaram pra tras. Devolve quantos removeu.
pub async fn orfaos(docker: &Docker) -> Result<u64> {
    let mut filtros: HashMap<String, Vec<String>> = HashMap::new();
    filtros.insert("label".to_string(), vec![format!("{ROTULO_EXECUTOR}=1")]);
    let opcoes = ListContainersOptions {
        all: true,
        filters: filtros,
        ..Default::default()
    };

    let containers = docker.list_containers(Some(opcoes)).await?;
    let mut removidos = 0u64;

    for container in containers {
        let Some(id) = container.id.clone() else {
            continue;
        };
        let nome = container
            .names
            .unwrap_or_default()
            .into_iter()
            .next()
            .unwrap_or_else(|| "(sem nome)".to_string());
        let nome = nome.trim_start_matches('/').to_string();
        // O resumo do `list_containers` nao traz estado confiavel nessa versao do bollard
        // (o enum e privado e o `status` volta vazio): quem responde e o `inspect`, e ele
        // responde um booleano. Na duvida (erro no inspect) o container fica — errar pro lado
        // de nao remover e o lado certo.
        let rodando = match docker
            .inspect_container(&id, None::<bollard::container::InspectContainerOptions>)
            .await
        {
            Ok(info) => info
                .state
                .and_then(|estado| estado.running)
                .unwrap_or(false),
            Err(e) => {
                warn!("faxina: nao consegui inspecionar {nome} ({:.12}): {e} — deixado", id);
                continue;
            }
        };

        if rodando {
            warn!(
                "faxina: executor {nome} ({:.12}) ainda rodando — deixado (pode ser de outro hub; \
                 ele tem teto proprio e cai na proxima faxina)",
                id
            );
            continue;
        }

        match docker
            .remove_container(
                &id,
                Some(RemoveContainerOptions {
                    force: true,
                    ..Default::default()
                }),
            )
            .await
        {
            Ok(()) => {
                info!("faxina: executor {nome} ({:.12}) removido (parado)", id);
                removidos += 1;
            }
            Err(e) => warn!("faxina: falha removendo o executor {nome}: {e}"),
        }
    }

    Ok(removidos)
}
