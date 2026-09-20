//! Faxina of the containers orphans of the executor, in the boot.
//!
//! O container of the command and descartavel: the hub creates, roda, le the output and remove. Se the hub
//! morre in the meio (restart, kill, queda), the container fica pra tras — already achamos 3 orphans
//! like this, parados with exit 0 and without ninguem pra remove-los.
//!
//! Filtra by the **rotulo** `webhook-bus.executor=1` (not by the image: the image also roda
//! outside of the hub) and so remove the that **not is running**. Um container in execucao can ser
//! of other hub subindo in paralelo; of any forma it tem cap proprio (the timeout of_the
//! command), then in the proximo boot it already estara parado and cai in the faxina.
use anyhow::Result;
// API nova do bollard (0.19+): as options vem de `bollard::query_parameters`, geradas do
// OpenAPI. As antigas (`bollard::container::*Options`) estao deprecated desde 0.19.0 — os
// warnings apontavam para ca. Usar a nova evita a divida e o campo `filters` da nova pede
// `Option<HashMap<..>>`, nao o mapa solto.
use bollard::query_parameters::{
    InspectContainerOptionsBuilder, ListContainersOptionsBuilder, RemoveContainerOptionsBuilder,
};
use bollard::Docker;
use std::collections::HashMap;
use tracing::{info, warn};

use crate::destinations::command::ROTULO_EXECUTOR;

/// Remove the containers of the executor that ficaram pra tras. Returns quantos removeu.
pub async fn orphans(docker: &Docker) -> Result<u64> {
    let mut filtros: HashMap<String, Vec<String>> = HashMap::new();
    filtros.insert("label".to_string(), vec![format!("{ROTULO_EXECUTOR}=1")]);
    let opcoes = ListContainersOptionsBuilder::new()
        .all(true)
        .filters(&filtros)
        .build();

    let containers = docker.list_containers(Some(opcoes)).await?;
    let mut removed = 0u64;

    for container in containers {
        let Some(id) = container.id.clone() else {
            continue;
        };
        let name = container
            .names
            .unwrap_or_default()
            .into_iter()
            .next()
            .unwrap_or_else(|| "(without name)".to_string());
        let name = name.trim_start_matches('/').to_string();
        // O summary of the `list_containers` not traz estado confiavel nessa version of the bollard
        // (the enum and privado and the `status` volta empty): quem responde and the `inspect`, and it
        // responde the booleano. Na duvida (error in the inspect) the container fica — errar pro lado
        // of not remover and the lado right.
        let running = match docker
            .inspect_container(&id, Some(InspectContainerOptionsBuilder::new().build()))
            .await
        {
            Ok(info) => info
                .state
                .and_then(|estado| estado.running)
                .unwrap_or(false),
            Err(e) => {
                warn!("faxina: not consegui inspecionar {name} ({:.12}): {e} — deixado", id);
                continue;
            }
        };

        if running {
            warn!(
                "cleanup: executor {name} ({:.12}) still running — left alone (may belong to another hub; \
                 ele tem cap proprio e cai na next faxina)",
                id
            );
            continue;
        }

        match docker
            .remove_container(&id, Some(RemoveContainerOptionsBuilder::new().force(true).build()))
            .await
        {
            Ok(()) => {
                info!("cleanup: executor {name} ({:.12}) removed (parado)", id);
                removed += 1;
            }
            Err(e) => warn!("faxina: failure removendo o executor {name}: {e}"),
        }
    }

    Ok(removed)
}
