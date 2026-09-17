//! Reconcile da topologia no boot: aplica a secao `topicos` do arquivo no banco.
//!
//! **Aditivo por desenho**: cria o que falta e atualiza o que divergiu. Com `conferir=true`
//! nada e escrito: so relata o que faria (dry-run).
//!
//! Com `podar=true` (flag `--config-podar`, explicita de proposito, nunca automatica) o
//! assinante que **nao esta no arquivo** e aposentado (`ativo = 0`): o cache so carrega
//! `ativo = 1`, entao ele para de receber, mas o historico de entregas fica e desfazer e um
//! UPDATE. Topico fora do arquivo **nao e removido** — ele pode ter eventos (FK) e um topico
//! orfao e inerte: quem decide o que e valido e a validacao das rotas, nao a poda.
use anyhow::Result;
use sqlx::SqlitePool;
use std::collections::{BTreeMap, BTreeSet};
use tracing::{info, warn};

use crate::db;
use crate::modelos::{AssinanteResumo, NovoAssinanteRequest};
use crate::rotas::{AssinanteConfig, ConfigRotas};

#[derive(Debug, Default, PartialEq, Eq)]
pub struct Resumo {
    pub topicos_criados: u64,
    pub assinantes_criados: u64,
    pub assinantes_atualizados: u64,
    /// Aposentados pela flag `--config-podar` (so o que nao esta no arquivo).
    pub assinantes_podados: u64,
}

impl Resumo {
    pub fn mudou(&self) -> bool {
        self.topicos_criados
            + self.assinantes_criados
            + self.assinantes_atualizados
            + self.assinantes_podados
            > 0
    }
}

fn para_request(cfg: &AssinanteConfig) -> NovoAssinanteRequest {
    NovoAssinanteRequest {
        nome: cfg.nome.clone(),
        url: cfg.url.clone(),
        segredo: cfg.segredo.clone(),
        max_tentativas: cfg.max_tentativas,
        backoff_ms: cfg.backoff_ms,
        tipo: cfg.tipo.clone(),
        comando: cfg.comando.clone(),
        timeout_ms: cfg.timeout_ms,
    }
}

/// Compara o que o arquivo pede com o que esta no banco.
///
/// `segredo` fica de fora de proposito: ele nao vem do repo (o arquivo nao guarda chave),
/// entao nao pode ser motivo pra "atualizar" — senao todo boot reescreveria o assinante.
fn divergiu(atual: &AssinanteResumo, req: &NovoAssinanteRequest) -> bool {
    atual.tipo != req.tipo
        || atual.url != req.url
        || atual.comando != req.comando
        || atual.timeout_ms != req.timeout_ms
        || atual.max_tentativas != req.max_tentativas.unwrap_or(5)
        || atual.backoff_ms != req.backoff_ms.unwrap_or(30000)
}

/// Aplica a tabela no banco. Devolve o que criou/atualizou/aposentou.
pub async fn aplicar(
    pool: &SqlitePool,
    config: &ConfigRotas,
    conferir: bool,
    podar: bool,
) -> Result<Resumo> {
    let mut resumo = Resumo::default();
    let mut ids: BTreeMap<String, i64> = db::topicos::listar_topicos(pool)
        .await?
        .into_iter()
        .map(|t| (t.nome, t.id))
        .collect();

    // 1) topicos
    for (nome, topico) in &config.topicos {
        if ids.contains_key(nome) {
            continue;
        }
        if conferir {
            info!("[conferir] criaria o topico {nome}");
            resumo.topicos_criados += 1;
            continue;
        }
        let criado = db::topicos::criar_topico(pool, nome, topico.descricao.as_deref()).await?;
        info!("topico {nome}: criado (id={})", criado.id);
        ids.insert(nome.clone(), criado.id);
        resumo.topicos_criados += 1;
    }

    // 2) assinantes, casando por nome DENTRO do topico
    let com_assinantes = db::topicos::listar_topicos(pool).await?;
    for (nome, topico) in &config.topicos {
        let Some(topico_id) = ids.get(nome).copied() else {
            continue;
        };
        let vazio: Vec<AssinanteResumo> = Vec::new();
        let atuais = com_assinantes
            .iter()
            .find(|t| &t.nome == nome)
            .map(|t| &t.assinantes)
            .unwrap_or(&vazio);

        for cfg in &topico.assinantes {
            let req = para_request(cfg);
            match atuais.iter().find(|a| a.nome == cfg.nome) {
                None => {
                    if conferir {
                        info!(
                            "[conferir] criaria o assinante {} ({}) em {nome}",
                            cfg.nome, cfg.tipo
                        );
                    } else {
                        let criado =
                            db::assinantes::criar_assinante(pool, topico_id, &req).await?;
                        info!(
                            "assinante {} ({}): criado (id={}) em {nome}",
                            cfg.nome, cfg.tipo, criado.id
                        );
                    }
                    resumo.assinantes_criados += 1;
                }
                Some(atual) => {
                    if divergiu(atual, &req) {
                        if conferir {
                            info!("[conferir] atualizaria o assinante {} em {nome}", cfg.nome);
                        } else {
                            db::assinantes::atualizar_assinante(pool, atual.id, &req).await?;
                            info!(
                                "assinante {} em {nome}: atualizado (divergia do arquivo)",
                                cfg.nome
                            );
                        }
                        resumo.assinantes_atualizados += 1;
                    }
                }
            }
        }
    }

    // 3) podar (so com a flag explicita): aposenta o assinante que nao esta no arquivo
    if podar {
        for topico in &com_assinantes {
            let Some(no_arquivo) = config.topicos.get(&topico.nome) else {
                warn!(
                    "topico {} nao esta no arquivo — mantido (pode ter historico)",
                    topico.nome
                );
                continue;
            };
            let nomes: BTreeSet<&str> = no_arquivo
                .assinantes
                .iter()
                .map(|a| a.nome.as_str())
                .collect();
            for assinante in &topico.assinantes {
                if nomes.contains(assinante.nome.as_str()) {
                    continue;
                }
                if conferir {
                    info!(
                        "[conferir] aposentaria o assinante {} em {}",
                        assinante.nome, topico.nome
                    );
                } else {
                    db::assinantes::desativar_assinante(pool, assinante.id).await?;
                    warn!(
                        "assinante {} em {}: aposentado (nao esta no arquivo)",
                        assinante.nome, topico.nome
                    );
                }
                resumo.assinantes_podados += 1;
            }
        }
    }

    Ok(resumo)
}
