use anyhow::{Context, Result};
use chrono::{Duration, Utc};
use sqlx::SqlitePool;
use std::sync::Arc;
use std::time::Duration as StdDuration;
use tokio::sync::watch;
use tracing::{error, info, warn};

use crate::cache::CacheAssinantes;
use crate::db;
use crate::destinos::{self, Contexto, TipoDestino};
use crate::modelos::Entrega;

const TETO_BACKOFF_MS: u64 = 3_600_000;

pub fn backoff_ms(base: u64, tentativa: u32) -> u64 {
    if tentativa == 0 {
        return base.min(TETO_BACKOFF_MS);
    }
    let expoente = tentativa - 1;
    let fator = 1u64.checked_shl(expoente).unwrap_or(u64::MAX);
    base.saturating_mul(fator).min(TETO_BACKOFF_MS)
}

pub async fn executar(
    pool: SqlitePool,
    cache: Arc<CacheAssinantes>,
    ctx: Arc<Contexto>,
    mut recarga: watch::Receiver<u64>,
    mut encerrar: watch::Receiver<bool>,
) {
    loop {
        if *encerrar.borrow() {
            info!("dispatcher: encerrando, nao pega mais entregas novas");
            break;
        }

        if recarga.has_changed().unwrap_or(false) {
            let _ = recarga.borrow_and_update();
            match cache.carregar(&pool).await {
                Ok(total) => info!("cache de assinantes recarregado ({} ativos)", total),
                Err(e) => error!("falha ao recarregar cache: {}", e),
            }
        }

        match db::pegar_lote_entregas(&pool).await {
            Ok(lote) => {
                for entrega in lote {
                    if let Err(e) = processar(&ctx, &pool, &cache, entrega).await {
                        error!("erro ao processar entrega: {}", e);
                    }
                }
            }
            Err(e) => error!("erro ao selecionar lote de entregas: {}", e),
        }

        tokio::select! {
            _ = tokio::time::sleep(StdDuration::from_millis(500)) => {}
            _ = encerrar.changed() => {}
        }
    }
}

async fn processar(
    ctx: &Contexto,
    pool: &SqlitePool,
    cache: &CacheAssinantes,
    entrega: Entrega,
) -> Result<()> {
    let evento = db::buscar_evento(pool, entrega.evento_id)
        .await?
        .with_context(|| format!("evento {} nao encontrado", entrega.evento_id))?;

    let assinante = match cache.buscar_por_id(entrega.assinante_id) {
        Some(a) => a,
        None => match db::buscar_assinante(pool, entrega.assinante_id).await? {
            Some(a) => crate::cache::AssinanteCache {
                id: a.id,
                topico_id: a.topico_id,
                topico_nome: String::new(),
                nome: a.nome,
                url: a.url,
                segredo: a.segredo,
                max_tentativas: a.max_tentativas,
                backoff_ms: a.backoff_ms,
                tipo: TipoDestino::da_str(&a.tipo),
                comando: a.comando,
                timeout_ms: a.timeout_ms,
            },
            None => {
                db::marcar_falha(
                    pool,
                    entrega.id,
                    "falha_permanente",
                    entrega.tentativas + 1,
                    None,
                    Some("assinante inexistente"),
                )
                .await?;
                warn!("entrega {} sem assinante valido", entrega.id);
                return Ok(());
            }
        },
    };

    let numero = entrega.tentativas + 1;
    let resultado = destinos::despachar(ctx, &evento, &assinante, numero).await;

    let codigo = resultado.codigo.map(|c| c as i64);
    let ms = resultado.ms as i64;
    let (status_http, codigo_saida) = match assinante.tipo {
        TipoDestino::Webhook => (codigo, None),
        TipoDestino::Comando => (None, codigo),
    };
    let saida = match assinante.tipo {
        TipoDestino::Comando => Some(resultado.detalhe.as_str()),
        TipoDestino::Webhook => None,
    };

    if resultado.ok {
        db::registrar_tentativa(
            pool,
            entrega.id,
            numero,
            status_http,
            codigo_saida,
            saida,
            None,
            ms,
        )
        .await?;
        db::marcar_entregue(pool, entrega.id, numero).await?;
        info!(
            entrega = entrega.id,
            evento = entrega.evento_id,
            tipo = assinante.tipo.como_str(),
            "entregue ({}) em {}ms",
            codigo.unwrap_or(0),
            ms
        );
    } else {
        agendar_ou_falhar(
            pool,
            &entrega,
            &assinante,
            numero,
            status_http,
            codigo_saida,
            saida,
            &resultado.detalhe,
            ms,
        )
        .await?;
    }

    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn agendar_ou_falhar(
    pool: &SqlitePool,
    entrega: &Entrega,
    assinante: &crate::cache::AssinanteCache,
    tentativas: i64,
    status_http: Option<i64>,
    codigo_saida: Option<i64>,
    saida: Option<&str>,
    erro: &str,
    ms: i64,
) -> Result<()> {
    db::registrar_tentativa(
        pool,
        entrega.id,
        tentativas,
        status_http,
        codigo_saida,
        saida,
        Some(erro),
        ms,
    )
    .await?;

    if tentativas < assinante.max_tentativas {
        let atraso = backoff_ms(assinante.backoff_ms.max(0) as u64, tentativas as u32);
        let proxima =
            db::formatar(Utc::now() + Duration::milliseconds(atraso.min(i64::MAX as u64) as i64));
        db::marcar_falha(
            pool,
            entrega.id,
            "falha_temporaria",
            tentativas,
            Some(&proxima),
            Some(erro),
        )
        .await?;
        info!(
            entrega = entrega.id,
            tentativa = tentativas,
            atraso_ms = atraso,
            "falha temporaria: {}",
            erro
        );
    } else {
        db::marcar_falha(
            pool,
            entrega.id,
            "falha_permanente",
            tentativas,
            None,
            Some(erro),
        )
        .await?;
        warn!(
            entrega = entrega.id,
            tentativa = tentativas,
            "falha permanente: {}",
            erro
        );
    }

    Ok(())
}
