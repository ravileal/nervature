use anyhow::{Context, Result};
use chrono::{Duration, Utc};
use hmac::{Hmac, Mac};
use sha2::Sha256;
use sqlx::SqlitePool;
use std::sync::Arc;
use std::time::{Duration as StdDuration, Instant};
use tokio::sync::watch;
use tracing::{error, info, warn};

use crate::cache::CacheAssinantes;
use crate::db;
use crate::modelos::Entrega;

type HmacSha256 = Hmac<Sha256>;

const TETO_BACKOFF_MS: u64 = 3_600_000;

pub fn backoff_ms(base: u64, tentativa: u32) -> u64 {
    if tentativa == 0 {
        return base.min(TETO_BACKOFF_MS);
    }
    let expoente = tentativa - 1;
    let fator = 1u64.checked_shl(expoente).unwrap_or(u64::MAX);
    base.saturating_mul(fator).min(TETO_BACKOFF_MS)
}

pub fn assinar(segredo: &[u8], corpo: &[u8]) -> String {
    let mut mac = HmacSha256::new_from_slice(segredo).expect("HMAC aceita qualquer tamanho de chave");
    mac.update(corpo);
    format!("sha256={}", hex::encode(mac.finalize().into_bytes()))
}

pub fn verificar_assinatura(segredo: &[u8], corpo: &[u8], cabecalho: &str) -> bool {
    let Some(hex_str) = cabecalho.strip_prefix("sha256=") else {
        return false;
    };
    let Ok(esperado) = hex::decode(hex_str) else {
        return false;
    };
    let mut mac = HmacSha256::new_from_slice(segredo).expect("HMAC aceita qualquer tamanho de chave");
    mac.update(corpo);
    mac.verify_slice(&esperado).is_ok()
}

pub async fn executar(
    pool: SqlitePool,
    cache: Arc<CacheAssinantes>,
    mut recarga: watch::Receiver<u64>,
    mut encerrar: watch::Receiver<bool>,
) {
    let cliente = match reqwest::Client::builder()
        .timeout(StdDuration::from_secs(10))
        .build()
    {
        Ok(c) => c,
        Err(e) => {
            error!("falha ao criar cliente http: {}", e);
            return;
        }
    };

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
                    if let Err(e) = processar(&cliente, &pool, &cache, entrega).await {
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
    cliente: &reqwest::Client,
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

    let mut requisicao = cliente
        .post(&assinante.url)
        .header("Content-Type", "application/json")
        .header("X-Webhook-Bus-Evento", entrega.evento_id.to_string())
        .header("X-Webhook-Bus-Tentativa", numero.to_string())
        .body(evento.payload.clone());

    if let Some(segredo) = assinante.segredo.as_deref() {
        if !segredo.is_empty() {
            requisicao = requisicao.header(
                "X-Webhook-Bus-Assinatura",
                assinar(segredo.as_bytes(), evento.payload.as_bytes()),
            );
        }
    }

    let inicio = Instant::now();
    let resposta = requisicao.send().await;
    let ms = inicio.elapsed().as_millis() as i64;

    match resposta {
        Ok(resposta) => {
            let codigo = resposta.status();
            let status_http = codigo.as_u16() as i64;
            if codigo.is_success() {
                db::registrar_tentativa(pool, entrega.id, numero, Some(status_http), None, ms).await?;
                db::marcar_entregue(pool, entrega.id, numero).await?;
                info!(
                    entrega = entrega.id,
                    evento = entrega.evento_id,
                    "entregue ({}) em {}ms",
                    status_http,
                    ms
                );
            } else {
                let erro = format!("HTTP {status_http}");
                agendar_ou_falhar(pool, &entrega, &assinante, numero, Some(status_http), &erro, ms)
                    .await?;
            }
        }
        Err(e) => {
            let erro = e.to_string();
            agendar_ou_falhar(pool, &entrega, &assinante, numero, None, &erro, ms).await?;
        }
    }

    Ok(())
}

async fn agendar_ou_falhar(
    pool: &SqlitePool,
    entrega: &Entrega,
    assinante: &crate::cache::AssinanteCache,
    tentativas: i64,
    status_http: Option<i64>,
    erro: &str,
    ms: i64,
) -> Result<()> {
    db::registrar_tentativa(pool, entrega.id, tentativas, status_http, Some(erro), ms).await?;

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
