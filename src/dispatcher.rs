use anyhow::{Context, Result};
use chrono::{Duration, Utc};
use sqlx::SqlitePool;
use std::sync::Arc;
use std::time::Duration as StdDuration;
use tokio::sync::watch;
use tracing::{error, info, warn};

use crate::cache::SubscriberCache;
use crate::db;
use crate::destinations::{self, DeliveryContext, DestinationKind};
use crate::models::Delivery;

const TETO_BACKOFF_MS: u64 = 3_600_000;

pub fn backoff_ms(base: u64, attempt: u32) -> u64 {
    if attempt == 0 {
        return base.min(TETO_BACKOFF_MS);
    }
    let expoente = attempt - 1;
    let fator = 1u64.checked_shl(expoente).unwrap_or(u64::MAX);
    base.saturating_mul(fator).min(TETO_BACKOFF_MS)
}

pub async fn executar(
    pool: SqlitePool,
    cache: Arc<SubscriberCache>,
    ctx: Arc<DeliveryContext>,
    mut recarga: watch::Receiver<u64>,
    mut encerrar: watch::Receiver<bool>,
) {
    loop {
        if *encerrar.borrow() {
            info!("dispatcher: encerrando, not fetches mais deliveries novas");
            break;
        }

        if recarga.has_changed().unwrap_or(false) {
            let _ = recarga.borrow_and_update();
            match cache.load(&pool).await {
                Ok(total) => info!("cache of subscribers recarregado ({} ativos)", total),
                Err(e) => error!("failure to recarregar cache: {}", e),
            }
        }

        match db::fetch_lote_deliveries(&pool).await {
            Ok(lote) => {
                for delivery in lote {
                    if let Err(e) = process(&ctx, &pool, &cache, delivery).await {
                        error!("error to process delivery: {}", e);
                    }
                }
            }
            Err(e) => error!("error to selecionar lote of deliveries: {}", e),
        }

        tokio::select! {
            _ = tokio::time::sleep(StdDuration::from_millis(500)) => {}
            _ = encerrar.changed() => {}
        }
    }
}

async fn process(
    ctx: &DeliveryContext,
    pool: &SqlitePool,
    cache: &SubscriberCache,
    delivery: Delivery,
) -> Result<()> {
    let event = db::find_event(pool, delivery.event_id)
        .await?
        .with_context(|| format!("event {} not found", delivery.event_id))?;

    let subscriber = match cache.find_by_id(delivery.subscriber_id) {
        Some(a) => a,
        None => match db::find_subscriber(pool, delivery.subscriber_id).await? {
            Some(a) => crate::cache::CachedSubscriber {
                id: a.id,
                topic_id: a.topic_id,
                topic_name: String::new(),
                name: a.name,
                url: a.url,
                secret: a.secret,
                max_attempts: a.max_attempts,
                backoff_ms: a.backoff_ms,
                kind: DestinationKind::from_db(&a.kind),
                command: a.command,
                timeout_ms: a.timeout_ms,
            },
            None => {
                db::marcar_failure(
                    pool,
                    delivery.id,
                    "permanent_failure",
                    delivery.attempts + 1,
                    None,
                    Some("subscriber not_found"),
                )
                .await?;
                warn!("delivery {} without subscriber valido", delivery.id);
                return Ok(());
            }
        },
    };

    let attempt_number = delivery.attempts + 1;
    let resultado = destinations::dispatch(ctx, &event, &subscriber, attempt_number).await;

    let code = resultado.code.map(|c| c as i64);
    let ms = resultado.ms as i64;
    let (status_http, exit_code) = match subscriber.kind {
        DestinationKind::Webhook => (code, None),
        DestinationKind::Command => (None, code),
    };
    let output = match subscriber.kind {
        DestinationKind::Command => Some(resultado.detail.as_str()),
        DestinationKind::Webhook => None,
    };

    if resultado.ok {
        db::registrar_attempt(
            pool,
            delivery.id,
            attempt_number,
            status_http,
            exit_code,
            output,
            None,
            ms,
        )
        .await?;
        db::marcar_delivered(pool, delivery.id, attempt_number).await?;
        info!(
            delivery = delivery.id,
            event = delivery.event_id,
            kind = subscriber.kind.as_db_str(),
            "delivered ({}) in {}ms",
            code.unwrap_or(0),
            ms
        );
    } else {
        agendar_ou_falhar(
            pool,
            &delivery,
            &subscriber,
            attempt_number,
            status_http,
            exit_code,
            output,
            &resultado.detail,
            ms,
        )
        .await?;
    }

    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn agendar_ou_falhar(
    pool: &SqlitePool,
    delivery: &Delivery,
    subscriber: &crate::cache::CachedSubscriber,
    attempts: i64,
    status_http: Option<i64>,
    exit_code: Option<i64>,
    output: Option<&str>,
    error: &str,
    ms: i64,
) -> Result<()> {
    db::registrar_attempt(
        pool,
        delivery.id,
        attempts,
        status_http,
        exit_code,
        output,
        Some(error),
        ms,
    )
    .await?;

    if attempts < subscriber.max_attempts {
        let atraso = backoff_ms(subscriber.backoff_ms.max(0) as u64, attempts as u32);
        let proxima =
            db::formatar(Utc::now() + Duration::milliseconds(atraso.min(i64::MAX as u64) as i64));
        db::marcar_failure(
            pool,
            delivery.id,
            "temporary_failure",
            attempts,
            Some(&proxima),
            Some(error),
        )
        .await?;
        info!(
            delivery = delivery.id,
            attempt = attempts,
            atraso_ms = atraso,
            "failure temporaria: {}",
            error
        );
    } else {
        db::marcar_failure(
            pool,
            delivery.id,
            "permanent_failure",
            attempts,
            None,
            Some(error),
        )
        .await?;
        warn!(
            delivery = delivery.id,
            attempt = attempts,
            "failure permanente: {}",
            error
        );
    }

    Ok(())
}
