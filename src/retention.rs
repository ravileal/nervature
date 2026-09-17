use chrono::{Duration, Utc};
use sqlx::SqlitePool;
use std::time::Duration as StdDuration;
use tracing::{error, info};

use crate::db;

const INTERVALO: StdDuration = StdDuration::from_secs(6 * 60 * 60);

pub async fn executar(pool: SqlitePool, retention_days: i64) {
    if retention_days <= 0 {
        info!("retention desligada (--retention-days 0)");
        return;
    }

    let mut intervalo = tokio::time::interval(INTERVALO);
    loop {
        intervalo.tick().await;

        let corte = db::formatar(Utc::now() - Duration::days(retention_days));
        match db::limpar_retention(&pool, &corte).await {
            Ok((deliveries, attempts, events)) => {
                info!(
                    "retention: {} deliveries, {} attempts and {} events removidos",
                    deliveries, attempts, events
                );
            }
            Err(e) => error!("failure in retention: {}", e),
        }
    }
}
