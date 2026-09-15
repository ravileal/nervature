use chrono::{Duration, Utc};
use sqlx::SqlitePool;
use std::time::Duration as StdDuration;
use tracing::{error, info};

use crate::db;

const INTERVALO: StdDuration = StdDuration::from_secs(6 * 60 * 60);

pub async fn executar(pool: SqlitePool, retencao_dias: i64) {
    if retencao_dias <= 0 {
        info!("retencao desligada (--retencao-dias 0)");
        return;
    }

    let mut intervalo = tokio::time::interval(INTERVALO);
    loop {
        intervalo.tick().await;

        let corte = db::formatar(Utc::now() - Duration::days(retencao_dias));
        match db::limpar_retencao(&pool, &corte).await {
            Ok((entregas, tentativas, eventos)) => {
                info!(
                    "retencao: {} entregas, {} tentativas e {} eventos removidos",
                    entregas, tentativas, eventos
                );
            }
            Err(e) => error!("falha na retencao: {}", e),
        }
    }
}
