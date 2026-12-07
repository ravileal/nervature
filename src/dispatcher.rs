use anyhow::{Context, Result};
use chrono::{Duration, Utc};
use sqlx::SqlitePool;
use std::sync::Arc;
use std::time::Duration as StdDuration;
use tokio::sync::watch;
use tracing::{error, info, warn};

use crate::cache::SubscriberCache;
use crate::db;
use crate::destinations::{self, DeliveryContext, DestinationKind, Outcome};
use crate::models::Delivery;

const TETO_BACKOFF_MS: u64 = 3_600_000;

/// Recuo do retry em `SQLITE_BUSY` (50ms, 200ms, 800ms): ate' 3 retries alem da tentativa inicial.
///
/// O `busy_timeout` de 5s ja' faz o SQLite esperar pelo lock; quando ainda assim vem code 5, a
/// disputa passou desse teto (retention/migracao escrevendo no boot). Insistir com recuo evita
/// transformar um lock momentaneo em ERROR.
const RETRY_BUSY_MS: [u64; 3] = [50, 200, 800];

pub fn backoff_ms(base: u64, attempt: u32) -> u64 {
    if attempt == 0 {
        return base.min(TETO_BACKOFF_MS);
    }
    let expoente = attempt - 1;
    let fator = 1u64.checked_shl(expoente).unwrap_or(u64::MAX);
    base.saturating_mul(fator).min(TETO_BACKOFF_MS)
}

/// Quantos lotes o dispatcher processa EM PARALELO.
///
/// ## Por que paralelizar
///
/// O loop era `for delivery in lote { process(...).await }` — **um por vez**. O gargalo medido:
/// um comando como `prioritize-episodes` leva **100s** (espera a fila do Sonarr popular). Com
/// entrega sequencial, 12 episódios de um pack = 12 x 100s = **20 minutos** de fila parada,
/// mesmo com 4 vCPU livres. O trabalho é I/O (HTTP + espera), não CPU — paralelizar rende.
///
/// ## Por que é SEGURO (e por que o valor é baixo)
///
/// O `fetch_lote_deliveries` já faz o claim atômico (`BEGIN IMMEDIATE` + `UPDATE ... RETURNING`),
/// então dois workers NUNCA pegam a mesma entrega — isso já estava certo, era o que permitia
/// rodar dois hubs. O paralelismo dentro de um processo usa a mesma garantia.
///
/// O limite é **conservador de propósito**:
/// - o pool SQLite tem `max_connections(5)`: cada worker em vôo pode segurar uma conexão
/// - os executores são containers: 8 paralelos = 8 containers ao mesmo tempo
/// - comandos como `prioritize-episodes` já rodam 100s; multiplicar por 8 enche a máquina
///
/// Com `N=4` cobrimos o caso real (um pack de 13 episódios drena em ~4 rodadas de 100s em vez de
/// 13) sem saturar. É configurável por `--workers` para quem tiver máquina sobrando.
pub const WORKERS_PADRAO: usize = 4;

/// Intervalo do polling de FALLBACK (o caminho normal é o aviso em memória).
///
/// Antes era 500ms sempre. Agora o `/ingest` avisa e o worker acorda na hora; este intervalo só
/// existe para o caso de um aviso se perder (defensivo). 2s em vez de 500ms reduz o polling
/// ocioso em 4x sem atrasar nada no caminho normal.
const POLLING_FALLBACK: StdDuration = StdDuration::from_millis(2000);

pub async fn run(
    pool: SqlitePool,
    cache: Arc<SubscriberCache>,
    ctx: Arc<DeliveryContext>,
    recarga: watch::Receiver<u64>,
    encerrar: watch::Receiver<bool>,
    fila: crate::fila::FilaAviso,
    workers: usize,
) {
    let workers = workers.max(1);

    // Recarrega o cache UMA vez antes de abrir as tasks: se cada worker recarregasse por conta
    // propria, N workers disparariam N recargas concorrentes na mesma troca de configuracao.
    if let Err(e) = cache.load(&pool).await {
        error!("failure to carregar cache inicial: {}", e);
    }

    info!(workers, "dispatcher: {} worker(s) em paralelo, acordando por aviso em memoria", workers);

    let mut tarefas = Vec::with_capacity(workers);
    for id in 0..workers {
        tarefas.push(tokio::spawn(worker(
            id,
            pool.clone(),
            cache.clone(),
            ctx.clone(),
            recarga.clone(),
            encerrar.clone(),
            fila.clone(),
        )));
    }

    // Aguarda todos: cada worker so' termina no encerramento (o sinal e' o watch `encerrar`).
    for t in tarefas {
        let _ = t.await;
    }
    info!("dispatcher: todos os workers encerraram");
}

/// Um worker do dispatcher.
///
/// O loop de cada um e' o mesmo de antes, com duas diferencas:
/// 1. **acorda por aviso** (a fila em memoria) em vez de dormir 500ms fixos
/// 2. **nao decide mais sozinho quando parar**: varios workers compartilham a fila, entao um
///    lote vazio nao significa "acabou" — significa "outro pegou". Ele apenas volta a esperar.
async fn worker(
    id: usize,
    pool: SqlitePool,
    cache: Arc<SubscriberCache>,
    ctx: Arc<DeliveryContext>,
    mut recarga: watch::Receiver<u64>,
    mut encerrar: watch::Receiver<bool>,
    fila: crate::fila::FilaAviso,
) {
    loop {
        if *encerrar.borrow() {
            info!(worker = id, "worker: encerrando");
            break;
        }

        if recarga.has_changed().unwrap_or(false) {
            let _ = recarga.borrow_and_update();
            match cache.load(&pool).await {
                Ok(total) => info!(worker = id, "cache recarregado ({} ativos)", total),
                Err(e) => error!(worker = id, "falha ao recarregar cache: {}", e),
            }
        }

        // Le a geracao ANTES de buscar: se chegar trabalho enquanto processamos, a comparacao
        // em `esperar` detecta e o worker volta a rodar sem dormir.
        let vista = fila.geracao();

        // Host-group gate: atomically admit the claim window so an idle
        // transition cannot slip between the check and the fetch/process.
        // The guard is held across the whole batch to block mid-batch sleep.
        let permit = ctx.group_begin_work();
        if !permit.is_blocked() {
            let _work = permit.into_guard();
            match fetch_lote_com_retry(&pool).await {
                Ok(lote) if !lote.is_empty() => {
                    let quantos = lote.len();
                    for delivery in lote {
                        if let Some(gate) = &ctx.group {
                            gate.note_work();
                        }
                        if let Err(e) = process(&ctx, &pool, &cache, &fila, delivery).await {
                            error!(worker = id, "erro ao processar delivery: {}", e);
                        }
                    }
                    // Processou: volta DIRETO ao fetch sem dormir — pode haver mais na fila (o lote e'
                    // de 20, a fila pode ter mais).
                    info!(worker = id, quantos, "lote processado");
                    continue;
                }
                Ok(_) => {} // nada agora — cai no esperar
                Err(e) => error!(worker = id, "erro ao selecionar lote: {}", e),
            }
        }

        tokio::select! {
            _ = fila.esperar(vista, POLLING_FALLBACK) => {}
            _ = encerrar.changed() => {}
        }
    }
}

/// `SQLITE_BUSY` (code 5) e' transitorio: outro writer segurou o lock alem do `busy_timeout`.
/// Nao e' falha do lote — so' precisa de outra tentativa. O `anyhow::Error` do `fetch` pode vir
/// embrulhado com contexto, entao olhamos a cadeia de causas; a mensagem cobre o caso do SQLite
/// sem code traduzido.
fn e_sqlite_busy(e: &anyhow::Error) -> bool {
    if e.to_string().contains("database is locked") {
        return true;
    }
    e.chain().any(|causa| {
        matches!(
            causa.downcast_ref::<sqlx::Error>(),
            Some(sqlx::Error::Database(db)) if db.code().as_deref() == Some("5")
        )
    })
}

/// `fetch_lote_deliveries` com retry APENAS em `SQLITE_BUSY`.
///
/// Qualquer outro erro sobe na hora (o worker mantem o log em ERROR). Se o lock persistir depois
/// dos retries, devolve lote vazio e loga em WARN: a proxima rodada (aviso ou fallback) tenta de
/// novo — nao ha' motivo para ERROR num lock momentaneo que se resolve sozinho.
async fn fetch_lote_com_retry(pool: &SqlitePool) -> Result<Vec<Delivery>> {
    for (tentativa, espera) in RETRY_BUSY_MS.iter().enumerate() {
        match db::fetch_lote_deliveries(pool).await {
            Ok(lote) => return Ok(lote),
            Err(e) if e_sqlite_busy(&e) => {
                warn!(
                    tentativa = tentativa + 1,
                    espera_ms = espera,
                    "banco ocupado ao selecionar lote; retry"
                );
                tokio::time::sleep(StdDuration::from_millis(*espera)).await;
            }
            Err(e) => return Err(e),
        }
    }

    match db::fetch_lote_deliveries(pool).await {
        Ok(lote) => Ok(lote),
        Err(e) if e_sqlite_busy(&e) => {
            warn!("banco ocupado ao selecionar lote; desistindo desta rodada");
            Ok(Vec::new())
        }
        Err(e) => Err(e),
    }
}

async fn process(
    ctx: &DeliveryContext,
    pool: &SqlitePool,
    cache: &SubscriberCache,
    fila: &crate::fila::FilaAviso,
    delivery: Delivery,
) -> Result<()> {
    // Claimed work counts against the group gate's idle deadline and blocks
    // manual/deadline sleep until it drains.
    let _work = ctx.group.as_ref().map(|gate| {
        gate.note_work();
        gate.track_work()
    });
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
                output_kind: a.output_kind.clone(),
                output_topic: a.output_topic.clone(),
                outputs: crate::outputs::from_stored(
                    a.outputs.as_deref(),
                    a.output_kind.as_deref(),
                    a.output_topic.as_deref(),
                ),
                docker: a.docker != 0,
                env: crate::models::parse_env_column(&a.env),
                data_dir: a.data_dir.clone(),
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
    let result = destinations::dispatch(ctx, &event, &subscriber, attempt_number).await;

    let code = result.code.map(|c| c as i64);
    let ms = result.ms as i64;
    let (status_http, exit_code) = match subscriber.kind {
        DestinationKind::Webhook => (code, None),
        DestinationKind::Command => (None, code),
    };
    let output = match subscriber.kind {
        DestinationKind::Command => Some(result.detail.as_str()),
        DestinationKind::Webhook => None,
    };

    if result.ok {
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
        publish_output(ctx, pool, cache, fila, &subscriber, &delivery, &result).await;
    } else {
        agendar_ou_falhar(
            pool,
            &delivery,
            &subscriber,
            attempt_number,
            status_http,
            exit_code,
            output,
            &result.detail,
            ms,
        )
        .await?;
    }

    Ok(())
}

/// Encaminha o stdout do command para os outputs declarados.
///
/// Roda **depois** de a entrega ficar `delivered` e nada aqui pode mudá-la: nem um event que
/// falhou, nem um stream sem ninguém conectado, viram `failure`. A entrega (webhook/command) é um
/// produto; o output é outro.
///
/// Ordem fixa: os sinks `event` (duráveis) primeiro, os `stream` (best-effort) depois — se o
/// processo cair no meio, o que se perde é o que já era descartável.
///
/// `event`: um event por elemento do stdout (objeto único = 1 event), pelo caminho normal de
/// ingestão, com `idempotency_key = "cmd:<subscriber_id>:<event_id>:<topic>:<index>"`: reprocessar a
/// mesma entrega insere o mesmo event zero vezes. Um array NÃO vira um único event com o payload
/// sendo a lista — essa é a diferença de contrato em relação ao stream.
///
/// Limitação documentada em `docs/OUTPUTS.md`: falha ao publicar event só gera ERROR (sem retry).
#[allow(clippy::too_many_arguments)]
async fn publish_output(
    ctx: &DeliveryContext,
    pool: &SqlitePool,
    cache: &SubscriberCache,
    fila: &crate::fila::FilaAviso,
    subscriber: &crate::cache::CachedSubscriber,
    delivery: &Delivery,
    result: &Outcome,
) {
    let sinks = subscriber.sinks();
    if sinks.is_empty() {
        return;
    }

    let stdout = result.stdout.as_deref().unwrap_or_default();
    let messages = match crate::stream::messages_from_stdout(stdout) {
        Ok(messages) => messages,
        Err(e) => {
            warn!(
                subscriber = %subscriber.name,
                "output: {e}; nothing published to any sink"
            );
            return;
        }
    };

    if messages.is_empty() {
        info!(
            subscriber = %subscriber.name,
            "output: stdout empty; nothing published to any sink"
        );
        return;
    }

    let mut deliveries_created = 0u64;
    for sink in sinks.iter().filter(|s| s.kind == crate::outputs::EVENT) {
        for (index, message) in messages.iter().enumerate() {
            match publicar_event(pool, cache, subscriber, delivery, sink, index, message).await {
                Ok(created) => deliveries_created += created,
                Err(e) => error!(
                    subscriber = %subscriber.name,
                    topic = %sink.topic,
                    index,
                    "output: failed to publish event: {e}"
                ),
            }
        }
    }

    for sink in sinks.iter().filter(|s| s.kind == crate::outputs::STREAM) {
        let total = messages.len();
        let out = ctx.stream.publish_batch(&sink.topic, messages.clone());
        info!(
            subscriber = %subscriber.name,
            topic = %sink.topic,
            published = total,
            receivers = out.receivers,
            dropped = out.dropped,
            "output: stdout encaminhado ao stream"
        );
    }

    // Os events criados geraram deliveries: acorda os workers agora em vez de esperar o polling
    // de fallback. Só depois do commit de cada ingest — o aviso nunca anuncia trabalho inexistente.
    if deliveries_created > 0 {
        fila.acordar();
    }
}

/// Publica UM elemento do stdout como event durável no tópico do sink.
///
/// Devolve quantas deliveries o event criou, para o chamador decidir se vale acordar a fila.
async fn publicar_event(
    pool: &SqlitePool,
    cache: &SubscriberCache,
    subscriber: &crate::cache::CachedSubscriber,
    delivery: &Delivery,
    sink: &crate::outputs::OutputSink,
    index: usize,
    message: &serde_json::Value,
) -> Result<u64> {
    let body = serde_json::to_vec(message).context("serializando o item do stdout")?;
    // O tópico de destino faz parte da chave: `db::event_por_key` procura a chave sem escopo de
    // tópico, então sem ele dois sinks `event` do mesmo subscriber colidiriam e o segundo sink
    // veria `duplicado`, publicando nada.
    let key = format!(
        "cmd:{}:{}:{}:{}",
        subscriber.id, delivery.event_id, sink.topic, index
    );
    let headers = serde_json::json!({
        "origin": "command",
        "subscriber": subscriber.name,
        "source_event_id": delivery.event_id,
    })
    .to_string();

    let accepted = crate::service::ingest_event(
        pool,
        cache,
        None,
        &sink.topic,
        &body,
        Some(headers.as_str()),
        Some(key.as_str()),
        "",
    )
    .await
    .map_err(|e| anyhow::anyhow!("{:?}", e))?;

    info!(
        subscriber = %subscriber.name,
        topic = %sink.topic,
        event = accepted.id,
        index,
        idempotency_key = %key,
        duplicado = accepted.duplicado,
        "output: item publicado como event"
    );

    Ok(accepted.deliveries_created)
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
        let delay = backoff_ms(subscriber.backoff_ms.max(0) as u64, attempts as u32);
        let next =
            db::formatar(Utc::now() + Duration::milliseconds(delay.min(i64::MAX as u64) as i64));
        db::marcar_failure(
            pool,
            delivery.id,
            "temporary_failure",
            attempts,
            Some(&next),
            Some(error),
        )
        .await?;
        info!(
            delivery = delivery.id,
            attempt = attempts,
            atraso_ms = delay,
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

#[cfg(test)]
mod tests {
    use super::*;
    use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions};

    /// Pool SEM espera pelo lock: em vez de aguardar os 5s do `busy_timeout` real, devolve
    /// `SQLITE_BUSY` na hora — e' o que deixa o teste exercitar o retry sem esperar o teto.
    async fn pool_sem_espera(path: &str) -> SqlitePool {
        let opcoes = SqliteConnectOptions::new()
            .filename(path)
            .create_if_missing(true)
            .journal_mode(SqliteJournalMode::Wal)
            .foreign_keys(true)
            .busy_timeout(StdDuration::ZERO);
        SqlitePoolOptions::new()
            .max_connections(2)
            .connect_with(opcoes)
            .await
            .expect("pool sem espera")
    }

    /// Uma entrega pendente pronta para o proximo `fetch`.
    async fn semear_pendente(pool: &SqlitePool) {
        let agora = crate::db::now();
        sqlx::query(
            "INSERT INTO topics (id, name, description, created_at) VALUES (1, 't', NULL, ?)",
        )
        .bind(&agora)
        .execute(pool)
        .await
        .expect("topic");
        sqlx::query(
            "INSERT INTO subscribers \
                 (id, topic_id, name, url, kind, max_attempts, backoff_ms, active, created_at) \
             VALUES (1, 1, 's', 'http://x', 'webhook', 3, 30000, 1, ?)",
        )
        .bind(&agora)
        .execute(pool)
        .await
        .expect("subscriber");
        sqlx::query(
            "INSERT INTO events (id, topic_id, payload, received_em) VALUES (1, 1, '{}', ?)",
        )
        .bind(&agora)
        .execute(pool)
        .await
        .expect("event");
        sqlx::query(
            "INSERT INTO deliveries \
                 (event_id, subscriber_id, status, attempts, created_at, updated_at) \
             VALUES (1, 1, 'pending', 0, ?, ?)",
        )
        .bind(&agora)
        .bind(&agora)
        .execute(pool)
        .await
        .expect("delivery");
    }

    #[tokio::test]
    async fn busy_retry_espera_o_lock_e_devolve_o_lote() {
        let dir = tempfile::tempdir().expect("dir");
        let path = dir.path().join("busy.db");
        let path = path.to_str().unwrap().to_string();

        let pool = crate::db::init(&path).await.expect("banco");
        semear_pendente(&pool).await;

        // Segura o lock de escrita (BEGIN IMMEDIATE) alem do primeiro backoff e solta no meio
        // do retry: assim a primeira tentativa bate em BUSY e uma das seguintes vence.
        let mut bloqueador = pool.acquire().await.expect("conexao");
        sqlx::query("BEGIN IMMEDIATE")
            .execute(&mut *bloqueador)
            .await
            .expect("lock");
        let liberar = tokio::spawn(async move {
            tokio::time::sleep(StdDuration::from_millis(120)).await;
            sqlx::query("COMMIT")
                .execute(&mut *bloqueador)
                .await
                .expect("commit");
        });

        let pool_retry = pool_sem_espera(&path).await;
        let lote = fetch_lote_com_retry(&pool_retry)
            .await
            .expect("retry deveria vencer o BUSY");
        liberar.await.expect("liberar");

        assert_eq!(lote.len(), 1, "o lote devia trazer a delivery pendente");
        assert_eq!(lote[0].status, "delivering");
    }

    #[tokio::test]
    async fn erro_nao_busy_nao_e_engolido() {
        let dir = tempfile::tempdir().expect("dir");
        let path = dir.path().join("vazio.db");

        // Banco SEM schema: o `BEGIN IMMEDIATE` passa, mas o `UPDATE deliveries` falha. Nao e'
        // BUSY, entao o erro TEM que subir — nao pode virar lote vazio.
        let pool = pool_sem_espera(path.to_str().unwrap()).await;
        let erro = fetch_lote_com_retry(&pool)
            .await
            .expect_err("erro nao-BUSY deveria subir");
        assert!(
            erro.to_string().contains("deliveries"),
            "erro inesperado: {erro}"
        );
    }
}
