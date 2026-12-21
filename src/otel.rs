//! OpenTelemetry do hub — feature opt-in, exporter SQLite e propagação W3C.
//!
//! A decisão de habilitar vem de `--otel-enabled` ou `NERVATURE_OTEL_POC=1`;
//! sampler é resolvido aqui com precedência flag > env. O exporter substituiu o
//! OTLP/gRPC: `export` só faz `try_send` O(1) num canal limitado e um único task
//! agrupa e grava via `SpanStore`. `NERVATURE_SPAN_DB` aponta o DB (default
//! `./event-hub.db`, o mesmo default de `--db` do hub).

use crate::spanstore::{span_to_row, SpanRow, SpanStore};
use opentelemetry::trace::{TraceContextExt, TracerProvider as _};
use opentelemetry::Key;
use opentelemetry_sdk::error::{OTelSdkError, OTelSdkResult};
use opentelemetry_sdk::trace::{Sampler, SdkTracerProvider, SpanData};
use opentelemetry_sdk::Resource;
use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteSynchronous};
use sqlx::SqlitePool;
use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc as std_mpsc;
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant, SystemTime};
use tracing_opentelemetry::{OpenTelemetryLayer, OpenTelemetrySpanExt};
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt, EnvFilter, Layer as _};

pub const DEFAULT_SAMPLE: f64 = 0.01;
pub const SERVICE_NAME: &str = "nervature";
pub const QUEUE_CAPACITY: usize = 1024;
pub const BATCH_SIZE: usize = 256;
pub const SPAN_DB_ENV: &str = "NERVATURE_SPAN_DB";
pub const RETENTION_INITIAL_DELAY: Duration = Duration::from_secs(300);
pub const RETENTION_INTERVAL: Duration = Duration::from_secs(3600);

const FLUSH_TIMEOUT: Duration = Duration::from_secs(5);
const WRITER_TICK: Duration = Duration::from_millis(100);
const WARN_INTERVAL_MS: u64 = 60_000;

static ENABLED: AtomicBool = AtomicBool::new(false);
static WRITER_ACTIVE: AtomicBool = AtomicBool::new(false);
static LAST_DROP_WARN_MS: AtomicU64 = AtomicU64::new(0);
/// Observável da inércia: desligado, nenhum canal/task de spans é criado.
pub fn spans_writer_active() -> bool {
    WRITER_ACTIVE.load(Ordering::Relaxed)
}

/// Estado efetivo depois de `configure` (flag/env já resolvidos pelo chamador).
pub fn enabled() -> bool {
    ENABLED.load(Ordering::Relaxed)
}

/// `flag --otel-enabled || env NERVATURE_OTEL_POC=="1"`.
pub fn resolve_enabled(flag: bool) -> bool {
    flag || std::env::var("NERVATURE_OTEL_POC")
        .map(|value| value == "1")
        .unwrap_or(false)
}

fn non_empty(value: Option<String>) -> Option<String> {
    value.filter(|value| !value.trim().is_empty())
}

/// `--otel-endpoint > OTEL_EXPORTER_OTLP_ENDPOINT > NERVATURE_OTEL_ENDPOINT`.
/// `None` = sem `with_endpoint` (o SDK decide o default).
pub fn resolve_endpoint(flag: Option<&str>) -> Option<String> {
    non_empty(flag.map(str::to_string))
        .or_else(|| non_empty(std::env::var("OTEL_EXPORTER_OTLP_ENDPOINT").ok()))
        .or_else(|| non_empty(std::env::var("NERVATURE_OTEL_ENDPOINT").ok()))
}

/// `--otel-sample > NERVATURE_OTEL_SAMPLE > 0.01`. Inválido ou fora de [0,1] cai no padrão.
pub fn resolve_sample(flag: Option<&str>) -> f64 {
    let valid = |value: Option<String>| {
        value
            .and_then(|value| value.parse::<f64>().ok())
            .filter(|ratio| (0.0..=1.0).contains(ratio))
    };
    valid(flag.map(str::to_string))
        .or_else(|| valid(std::env::var("NERVATURE_OTEL_SAMPLE").ok()))
        .unwrap_or(DEFAULT_SAMPLE)
}

/// Compatibilidade com os callers que ainda não passam flag: resolução só por env.
pub fn endpoint() -> Option<String> {
    resolve_endpoint(None)
}

pub fn sampler_ratio() -> f64 {
    resolve_sample(None)
}

pub fn service_name() -> &'static str {
    SERVICE_NAME
}

fn resource() -> Resource {
    Resource::builder()
        .with_service_name(service_name())
        .build()
}

pub fn resource_service_name() -> Option<String> {
    resource()
        .get(&Key::new("service.name"))
        .map(|value| value.to_string())
}

/// Injeta o contexto do span de tracing atual no `Injector` (um `traceparent` por request).
pub fn inject_current(injector: &mut dyn opentelemetry::propagation::Injector) {
    let context = tracing::Span::current().context();
    opentelemetry::global::get_text_map_propagator(|propagator| {
        propagator.inject_context(&context, injector)
    });
}

/// `(trace_id, span_id)` do span atual, para `TRACEPARENT` do executor. `None` sem span válido.
pub fn traceparent_pair() -> Option<(String, String)> {
    if !enabled() {
        return None;
    }
    let context = tracing::Span::current().context();
    let span = context.span();
    let span_context = span.span_context();
    if span_context.is_valid() {
        Some((
            span_context.trace_id().to_string(),
            span_context.span_id().to_string(),
        ))
    } else {
        None
    }
}

/// Flags W3C reais do `SpanContext` atual (`01` amostrado, `00` não amostrado).
pub fn traceparent_flags() -> Option<u8> {
    if !enabled() {
        return None;
    }
    let context = tracing::Span::current().context();
    let span = context.span();
    let span_context = span.span_context();
    if span_context.is_valid() {
        Some(span_context.trace_flags().to_u8())
    } else {
        None
    }
}

pub fn proxy_client_span() -> Option<tracing::Span> {
    enabled().then(|| tracing::info_span!("nervature.proxy.client"))
}

/// Span do run do executor, com campos preenchidos pelo chamador depois do `execute`.
pub fn executor_span(command: &str) -> Option<tracing::Span> {
    enabled().then(|| {
        tracing::info_span!(
            "nervature.executor.run",
            "executor.command" = command,
            "executor.image" = tracing::field::Empty,
            "status" = tracing::field::Empty,
            "error.message" = tracing::field::Empty,
        )
    })
}

pub fn get_trace_span() -> Option<tracing::Span> {
    enabled().then(|| tracing::info_span!("nervature.get_trace"))
}

pub fn ingest_event_span() -> Option<tracing::Span> {
    enabled().then(|| tracing::info_span!("nervature.ingest_event"))
}

#[derive(Debug)]
enum Control {
    Flush(std_mpsc::Sender<()>),
    Shutdown(std_mpsc::Sender<()>),
}

/// Mesmo arquivo do hub: `NERVATURE_SPAN_DB` > `--db` > default do clap.
fn span_db_path() -> String {
    if let Ok(path) = std::env::var(SPAN_DB_ENV) {
        if !path.trim().is_empty() {
            return path;
        }
    }
    let args: Vec<String> = std::env::args().collect();
    for (index, arg) in args.iter().enumerate() {
        if arg == "--db" {
            if let Some(path) = args.get(index + 1) {
                return path.clone();
            }
        }
        if let Some(path) = arg.strip_prefix("--db=") {
            return path.to_string();
        }
    }
    "./event-hub.db".to_string()
}

/// Pool do hub: `connect_lazy` garante que nenhum arquivo seja aberto sem opt-in.
fn span_pool() -> anyhow::Result<SqlitePool> {
    let path = span_db_path();
    let options = SqliteConnectOptions::new()
        .filename(&path)
        .create_if_missing(true)
        .journal_mode(SqliteJournalMode::Wal)
        .synchronous(SqliteSynchronous::Normal)
        .foreign_keys(true)
        .busy_timeout(FLUSH_TIMEOUT);
    Ok(SqlitePoolOptions::new()
        .max_connections(5)
        .connect_lazy_with(options))
}

fn warn_drop_once(dropped: u64) {
    use std::time::UNIX_EPOCH;
    let now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64;
    let previous = LAST_DROP_WARN_MS.load(Ordering::Relaxed);
    if now_ms.saturating_sub(previous) >= WARN_INTERVAL_MS
        && LAST_DROP_WARN_MS
            .compare_exchange(previous, now_ms, Ordering::Relaxed, Ordering::Relaxed)
            .is_ok()
    {
        tracing::warn!(dropped, "span descartado: fila do exporter cheia");
    }
}

fn drain_rows(rx: &mut tokio::sync::mpsc::Receiver<SpanRow>, batch: &mut Vec<SpanRow>) {
    while batch.len() < BATCH_SIZE {
        match rx.try_recv() {
            Ok(row) => batch.push(row),
            Err(_) => break,
        }
    }
}

async fn flush_batch(store: &SpanStore, batch: &mut Vec<SpanRow>, dropped: &AtomicU64) {
    if batch.is_empty() {
        return;
    }
    let count = batch.len() as u64;
    let rows = std::mem::take(batch);
    if store.insert_batch(rows).await.is_err() {
        dropped.fetch_add(count, Ordering::Relaxed);
        // Contador global também vê a perda; detalhe de sqlx não entra no log.
        crate::spanstore::note_span_dropped();
        tracing::warn!("lote de spans não persistido");
    }
}

/// Exporter SQLite: `export` nunca faz I/O — só `try_send` O(1) no canal limitado.
#[derive(Debug, Clone)]
pub struct SqliteSpanExporter {
    rows: Option<tokio::sync::mpsc::Sender<SpanRow>>,
    control: Option<std_mpsc::Sender<Control>>,
    dropped: Arc<AtomicU64>,
    service: Arc<RwLock<String>>,
}

impl SqliteSpanExporter {
    /// Exporter sem consumidor: toda linha é descartada e contada (modo inerte).
    pub fn inert() -> Self {
        Self {
            rows: None,
            control: None,
            dropped: Arc::new(AtomicU64::new(0)),
            service: Arc::new(RwLock::new(SERVICE_NAME.to_string())),
        }
    }

    pub fn dropped(&self) -> u64 {
        self.dropped.load(Ordering::Relaxed)
    }

    /// Único ponto de enfileiramento: fila cheia descarta sem retry e sem bloquear.
    pub fn enqueue_row(&self, row: SpanRow) -> bool {
        match &self.rows {
            Some(sender) => match sender.try_send(row) {
                Ok(()) => true,
                Err(_) => {
                    let dropped = self.dropped.fetch_add(1, Ordering::Relaxed) + 1;
                    crate::spanstore::note_span_dropped();
                    warn_drop_once(dropped);
                    false
                }
            },
            None => {
                self.dropped.fetch_add(1, Ordering::Relaxed);
                crate::spanstore::note_span_dropped();
                false
            }
        }
    }

    fn signal(&self, shutdown: bool, timeout: Duration) -> OTelSdkResult {
        let Some(sender) = &self.control else {
            return Ok(());
        };
        let (ack_tx, ack_rx) = std_mpsc::channel();
        let control = if shutdown {
            Control::Shutdown(ack_tx)
        } else {
            Control::Flush(ack_tx)
        };
        sender
            .send(control)
            .map_err(|_| OTelSdkError::InternalFailure("span writer offline".into()))?;
        ack_rx
            .recv_timeout(timeout)
            .map_err(|_| OTelSdkError::Timeout(timeout))
    }
}

impl opentelemetry_sdk::trace::SpanExporter for SqliteSpanExporter {
    fn export(&self, batch: Vec<SpanData>) -> impl Future<Output = OTelSdkResult> + Send {
        let service = self
            .service
            .read()
            .map(|guard| guard.clone())
            .unwrap_or_else(|_| SERVICE_NAME.to_string());
        for span in &batch {
            self.enqueue_row(span_to_row(span, &service));
        }
        // Telemetria é best-effort: descarte não pode falhar a request.
        async { Ok(()) }
    }

    fn force_flush(&self) -> OTelSdkResult {
        self.signal(false, FLUSH_TIMEOUT)
    }

    fn shutdown_with_timeout(&self, timeout: Duration) -> OTelSdkResult {
        self.signal(true, timeout)
    }

    fn set_resource(&mut self, resource: &Resource) {
        if let Some(name) = resource.get(&Key::new("service.name")) {
            if let Ok(mut guard) = self.service.write() {
                *guard = name.to_string();
            }
        }
    }
}

/// Cadência do writer. `flush_partial_on_idle=false` é seam de teste: sem a
/// descarga por ociosidade, um lote parcial fica pendente até `flush`/`shutdown`
/// — o teste observa "pendente" sem depender de tempo. Produção usa o default.
#[derive(Clone, Copy, Debug)]
struct WriterConfig {
    flush_partial_on_idle: bool,
}

impl Default for WriterConfig {
    fn default() -> Self {
        Self {
            flush_partial_on_idle: true,
        }
    }
}

/// Cria o canal limitado e o único task que agrupa e grava lotes no SQLite.
pub fn spawn_sqlite_writer(store: SpanStore) -> (SqliteSpanExporter, tokio::task::JoinHandle<()>) {
    spawn_sqlite_writer_with(store, WriterConfig::default())
}

fn spawn_sqlite_writer_with(
    store: SpanStore,
    config: WriterConfig,
) -> (SqliteSpanExporter, tokio::task::JoinHandle<()>) {
    let (row_tx, mut row_rx) = tokio::sync::mpsc::channel::<SpanRow>(QUEUE_CAPACITY);
    let (control_tx, control_rx) = std_mpsc::channel::<Control>();
    let dropped = Arc::new(AtomicU64::new(0));
    let writer_dropped = Arc::clone(&dropped);

    let writer = tokio::spawn(async move {
        WRITER_ACTIVE.store(true, Ordering::Relaxed);
        let mut batch = Vec::with_capacity(BATCH_SIZE);
        let mut next_retention = Instant::now() + RETENTION_INITIAL_DELAY;
        loop {
            if Instant::now() >= next_retention {
                if store.retention_tick().await.is_err() {
                    tracing::warn!("retenção/teto de spans falhou");
                }
                next_retention = Instant::now() + RETENTION_INTERVAL;
            }
            match control_rx.try_recv() {
                Ok(Control::Flush(ack)) => {
                    drain_rows(&mut row_rx, &mut batch);
                    flush_batch(&store, &mut batch, &writer_dropped).await;
                    let _ = ack.send(());
                    continue;
                }
                Ok(Control::Shutdown(ack)) => {
                    drain_rows(&mut row_rx, &mut batch);
                    flush_batch(&store, &mut batch, &writer_dropped).await;
                    let _ = ack.send(());
                    break;
                }
                Err(std_mpsc::TryRecvError::Disconnected) => {
                    flush_batch(&store, &mut batch, &writer_dropped).await;
                    break;
                }
                Err(std_mpsc::TryRecvError::Empty) => {}
            }

            match tokio::time::timeout(WRITER_TICK, row_rx.recv()).await {
                Ok(Some(row)) => batch.push(row),
                Ok(None) => {
                    flush_batch(&store, &mut batch, &writer_dropped).await;
                    break;
                }
                Err(_) => {
                    // Tick sem chegada: descarrega lote parcial, sem esperar 256/shutdown.
                    if config.flush_partial_on_idle && !batch.is_empty() {
                        flush_batch(&store, &mut batch, &writer_dropped).await;
                    }
                }
            }
            drain_rows(&mut row_rx, &mut batch);
            if batch.len() >= BATCH_SIZE {
                flush_batch(&store, &mut batch, &writer_dropped).await;
            }
        }
        WRITER_ACTIVE.store(false, Ordering::Relaxed);
    });

    (
        SqliteSpanExporter {
            rows: Some(row_tx),
            control: Some(control_tx),
            dropped,
            service: Arc::new(RwLock::new(SERVICE_NAME.to_string())),
        },
        writer,
    )
}

/// Guarda o provider; no `Drop` flusha e devolve o propagator global para noop.
pub struct OtelGuard {
    provider: SdkTracerProvider,
    writer: Option<tokio::task::JoinHandle<()>>,
}

impl OtelGuard {
    fn shutdown(&mut self) {
        // Sempre flushar o provider: uma janela de escalonamento do task não
        // pode descartar o lote pendente. Ajustar o teste, não a produção.
        if let Err(err) = self.provider.shutdown() {
            tracing::warn!(error = %err, "otel shutdown failed");
        }
        if let Some(writer) = self.writer.take() {
            writer.abort();
        }
    }
}

impl Drop for OtelGuard {
    fn drop(&mut self) {
        self.shutdown();
        opentelemetry::global::set_text_map_propagator(
            opentelemetry::trace::noop::NoopTextMapPropagator::new(),
        );
        ENABLED.store(false, Ordering::Relaxed);
    }
}

/// Único ponto que instala propagator, exporter e subscriber. Com `enabled=false`
/// não toca em nada e devolve `None`.
pub fn configure(
    enabled: bool,
    _endpoint: Option<String>,
    sample: f64,
) -> anyhow::Result<Option<OtelGuard>> {
    if !enabled {
        // Caminho desligado é inerte: não mexe no propagator nem no subscriber do chamador.
        ENABLED.store(false, Ordering::Relaxed);
        return Ok(None);
    }

    let sample = if (0.0..=1.0).contains(&sample) {
        sample
    } else {
        DEFAULT_SAMPLE
    };
    opentelemetry::global::set_text_map_propagator(
        opentelemetry_sdk::propagation::TraceContextPropagator::new(),
    );

    let build = || -> anyhow::Result<(SdkTracerProvider, tokio::task::JoinHandle<()>)> {
        let store = SpanStore::new(span_pool()?);
        let (exporter, writer) = spawn_sqlite_writer(store);
        Ok((
            SdkTracerProvider::builder()
                .with_resource(resource())
                .with_sampler(Sampler::ParentBased(Box::new(Sampler::TraceIdRatioBased(
                    sample,
                ))))
                .with_batch_exporter(exporter)
                .build(),
            writer,
        ))
    };

    let (provider, writer) = match build() {
        Ok(pair) => pair,
        Err(err) => {
            opentelemetry::global::set_text_map_propagator(
                opentelemetry::trace::noop::NoopTextMapPropagator::new(),
            );
            return Err(err);
        }
    };
    let tracer = provider.tracer(service_name());
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    if tracing_subscriber::registry()
        .with(tracing_subscriber::fmt::layer().with_filter(filter))
        .with(OpenTelemetryLayer::new(tracer))
        .try_init()
        .is_err()
    {
        if let Err(err) = provider.shutdown() {
            tracing::warn!(error = %err, "otel shutdown after install failure failed");
        }
        opentelemetry::global::set_text_map_propagator(
            opentelemetry::trace::noop::NoopTextMapPropagator::new(),
        );
        ENABLED.store(false, Ordering::Relaxed);
        anyhow::bail!(
            "subscriber de tracing já instalado; configure do OTel não pode substituí-lo"
        );
    }
    ENABLED.store(true, Ordering::Relaxed);
    Ok(Some(OtelGuard {
        provider,
        writer: Some(writer),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn endpoint_argument_is_the_only_source_for_with_endpoint() {
        assert!(non_empty(None).is_none());
        assert!(non_empty(Some("   ".to_string())).is_none());
        assert_eq!(
            non_empty(Some("http://flag:4317".to_string())).as_deref(),
            Some("http://flag:4317")
        );
    }

    /// `WRITER_ACTIVE` e os contadores globais de spans são estado de processo:
    /// os testes deste módulo que os tocam rodam um por vez.
    static OTEL_WRITER_TEST_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    const TRACE_ID: &str = "4bf92f3577b34da6a3ce929d0e0e4736";
    const TRACE_SPAN_ID: &str = "00f067aa0ba902b7";

    fn span_row() -> SpanRow {
        SpanRow {
            trace_id: TRACE_ID.to_string(),
            span_id: TRACE_SPAN_ID.to_string(),
            parent_span_id: None,
            name: "nervature.get_trace".to_string(),
            start_ns: 1_000,
            duration_ns: 10_000,
            status: "ok".to_string(),
            attributes_json: "{}".to_string(),
            service: SERVICE_NAME.to_string(),
            created_at: "2026-12-09T00:00:00Z".to_string(),
        }
    }

    async fn temp_store(file: &str) -> (tempfile::TempDir, SpanStore) {
        let dir = tempfile::tempdir().expect("tmpdir");
        let options = SqliteConnectOptions::new()
            .filename(dir.path().join(file))
            .create_if_missing(true)
            .journal_mode(SqliteJournalMode::Wal)
            .busy_timeout(FLUSH_TIMEOUT);
        let pool = SqlitePoolOptions::new().connect_lazy_with(options);
        (dir, SpanStore::new(pool))
    }

    /// Polling de condição com deadline: repete a leitura de
    /// `spans_writer_active()` a cada 1 ms até virar `true`, com deadline de
    /// 10 s para não esperar para sempre se o task não escalar. Não sincroniza
    /// por tempo exato nem depende de um instante de entrega.
    async fn wait_writer_started() {
        let deadline = Instant::now() + Duration::from_secs(10);
        while !spans_writer_active() {
            assert!(
                Instant::now() < deadline,
                "writer não escalou dentro do limite"
            );
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }

    // Fix round 1 — I4: shutdown condicional por escalonamento perde o lote.
    //
    // Determinismo: lote parcial nunca é descarregado por ociosidade (seam de
    // teste); a espera do writer é polling de condição com deadline (não
    // depende de tempo exato); o estado global é serializado pelo lock; e o
    // `shutdown` blocking roda fora do worker async — no worker ele segurava a
    // thread do runtime e o writer ficava sem poll até o ack de 5s estourar,
    // perdendo o lote.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn guard_shutdown_flushes_even_if_writer_flag_is_false() {
        let _serial = OTEL_WRITER_TEST_LOCK.lock().await;
        let (_dir, store) = temp_store("guard.db").await;
        let (exporter, writer) = spawn_sqlite_writer_with(
            store.clone(),
            WriterConfig {
                flush_partial_on_idle: false,
            },
        );
        // Contador do writer próprio: lido depois que o exporter vai para o
        // provider, para fechar a contagem no estado DEPOIS.
        let dropped = Arc::clone(&exporter.dropped);

        // ANTES: writer vivo, lote vazio, nada descartado.
        wait_writer_started().await;
        assert_eq!(
            store.by_trace_id(TRACE_ID).await.expect("leitura").len(),
            0,
            "antes: DB não podia ter linha"
        );
        assert_eq!(
            dropped.load(Ordering::Relaxed),
            0,
            "antes: dropped tinha que ser 0"
        );

        // DURANTE: janela de escalonamento — writer vivo, flag ainda false.
        WRITER_ACTIVE.store(false, Ordering::Relaxed);
        assert!(!spans_writer_active(), "flag do writer voltou a true");
        assert!(exporter.enqueue_row(span_row()), "linha recusada na fila");
        assert_eq!(
            store.by_trace_id(TRACE_ID).await.expect("leitura").len(),
            0,
            "durante: early > 0 (lote pendente já gravado antes do shutdown)"
        );
        assert_eq!(
            dropped.load(Ordering::Relaxed),
            0,
            "durante: dropped > 0 (linha pendente descartada)"
        );

        let provider = SdkTracerProvider::builder()
            .with_batch_exporter(exporter)
            .build();
        let mut guard = OtelGuard {
            provider,
            writer: Some(writer),
        };

        // Shutdown blocking fora do worker: o task writer precisa continuar agendável.
        tokio::task::spawn_blocking(move || guard.shutdown())
            .await
            .expect("task de shutdown");

        // DEPOIS: exatamente uma linha, nenhum descarte. Contagens fechadas:
        // early=0 (nenhuma linha antes), lost=0 (a linha chegou), dropped=0,
        // ok=1 (uma linha, uma única vez).
        let rows_after = store.by_trace_id(TRACE_ID).await.expect("leitura").len();
        let total_after: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM spans")
            .fetch_one(store.pool())
            .await
            .expect("contagem de spans");
        assert_eq!(
            rows_after, 1,
            "depois: lost > 0 (shutdown não persistiu o lote pendente)"
        );
        assert_eq!(
            total_after, 1,
            "depois: tabela com contagem diferente de 1 linha"
        );
        assert_eq!(
            dropped.load(Ordering::Relaxed),
            0,
            "depois: dropped > 0 (linha contabilizada como perdida)"
        );
    }

    // Review final: falha de DB no flush precisa alimentar o contador global.
    #[tokio::test]
    async fn flush_batch_failure_increases_global_drop_counter() {
        let _serial = OTEL_WRITER_TEST_LOCK.lock().await;
        let dir = tempfile::tempdir().expect("tmpdir");
        let options = SqliteConnectOptions::new()
            .filename(dir.path().join("inexistente.db"))
            .create_if_missing(false);
        let pool = SqlitePoolOptions::new().connect_lazy_with(options);
        let store = SpanStore::new(pool);
        let before = crate::spanstore::spans_dropped_total();
        let local = AtomicU64::new(0);
        let mut batch = vec![span_row()];

        super::flush_batch(&store, &mut batch, &local).await;

        assert_eq!(local.load(Ordering::Relaxed), 1, "contador local");
        assert_eq!(
            crate::spanstore::spans_dropped_total(),
            before + 1,
            "contador global de descartes não foi incrementado"
        );
    }
}
