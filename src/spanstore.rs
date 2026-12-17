//! Dono único do mapeamento span → linha, da escrita em lote e da leitura de spans.
//!
//! A tabela `spans` e o índice por `trace_id` são criados aqui, de forma preguiçosa,
//! na primeira escrita: com `--otel-enabled` desligado o módulo é inerte e nenhuma
//! tabela/fila/task existe. O wide event é projeção derivada desta mesma fonte —
//! não há tabela `wide_events` nem segunda escrita.
//!
//! Ruling do controller (fix round 3): teto e alvo de retenção são medidos por
//! bytes vivos estimados via `SUM(length(...))`, não por `page_count*page_size` —
//! que nunca encolhe após `DELETE` e mantinha evicção permanente. Spec §3.4
//! fica superada; a estimativa subestima o arquivo físico, mas é monotônica.

use anyhow::{bail, Context, Result};
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use opentelemetry::trace::{SpanId, Status as OTelStatus};
use opentelemetry_sdk::trace::SpanData;
use serde::Serialize;
use serde_json::{Map, Value};
use sqlx::sqlite::SqliteRow;
use sqlx::{Row, SqlitePool};
use std::collections::HashSet;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, OnceLock};
use std::time::{SystemTime, UNIX_EPOCH};

pub const MAX_ATTRIBUTES: usize = 32;
pub const MAX_ATTRIBUTE_VALUE_BYTES: usize = 4096;

pub const RETENTION_DAYS_ENV: &str = "NERVATURE_SPAN_RETENTION_DAYS";
pub const DB_MAX_BYTES_ENV: &str = "NERVATURE_SPAN_DB_MAX_BYTES";
pub const DEFAULT_RETENTION_DAYS: i64 = 7;
pub const DEFAULT_DB_MAX_BYTES: i64 = 536_870_912;
pub const RETENTION_BATCH: usize = 500;
const EVICTION_TARGET_RATIO: f64 = 0.9;
/// Soma dos comprimentos das 10 colunas — métrica monotônica de bytes vivos.
const LIVE_BYTES_EXPR: &str =
    "length(trace_id) + length(span_id) + COALESCE(length(parent_span_id), 0) \
     + length(name) + length(CAST(start_ns AS TEXT)) + length(CAST(duration_ns AS TEXT)) \
     + length(status) + length(attributes_json) + length(service) + length(created_at)";

static SPANS_EVICTED_TOTAL: AtomicU64 = AtomicU64::new(0);
static SPANS_DROPPED_TOTAL: AtomicU64 = AtomicU64::new(0);
/// DDL é idempotente e caro: cachear por arquivo SQLite (chave de `PRAGMA database_list`).
static SCHEMA_READY: OnceLock<Mutex<HashSet<String>>> = OnceLock::new();

fn schema_ready() -> &'static Mutex<HashSet<String>> {
    SCHEMA_READY.get_or_init(|| Mutex::new(HashSet::new()))
}

pub fn spans_evicted_total() -> u64 {
    SPANS_EVICTED_TOTAL.load(Ordering::Relaxed)
}

pub fn spans_dropped_total() -> u64 {
    SPANS_DROPPED_TOTAL.load(Ordering::Relaxed)
}

/// Chamado pelo exporter quando a fila descarta; dono único do contador global.
pub fn note_span_dropped() {
    SPANS_DROPPED_TOTAL.fetch_add(1, Ordering::Relaxed);
}

fn note_spans_evicted(count: u64) {
    SPANS_EVICTED_TOTAL.fetch_add(count, Ordering::Relaxed);
}

fn env_i64(key: &str, default: i64) -> i64 {
    std::env::var(key)
        .ok()
        .and_then(|value| value.trim().parse::<i64>().ok())
        .unwrap_or(default)
}

const SPANS_DDL: &str = r#"
CREATE TABLE IF NOT EXISTS spans (
  trace_id       TEXT    NOT NULL,
  span_id        TEXT    NOT NULL,
  parent_span_id TEXT,
  name           TEXT    NOT NULL,
  start_ns       INTEGER NOT NULL,
  duration_ns    INTEGER NOT NULL,
  status         TEXT    NOT NULL,
  attributes_json TEXT  NOT NULL,
  service        TEXT    NOT NULL,
  created_at     TEXT    NOT NULL,
  PRIMARY KEY (trace_id, span_id)
);
CREATE INDEX IF NOT EXISTS idx_spans_trace_id ON spans(trace_id, start_ns, span_id);
"#;

/// Única decisão sobre como um span vira linha. 10 campos, na ordem do contrato.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SpanRow {
    pub trace_id: String,
    pub span_id: String,
    pub parent_span_id: Option<String>,
    pub name: String,
    pub start_ns: i64,
    pub duration_ns: i64,
    pub status: String,
    pub attributes_json: String,
    pub service: String,
    pub created_at: String,
}

impl<'r> sqlx::FromRow<'r, SqliteRow> for SpanRow {
    fn from_row(row: &'r SqliteRow) -> std::result::Result<Self, sqlx::Error> {
        Ok(Self {
            trace_id: row.try_get("trace_id")?,
            span_id: row.try_get("span_id")?,
            parent_span_id: row.try_get("parent_span_id")?,
            name: row.try_get("name")?,
            start_ns: row.try_get("start_ns")?,
            duration_ns: row.try_get("duration_ns")?,
            status: row.try_get("status")?,
            attributes_json: row.try_get("attributes_json")?,
            service: row.try_get("service")?,
            created_at: row.try_get("created_at")?,
        })
    }
}

fn is_lower_hex(value: &str, len: usize) -> bool {
    value.len() == len
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        // W3C IDs inválidos ("todos zeros") não podem virar PK legítima.
        && value.bytes().any(|b| b != b'0')
}

/// W3C: 32 hex minúsculos. Nunca ecoar o valor em erro.
pub fn is_valid_trace_id(value: &str) -> bool {
    is_lower_hex(value, 32)
}

/// W3C: 16 hex minúsculos.
pub fn is_valid_span_id(value: &str) -> bool {
    is_lower_hex(value, 16)
}

fn validate(row: &SpanRow) -> Result<()> {
    if !is_valid_trace_id(&row.trace_id) {
        bail!("invalid_trace_id");
    }
    if !is_valid_span_id(&row.span_id) {
        bail!("invalid_span_id");
    }
    if row
        .parent_span_id
        .as_deref()
        .is_some_and(|id| !is_valid_span_id(id))
    {
        bail!("invalid_parent_span_id");
    }
    if row.duration_ns < 0 {
        bail!("invalid_duration_ns");
    }
    if !matches!(row.status.as_str(), "unset" | "ok" | "error") {
        bail!("invalid_status");
    }
    if !matches!(
        serde_json::from_str::<Value>(&row.attributes_json),
        Ok(Value::Object(_))
    ) {
        bail!("invalid_attributes_json");
    }
    Ok(())
}

fn system_time_ns(time: SystemTime) -> i64 {
    match time.duration_since(UNIX_EPOCH) {
        Ok(duration) => i64::try_from(duration.as_nanos()).unwrap_or(i64::MAX),
        Err(error) => i64::try_from(error.duration().as_nanos())
            .map(|nanos| -nanos)
            .unwrap_or(i64::MIN),
    }
}

fn otel_value_to_json(value: &opentelemetry::Value) -> Value {
    use opentelemetry::Value as V;
    match value {
        V::Bool(value) => Value::Bool(*value),
        V::I64(value) => Value::Number((*value).into()),
        V::F64(value) => number(*value),
        V::String(value) => Value::String(value.to_string()),
        _ => Value::Null,
    }
}

fn number(value: f64) -> Value {
    serde_json::Number::from_f64(value)
        .map(Value::Number)
        .unwrap_or(Value::Null)
}

/// Conversão canônica usada pelo exporter. `created_at` vem de `db::formatar`.
pub fn span_to_row(span: &SpanData, service: &str) -> SpanRow {
    let mut attributes = Map::new();
    for kv in &span.attributes {
        if attributes.len() >= MAX_ATTRIBUTES {
            break;
        }
        let key = kv.key.as_str();
        if key.len() > 128 {
            continue;
        }
        let value = otel_value_to_json(&kv.value);
        if value.to_string().len() > MAX_ATTRIBUTE_VALUE_BYTES {
            continue;
        }
        attributes.insert(key.to_string(), value);
    }

    let parent_span_id =
        (span.parent_span_id != SpanId::INVALID).then(|| span.parent_span_id.to_string());
    let duration_ns = span
        .end_time
        .duration_since(span.start_time)
        .unwrap_or_default()
        .as_nanos();

    SpanRow {
        trace_id: span.span_context.trace_id().to_string(),
        span_id: span.span_context.span_id().to_string(),
        parent_span_id,
        name: span.name.to_string(),
        start_ns: system_time_ns(span.start_time),
        duration_ns: i64::try_from(duration_ns).unwrap_or(i64::MAX),
        status: match &span.status {
            OTelStatus::Error { .. } => "error",
            OTelStatus::Ok => "ok",
            OTelStatus::Unset => "unset",
        }
        .to_string(),
        attributes_json: Value::Object(attributes).to_string(),
        service: service.to_string(),
        created_at: crate::db::now(),
    }
}

/// Único escritor. Lote validado por completo antes da transação: sem escrita parcial.
#[derive(Clone, Debug)]
pub struct SpanStore {
    pool: SqlitePool,
}

impl SpanStore {
    pub fn new(pool: SqlitePool) -> Self {
        Self { pool }
    }

    pub fn pool(&self) -> &SqlitePool {
        &self.pool
    }

    /// Chave estável do arquivo SQLite, para cachear o DDL por DB (não por processo).
    async fn db_key(&self) -> Result<String> {
        let row = sqlx::query("PRAGMA database_list")
            .fetch_one(&self.pool)
            .await
            .context("pragma database_list")?;
        let name: String = row.try_get("name").unwrap_or_default();
        let file: Option<String> = row.try_get("file").ok().flatten();
        Ok(format!("{name}:{}", file.unwrap_or_default()))
    }

    /// DDL idempotente, executado uma vez por arquivo de DB. Com otel desligado
    /// nenhum `SpanStore` é criado, então o módulo permanece inerte.
    pub async fn ensure_schema(&self) -> Result<()> {
        let key = self.db_key().await?;
        if schema_ready()
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .contains(&key)
        {
            return Ok(());
        }
        sqlx::raw_sql(SPANS_DDL)
            .execute(&self.pool)
            .await
            .context("schema de spans")?;
        schema_ready()
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(key);
        Ok(())
    }

    pub async fn insert_batch(&self, rows: Vec<SpanRow>) -> Result<()> {
        if rows.is_empty() {
            return Ok(());
        }
        for row in &rows {
            validate(row)?;
        }
        self.ensure_schema().await?;

        let mut tx = self.pool.begin().await.context("transação de spans")?;
        for row in rows {
            sqlx::query(
                "INSERT INTO spans \
                 (trace_id, span_id, parent_span_id, name, start_ns, duration_ns, \
                  status, attributes_json, service, created_at) \
                 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?) \
                 ON CONFLICT(trace_id, span_id) DO NOTHING",
            )
            .bind(row.trace_id)
            .bind(row.span_id)
            .bind(row.parent_span_id)
            .bind(row.name)
            .bind(row.start_ns)
            .bind(row.duration_ns)
            .bind(row.status)
            .bind(row.attributes_json)
            .bind(row.service)
            .bind(row.created_at)
            .execute(&mut *tx)
            .await
            .context("insert de span")?;
        }
        tx.commit().await.context("commit de spans")?;
        Ok(())
    }

    async fn fetch_by_trace_id(&self, trace_id: &str, limit: Option<i64>) -> Result<Vec<SpanRow>> {
        if !is_valid_trace_id(trace_id) {
            return Ok(Vec::new());
        }
        // DB ligado e ainda sem spans: responder 200 com vetor vazio, não erro.
        self.ensure_schema().await?;
        // Único ponto de decisão do SELECT; o limite vai para o SQL, nunca para o Rust.
        const SELECT: &str =
            "SELECT trace_id, span_id, parent_span_id, name, start_ns, duration_ns, \
             status, attributes_json, service, created_at \
             FROM spans WHERE trace_id = ? ORDER BY start_ns ASC, span_id ASC";
        let sql = match limit {
            Some(_) => format!("{SELECT} LIMIT ?"),
            None => SELECT.to_string(),
        };
        let mut query = sqlx::query_as::<_, SpanRow>(&sql).bind(trace_id);
        if let Some(limit) = limit {
            query = query.bind(limit);
        }
        query
            .fetch_all(&self.pool)
            .await
            .context("leitura de spans")
    }

    /// Ordem canônica: `start_ns`, nunca `created_at`. `trace_id` inválido não toca no DB.
    pub async fn by_trace_id(&self, trace_id: &str) -> Result<Vec<SpanRow>> {
        self.fetch_by_trace_id(trace_id, None).await
    }

    /// Leitura com `LIMIT ?` no SQL: um trace gigante não é trazido inteiro para a memória.
    pub async fn by_trace_id_limited(&self, trace_id: &str, limit: usize) -> Result<Vec<SpanRow>> {
        let limit = i64::try_from(limit).unwrap_or(i64::MAX);
        self.fetch_by_trace_id(trace_id, Some(limit)).await
    }

    /// Wide event derivado na leitura, sem tabela própria.
    pub async fn wide(&self, trace_id: &str) -> Result<WideEvent> {
        Ok(derive_wide(trace_id, &self.by_trace_id(trace_id).await?))
    }

    /// Linhas da flame agregada numa janela: `created_at >= since` (RFC3339,
    /// mesmo formato de `db::now`), com teto de varredura no SQL.
    pub async fn flame_rows_since(&self, since: &str, cap: usize) -> Result<Vec<SpanRow>> {
        self.ensure_schema().await?;
        let cap = i64::try_from(cap).unwrap_or(i64::MAX);
        sqlx::query_as::<_, SpanRow>(
            "SELECT trace_id, span_id, parent_span_id, name, start_ns, duration_ns, \
             status, attributes_json, service, created_at \
             FROM spans WHERE created_at >= ? ORDER BY created_at DESC LIMIT ?",
        )
        .bind(since)
        .bind(cap)
        .fetch_all(&self.pool)
        .await
        .context("leitura de spans da flame")
    }

    /// Linhas dos `traces` traces mais recentes (por `MAX(created_at)`), com
    /// teto de varredura no SQL. O IN vai montado com os ids lidos (valores
    /// vindos do próprio banco, nunca digitados pelo cliente).
    pub async fn flame_rows_recent_traces(
        &self,
        traces: usize,
        cap: usize,
    ) -> Result<Vec<SpanRow>> {
        self.ensure_schema().await?;
        let traces = i64::try_from(traces).unwrap_or(i64::MAX);
        let ids: Vec<String> = sqlx::query_scalar(
            "SELECT trace_id FROM spans GROUP BY trace_id \
             ORDER BY MAX(created_at) DESC LIMIT ?",
        )
        .bind(traces)
        .fetch_all(&self.pool)
        .await
        .context("leitura de traces recentes da flame")?;
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let placeholders = ids.iter().map(|_| "?").collect::<Vec<_>>().join(",");
        let sql = format!(
            "SELECT trace_id, span_id, parent_span_id, name, start_ns, duration_ns, \
             status, attributes_json, service, created_at \
             FROM spans WHERE trace_id IN ({placeholders}) LIMIT ?"
        );
        let mut query = sqlx::query_as::<_, SpanRow>(&sql);
        for id in &ids {
            query = query.bind(id);
        }
        let cap = i64::try_from(cap).unwrap_or(i64::MAX);
        query
            .bind(cap)
            .fetch_all(&self.pool)
            .await
            .context("leitura de spans da flame")
    }

    /// Bytes vivos estimados das colunas de `spans` (ruling round 3). Métrica
    /// monotônica: diminui a cada DELETE, ao contrário de `page_count`.
    pub async fn estimated_live_bytes(&self) -> Result<i64> {
        let sql = format!("SELECT COALESCE(SUM({LIVE_BYTES_EXPR}), 0) FROM spans");
        sqlx::query_scalar::<_, i64>(&sql)
            .fetch_one(&self.pool)
            .await
            .context("estimativa de bytes vivos de spans")
    }

    async fn should_evict(&self, cap_bytes: i64) -> Result<bool> {
        Ok(self.estimated_live_bytes().await? > cap_bytes)
    }

    async fn span_count(&self) -> Result<i64> {
        sqlx::query_scalar("SELECT COUNT(*) FROM spans")
            .fetch_one(&self.pool)
            .await
            .context("contagem de spans")
    }

    /// Apaga os mais antigos até 90% do teto. O alvo é fixo pelo teto, nunca
    /// recalculado da contagem atual; inserts abaixo do teto não disparam evicção.
    async fn evict_to_target(&self, target_bytes: i64) -> Result<()> {
        loop {
            let used = self.estimated_live_bytes().await?;
            if used <= target_bytes {
                break;
            }
            // Lote de até RETENTION_BATCH, dimensionado pelo excedente estimado
            // para não passar do alvo e apagar spans recentes sem necessidade.
            let rows = self.span_count().await?;
            if rows <= 0 {
                break;
            }
            let needed = used - target_bytes;
            // Maior quantidade de linhas antigas cuja soma de bytes cabe no excedente:
            // evita ultrapassar o alvo e apagar spans recentes.
            let sql = format!(
                "SELECT COALESCE(MAX(n), 0) FROM ( \
                 SELECT ROW_NUMBER() OVER (ORDER BY start_ns ASC, span_id ASC) AS n, \
                        SUM({LIVE_BYTES_EXPR}) OVER ( \
                          ORDER BY start_ns ASC, span_id ASC \
                          ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW \
                        ) AS running \
                 FROM spans \
                 ) WHERE running <= ?"
            );
            let batch: i64 = sqlx::query_scalar(&sql)
                .bind(needed)
                .fetch_one(&self.pool)
                .await
                .context("dimensionamento do lote de evicção")?;
            let limit = batch.clamp(1, RETENTION_BATCH as i64);
            // `DELETE ... LIMIT` depende de compile option: usar subconsulta por rowid.
            let removed = sqlx::query(
                "DELETE FROM spans WHERE rowid IN ( \
                 SELECT rowid FROM spans ORDER BY start_ns ASC, span_id ASC LIMIT ? \
                 )",
            )
            .bind(limit)
            .execute(&self.pool)
            .await
            .context("evicção de spans por teto")?
            .rows_affected();
            if removed == 0 {
                break;
            }
            note_spans_evicted(removed);
        }
        Ok(())
    }

    /// (1) apaga por idade; (2) se os bytes vivos estimados passarem do teto,
    /// remove os mais antigos até 90% do próprio teto. `<= 0` desliga cada critério.
    pub async fn retention_tick(&self) -> Result<()> {
        self.ensure_schema().await?;

        let days = env_i64(RETENTION_DAYS_ENV, DEFAULT_RETENTION_DAYS);
        if days > 0 {
            let cutoff = Utc::now()
                .checked_sub_signed(ChronoDuration::days(days))
                .map(crate::db::formatar)
                .unwrap_or_else(crate::db::now);
            let removed = sqlx::query("DELETE FROM spans WHERE created_at < ?")
                .bind(cutoff)
                .execute(&self.pool)
                .await
                .context("limpeza temporal de spans")?
                .rows_affected();
            note_spans_evicted(removed);
        }

        let cap_bytes = env_i64(DB_MAX_BYTES_ENV, DEFAULT_DB_MAX_BYTES);
        if cap_bytes <= 0 || !self.should_evict(cap_bytes).await? {
            return Ok(());
        }
        let target_bytes = (cap_bytes as f64 * EVICTION_TARGET_RATIO) as i64;
        self.evict_to_target(target_bytes).await
    }
}

/// Projeção derivada: um objeto por `trace_id`, mesmo identificador da URL.
#[derive(Clone, Debug, Serialize, PartialEq)]
pub struct WideEvent {
    pub trace_id: String,
    pub started_at: String,
    pub duration_ms: f64,
    pub status: String,
    pub error: Option<String>,
    pub span_count: usize,
    /// Soma das durações por fase — spans concorrentes somam mais que o elapsed.
    pub phases_ms: Map<String, Value>,
    pub attributes: Map<String, Value>,
    pub spans: String,
}

/// Nó da flame agregada (`GET /trace/flame`): `value_ns` é a soma de
/// `duration_ns` da subárvore e `count`, o número de spans agregados nela.
#[derive(Clone, Debug, Serialize, PartialEq)]
pub struct FlameNode {
    pub name: String,
    pub value_ns: i64,
    pub count: i64,
    pub children: Vec<FlameNode>,
}

/// Rota de um span para a agregação: `http.route`, depois `route`, depois o
/// `original_dst` da captura; span sem nenhum dos três cai em `(sem rota)`.
pub fn route_of(attributes_json: &str) -> String {
    let Ok(Value::Object(attrs)) = serde_json::from_str::<Value>(attributes_json) else {
        return "(sem rota)".to_string();
    };
    for key in ["http.route", "route", "original_dst"] {
        if let Some(Value::String(value)) = attrs.get(key) {
            if !value.is_empty() {
                return value.clone();
            }
        }
    }
    "(sem rota)".to_string()
}

/// Árvore `all -> service -> name -> rota` somando duração e contagem; cada
/// nível ordenado por valor decrescente. Sem linhas: raiz zero sem filhos.
pub fn aggregate_flame(rows: &[SpanRow]) -> FlameNode {
    use std::collections::HashMap;
    // service -> name -> rota -> (soma_ns, contagem)
    let mut grouped: HashMap<String, HashMap<String, HashMap<String, (i64, i64)>>> = HashMap::new();
    let mut total_ns: i64 = 0;
    for row in rows {
        total_ns = total_ns.saturating_add(row.duration_ns);
        let entry = grouped
            .entry(row.service.clone())
            .or_default()
            .entry(row.name.clone())
            .or_default()
            .entry(route_of(&row.attributes_json))
            .or_insert((0, 0));
        entry.0 = entry.0.saturating_add(row.duration_ns);
        entry.1 += 1;
    }
    fn sort_level(nodes: &mut [FlameNode]) {
        nodes.sort_by(|a, b| {
            b.value_ns
                .cmp(&a.value_ns)
                .then_with(|| a.name.cmp(&b.name))
        });
    }
    let mut services: Vec<FlameNode> = grouped
        .into_iter()
        .map(|(service, by_name)| {
            let mut names: Vec<FlameNode> = by_name
                .into_iter()
                .map(|(name, by_route)| {
                    let mut routes: Vec<FlameNode> = by_route
                        .into_iter()
                        .map(|(route, (value_ns, count))| FlameNode {
                            name: route,
                            value_ns,
                            count,
                            children: Vec::new(),
                        })
                        .collect();
                    sort_level(&mut routes);
                    let value_ns: i64 = routes.iter().map(|n| n.value_ns).sum();
                    let count: i64 = routes.iter().map(|n| n.count).sum();
                    FlameNode {
                        name,
                        value_ns,
                        count,
                        children: routes,
                    }
                })
                .collect();
            sort_level(&mut names);
            let value_ns: i64 = names.iter().map(|n| n.value_ns).sum();
            let count: i64 = names.iter().map(|n| n.count).sum();
            FlameNode {
                name: service,
                value_ns,
                count,
                children: names,
            }
        })
        .collect();
    sort_level(&mut services);
    FlameNode {
        name: "all".to_string(),
        value_ns: total_ns,
        count: i64::try_from(rows.len()).unwrap_or(i64::MAX),
        children: services,
    }
}

fn format_instant(start_ns: i64) -> String {
    let secs = start_ns.div_euclid(1_000_000_000);
    let nanos = start_ns.rem_euclid(1_000_000_000) as u32;
    match DateTime::<Utc>::from_timestamp(secs, nanos) {
        Some(instant) => crate::db::formatar(instant),
        None => crate::db::now(),
    }
}

fn add_ms(phases: &mut Map<String, Value>, key: &str, millis: f64) {
    let current = phases.get(key).and_then(Value::as_f64).unwrap_or(0.0);
    phases.insert(key.to_string(), number(current + millis));
}

fn phase_for(name: &str) -> Option<&'static str> {
    if name.starts_with("nervature.get_trace")
        || name == "nervature.ingest_event"
        || name.starts_with("ingest_event")
        || name == "hub.ingest"
    {
        Some("hub")
    } else if name.starts_with("nervature.proxy.client") {
        Some("proxy")
    } else if name.starts_with("nervature.executor.") {
        Some("executor")
    } else {
        None
    }
}

fn first_error_message(row: &SpanRow) -> Option<String> {
    let attributes = serde_json::from_str::<Value>(&row.attributes_json).ok()?;
    for key in ["error.message", "error", "error_message"] {
        if let Some(message) = attributes.get(key).and_then(Value::as_str) {
            if !message.is_empty() {
                return Some(message.to_string());
            }
        }
    }
    None
}

pub fn derive_wide(trace_id: &str, rows: &[SpanRow]) -> WideEvent {
    let mut ordered: Vec<&SpanRow> = rows.iter().collect();
    ordered.sort_by(|a, b| (a.start_ns, &a.span_id).cmp(&(b.start_ns, &b.span_id)));

    let started_ns = ordered.first().map_or(0, |row| row.start_ns);
    let latest_end = rows
        .iter()
        .map(|row| row.start_ns.saturating_add(row.duration_ns))
        .max()
        .unwrap_or(started_ns);
    let duration_ns = ordered
        .iter()
        .find(|row| row.parent_span_id.is_none())
        .map_or_else(
            || latest_end.saturating_sub(started_ns).max(0),
            |root| root.duration_ns.max(0),
        );

    let mut phases = Map::new();
    for key in ["hub", "proxy", "executor"] {
        phases.insert(key.to_string(), number(0.0));
    }
    for row in &ordered {
        if let Some(phase) = phase_for(&row.name) {
            add_ms(
                &mut phases,
                phase,
                row.duration_ns.max(0) as f64 / 1_000_000.0,
            );
        }
    }

    let mut status = "ok";
    let mut error = None;
    for row in &ordered {
        if row.status == "error" {
            status = "error";
            if error.is_none() {
                error = first_error_message(row);
            }
        }
    }

    // Ordem por start_ns; em colisão o span filho (posterior) prevalece sobre o pai.
    let mut attributes = Map::new();
    for row in &ordered {
        let Ok(Value::Object(source)) = serde_json::from_str::<Value>(&row.attributes_json) else {
            continue;
        };
        for (key, value) in source {
            if key.len() > 128 || value.to_string().len() > MAX_ATTRIBUTE_VALUE_BYTES {
                continue;
            }
            if attributes.len() >= MAX_ATTRIBUTES && !attributes.contains_key(&key) {
                continue;
            }
            attributes.insert(key, value);
        }
    }

    WideEvent {
        trace_id: trace_id.to_string(),
        // Trace sem spans não tem início medido: "" em vez do epoch 1970.
        started_at: if ordered.is_empty() {
            String::new()
        } else {
            format_instant(started_ns)
        },
        duration_ms: duration_ns as f64 / 1_000_000.0,
        status: status.to_string(),
        error,
        span_count: rows.len(),
        phases_ms: phases,
        attributes,
        spans: format!("/trace/{trace_id}/spans"),
    }
}
