//! Dono único dos logs centralizados do hub: modelo da linha, schema SQLite, redaction,
//! validação/canonicalização, consulta paginada e retenção.
//!
//! O contrato de produto fica em `docs/LOGS.md` e o spec em `spec/43-logs-centralizados.md`.
//! Ordem e cursor usam sempre `id` (sequência do hub), nunca o timestamp do cliente.

use std::collections::{BTreeMap, HashSet};
use std::sync::{Mutex, OnceLock};

use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use serde::Serialize;
use serde_json::{Map, Value};
use sqlx::sqlite::SqliteRow;
use sqlx::{QueryBuilder, Row, Sqlite, SqlitePool};

use crate::api::constant_time_eq;
use crate::db;

pub const ENV_LOG_TOKENS: &str = "NERVATURE_LOG_TOKENS";
pub const MAX_BATCH: usize = 500;
pub const MAX_BODY_BYTES: usize = 1024 * 1024;
pub const MAX_LIST_LIMIT: usize = 500;
pub const DEFAULT_LIST_LIMIT: usize = 100;
pub const MAX_EXPORT_LIMIT: usize = 10000;
pub const DEFAULT_EXPORT_LIMIT: usize = 1000;
pub const MAX_MESSAGE_BYTES: usize = 16 * 1024;
pub const MAX_MODULE_BYTES: usize = 64;
pub const MAX_SERVICE_BYTES: usize = 64;
pub const MAX_TRACE_ID_BYTES: usize = 64;
pub const MAX_CONTAINER_BYTES: usize = 128;
pub const MAX_ATTR_KEYS: usize = 32;
pub const MAX_ATTRS_JSON_BYTES: usize = 8 * 1024;
pub const REDACTED: &str = "[REDACTED]";

const LOGS_DDL: &str = r#"
CREATE TABLE IF NOT EXISTS logs (
  id          INTEGER PRIMARY KEY AUTOINCREMENT,
  ts          TEXT NOT NULL,
  received_at TEXT NOT NULL,
  service     TEXT NOT NULL,
  module      TEXT NOT NULL,
  level       TEXT NOT NULL,
  message     TEXT NOT NULL,
  trace_id    TEXT,
  container   TEXT,
  attrs_json  TEXT NOT NULL DEFAULT '{}'
);
CREATE INDEX IF NOT EXISTS idx_logs_id ON logs(id);
CREATE INDEX IF NOT EXISTS idx_logs_service_id ON logs(service, id);
CREATE INDEX IF NOT EXISTS idx_logs_module ON logs(module);
CREATE INDEX IF NOT EXISTS idx_logs_level ON logs(level);
CREATE INDEX IF NOT EXISTS idx_logs_trace_id ON logs(trace_id);
"#;

const LOG_COLUMNS: &str =
    "id, ts, received_at, service, module, level, message, trace_id, container, attrs_json";

static LOGS_SCHEMA_READY: OnceLock<Mutex<HashSet<String>>> = OnceLock::new();

fn schema_ready() -> &'static Mutex<HashSet<String>> {
    LOGS_SCHEMA_READY.get_or_init(|| Mutex::new(HashSet::new()))
}

/// Level canônico aceito na leitura (`GET /logs?level=...`) e gravado no banco.
pub fn is_canonical_level(value: &str) -> bool {
    matches!(value, "debug" | "info" | "warn" | "error")
}

/// Canonicalização da ingestão: aceita aliases maiúsculos e `SUCCESS`/`success` como `info`.
pub fn canonicalize_level(raw: &str) -> Option<&'static str> {
    match raw.to_ascii_lowercase().as_str() {
        "debug" => Some("debug"),
        "info" | "success" => Some("info"),
        "warn" => Some("warn"),
        "error" => Some("error"),
        _ => None,
    }
}

/// `ts` presente precisa ser RFC3339 e é normalizado para UTC no formato canônico do banco.
pub fn normalize_ts(raw: &str) -> std::result::Result<String, ()> {
    let parsed = DateTime::parse_from_rfc3339(raw).map_err(|_| ())?;
    Ok(db::formatar(parsed.with_timezone(&Utc)))
}

fn is_sensitive_key(key: &str) -> bool {
    let lower = key.to_ascii_lowercase();
    const NEEDLES: &[&str] = &[
        "token",
        "password",
        "passwd",
        "secret",
        "authorization",
        "apikey",
        "api_key",
        "cookie",
        "credential",
    ];
    NEEDLES.iter().any(|needle| lower.contains(needle))
}

fn redact_url_credentials(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = String::with_capacity(input.len());
    let mut last = 0usize;
    let mut i = 0usize;
    while i + 3 <= bytes.len() {
        if bytes[i] == b':' && bytes[i + 1] == b'/' && bytes[i + 2] == b'/' {
            let auth_start = i + 3;
            let mut j = auth_start;
            while j < bytes.len() {
                let b = bytes[j];
                if b.is_ascii_whitespace()
                    || matches!(
                        b,
                        b'/' | b'?' | b'#' | b'"' | b'\'' | b')' | b']' | b'}' | b',' | b';'
                    )
                {
                    break;
                }
                j += 1;
            }
            if let Some(at_rel) = input[auth_start..j].find('@') {
                let at = auth_start + at_rel;
                if input[auth_start..at].contains(':') {
                    out.push_str(&input[last..auth_start]);
                    out.push_str(REDACTED);
                    last = at;
                    i = j;
                    continue;
                }
            }
            i = auth_start;
        } else {
            i += 1;
        }
    }
    if last == 0 {
        return input.to_string();
    }
    out.push_str(&input[last..]);
    out
}

fn redact_bearer(input: &str) -> String {
    let lower = input.to_ascii_lowercase();
    let bytes = input.as_bytes();
    let mut out = String::with_capacity(input.len());
    let mut last = 0usize;
    let mut search_from = 0usize;
    while let Some(rel) = lower[search_from..].find("bearer") {
        let pos = search_from + rel;
        let after_key = pos + "bearer".len();
        if pos > 0 && bytes[pos - 1].is_ascii_alphanumeric() {
            search_from = after_key;
            continue;
        }
        let mut k = after_key;
        while k < bytes.len() && bytes[k].is_ascii_whitespace() {
            k += 1;
        }
        if k == after_key || k >= bytes.len() {
            search_from = after_key;
            continue;
        }
        let value_start = k;
        let mut value_end = k;
        while value_end < bytes.len() {
            let b = bytes[value_end];
            if b.is_ascii_whitespace()
                || matches!(b, b'"' | b'\'' | b',' | b';' | b')' | b'>' | b'}')
            {
                break;
            }
            value_end += 1;
        }
        if value_end > value_start {
            out.push_str(&input[last..value_start]);
            out.push_str(REDACTED);
            last = value_end;
        }
        search_from = value_end.max(after_key);
    }
    if last == 0 {
        return input.to_string();
    }
    out.push_str(&input[last..]);
    out
}

const SENSITIVE_TEXT_KEYS: &[&str] = &[
    "authorization",
    "credential",
    "password",
    "passwd",
    "api_key",
    "apikey",
    "cookie",
    "secret",
    "token",
];

fn redact_key_values(input: &str) -> String {
    let lower = input.to_ascii_lowercase();
    let bytes = input.as_bytes();
    let mut out = String::with_capacity(input.len());
    let mut last = 0usize;
    let mut i = 0usize;
    while i < bytes.len() {
        let rest = &lower.as_bytes()[i..];
        let mut matched: Option<(usize, &str)> = None;
        for key in SENSITIVE_TEXT_KEYS {
            if rest.starts_with(key.as_bytes()) && matched.map_or(true, |(len, _)| key.len() > len)
            {
                matched = Some((key.len(), *key));
            }
        }
        let Some((key_len, key)) = matched else {
            i += 1;
            continue;
        };
        let mut k = i + key_len;
        if k < bytes.len() && matches!(bytes[k], b'"' | b'\'') {
            k += 1;
        }
        while k < bytes.len() && bytes[k].is_ascii_whitespace() {
            k += 1;
        }
        if k >= bytes.len() || !matches!(bytes[k], b'=' | b':') {
            i += key_len;
            continue;
        }
        k += 1;
        while k < bytes.len() && bytes[k].is_ascii_whitespace() {
            k += 1;
        }
        if k >= bytes.len() {
            i += key_len;
            continue;
        }
        let redact_to_line_end = matches!(key, "authorization" | "cookie");
        let (value_start, value_end) = if matches!(bytes[k], b'"' | b'\'') {
            let quote = bytes[k];
            let start = k + 1;
            let end = bytes[start..]
                .iter()
                .position(|b| *b == quote)
                .map(|pos| start + pos)
                .unwrap_or(bytes.len());
            (start, end)
        } else {
            let start = k;
            let mut end = start;
            while end < bytes.len() {
                let b = bytes[end];
                if redact_to_line_end {
                    if b == b'\n' || b == b'\r' {
                        break;
                    }
                } else if b.is_ascii_whitespace()
                    || matches!(
                        b,
                        b'&' | b';' | b',' | b'"' | b'\'' | b')' | b'>' | b'}' | b'<'
                    )
                {
                    break;
                }
                end += 1;
            }
            (start, end)
        };
        if value_end > value_start {
            out.push_str(&input[last..value_start]);
            out.push_str(REDACTED);
            last = value_end;
            i = value_end;
        } else {
            i = key_len + i;
        }
    }
    if last == 0 {
        return input.to_string();
    }
    out.push_str(&input[last..]);
    out
}

/// Ponto único de redaction em texto: credenciais de URL, `Bearer <valor>`,
/// `token=...`/`secret:...` (case-insensitive) e afins. Idempotente.
pub fn redact_text(input: &str) -> String {
    let step1 = redact_url_credentials(input);
    let step2 = redact_bearer(&step1);
    redact_key_values(&step2)
}

fn redact_value(value: &Value) -> Value {
    match value {
        Value::Object(map) => {
            let mut out = Map::new();
            for (key, item) in map {
                if is_sensitive_key(key) {
                    out.insert(key.clone(), Value::String(REDACTED.to_string()));
                } else {
                    out.insert(key.clone(), redact_value(item));
                }
            }
            Value::Object(out)
        }
        Value::Array(items) => Value::Array(items.iter().map(redact_value).collect()),
        Value::String(text) => Value::String(redact_text(text)),
        other => other.clone(),
    }
}

/// Redaction recursiva de `attrs`: chaves sensíveis viram `"[REDACTED]"`, strings passam
/// pelos padrões de texto.
pub fn redact_attrs(attrs: &Value) -> Value {
    redact_value(attrs)
}

/// Credenciais de serviço (`x-log-token`): serviço -> token, carregadas de
/// `NERVATURE_LOG_TOKENS`. Nunca loga nem serializa os tokens.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct LogsAuth {
    entries: Vec<(String, String)>,
}

impl std::fmt::Debug for LogsAuth {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let masked: Vec<(&str, &str)> = self
            .entries
            .iter()
            .map(|(service, _)| (service.as_str(), REDACTED))
            .collect();
        formatter
            .debug_struct("LogsAuth")
            .field("entries", &masked)
            .finish()
    }
}

impl LogsAuth {
    pub fn from_json(raw: &str) -> std::result::Result<Self, String> {
        let parsed: BTreeMap<String, String> = serde_json::from_str(raw).map_err(|_| {
            "NERVATURE_LOG_TOKENS must be a JSON object mapping service to token".to_string()
        })?;
        let mut entries = Vec::with_capacity(parsed.len());
        for (service, token) in parsed {
            let service = service.trim().to_string();
            if service.is_empty() {
                return Err("log token service name must not be empty".to_string());
            }
            if token.trim().is_empty() {
                return Err(format!(
                    "log token for service '{service}' must not be empty"
                ));
            }
            entries.push((service, token));
        }
        entries.sort_by(|left, right| left.0.cmp(&right.0));
        Ok(Self { entries })
    }

    /// Alias de leitura para callers/testes que preferem `parse`.
    pub fn parse(raw: &str) -> std::result::Result<Self, String> {
        Self::from_json(raw)
    }

    pub fn new(mut entries: Vec<(String, String)>) -> Self {
        entries.retain(|(service, token)| !service.trim().is_empty() && !token.is_empty());
        entries.sort_by(|left, right| left.0.cmp(&right.0));
        Self { entries }
    }

    pub fn insert(&mut self, service: impl Into<String>, token: impl Into<String>) {
        let service = service.into();
        let token = token.into();
        if service.trim().is_empty() || token.is_empty() {
            return;
        }
        self.entries.push((service, token));
        self.entries.sort_by(|left, right| left.0.cmp(&right.0));
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Compara o token recebido em tempo constante contra os tokens configurados; o primeiro
    /// match devolve o serviço correspondente.
    pub fn authenticate(&self, provided: &str) -> Option<String> {
        if provided.is_empty() {
            return None;
        }
        for (service, expected) in &self.entries {
            if constant_time_eq(expected, provided) {
                return Some(service.clone());
            }
        }
        None
    }
}

/// Linha pronta para persistir (ainda sem redaction; o `insert_batch` é o ponto único).
#[derive(Clone, Debug)]
pub struct LogDraft {
    pub ts: String,
    pub service: String,
    pub module: String,
    pub level: String,
    pub message: String,
    pub trace_id: Option<String>,
    pub container: Option<String>,
    pub attrs: Value,
}

/// Registro como sai da API (JSON do contrato).
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct LogRecord {
    pub id: i64,
    pub ts: String,
    pub received_at: String,
    pub service: String,
    pub module: String,
    pub level: String,
    pub message: String,
    pub trace_id: Option<String>,
    pub container: Option<String>,
    pub attrs: Value,
}

#[derive(Clone, Debug)]
struct LogDbRow {
    id: i64,
    ts: String,
    received_at: String,
    service: String,
    module: String,
    level: String,
    message: String,
    trace_id: Option<String>,
    container: Option<String>,
    attrs_json: String,
}

impl<'r> sqlx::FromRow<'r, SqliteRow> for LogDbRow {
    fn from_row(row: &'r SqliteRow) -> std::result::Result<Self, sqlx::Error> {
        Ok(Self {
            id: row.try_get("id")?,
            ts: row.try_get("ts")?,
            received_at: row.try_get("received_at")?,
            service: row.try_get("service")?,
            module: row.try_get("module")?,
            level: row.try_get("level")?,
            message: row.try_get("message")?,
            trace_id: row.try_get("trace_id")?,
            container: row.try_get("container")?,
            attrs_json: row.try_get("attrs_json")?,
        })
    }
}

impl LogDbRow {
    fn into_record(self) -> LogRecord {
        let attrs = match serde_json::from_str::<Value>(&self.attrs_json) {
            Ok(Value::Object(map)) => redact_attrs(&Value::Object(map)),
            _ => Value::Object(Map::new()),
        };
        LogRecord {
            id: self.id,
            ts: self.ts,
            received_at: self.received_at,
            service: self.service,
            module: self.module,
            level: self.level,
            // Defesa em profundidade: o banco já grava redigido, a saída redige de novo.
            message: redact_text(&self.message),
            trace_id: self.trace_id,
            container: self.container,
            attrs,
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LogFilter {
    pub service: Option<String>,
    pub module: Option<String>,
    pub level: Option<String>,
    pub since: Option<String>,
    pub until: Option<String>,
    pub q: Option<String>,
    pub trace_id: Option<String>,
    pub container: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LogOrder {
    Desc,
    Asc,
}

impl LogOrder {
    pub fn as_str(self) -> &'static str {
        match self {
            LogOrder::Desc => "desc",
            LogOrder::Asc => "asc",
        }
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct LogPage {
    pub logs: Vec<LogRecord>,
    pub next_cursor: Option<String>,
    pub total: i64,
    pub order: String,
    pub modules: Vec<String>,
}

/// Único escritor/leitor da tabela `logs`.
#[derive(Clone, Debug)]
pub struct LogStore {
    pool: SqlitePool,
}

impl LogStore {
    pub fn new(pool: SqlitePool) -> Self {
        Self { pool }
    }

    pub fn pool(&self) -> &SqlitePool {
        &self.pool
    }

    async fn db_key(&self) -> Result<Option<String>> {
        let row = sqlx::query("PRAGMA database_list")
            .fetch_one(&self.pool)
            .await
            .context("pragma database_list de logs")?;
        let name: String = row.try_get("name").unwrap_or_default();
        let file: Option<String> = row.try_get("file").ok().flatten();
        let file = file.unwrap_or_default();
        if file.is_empty() {
            Ok(None)
        } else {
            Ok(Some(format!("{name}:{file}")))
        }
    }

    /// DDL idempotente; cacheado por arquivo SQLite (mesmo padrão do `spanstore`).
    pub async fn ensure_schema(&self) -> Result<()> {
        let key = self.db_key().await?;
        if let Some(key) = &key {
            if schema_ready()
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .contains(key)
            {
                return Ok(());
            }
        }
        sqlx::raw_sql(LOGS_DDL)
            .execute(&self.pool)
            .await
            .context("schema de logs")?;
        if let Some(key) = key {
            schema_ready()
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .insert(key);
        }
        Ok(())
    }

    /// Grava o lote numa transação única. A redaction acontece aqui, antes de persistir.
    pub async fn insert_batch(&self, drafts: Vec<LogDraft>) -> Result<usize> {
        if drafts.is_empty() {
            return Ok(0);
        }
        self.ensure_schema().await?;
        let received_at = db::now();
        let mut tx = self.pool.begin().await.context("transação de logs")?;
        for draft in &drafts {
            let message = redact_text(&draft.message);
            let attrs = redact_attrs(&draft.attrs);
            let attrs_json = if attrs.is_object() {
                attrs.to_string()
            } else {
                "{}".to_string()
            };
            sqlx::query(
                "INSERT INTO logs \
                 (ts, received_at, service, module, level, message, trace_id, container, attrs_json) \
                 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            )
            .bind(&draft.ts)
            .bind(&received_at)
            .bind(&draft.service)
            .bind(&draft.module)
            .bind(&draft.level)
            .bind(&message)
            .bind(&draft.trace_id)
            .bind(&draft.container)
            .bind(&attrs_json)
            .execute(&mut *tx)
            .await
            .context("insert de log")?;
        }
        tx.commit().await.context("commit de logs")?;
        Ok(drafts.len())
    }

    fn push_filter(qb: &mut QueryBuilder<'_, Sqlite>, filter: &LogFilter) {
        if let Some(service) = &filter.service {
            qb.push(" AND service = ").push_bind(service.clone());
        }
        if let Some(module) = &filter.module {
            qb.push(" AND module = ").push_bind(module.clone());
        }
        if let Some(level) = &filter.level {
            qb.push(" AND level = ").push_bind(level.clone());
        }
        if let Some(since) = &filter.since {
            qb.push(" AND ts >= ").push_bind(since.clone());
        }
        if let Some(until) = &filter.until {
            qb.push(" AND ts <= ").push_bind(until.clone());
        }
        if let Some(q) = &filter.q {
            qb.push(" AND instr(lower(message), lower(")
                .push_bind(q.clone())
                .push(")) > 0");
        }
        if let Some(trace_id) = &filter.trace_id {
            qb.push(" AND trace_id = ").push_bind(trace_id.clone());
        }
        if let Some(container) = &filter.container {
            qb.push(" AND container = ").push_bind(container.clone());
        }
    }

    async fn count(&self, filter: &LogFilter) -> Result<i64> {
        let mut qb = QueryBuilder::<Sqlite>::new("SELECT COUNT(*) FROM logs WHERE 1 = 1");
        Self::push_filter(&mut qb, filter);
        qb.build_query_scalar()
            .fetch_one(&self.pool)
            .await
            .context("contagem de logs")
    }

    async fn distinct_modules(&self, service: Option<&str>) -> Result<Vec<String>> {
        let mut qb = QueryBuilder::<Sqlite>::new("SELECT DISTINCT module FROM logs WHERE 1 = 1");
        if let Some(service) = service {
            qb.push(" AND service = ").push_bind(service.to_string());
        }
        qb.push(" ORDER BY module ASC");
        qb.build_query_scalar()
            .fetch_all(&self.pool)
            .await
            .context("módulos distintos de logs")
    }

    async fn fetch_rows(
        &self,
        filter: &LogFilter,
        cursor: Option<i64>,
        limit: usize,
        order: LogOrder,
    ) -> Result<Vec<LogDbRow>> {
        let mut qb =
            QueryBuilder::<Sqlite>::new(format!("SELECT {LOG_COLUMNS} FROM logs WHERE 1 = 1"));
        Self::push_filter(&mut qb, filter);
        if let Some(cursor) = cursor {
            match order {
                LogOrder::Desc => {
                    qb.push(" AND id < ").push_bind(cursor);
                }
                LogOrder::Asc => {
                    qb.push(" AND id > ").push_bind(cursor);
                }
            }
        }
        match order {
            LogOrder::Desc => qb.push(" ORDER BY id DESC"),
            LogOrder::Asc => qb.push(" ORDER BY id ASC"),
        };
        qb.push(" LIMIT ").push_bind(limit as i64);
        qb.build_query_as::<LogDbRow>()
            .fetch_all(&self.pool)
            .await
            .context("leitura de logs")
    }

    pub async fn query_page(
        &self,
        filter: &LogFilter,
        cursor: Option<i64>,
        limit: usize,
        order: LogOrder,
    ) -> Result<LogPage> {
        self.ensure_schema().await?;
        let total = self.count(filter).await?;
        let rows = self
            .fetch_rows(filter, cursor, limit, order)
            .await?
            .into_iter()
            .map(LogDbRow::into_record)
            .collect::<Vec<_>>();
        let next_cursor = if limit > 0 && rows.len() == limit {
            rows.last().map(|row| row.id.to_string())
        } else {
            None
        };
        let modules = self.distinct_modules(filter.service.as_deref()).await?;
        Ok(LogPage {
            logs: rows,
            next_cursor,
            total,
            order: order.as_str().to_string(),
            modules,
        })
    }

    pub async fn query_rows(
        &self,
        filter: &LogFilter,
        cursor: Option<i64>,
        limit: usize,
        order: LogOrder,
    ) -> Result<Vec<LogRecord>> {
        self.ensure_schema().await?;
        Ok(self
            .fetch_rows(filter, cursor, limit, order)
            .await?
            .into_iter()
            .map(LogDbRow::into_record)
            .collect())
    }

    /// Maior `id` atual da tabela (0 quando vazia). Usado como ponto de partida do tail SSE.
    pub async fn max_id(&self) -> Result<i64> {
        self.ensure_schema().await?;
        sqlx::query_scalar("SELECT COALESCE(MAX(id), 0) FROM logs")
            .fetch_one(&self.pool)
            .await
            .context("max id de logs")
    }

    /// Lote de logs com `id > after_id` que casam os filtros, em ordem crescente de `id`.
    pub async fn fetch_after(
        &self,
        filter: &LogFilter,
        after_id: i64,
        limit: usize,
    ) -> Result<Vec<LogRecord>> {
        self.ensure_schema().await?;
        let mut qb =
            QueryBuilder::<Sqlite>::new(format!("SELECT {LOG_COLUMNS} FROM logs WHERE 1 = 1"));
        Self::push_filter(&mut qb, filter);
        qb.push(" AND id > ")
            .push_bind(after_id)
            .push(" ORDER BY id ASC LIMIT ")
            .push_bind(limit as i64);
        let rows = qb
            .build_query_as::<LogDbRow>()
            .fetch_all(&self.pool)
            .await
            .context("stream de logs")?;
        Ok(rows.into_iter().map(LogDbRow::into_record).collect())
    }

    /// Retenção: apaga logs com `ts < cutoff`. Nunca chamado no request.
    pub async fn delete_before(&self, cutoff: impl AsRef<str>) -> Result<u64> {
        self.ensure_schema().await?;
        let result = sqlx::query("DELETE FROM logs WHERE ts < ?")
            .bind(cutoff.as_ref())
            .execute(&self.pool)
            .await
            .context("limpeza temporal de logs")?;
        Ok(result.rows_affected())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonicalize_level_accepts_aliases_and_rejects_unknown() {
        assert_eq!(canonicalize_level("debug"), Some("debug"));
        assert_eq!(canonicalize_level("INFO"), Some("info"));
        assert_eq!(canonicalize_level("Warn"), Some("warn"));
        assert_eq!(canonicalize_level("ERROR"), Some("error"));
        assert_eq!(canonicalize_level("SUCCESS"), Some("info"));
        assert_eq!(canonicalize_level("success"), Some("info"));
        assert_eq!(canonicalize_level("verbose"), None);
        assert_eq!(canonicalize_level(""), None);
        assert!(is_canonical_level("warn"));
        assert!(!is_canonical_level("WARN"));
        assert!(!is_canonical_level("success"));
    }

    #[test]
    fn normalize_ts_requires_rfc3339_and_converts_to_utc() {
        let normalized = normalize_ts("2026-12-18T20:13:01.123-03:00").expect("rfc3339");
        assert_eq!(normalized, "2026-12-18T23:13:01.123000Z");
        assert!(normalize_ts("2026-12-18 23:13:01").is_err());
        assert!(normalize_ts("not-a-date").is_err());
    }

    #[test]
    fn redact_text_covers_bearer_token_secret_and_url_credentials() {
        let secret = "s3cr3t-token-abc";
        let bearer = redact_text(&format!("Authorization: Bearer {secret}"));
        assert!(!bearer.contains(secret));
        assert!(bearer.contains(REDACTED));

        let token = redact_text(&format!("GET /x?token={secret}&ok=1"));
        assert!(!token.contains(secret));
        assert!(token.contains("ok=1"));

        let secret_kv = redact_text(&format!("config Secret: {secret} ready"));
        assert!(!secret_kv.contains(secret));
        assert!(secret_kv.contains("ready"));

        let url = redact_text("postgres://user:dbpass@db.internal:5432/app");
        assert!(!url.contains("dbpass"));
        assert!(url.contains("db.internal"));
        assert!(url.contains(REDACTED));
    }

    #[test]
    fn redact_text_is_idempotent() {
        let once = redact_text("Bearer abc token=def secret:ghi https://u:p@host/x");
        let twice = redact_text(&once);
        assert_eq!(once, twice);
        assert!(!twice.contains("abc"));
        assert!(!twice.contains("def"));
        assert!(!twice.contains("ghi"));
        assert!(!twice.contains(":p@"));
    }

    #[test]
    fn redact_attrs_handles_nested_sensitive_keys_and_strings() {
        let attrs = serde_json::json!({
            "token": "abc",
            "api_key": "def",
            "player_token": "ghi",
            "hub_subscriber_secret": "jkl",
            "mesh-token": "mno",
            "nested": {
                "password": "pqr",
                "note": "Bearer xyz",
                "list": [{"secret": "stu"}, "token=qrs"]
            },
            "safe": "value"
        });
        let redacted = redact_attrs(&attrs);
        let text = redacted.to_string();
        for secret in [
            "abc", "def", "ghi", "jkl", "mno", "pqr", "xyz", "stu", "qrs",
        ] {
            assert!(!text.contains(secret), "segredo {secret} vazou: {text}");
        }
        assert_eq!(redacted["token"], Value::String(REDACTED.to_string()));
        assert_eq!(
            redacted["nested"]["password"],
            Value::String(REDACTED.to_string())
        );
        assert_eq!(redacted["safe"], Value::String("value".to_string()));
    }

    #[test]
    fn logs_auth_debug_masks_tokens_and_keeps_authenticating() {
        let auth =
            LogsAuth::from_json(r#"{"anideck":"tok-a","player":"tok-p"}"#).expect("json válido");
        let debug = format!("{:?}", auth);
        assert!(!debug.contains("tok-a"), "token vazou no Debug: {debug}");
        assert!(!debug.contains("tok-p"), "token vazou no Debug: {debug}");
        assert!(
            debug.contains(REDACTED),
            "Debug deve mostrar redaction: {debug}"
        );
        assert!(debug.contains("anideck"));
        assert!(debug.contains("player"));
        assert_eq!(auth.authenticate("tok-a"), Some("anideck".to_string()));
        assert_eq!(auth.authenticate("tok-p"), Some("player".to_string()));
        assert_eq!(auth.authenticate("wrong"), None);
    }

    #[test]
    fn logs_auth_parses_json_and_authenticates_service() {
        let auth =
            LogsAuth::from_json(r#"{"anideck":"tok-a","player":"tok-p"}"#).expect("json válido");
        assert_eq!(auth.len(), 2);
        assert_eq!(auth.authenticate("tok-a"), Some("anideck".to_string()));
        assert_eq!(auth.authenticate("tok-p"), Some("player".to_string()));
        assert_eq!(auth.authenticate("wrong"), None);
        assert_eq!(auth.authenticate(""), None);
        assert!(LogsAuth::from_json("not-json").is_err());
        assert!(LogsAuth::from_json(r#"{"anideck":""}"#).is_err());
        assert!(LogsAuth::from_json(r#"{"":"tok"}"#).is_err());
        assert!(LogsAuth::default().authenticate("tok-a").is_none());
    }
}
