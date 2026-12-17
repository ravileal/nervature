//! Task 1 — SpanStore (SQLite), exporter assíncrono e wide event derivado.
//!
//! Cada teste mede ANTES / DURANTE / DEPOIS com asserção positiva e negativa:
//! o que deve existir e o que não pode existir em cada ponto.

use nervature::db;
use nervature::otel::{
    configure, enabled, spans_writer_active, spawn_sqlite_writer, SqliteSpanExporter,
    QUEUE_CAPACITY,
};
use nervature::spanstore::{
    derive_wide, is_valid_span_id, is_valid_trace_id, spans_dropped_total, spans_evicted_total,
    SpanRow, SpanStore,
};
use opentelemetry_sdk::trace::SpanExporter as _;
use sqlx::{Row, SqlitePool};
use std::sync::Mutex;
use std::time::Duration;

const TRACE: &str = "4bf92f3577b34da6a3ce929d0e0e4736";
const SPAN_A: &str = "00f067aa0ba902b7";
const SPAN_B: &str = "b7ad6b7169203331";
const SPAN_C: &str = "aabbccddeeff0011";

static ENV_LOCK: Mutex<()> = Mutex::new(());
// Serializa o observável global do writer com o teste que exige inércia.
static WRITER_LOCK: Mutex<()> = Mutex::new(());

fn row(span_id: &str, start_ns: i64, name: &str, status: &str, attributes_json: &str) -> SpanRow {
    SpanRow {
        trace_id: TRACE.to_string(),
        span_id: span_id.to_string(),
        parent_span_id: None,
        name: name.to_string(),
        start_ns,
        duration_ns: 10_000_000,
        status: status.to_string(),
        attributes_json: attributes_json.to_string(),
        service: "nervature".to_string(),
        created_at: "2026-12-09T00:00:00Z".to_string(),
    }
}

async fn fresh_pool(dir: &tempfile::TempDir, name: &str) -> SqlitePool {
    let path = dir.path().join(name);
    db::init(path.to_str().expect("path UTF-8"))
        .await
        .expect("pool de teste")
}

async fn object_count(pool: &SqlitePool, kind: &str, name: &str) -> i64 {
    sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM sqlite_master WHERE type = ? AND name = ?")
        .bind(kind)
        .bind(name)
        .fetch_one(pool)
        .await
        .expect("consulta sqlite_master")
}

/// Oracle independente da implementação: bytes vivos estimados por `length()`.
async fn live_bytes(pool: &SqlitePool) -> i64 {
    sqlx::query_scalar::<_, i64>(
        "SELECT COALESCE(SUM(
            length(trace_id) + length(span_id) + COALESCE(length(parent_span_id), 0)
            + length(name) + length(CAST(start_ns AS TEXT)) + length(CAST(duration_ns AS TEXT))
            + length(status) + length(attributes_json) + length(service) + length(created_at)
        ), 0) FROM spans",
    )
    .fetch_one(pool)
    .await
    .expect("bytes vivos estimados")
}

fn compact_row(span_id: &str, start_ns: i64) -> SpanRow {
    SpanRow {
        trace_id: TRACE.to_string(),
        span_id: span_id.to_string(),
        parent_span_id: None,
        name: "x".to_string(),
        start_ns,
        duration_ns: 1,
        status: "ok".to_string(),
        attributes_json: "{}".to_string(),
        service: String::new(),
        created_at: "2099-01-01T00:00:00Z".to_string(),
    }
}

#[tokio::test]
async fn spans_schema_has_ten_columns_and_trace_index() {
    let dir = tempfile::tempdir().expect("tmpdir");
    let pool = fresh_pool(&dir, "schema.db").await;

    // ANTES: tabela ainda não existe (a migration comum não cria spans).
    assert_eq!(object_count(&pool, "table", "spans").await, 0);
    assert_eq!(object_count(&pool, "table", "wide_events").await, 0);

    let store = SpanStore::new(pool.clone());
    store
        .insert_batch(vec![row(SPAN_A, 1_000, "nervature.get_trace", "ok", "{}")])
        .await
        .expect("insert");

    // DEPOIS: tabela, índice e exatamente as 10 colunas do contrato.
    assert_eq!(object_count(&pool, "table", "spans").await, 1);
    assert_eq!(object_count(&pool, "index", "idx_spans_trace_id").await, 1);
    assert_eq!(object_count(&pool, "table", "wide_events").await, 0);

    let mut columns: Vec<String> = sqlx::query("PRAGMA table_info(spans)")
        .fetch_all(&pool)
        .await
        .expect("pragma")
        .iter()
        .map(|r| r.get::<String, _>("name"))
        .collect();
    columns.sort();
    let mut expected: Vec<String> = [
        "attributes_json",
        "created_at",
        "duration_ns",
        "name",
        "parent_span_id",
        "service",
        "span_id",
        "start_ns",
        "status",
        "trace_id",
    ]
    .iter()
    .map(|s| s.to_string())
    .collect();
    expected.sort();
    assert_eq!(columns, expected, "schema de spans divergente do contrato");
}

#[tokio::test]
async fn insert_batch_is_ordered_by_start_ns_and_idempotent() {
    let dir = tempfile::tempdir().expect("tmpdir");
    let pool = fresh_pool(&dir, "batch.db").await;
    let store = SpanStore::new(pool.clone());

    let mut batch = vec![
        row(SPAN_B, 300, "nervature.proxy.client", "ok", "{}"),
        row(SPAN_C, 200, "nervature.executor.task", "ok", "{}"),
        row(SPAN_A, 100, "nervature.get_trace", "ok", r#"{"root":true}"#),
    ];
    // DURANTE: retry com a mesma PK não pode criar linha nova nem sobrescrever.
    batch.push(row(SPAN_A, 100, "nervature.get_trace", "ok", "{}"));
    store.insert_batch(batch).await.expect("insert em lote");

    let found = store.by_trace_id(TRACE).await.expect("leitura");
    assert_eq!(found.len(), 3, "retry duplicou linha");
    assert_eq!(
        found.iter().map(|r| r.span_id.as_str()).collect::<Vec<_>>(),
        vec![SPAN_A, SPAN_C, SPAN_B],
        "ordenação canônica é start_ns, não ordem de inserção"
    );
    assert_eq!(found[0].attributes_json, r#"{"root":true}"#);

    // DEPOIS: nenhum outro trace aparece e a coluna de status é preservada.
    assert!(store
        .by_trace_id("00000000000000000000000000000000")
        .await
        .expect("leitura vazia")
        .is_empty());
}

#[tokio::test]
async fn by_trace_id_rejects_invalid_ids_without_touching_the_table() {
    let dir = tempfile::tempdir().expect("tmpdir");
    let pool = fresh_pool(&dir, "invalid.db").await;
    let store = SpanStore::new(pool.clone());
    store
        .insert_batch(vec![row(SPAN_A, 1_000, "nervature.get_trace", "ok", "{}")])
        .await
        .expect("insert");

    let before: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM spans")
        .fetch_one(&pool)
        .await
        .expect("count");

    for invalid in [
        "",
        "short",
        &TRACE.to_uppercase(),
        &format!("{}x", &TRACE[1..]),
        &TRACE[1..],
    ] {
        assert!(!is_valid_trace_id(invalid), "id inválido aceito: {invalid}");
        let empty = store.by_trace_id(invalid).await.expect("leitura inválida");
        assert!(
            empty.is_empty(),
            "trace_id inválido retornou linhas: {invalid}"
        );
    }

    let after: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM spans")
        .fetch_one(&pool)
        .await
        .expect("count");
    assert_eq!(before, after, "leitura inválida não pode tocar no DB");
    assert!(is_valid_trace_id(TRACE));
    assert_eq!(
        store
            .by_trace_id(TRACE)
            .await
            .expect("leitura válida")
            .len(),
        1,
        "trace_id válido deve retornar a linha"
    );
}

#[test]
fn disabled_otel_creates_no_spans_table_no_channel_and_no_db_file() {
    let _writer_lock = WRITER_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let _lock = ENV_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let dir = tempfile::tempdir().expect("tmpdir");
    let db_path = dir.path().join("disabled.db");
    let previous = std::env::var_os("NERVATURE_SPAN_DB");
    std::env::set_var("NERVATURE_SPAN_DB", &db_path);

    let guard = configure(false, None, 1.0).expect("configure desligado");
    assert!(guard.is_none(), "desligado não pode devolver guard");
    assert!(!enabled(), "desligado não pode marcar o módulo como ativo");
    assert!(
        !db_path.exists(),
        "desligado não pode abrir/criar arquivo de DB"
    );
    assert!(
        !spans_writer_active(),
        "desligado não pode criar canal/task de spans"
    );

    match previous {
        Some(value) => std::env::set_var("NERVATURE_SPAN_DB", value),
        None => std::env::remove_var("NERVATURE_SPAN_DB"),
    }
}

// flush/shutdown bloqueiam por ACK síncrono (contrato do SDK 0.33): o writer
// precisa de outro worker para responder enquanto a thread de teste espera.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sqlite_exporter_drains_rows_and_reports_drop_without_writer() {
    let _writer_lock = WRITER_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let dir = tempfile::tempdir().expect("tmpdir");
    let pool = fresh_pool(&dir, "exporter.db").await;
    let store = SpanStore::new(pool.clone());
    let (exporter, writer) = spawn_sqlite_writer(store.clone());
    // O writer é um task: esperar ele escalar antes de exigir o ACK do flush.
    for _ in 0..200 {
        if spans_writer_active() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    assert!(spans_writer_active(), "writer não escalou");

    for (span_id, start) in [(SPAN_A, 100), (SPAN_B, 300), (SPAN_C, 200)] {
        assert!(
            exporter.enqueue_row(row(span_id, start, "nervature.get_trace", "ok", "{}")),
            "fila deve aceitar abaixo da capacidade"
        );
    }
    // DEPOIS do flush: as três linhas chegaram ao SQLite pelo writer único.
    exporter.force_flush().expect("flush");
    assert_eq!(store.by_trace_id(TRACE).await.expect("leitura").len(), 3);
    assert_eq!(exporter.dropped(), 0, "nenhum descarte esperado");
    let _ = exporter.shutdown();
    writer.await.expect("writer encerra");

    // ANTES/DURANTE: sem writer, todo envio é descartado e contado.
    let inert = SqliteSpanExporter::inert();
    assert!(!inert.enqueue_row(row(SPAN_A, 1, "nervature.get_trace", "ok", "{}")));
    assert_eq!(inert.dropped(), 1, "descarte precisa de contador");
    assert!(
        spans_dropped_total() >= 1,
        "descarte também precisa de contador global"
    );
    assert!(QUEUE_CAPACITY > 0);
}

#[tokio::test]
async fn wide_event_is_a_single_derived_projection_of_spans() {
    let dir = tempfile::tempdir().expect("tmpdir");
    let pool = fresh_pool(&dir, "wide.db").await;
    let store = SpanStore::new(pool.clone());

    let mut root = row(
        SPAN_A,
        1_000_000_000,
        "nervature.get_trace",
        "ok",
        r#"{"topic":"pai"}"#,
    );
    root.duration_ns = 500_000_000;
    let mut proxy = row(
        SPAN_B,
        1_100_000_000,
        "nervature.proxy.client",
        "error",
        r#"{"topic":"filho","error.message":"boom"}"#,
    );
    proxy.parent_span_id = Some(SPAN_A.to_string());
    proxy.duration_ns = 200_000_000;
    let mut executor = row(
        SPAN_C,
        1_200_000_000,
        "nervature.executor.task",
        "ok",
        r#"{"executor.image":"hub:local"}"#,
    );
    executor.parent_span_id = Some(SPAN_A.to_string());
    executor.duration_ns = 100_000_000;

    store
        .insert_batch(vec![proxy, executor, root])
        .await
        .expect("insert");

    let wide = store.wide(TRACE).await.expect("wide");
    assert_eq!(wide.trace_id, TRACE);
    assert_eq!(wide.span_count, 3);
    assert_eq!(wide.status, "error");
    assert_eq!(wide.error.as_deref(), Some("boom"));
    assert!((wide.duration_ms - 500.0).abs() < f64::EPSILON);
    assert!((wide.phases_ms["hub"].as_f64().expect("hub") - 500.0).abs() < f64::EPSILON);
    assert!((wide.phases_ms["proxy"].as_f64().expect("proxy") - 200.0).abs() < f64::EPSILON);
    assert!((wide.phases_ms["executor"].as_f64().expect("executor") - 100.0).abs() < f64::EPSILON);
    assert_eq!(wide.attributes["topic"], "filho", "filho vence na colisão");
    assert_eq!(wide.attributes["executor.image"], "hub:local");
    assert_eq!(wide.attributes.len(), 3, "sem chave duplicada");
    assert!(wide.started_at.starts_with("1970-01-01T00:00:01"));
    assert_eq!(wide.spans, format!("/trace/{TRACE}/spans"));

    // Negação: wide não cria segunda fonte de verdade.
    assert_eq!(object_count(&pool, "table", "wide_events").await, 0);
}

#[tokio::test]
async fn wide_phase_maps_real_hub_span_names() {
    let dir = tempfile::tempdir().expect("tmpdir");
    let pool = fresh_pool(&dir, "wide-phases.db").await;
    let store = SpanStore::new(pool.clone());
    let mut get_trace = row(SPAN_A, 1_000_000_000, "nervature.get_trace", "ok", "{}");
    get_trace.duration_ns = 100_000_000;
    let mut ingest_event = row(SPAN_B, 1_100_000_000, "nervature.ingest_event", "ok", "{}");
    ingest_event.duration_ns = 300_000_000;
    let mut hub_ingest = row("c0ffee0000000001", 1_200_000_000, "hub.ingest", "ok", "{}");
    hub_ingest.duration_ns = 200_000_000;
    let mut unknown = row("c0ffee0000000002", 1_300_000_000, "other.span", "ok", "{}");
    unknown.duration_ns = 900_000_000;
    store
        .insert_batch(vec![get_trace, ingest_event, hub_ingest, unknown])
        .await
        .expect("insert");

    let wide = store.wide(TRACE).await.expect("wide");
    assert_eq!(wide.span_count, 4);
    assert!(
        (wide.phases_ms["hub"].as_f64().expect("hub") - 600.0).abs() < f64::EPSILON,
        "fases reais do hub precisam somar get_trace + ingest_event + hub.ingest: {:?}",
        wide.phases_ms
    );
    assert!((wide.phases_ms["proxy"].as_f64().expect("proxy")).abs() < f64::EPSILON);
    assert!((wide.phases_ms["executor"].as_f64().expect("executor")).abs() < f64::EPSILON);
}

// Task 4 — validação final da retenção com lote grande e números medidos.
#[tokio::test]
async fn retention_evicts_oldest_in_batches_and_preserves_recent_rows() {
    let _env = ENV_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let previous_days = std::env::var_os("NERVATURE_SPAN_RETENTION_DAYS");
    let previous_bytes = std::env::var_os("NERVATURE_SPAN_DB_MAX_BYTES");

    let dir = tempfile::tempdir().expect("tmpdir");
    let pool = fresh_pool(&dir, "retention-large.db").await;
    let store = SpanStore::new(pool.clone());
    let mut batch = Vec::new();
    for index in 0..600 {
        let mut entry = row(
            &format!("{:016x}", index + 1),
            index as i64,
            "nervature.get_trace",
            "ok",
            &format!(r#"{{"blob":"{}"}}"#, "x".repeat(2000)),
        );
        entry.created_at = db::now();
        batch.push(entry);
    }
    store
        .insert_batch(batch)
        .await
        .expect("insert de 600 spans");

    let rows_before: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM spans")
        .fetch_one(&pool)
        .await
        .expect("count");
    let bytes_before = store.estimated_live_bytes().await.expect("bytes antes");
    assert_eq!(rows_before, 600);
    assert!(
        bytes_before > 1_000_000,
        "fixture pequena demais: {bytes_before}"
    );

    std::env::set_var("NERVATURE_SPAN_RETENTION_DAYS", "0");
    std::env::set_var(
        "NERVATURE_SPAN_DB_MAX_BYTES",
        (bytes_before - 1).to_string(),
    );
    let target = ((bytes_before - 1) as f64 * 0.9) as i64;
    let evicted_before = spans_evicted_total();
    store.retention_tick().await.expect("tick de retenção");

    let rows_after: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM spans")
        .fetch_one(&pool)
        .await
        .expect("count");
    let bytes_after = store.estimated_live_bytes().await.expect("bytes depois");
    eprintln!(
        "retention: rows {rows_before}->{rows_after}, bytes {bytes_before}->{bytes_after}, target {target}"
    );
    assert!(rows_after < rows_before, "nada foi evictado");
    assert!(bytes_after <= target, "evicção não parou no alvo de 90%");
    assert_eq!(
        spans_evicted_total(),
        evicted_before + (rows_before - rows_after) as u64,
        "contador de evicção divergente"
    );

    // As 10 linhas mais recentes (maior start_ns) sobrevivem.
    let recent: Vec<String> =
        sqlx::query_scalar("SELECT span_id FROM spans ORDER BY start_ns DESC LIMIT 10")
            .fetch_all(&pool)
            .await
            .expect("recentes");
    assert_eq!(recent.len(), 10);
    assert!(recent.iter().all(|id| {
        let value = u64::from_str_radix(id, 16).expect("hex do span");
        (591..=600).contains(&value)
    }));

    // Segundo tick logo em seguida: estimado abaixo do teto, nada é removido.
    let evicted_after = spans_evicted_total();
    store.retention_tick().await.expect("segundo tick");
    let rows_second: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM spans")
        .fetch_one(&pool)
        .await
        .expect("count");
    assert_eq!(
        rows_second, rows_after,
        "segundo tick removeu spans recentes"
    );
    assert_eq!(spans_evicted_total(), evicted_after);

    match previous_days {
        Some(value) => std::env::set_var("NERVATURE_SPAN_RETENTION_DAYS", value),
        None => std::env::remove_var("NERVATURE_SPAN_RETENTION_DAYS"),
    }
    match previous_bytes {
        Some(value) => std::env::set_var("NERVATURE_SPAN_DB_MAX_BYTES", value),
        None => std::env::remove_var("NERVATURE_SPAN_DB_MAX_BYTES"),
    }
}

// Review final — ids "todos zero" e wide de trace vazio.
#[test]
fn all_zero_ids_are_invalid_and_empty_wide_has_no_epoch() {
    assert!(!is_valid_trace_id(&"0".repeat(32)));
    assert!(!is_valid_span_id(&"0".repeat(16)));
    assert!(is_valid_trace_id(TRACE));
    let wide = derive_wide(TRACE, &[]);
    assert_eq!(wide.started_at, "", "wide vazio não pode usar epoch 1970");
    assert_eq!(wide.span_count, 0);
    assert_eq!(wide.duration_ms, 0.0);
}

#[tokio::test]
async fn insert_batch_rejects_all_zero_ids_before_touching_db() {
    let dir = tempfile::tempdir().expect("tmpdir");
    let pool = fresh_pool(&dir, "zero-ids.db").await;
    let store = SpanStore::new(pool.clone());
    let mut invalid = row(SPAN_A, 1_000, "nervature.get_trace", "ok", "{}");
    invalid.trace_id = "0".repeat(32);
    assert!(store.insert_batch(vec![invalid]).await.is_err());
    assert_eq!(object_count(&pool, "table", "spans").await, 0);

    let mut invalid = row(SPAN_A, 1_000, "nervature.get_trace", "ok", "{}");
    invalid.span_id = "0".repeat(16);
    assert!(store.insert_batch(vec![invalid]).await.is_err());
    assert_eq!(object_count(&pool, "table", "spans").await, 0);
}

// Task 2, fix round 1 — F1: o limite precisa estar no SQL, não no Rust.
#[tokio::test]
async fn by_trace_id_limited_applies_sql_limit_and_keeps_order() {
    let dir = tempfile::tempdir().expect("tmpdir");
    let pool = fresh_pool(&dir, "limited.db").await;
    let store = SpanStore::new(pool.clone());
    store
        .insert_batch(vec![
            row(SPAN_B, 300, "nervature.proxy.client", "ok", "{}"),
            row(SPAN_C, 200, "nervature.executor.task", "ok", "{}"),
            row(SPAN_A, 100, "nervature.get_trace", "ok", "{}"),
        ])
        .await
        .expect("insert");

    assert_eq!(
        store.by_trace_id(TRACE).await.expect("leitura total").len(),
        3,
        "leitura sem limite continua devolvendo todas"
    );
    let limited = store
        .by_trace_id_limited(TRACE, 2)
        .await
        .expect("leitura limitada no SQL");
    assert_eq!(
        limited.len(),
        2,
        "LIMIT do SQL deve restringir as linhas lidas"
    );
    assert_eq!(
        limited
            .iter()
            .map(|r| r.span_id.as_str())
            .collect::<Vec<_>>(),
        vec![SPAN_A, SPAN_C],
        "ordenação canônica preservada com LIMIT"
    );
    assert!(store
        .by_trace_id_limited(TRACE, 0)
        .await
        .expect("limit zero")
        .is_empty());
    assert!(store
        .by_trace_id_limited("invalido", 2)
        .await
        .expect("id inválido")
        .is_empty());
}

// Fix round 1 — I3: leitura em DB ligado e ainda sem tabela.
#[tokio::test]
async fn by_trace_id_on_empty_database_returns_empty_and_creates_schema() {
    let dir = tempfile::tempdir().expect("tmpdir");
    let pool = fresh_pool(&dir, "empty-read.db").await;
    // ANTES: a migration comum não cria `spans`.
    assert_eq!(object_count(&pool, "table", "spans").await, 0);

    let store = SpanStore::new(pool.clone());
    let rows = store
        .by_trace_id(TRACE)
        .await
        .expect("leitura em DB sem tabela não pode erro");
    assert!(rows.is_empty(), "DB vazio deve devolver vetor vazio");
    // DEPOIS: schema garantido, sem linhas.
    assert_eq!(object_count(&pool, "table", "spans").await, 1);
    let wide = store.wide(TRACE).await.expect("wide em DB sem tabela");
    assert_eq!(wide.span_count, 0);
    assert_eq!(wide.status, "ok");
    assert!(wide.attributes.is_empty());

    // Negação: id inválido continua sem tocar no DB.
    let pool2 = fresh_pool(&dir, "empty-read-invalid.db").await;
    let store2 = SpanStore::new(pool2.clone());
    assert!(store2
        .by_trace_id("invalido")
        .await
        .expect("leitura inválida")
        .is_empty());
    assert_eq!(object_count(&pool2, "table", "spans").await, 0);
}

// Fix round 1 — I2: lote parcial precisa ser descarregado no tick do writer.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn partial_batch_is_drained_by_writer_tick_without_explicit_flush() {
    let _writer_lock = WRITER_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let dir = tempfile::tempdir().expect("tmpdir");
    let pool = fresh_pool(&dir, "tick.db").await;
    let store = SpanStore::new(pool.clone());
    store.ensure_schema().await.expect("schema");
    let (exporter, writer) = spawn_sqlite_writer(store.clone());
    for _ in 0..200 {
        if spans_writer_active() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    assert!(spans_writer_active(), "writer não escalou");

    assert!(exporter.enqueue_row(row(SPAN_A, 100, "nervature.get_trace", "ok", "{}")));
    // ANTES: uma linha isolada está só na fila, não no SQLite.
    assert_eq!(store.by_trace_id(TRACE).await.expect("leitura").len(), 0);

    // DURANTE/DEPOIS: o tick do writer descarrega sem flush explícito.
    let mut persisted = false;
    for _ in 0..40 {
        if store.by_trace_id(TRACE).await.expect("leitura").len() == 1 {
            persisted = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        persisted,
        "lote parcial ficou preso até 256 linhas ou shutdown"
    );

    let _ = exporter.shutdown();
    writer.await.expect("writer encerra");
}

// Fix round 1 — C1: retenção temporal, teto com histerese e contadores.
#[tokio::test]
async fn retention_deletes_old_rows_and_cap_evicts_oldest() {
    let _env = ENV_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let previous_days = std::env::var_os("NERVATURE_SPAN_RETENTION_DAYS");
    let previous_bytes = std::env::var_os("NERVATURE_SPAN_DB_MAX_BYTES");

    let dir = tempfile::tempdir().expect("tmpdir");
    let pool = fresh_pool(&dir, "retention.db").await;
    let store = SpanStore::new(pool.clone());
    let mut old = row(SPAN_A, 1_000, "nervature.get_trace", "ok", "{}");
    old.created_at = "2020-01-01T00:00:00Z".to_string();
    let mut fresh = row(SPAN_B, 2_000, "nervature.proxy.client", "ok", "{}");
    fresh.created_at = "2099-01-01T00:00:00Z".to_string();
    store
        .insert_batch(vec![old.clone(), fresh])
        .await
        .expect("insert");
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM spans")
            .fetch_one(&pool)
            .await
            .expect("count"),
        2
    );

    std::env::set_var("NERVATURE_SPAN_RETENTION_DAYS", "7");
    std::env::set_var("NERVATURE_SPAN_DB_MAX_BYTES", "536870912");
    store.retention_tick().await.expect("tick de retenção");
    let remaining: Vec<String> = sqlx::query_scalar("SELECT span_id FROM spans")
        .fetch_all(&pool)
        .await
        .expect("leitura");
    assert_eq!(remaining, vec![SPAN_B], "linha antiga deve ser apagada");
    assert!(spans_evicted_total() >= 1, "evicção precisa de contador");

    // `<= 0` desliga a limpeza temporal.
    store.insert_batch(vec![old]).await.expect("reinsert");
    std::env::set_var("NERVATURE_SPAN_RETENTION_DAYS", "0");
    store
        .retention_tick()
        .await
        .expect("tick com retenção desligada");
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM spans")
        .fetch_one(&pool)
        .await
        .expect("count");
    assert_eq!(count, 2, "retention_days <= 0 não pode apagar por idade");

    // Teto por bytes vivos estimados (ruling round 3), não page_count.
    let evicted_before = spans_evicted_total();
    let live = live_bytes(&pool).await;
    let cap = live - 1;
    let target = (cap as f64 * 0.9) as i64;
    std::env::set_var("NERVATURE_SPAN_DB_MAX_BYTES", cap.to_string());
    store.retention_tick().await.expect("tick de teto");
    let after: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM spans")
        .fetch_one(&pool)
        .await
        .expect("count");
    assert!(after < count, "teto precisa reduzir o número de linhas");
    assert_eq!(
        after, 1,
        "evicção deve parar no alvo, não esvaziar a tabela"
    );
    assert!(
        live_bytes(&pool).await <= target,
        "estimado deve ficar no alvo"
    );

    let survivors: Vec<(String, String)> =
        sqlx::query_as("SELECT span_id, created_at FROM spans ORDER BY start_ns ASC")
            .fetch_all(&pool)
            .await
            .expect("sobreviventes");
    assert_eq!(survivors.len(), 1);
    assert_eq!(
        survivors[0].0, SPAN_B,
        "span com created_at recente deve sobreviver"
    );
    assert_eq!(survivors[0].1, "2099-01-01T00:00:00Z");
    assert!(
        spans_evicted_total() >= evicted_before + (count - after) as u64,
        "contador de evicção deve refletir as linhas removidas"
    );

    // Discriminante: inserir um span e rodar outro tick com o estimado abaixo
    // do teto. O alvo é fixo pelo teto, não recalculado da contagem atual.
    let evicted_after_first = spans_evicted_total();
    store
        .insert_batch(vec![compact_row(SPAN_C, 3_000)])
        .await
        .expect("insert abaixo do teto");
    assert!(
        live_bytes(&pool).await <= cap,
        "a nova linha cabe no teto: não pode haver evicção"
    );
    store.retention_tick().await.expect("tick após insert");
    let after_insert: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM spans")
        .fetch_one(&pool)
        .await
        .expect("count");
    assert_eq!(
        after_insert, 2,
        "insert abaixo do teto não pode disparar evicção"
    );
    let ids: Vec<String> = sqlx::query_scalar("SELECT span_id FROM spans ORDER BY start_ns ASC")
        .fetch_all(&pool)
        .await
        .expect("ids");
    assert_eq!(ids, vec![SPAN_B, SPAN_C], "spans recentes devem permanecer");
    assert_eq!(
        spans_evicted_total(),
        evicted_after_first,
        "tick abaixo do teto não pode contar evicção"
    );

    // Volume acima do teto: só o excesso mais antigo sai; o estimado para no alvo.
    let bulk_ids = [
        "1111111111111111",
        "2222222222222222",
        "3333333333333333",
        "4444444444444444",
    ];
    let blob = "x".repeat(200);
    let mut bulk = Vec::new();
    for (index, span_id) in bulk_ids.iter().enumerate() {
        let mut entry = row(
            span_id,
            100 + index as i64,
            "nervature.proxy.client",
            "ok",
            &format!(r#"{{"blob":"{blob}"}}"#),
        );
        entry.created_at = "2099-01-01T00:00:00Z".to_string();
        bulk.push(entry);
    }
    store
        .insert_batch(bulk)
        .await
        .expect("insert acima do teto");
    let before_excess: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM spans")
        .fetch_one(&pool)
        .await
        .expect("count");
    assert!(
        live_bytes(&pool).await > cap,
        "volume precisa passar do teto"
    );
    store.retention_tick().await.expect("tick de excesso");
    assert!(
        live_bytes(&pool).await <= target,
        "evicção deve parar em 90% do teto"
    );
    let final_ids: Vec<String> =
        sqlx::query_scalar("SELECT span_id FROM spans ORDER BY start_ns ASC")
            .fetch_all(&pool)
            .await
            .expect("ids");
    assert!(
        final_ids.len() < before_excess as usize,
        "excesso precisa ser removido"
    );
    assert!(
        final_ids.contains(&SPAN_B.to_string()) && final_ids.contains(&SPAN_C.to_string()),
        "spans recentes não podem ser apagados: {final_ids:?}"
    );
    assert!(
        spans_evicted_total() > evicted_after_first,
        "evicção do excesso precisa ser contada"
    );

    match previous_days {
        Some(value) => std::env::set_var("NERVATURE_SPAN_RETENTION_DAYS", value),
        None => std::env::remove_var("NERVATURE_SPAN_RETENTION_DAYS"),
    }
    match previous_bytes {
        Some(value) => std::env::set_var("NERVATURE_SPAN_DB_MAX_BYTES", value),
        None => std::env::remove_var("NERVATURE_SPAN_DB_MAX_BYTES"),
    }
}

// ---------------------------------------------------------------------------------------------
// F2 — flame agregada: agrupamento puro service + name + rota (precedencia
// http.route > route > original_dst), somas de duracao/contagem e vazio.
// ---------------------------------------------------------------------------------------------

fn flame_row(
    trace: &str,
    span_id: &str,
    name: &str,
    service: &str,
    duration_ns: i64,
    attrs: &str,
) -> SpanRow {
    SpanRow {
        trace_id: trace.to_string(),
        span_id: span_id.to_string(),
        parent_span_id: None,
        name: name.to_string(),
        start_ns: 0,
        duration_ns,
        status: "ok".to_string(),
        attributes_json: attrs.to_string(),
        service: service.to_string(),
        created_at: "2026-12-12T00:00:00Z".to_string(),
    }
}

#[test]
fn flame_route_precedencia_http_route_sobre_original_dst() {
    use nervature::spanstore::route_of;
    assert_eq!(
        route_of(r#"{"http.route":"/run","original_dst":"172.23.0.2:8095"}"#),
        "/run"
    );
    assert_eq!(
        route_of(r#"{"route":"/activities","original_dst":"172.23.0.2:8095"}"#),
        "/activities"
    );
    assert_eq!(
        route_of(r#"{"original_dst":"172.23.0.9:8481"}"#),
        "172.23.0.9:8481"
    );
    assert_eq!(route_of(r#"{}"#), "(sem rota)");
    assert_eq!(route_of("nao-json"), "(sem rota)");
}

#[test]
fn flame_agrega_service_name_e_rota_somando_duracao_e_contagem() {
    use nervature::spanstore::aggregate_flame;
    let rows = vec![
        flame_row(
            "t1",
            "s1",
            "hub.ingest",
            "nervature-hub",
            100,
            r#"{"http.route":"/run"}"#,
        ),
        flame_row(
            "t2",
            "s2",
            "hub.ingest",
            "nervature-hub",
            50,
            r#"{"http.route":"/run"}"#,
        ),
        flame_row(
            "t1",
            "s3",
            "hub.ingest",
            "nervature-hub",
            30,
            r#"{"original_dst":"172.23.0.2:8095"}"#,
        ),
        flame_row(
            "t1",
            "s4",
            "gateway.hop",
            "nervature-hub-gateway",
            200,
            r#"{"original_dst":"172.23.0.9:8481"}"#,
        ),
    ];
    let tree = aggregate_flame(&rows);
    assert_eq!(tree.name, "all");
    assert_eq!(tree.value_ns, 380);
    assert_eq!(tree.count, 4);
    // Filhos ordenados por valor desc: gateway (200) antes do hub (180).
    assert_eq!(tree.children.len(), 2);
    assert_eq!(tree.children[0].name, "nervature-hub-gateway");
    assert_eq!(tree.children[0].value_ns, 200);
    assert_eq!(tree.children[0].count, 1);
    let hub = &tree.children[1];
    assert_eq!(hub.name, "nervature-hub");
    assert_eq!(hub.value_ns, 180);
    assert_eq!(hub.count, 3);
    let by_name = &hub.children[0];
    assert_eq!(by_name.name, "hub.ingest");
    assert_eq!(by_name.value_ns, 180);
    assert_eq!(by_name.count, 3);
    // Rotas do mesmo nome ordenadas por valor: /run (150, count 2) antes do dst (30, count 1).
    assert_eq!(by_name.children.len(), 2);
    assert_eq!(by_name.children[0].name, "/run");
    assert_eq!(by_name.children[0].value_ns, 150);
    assert_eq!(by_name.children[0].count, 2);
    assert_eq!(by_name.children[1].name, "172.23.0.2:8095");
    assert_eq!(by_name.children[1].value_ns, 30);
    assert_eq!(by_name.children[1].count, 1);
}

#[test]
fn flame_vazia_devolve_raiz_zero_sem_filhos() {
    use nervature::spanstore::aggregate_flame;
    let tree = aggregate_flame(&[]);
    assert_eq!(tree.name, "all");
    assert_eq!(tree.value_ns, 0);
    assert_eq!(tree.count, 0);
    assert!(tree.children.is_empty());
}
