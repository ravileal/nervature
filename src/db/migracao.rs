use anyhow::{Context, Result};
use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteSynchronous};
use sqlx::{Acquire, Executor, SqlitePool};
use std::time::Duration;

const SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS topics (
    id INTEGER PRIMARY KEY,
    name TEXT UNIQUE NOT NULL,
    description TEXT,
    created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS subscribers (
    id INTEGER PRIMARY KEY,
    topic_id INTEGER NOT NULL REFERENCES topics(id),
    name TEXT NOT NULL,
    url TEXT,
    active INTEGER NOT NULL DEFAULT 1,
    secret TEXT,
    max_attempts INTEGER NOT NULL DEFAULT 5,
    backoff_ms INTEGER NOT NULL DEFAULT 30000,
    created_at TEXT NOT NULL,
    kind TEXT NOT NULL DEFAULT 'webhook',
    command TEXT,
    timeout_ms INTEGER
);
CREATE TABLE IF NOT EXISTS events (
    id INTEGER PRIMARY KEY,
    topic_id INTEGER NOT NULL REFERENCES topics(id),
    payload TEXT NOT NULL,
    headers TEXT,
    idempotency_key TEXT,
    received_em TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS deliveries (
    id INTEGER PRIMARY KEY,
    event_id INTEGER NOT NULL REFERENCES events(id),
    subscriber_id INTEGER NOT NULL REFERENCES subscribers(id),
    status TEXT NOT NULL,
    attempts INTEGER NOT NULL DEFAULT 0,
    proxima_attempt_em TEXT,
    ultimo_error TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS attempts (
    id INTEGER PRIMARY KEY,
    delivery_id INTEGER NOT NULL REFERENCES deliveries(id),
    attempt_number INTEGER NOT NULL,
    status_http INTEGER,
    exit_code INTEGER,
    output TEXT,
    error TEXT,
    ms INTEGER,
    created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_deliveries_status_proxima ON deliveries(status, proxima_attempt_em);
CREATE INDEX IF NOT EXISTS idx_deliveries_updated ON deliveries(updated_at);
CREATE INDEX IF NOT EXISTS idx_deliveries_subscriber ON deliveries(subscriber_id);
CREATE INDEX IF NOT EXISTS idx_attempts_delivery ON attempts(delivery_id);
CREATE INDEX IF NOT EXISTS idx_events_key ON events(idempotency_key);
"#;

/// Recria `subscribers` with `url` opcional, preservando the dados. Necessario
/// because the SQLite not remove NOT NULL via ALTER TABLE.
const RECRIAR_ASSINANTES: &str = r#"
CREATE TABLE subscribers_new (
    id INTEGER PRIMARY KEY,
    topic_id INTEGER NOT NULL REFERENCES topics(id),
    name TEXT NOT NULL,
    url TEXT,
    active INTEGER NOT NULL DEFAULT 1,
    secret TEXT,
    max_attempts INTEGER NOT NULL DEFAULT 5,
    backoff_ms INTEGER NOT NULL DEFAULT 30000,
    created_at TEXT NOT NULL,
    kind TEXT NOT NULL DEFAULT 'webhook',
    command TEXT,
    timeout_ms INTEGER
);
INSERT INTO subscribers_new
    (id, topic_id, name, url, active, secret, max_attempts, backoff_ms, created_at, kind, command, timeout_ms)
    SELECT id, topic_id, name, url, active, secret, max_attempts, backoff_ms, created_at, kind, command, timeout_ms
    FROM subscribers;
DROP TABLE subscribers;
ALTER TABLE subscribers_new RENAME TO subscribers;
"#;

pub async fn init(path: &str) -> Result<SqlitePool> {
    let opcoes = SqliteConnectOptions::new()
        .filename(path)
        .create_if_missing(true)
        .journal_mode(SqliteJournalMode::Wal)
        .synchronous(SqliteSynchronous::Normal)
        .foreign_keys(true)
        .busy_timeout(Duration::from_secs(5));

    let pool = SqlitePoolOptions::new()
        .max_connections(5)
        .connect_with(opcoes)
        .await
        .with_context(|| format!("abrindo sqlite in {path}"))?;

    sqlx::raw_sql(SCHEMA)
        .execute(&pool)
        .await
        .context("aplicando schema")?;

    migrar(&pool).await?;

    Ok(pool)
}

/// Migracoes aditivas, idempotentes: bancos novos already nascem in the formato final
/// (the schema acima) and bancos antigos ganham the colunas/variacoes abaixo.
async fn migrar(pool: &SqlitePool) -> Result<()> {
    adicionar_coluna(pool, "subscribers", "kind", "TEXT NOT NULL DEFAULT 'webhook'").await?;
    adicionar_coluna(pool, "subscribers", "command", "TEXT").await?;
    adicionar_coluna(pool, "subscribers", "timeout_ms", "INTEGER").await?;
    adicionar_coluna(pool, "attempts", "exit_code", "INTEGER").await?;
    adicionar_coluna(pool, "attempts", "output", "TEXT").await?;
    tornar_url_opcional(pool).await?;
    Ok(())
}

async fn adicionar_coluna(
    pool: &SqlitePool,
    table: &str,
    coluna: &str,
    definicao: &str,
) -> Result<()> {
    if coluna_exists(pool, table, coluna).await? {
        return Ok(());
    }
    let sql = format!("ALTER TABLE {table} ADD COLUMN {coluna} {definicao}");
    sqlx::raw_sql(&sql)
        .execute(pool)
        .await
        .with_context(|| format!("adicionando coluna {table}.{coluna}"))?;
    Ok(())
}

async fn coluna_exists(pool: &SqlitePool, table: &str, coluna: &str) -> Result<bool> {
    let total: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM pragma_table_info(?) WHERE name = ?",
    )
    .bind(table)
    .bind(coluna)
    .fetch_one(pool)
    .await
    .with_context(|| format!("inspecionando colunas of {table}"))?;
    Ok(total > 0)
}

async fn url_e_obrigatoria(pool: &SqlitePool) -> Result<bool> {
    let notnull: i64 = sqlx::query_scalar(
        "SELECT COALESCE(MAX(\"notnull\"), 0) FROM pragma_table_info('subscribers') WHERE name = 'url'",
    )
    .fetch_one(pool)
    .await
    .context("inspecionando subscribers.url")?;
    Ok(notnull != 0)
}

async fn tornar_url_opcional(pool: &SqlitePool) -> Result<()> {
    if !url_e_obrigatoria(pool).await? {
        return Ok(());
    }

    let mut conn = pool.acquire().await?;
    conn.execute("PRAGMA foreign_keys = OFF").await?;

    let resultado = async {
        let mut tx = conn.begin().await?;
        sqlx::raw_sql(RECRIAR_ASSINANTES)
            .execute(&mut *tx)
            .await
            .context("recriando subscribers")?;
        tx.commit().await?;
        Ok::<(), anyhow::Error>(())
    }
    .await;

    let _ = conn.execute("PRAGMA foreign_keys = ON").await;

    resultado.context("tornando subscribers.url opcional")
}
