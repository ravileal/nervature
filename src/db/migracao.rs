use anyhow::{Context, Result};
use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteSynchronous};
use sqlx::SqlitePool;
use std::time::Duration;

const SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS topicos (
    id INTEGER PRIMARY KEY,
    nome TEXT UNIQUE NOT NULL,
    descricao TEXT,
    criado_em TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS assinantes (
    id INTEGER PRIMARY KEY,
    topico_id INTEGER NOT NULL REFERENCES topicos(id),
    nome TEXT NOT NULL,
    url TEXT NOT NULL,
    ativo INTEGER NOT NULL DEFAULT 1,
    segredo TEXT,
    max_tentativas INTEGER NOT NULL DEFAULT 5,
    backoff_ms INTEGER NOT NULL DEFAULT 30000,
    criado_em TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS eventos (
    id INTEGER PRIMARY KEY,
    topico_id INTEGER NOT NULL REFERENCES topicos(id),
    payload TEXT NOT NULL,
    cabecalhos TEXT,
    chave_idempotencia TEXT,
    recebido_em TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS entregas (
    id INTEGER PRIMARY KEY,
    evento_id INTEGER NOT NULL REFERENCES eventos(id),
    assinante_id INTEGER NOT NULL REFERENCES assinantes(id),
    status TEXT NOT NULL,
    tentativas INTEGER NOT NULL DEFAULT 0,
    proxima_tentativa_em TEXT,
    ultimo_erro TEXT,
    criado_em TEXT NOT NULL,
    atualizado_em TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS tentativas (
    id INTEGER PRIMARY KEY,
    entrega_id INTEGER NOT NULL REFERENCES entregas(id),
    numero INTEGER NOT NULL,
    status_http INTEGER,
    erro TEXT,
    ms INTEGER,
    criado_em TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_entregas_status_proxima ON entregas(status, proxima_tentativa_em);
CREATE INDEX IF NOT EXISTS idx_entregas_atualizado ON entregas(atualizado_em);
CREATE INDEX IF NOT EXISTS idx_entregas_assinante ON entregas(assinante_id);
CREATE INDEX IF NOT EXISTS idx_tentativas_entrega ON tentativas(entrega_id);
CREATE INDEX IF NOT EXISTS idx_eventos_chave ON eventos(chave_idempotencia);
"#;

pub async fn init(caminho: &str) -> Result<SqlitePool> {
    let opcoes = SqliteConnectOptions::new()
        .filename(caminho)
        .create_if_missing(true)
        .journal_mode(SqliteJournalMode::Wal)
        .synchronous(SqliteSynchronous::Normal)
        .foreign_keys(true)
        .busy_timeout(Duration::from_secs(5));

    let pool = SqlitePoolOptions::new()
        .max_connections(5)
        .connect_with(opcoes)
        .await
        .with_context(|| format!("abrindo sqlite em {caminho}"))?;

    sqlx::raw_sql(SCHEMA)
        .execute(&pool)
        .await
        .context("aplicando schema")?;

    Ok(pool)
}
