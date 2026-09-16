use anyhow::{Context, Result};
use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteSynchronous};
use sqlx::{Acquire, Executor, SqlitePool};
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
    url TEXT,
    ativo INTEGER NOT NULL DEFAULT 1,
    segredo TEXT,
    max_tentativas INTEGER NOT NULL DEFAULT 5,
    backoff_ms INTEGER NOT NULL DEFAULT 30000,
    criado_em TEXT NOT NULL,
    tipo TEXT NOT NULL DEFAULT 'webhook',
    comando TEXT,
    timeout_ms INTEGER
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
    codigo_saida INTEGER,
    saida TEXT,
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

/// Recria `assinantes` com `url` opcional, preservando os dados. Necessario
/// porque o SQLite nao remove NOT NULL via ALTER TABLE.
const RECRIAR_ASSINANTES: &str = r#"
CREATE TABLE assinantes_novo (
    id INTEGER PRIMARY KEY,
    topico_id INTEGER NOT NULL REFERENCES topicos(id),
    nome TEXT NOT NULL,
    url TEXT,
    ativo INTEGER NOT NULL DEFAULT 1,
    segredo TEXT,
    max_tentativas INTEGER NOT NULL DEFAULT 5,
    backoff_ms INTEGER NOT NULL DEFAULT 30000,
    criado_em TEXT NOT NULL,
    tipo TEXT NOT NULL DEFAULT 'webhook',
    comando TEXT,
    timeout_ms INTEGER
);
INSERT INTO assinantes_novo
    (id, topico_id, nome, url, ativo, segredo, max_tentativas, backoff_ms, criado_em, tipo, comando, timeout_ms)
    SELECT id, topico_id, nome, url, ativo, segredo, max_tentativas, backoff_ms, criado_em, tipo, comando, timeout_ms
    FROM assinantes;
DROP TABLE assinantes;
ALTER TABLE assinantes_novo RENAME TO assinantes;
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

    migrar(&pool).await?;

    Ok(pool)
}

/// Migracoes aditivas, idempotentes: bancos novos ja nascem no formato final
/// (o schema acima) e bancos antigos ganham as colunas/variacoes abaixo.
async fn migrar(pool: &SqlitePool) -> Result<()> {
    adicionar_coluna(pool, "assinantes", "tipo", "TEXT NOT NULL DEFAULT 'webhook'").await?;
    adicionar_coluna(pool, "assinantes", "comando", "TEXT").await?;
    adicionar_coluna(pool, "assinantes", "timeout_ms", "INTEGER").await?;
    adicionar_coluna(pool, "tentativas", "codigo_saida", "INTEGER").await?;
    adicionar_coluna(pool, "tentativas", "saida", "TEXT").await?;
    tornar_url_opcional(pool).await?;
    Ok(())
}

async fn adicionar_coluna(
    pool: &SqlitePool,
    tabela: &str,
    coluna: &str,
    definicao: &str,
) -> Result<()> {
    if coluna_existe(pool, tabela, coluna).await? {
        return Ok(());
    }
    let sql = format!("ALTER TABLE {tabela} ADD COLUMN {coluna} {definicao}");
    sqlx::raw_sql(&sql)
        .execute(pool)
        .await
        .with_context(|| format!("adicionando coluna {tabela}.{coluna}"))?;
    Ok(())
}

async fn coluna_existe(pool: &SqlitePool, tabela: &str, coluna: &str) -> Result<bool> {
    let total: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM pragma_table_info(?) WHERE name = ?",
    )
    .bind(tabela)
    .bind(coluna)
    .fetch_one(pool)
    .await
    .with_context(|| format!("inspecionando colunas de {tabela}"))?;
    Ok(total > 0)
}

async fn url_e_obrigatoria(pool: &SqlitePool) -> Result<bool> {
    let notnull: i64 = sqlx::query_scalar(
        "SELECT COALESCE(MAX(\"notnull\"), 0) FROM pragma_table_info('assinantes') WHERE name = 'url'",
    )
    .fetch_one(pool)
    .await
    .context("inspecionando assinantes.url")?;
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
            .context("recriando assinantes")?;
        tx.commit().await?;
        Ok::<(), anyhow::Error>(())
    }
    .await;

    let _ = conn.execute("PRAGMA foreign_keys = ON").await;

    resultado.context("tornando assinantes.url opcional")
}
