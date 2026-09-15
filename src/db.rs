use anyhow::{Context, Result};
use chrono::{DateTime, SecondsFormat, Utc};
use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteSynchronous};
use sqlx::{QueryBuilder, Sqlite, SqlitePool};
use std::time::Duration;

use crate::modelos::{
    Assinante, AssinanteResumo, Entrega, EntregaResumo, Evento, NovoAssinanteRequest, Topico,
    TopicoComAssinantes,
};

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

pub fn agora() -> String {
    formatar(Utc::now())
}

pub fn formatar(dt: DateTime<Utc>) -> String {
    dt.to_rfc3339_opts(SecondsFormat::Micros, true)
}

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

pub async fn criar_topico(pool: &SqlitePool, nome: &str, descricao: Option<&str>) -> Result<Topico> {
    let inserido = sqlx::query_as::<_, Topico>(
        "INSERT OR IGNORE INTO topicos (nome, descricao, criado_em) VALUES (?, ?, ?) RETURNING *",
    )
    .bind(nome)
    .bind(descricao)
    .bind(agora())
    .fetch_optional(pool)
    .await
    .context("inserindo topico")?;

    if let Some(topico) = inserido {
        return Ok(topico);
    }

    sqlx::query_as::<_, Topico>("SELECT * FROM topicos WHERE nome = ?")
        .bind(nome)
        .fetch_one(pool)
        .await
        .context("buscando topico existente")
}

pub async fn buscar_topico_por_nome(pool: &SqlitePool, nome: &str) -> Result<Option<Topico>> {
    sqlx::query_as::<_, Topico>("SELECT * FROM topicos WHERE nome = ?")
        .bind(nome)
        .fetch_optional(pool)
        .await
        .context("buscando topico por nome")
}

pub async fn listar_topicos(pool: &SqlitePool) -> Result<Vec<TopicoComAssinantes>> {
    let topicos = sqlx::query_as::<_, Topico>("SELECT * FROM topicos ORDER BY id")
        .fetch_all(pool)
        .await?;

    let assinantes = sqlx::query_as::<_, Assinante>("SELECT * FROM assinantes ORDER BY id")
        .fetch_all(pool)
        .await?;

    let mut resposta = Vec::with_capacity(topicos.len());
    for topico in topicos {
        let lista = assinantes
            .iter()
            .filter(|a| a.topico_id == topico.id)
            .map(|a| AssinanteResumo {
                id: a.id,
                nome: a.nome.clone(),
                url: a.url.clone(),
                ativo: a.ativo,
                max_tentativas: a.max_tentativas,
                backoff_ms: a.backoff_ms,
            })
            .collect();

        resposta.push(TopicoComAssinantes {
            id: topico.id,
            nome: topico.nome,
            descricao: topico.descricao,
            criado_em: topico.criado_em,
            assinantes: lista,
        });
    }

    Ok(resposta)
}

pub async fn criar_assinante(
    pool: &SqlitePool,
    topico_id: i64,
    req: &NovoAssinanteRequest,
) -> Result<Assinante> {
    let max_tentativas = req.max_tentativas.unwrap_or(5);
    let backoff_ms = req.backoff_ms.unwrap_or(30000);

    let assinante = sqlx::query_as::<_, Assinante>(
        "INSERT INTO assinantes (topico_id, nome, url, ativo, segredo, max_tentativas, backoff_ms, criado_em) \
         VALUES (?, ?, ?, 1, ?, ?, ?, ?) RETURNING *",
    )
    .bind(topico_id)
    .bind(&req.nome)
    .bind(&req.url)
    .bind(&req.segredo)
    .bind(max_tentativas)
    .bind(backoff_ms)
    .bind(agora())
    .fetch_one(pool)
    .await
    .context("inserindo assinante")?;

    Ok(assinante)
}

pub async fn buscar_assinante(pool: &SqlitePool, id: i64) -> Result<Option<Assinante>> {
    sqlx::query_as::<_, Assinante>("SELECT * FROM assinantes WHERE id = ?")
        .bind(id)
        .fetch_optional(pool)
        .await
        .context("buscando assinante")
}

pub async fn evento_por_chave(pool: &SqlitePool, chave: &str) -> Result<Option<Evento>> {
    sqlx::query_as::<_, Evento>("SELECT * FROM eventos WHERE chave_idempotencia = ?")
        .bind(chave)
        .fetch_optional(pool)
        .await
        .context("buscando evento por chave de idempotencia")
}

pub async fn buscar_evento(pool: &SqlitePool, id: i64) -> Result<Option<Evento>> {
    sqlx::query_as::<_, Evento>("SELECT * FROM eventos WHERE id = ?")
        .bind(id)
        .fetch_optional(pool)
        .await
        .context("buscando evento")
}

pub async fn inserir_evento(
    pool: &SqlitePool,
    topico_id: i64,
    payload: &str,
    cabecalhos: Option<&str>,
    chave_idempotencia: Option<&str>,
) -> Result<Evento> {
    let evento = sqlx::query_as::<_, Evento>(
        "INSERT INTO eventos (topico_id, payload, cabecalhos, chave_idempotencia, recebido_em) \
         VALUES (?, ?, ?, ?, ?) RETURNING *",
    )
    .bind(topico_id)
    .bind(payload)
    .bind(cabecalhos)
    .bind(chave_idempotencia)
    .bind(agora())
    .fetch_one(pool)
    .await
    .context("inserindo evento")?;

    Ok(evento)
}

pub async fn criar_entregas_para_evento(
    pool: &SqlitePool,
    evento_id: i64,
    topico_id: i64,
) -> Result<u64> {
    let agora = agora();
    let resultado = sqlx::query(
        "INSERT INTO entregas (evento_id, assinante_id, status, tentativas, proxima_tentativa_em, criado_em, atualizado_em) \
         SELECT ?, id, 'pendente', 0, ?, ?, ? FROM assinantes WHERE topico_id = ? AND ativo = 1",
    )
    .bind(evento_id)
    .bind(&agora)
    .bind(&agora)
    .bind(&agora)
    .bind(topico_id)
    .execute(pool)
    .await
    .context("criando entregas")?;

    Ok(resultado.rows_affected())
}

pub async fn pegar_lote_entregas(pool: &SqlitePool) -> Result<Vec<Entrega>> {
    let agora = agora();
    let mut conn = pool.acquire().await?;

    sqlx::query("BEGIN IMMEDIATE").execute(&mut *conn).await?;

    let resultado = sqlx::query_as::<_, Entrega>(
        "UPDATE entregas \
         SET status = 'em_entrega', atualizado_em = ? \
         WHERE id IN ( \
             SELECT id FROM entregas \
             WHERE status IN ('pendente', 'falha_temporaria') \
               AND (proxima_tentativa_em IS NULL OR proxima_tentativa_em <= ?) \
             ORDER BY proxima_tentativa_em \
             LIMIT 20 \
         ) \
         RETURNING *",
    )
    .bind(&agora)
    .bind(&agora)
    .fetch_all(&mut *conn)
    .await;

    match resultado {
        Ok(lote) => {
            sqlx::query("COMMIT").execute(&mut *conn).await?;
            Ok(lote)
        }
        Err(e) => {
            let _ = sqlx::query("ROLLBACK").execute(&mut *conn).await;
            Err(e).context("selecionando lote de entregas")
        }
    }
}

pub async fn recuperar_em_entrega(pool: &SqlitePool) -> Result<u64> {
    let agora = agora();
    let resultado = sqlx::query(
        "UPDATE entregas \
         SET status = 'pendente', proxima_tentativa_em = ?, atualizado_em = ? \
         WHERE status = 'em_entrega'",
    )
    .bind(&agora)
    .bind(&agora)
    .execute(pool)
    .await
    .context("recuperando entregas presas em 'em_entrega'")?;

    Ok(resultado.rows_affected())
}

pub async fn registrar_tentativa(
    pool: &SqlitePool,
    entrega_id: i64,
    numero: i64,
    status_http: Option<i64>,
    erro: Option<&str>,
    ms: i64,
) -> Result<()> {
    sqlx::query(
        "INSERT INTO tentativas (entrega_id, numero, status_http, erro, ms, criado_em) \
         VALUES (?, ?, ?, ?, ?, ?)",
    )
    .bind(entrega_id)
    .bind(numero)
    .bind(status_http)
    .bind(erro)
    .bind(ms)
    .bind(agora())
    .execute(pool)
    .await
    .context("registrando tentativa")?;
    Ok(())
}

pub async fn marcar_entregue(pool: &SqlitePool, entrega_id: i64, tentativas: i64) -> Result<()> {
    sqlx::query(
        "UPDATE entregas \
         SET status = 'entregue', tentativas = ?, proxima_tentativa_em = NULL, ultimo_erro = NULL, atualizado_em = ? \
         WHERE id = ?",
    )
    .bind(tentativas)
    .bind(agora())
    .bind(entrega_id)
    .execute(pool)
    .await
    .context("marcando entrega como entregue")?;
    Ok(())
}

pub async fn marcar_falha(
    pool: &SqlitePool,
    entrega_id: i64,
    status: &str,
    tentativas: i64,
    proxima_tentativa_em: Option<&str>,
    ultimo_erro: Option<&str>,
) -> Result<()> {
    sqlx::query(
        "UPDATE entregas \
         SET status = ?, tentativas = ?, proxima_tentativa_em = ?, ultimo_erro = ?, atualizado_em = ? \
         WHERE id = ?",
    )
    .bind(status)
    .bind(tentativas)
    .bind(proxima_tentativa_em)
    .bind(ultimo_erro)
    .bind(agora())
    .bind(entrega_id)
    .execute(pool)
    .await
    .context("marcando falha da entrega")?;
    Ok(())
}

pub async fn listar_entregas(
    pool: &SqlitePool,
    status: Option<&str>,
    topico: Option<&str>,
    limite: i64,
) -> Result<Vec<EntregaResumo>> {
    let mut qb = QueryBuilder::<Sqlite>::new(
        "SELECT d.id, d.status, d.tentativas, d.proxima_tentativa_em, d.ultimo_erro, \
                e.id AS evento_id, t.nome AS topico, a.nome AS assinante, a.url AS url \
         FROM entregas d \
         JOIN eventos e ON e.id = d.evento_id \
         JOIN topicos t ON t.id = e.topico_id \
         JOIN assinantes a ON a.id = d.assinante_id \
         WHERE 1 = 1",
    );

    if let Some(status) = status {
        qb.push(" AND d.status = ").push_bind(status);
    }
    if let Some(topico) = topico {
        qb.push(" AND t.nome = ").push_bind(topico);
    }

    qb.push(" ORDER BY d.id DESC LIMIT ").push_bind(limite);

    qb.build_query_as::<EntregaResumo>()
        .fetch_all(pool)
        .await
        .context("listando entregas")
}

pub async fn reenviar_entrega(pool: &SqlitePool, id: i64) -> Result<bool> {
    let agora = agora();
    let resultado = sqlx::query(
        "UPDATE entregas \
         SET status = 'pendente', tentativas = 0, proxima_tentativa_em = ?, ultimo_erro = NULL, atualizado_em = ? \
         WHERE id = ?",
    )
    .bind(&agora)
    .bind(&agora)
    .bind(id)
    .execute(pool)
    .await
    .context("reenviando entrega")?;

    Ok(resultado.rows_affected() > 0)
}

pub async fn contar(pool: &SqlitePool, sql: &str) -> Result<i64> {
    let total: i64 = sqlx::query_scalar(sql).fetch_one(pool).await?;
    Ok(total)
}

pub async fn entregas_por_status(pool: &SqlitePool) -> Result<Vec<(String, i64)>> {
    let linhas =
        sqlx::query_as::<_, (String, i64)>("SELECT status, COUNT(*) FROM entregas GROUP BY status")
            .fetch_all(pool)
            .await?;
    Ok(linhas)
}

pub async fn limpar_retencao(pool: &SqlitePool, corte: &str) -> Result<(u64, u64, u64)> {
    let mut tx = pool.begin().await.context("iniciando transacao de retencao")?;

    let tentativas = sqlx::query(
        "DELETE FROM tentativas \
         WHERE entrega_id IN (SELECT id FROM entregas WHERE atualizado_em < ?)",
    )
    .bind(corte)
    .execute(&mut *tx)
    .await
    .context("removendo tentativas antigas")?
    .rows_affected();

    let entregas = sqlx::query("DELETE FROM entregas WHERE atualizado_em < ?")
        .bind(corte)
        .execute(&mut *tx)
        .await
        .context("removendo entregas antigas")?
        .rows_affected();

    let eventos = sqlx::query(
        "DELETE FROM eventos WHERE id NOT IN (SELECT evento_id FROM entregas)",
    )
    .execute(&mut *tx)
    .await
    .context("removendo eventos orfaos")?
    .rows_affected();

    tx.commit().await.context("confirmando retencao")?;

    sqlx::query("PRAGMA wal_checkpoint(TRUNCATE)")
        .execute(pool)
        .await?;

    Ok((entregas, tentativas, eventos))
}
