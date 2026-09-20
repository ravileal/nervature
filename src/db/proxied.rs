//! E4 — proxy transparente: persistencia dos METADADOS das transacoes interceptadas.
//!
//! Decisao do usuario: metadados apenas (sem corpo/payload/token). A retencao acompanha a
//! mesma do hub (`--retention-days`), entao `limpar_retention` cobre esta tabela tambem.

use anyhow::{Context, Result};
use sqlx::SqlitePool;

use crate::models::ProxiedRequest;

use super::now;

/// Registra uma transacao interceptada. So' metadados.
pub async fn registrar_proxied(
    pool: &SqlitePool,
    source: &str,
    destination: &str,
    method: &str,
    path: &str,
    status_http: Option<i64>,
    request_bytes: i64,
    response_bytes: i64,
    ms: Option<i64>,
    error: Option<&str>,
    captura: &crate::proxy_server::CapturaCorpo,
) -> Result<()> {
    // E13 etapa 2: o corpo ja' vem TRUNCADO e com o hash do original. A ordem dos binds segue
    // a ordem das colunas no INSERT — e' facil errar aqui, por isso o comentario.
    let (req_body, req_hash, req_trunc) = match &captura.request {
        Some((t, h, tr, _)) => (Some(t.as_str()), Some(h.as_str()), *tr as i64),
        None => (None, None, 0),
    };
    let (resp_body, resp_hash, resp_trunc) = match &captura.response {
        Some((t, h, tr, _)) => (Some(t.as_str()), Some(h.as_str()), *tr as i64),
        None => (None, None, 0),
    };
    let encoding = captura
        .request
        .as_ref()
        .or(captura.response.as_ref())
        .map(|(_, _, _, e)| e.as_str());

    sqlx::query(
        "INSERT INTO proxied_requests \
             (source, destination, method, path, status_http, request_bytes, response_bytes, ms, error, created_at, \
              request_body, response_body, request_body_hash, response_body_hash, \
              request_truncated, response_truncated, body_encoding) \
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
    )
    .bind(source)
    .bind(destination)
    .bind(method)
    .bind(path)
    .bind(status_http)
    .bind(request_bytes)
    .bind(response_bytes)
    .bind(ms)
    .bind(error)
    .bind(now())
    .bind(req_body)
    .bind(resp_body)
    .bind(req_hash)
    .bind(resp_hash)
    .bind(req_trunc)
    .bind(resp_trunc)
    .bind(encoding)
    .execute(pool)
    .await
    .context("registrando proxied_request")?;
    Ok(())
}

/// Lista as transacoes mais recentes, com filtros opcionais (para o `GET /proxied`).
pub async fn list_proxied(
    pool: &SqlitePool,
    source: Option<&str>,
    destination: Option<&str>,
    limite: i64,
) -> Result<Vec<ProxiedRequest>> {
    let mut sql = String::from(
        "SELECT id, source, destination, method, path, status_http, request_bytes, \
                response_bytes, ms, error, created_at, \
                request_body, response_body, request_body_hash, response_body_hash, \
                request_truncated, response_truncated, body_encoding \
         FROM proxied_requests WHERE 1 = 1",
    );
    if source.is_some() {
        sql.push_str(" AND source = ?");
    }
    if destination.is_some() {
        sql.push_str(" AND destination = ?");
    }
    sql.push_str(" ORDER BY id DESC LIMIT ?");

    let mut q = sqlx::query_as::<_, ProxiedRequest>(&sql);
    if let Some(s) = source {
        q = q.bind(s);
    }
    if let Some(d) = destination {
        q = q.bind(d);
    }
    q = q.bind(limite);
    q.fetch_all(pool).await.context("listando proxied_requests")
}

/// Agregado por destino — a visao "de onde veio e para onde vai" em uma consulta.
pub async fn proxied_por_destino(pool: &SqlitePool) -> Result<Vec<(String, i64)>> {
    let rows: Vec<(String, i64)> = sqlx::query_as(
        "SELECT destination, COUNT(*) FROM proxied_requests GROUP BY destination ORDER BY 2 DESC",
    )
    .fetch_all(pool)
    .await
    .context("agregando proxied_requests por destino")?;
    Ok(rows)
}
