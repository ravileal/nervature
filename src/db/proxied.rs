//! E4 — proxy transparente: persistencia dos METADADOS das transacoes interceptadas.
//!
//! Decisao do usuario: metadados apenas (sem corpo/payload/token). A retencao acompanha a
//! mesma do hub (`--retention-days`), entao `limpar_retention` cobre esta tabela tambem.

use anyhow::{Context, Result};
use sqlx::SqlitePool;

use crate::models::ProxiedRequest;

use super::now;

/// Registra uma transacao interceptada. So' metadados.
// One parameter per column/field mirrored from the DB row; a struct here would only add noise.
#[allow(clippy::too_many_arguments)]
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
    extraido: Option<&crate::extract::Extraido>,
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

    // E13 etapa 3/4: a chave de correlacao sai do PRIMEIRO valor extraido que tem nome
    // conhecido como ancora. A hierarquia e' a do E12: `tvdb` ancora o titulo; `episode`
    // ancora o episodio; `torrent`/`path` ancoram o arquivo.
    //
    // Guardar os DOIS (`extracted` com tudo, e `correlation_key` com a ancora escolhida) e' de
    // proposito: a ancora serve para o indice e a busca; o conjunto completo serve para nao
    // perder contexto (o `tmdbId` que so' o Seerr conhece, por exemplo).
    let (chave, tipo) = escolher_ancora(extraido);
    let extracted_json = extraido.map(|e| {
        serde_json::to_string(
            &e.valores
                .iter()
                .map(|(n, v)| (n.clone(), v.clone()))
                .collect::<std::collections::BTreeMap<_, _>>(),
        )
        .unwrap_or_default()
    });

    sqlx::query(
        "INSERT INTO proxied_requests \
             (source, destination, method, path, status_http, request_bytes, response_bytes, ms, error, created_at, \
              request_body, response_body, request_body_hash, response_body_hash, \
              request_truncated, response_truncated, body_encoding, \
              correlation_key, correlation_kind, extracted) \
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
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
    .bind(chave.as_deref())
    .bind(tipo.as_deref())
    .bind(extracted_json.as_deref())
    .execute(pool)
    .await
    .context("registrando proxied_request")?;
    Ok(())
}

/// E13 etapa 4 — escolhe a ANCORA do trace entre os valores extraidos.
///
/// A hierarquia vem do E12, e nao e' arbitraria:
///   - `tvdb`  e' o unico id que cruza Seerr + Sonarr + Jellyfin, e sobrevive ao download
///   - `tmdb`  cruza Seerr + Sonarr (mas nao o Sonarr<->Jellyfin em todos os casos)
///   - `imdb`  id estavel de catalogo, bom para desambiguar
///   - `hash`  so' vale na fase de download (morre no import — por isso nao e' a ancora)
///   - `path`  identifica o arquivo no disco
///
/// A ordem importa: o primeiro que existir vira a `correlation_key`. O resto fica em
/// `extracted`, para contexto.
fn escolher_ancora(extraido: Option<&crate::extract::Extraido>) -> (Option<String>, Option<String>) {
    let e = match extraido {
        Some(e) if !e.valores.is_empty() => e,
        _ => return (None, None),
    };

    // (nome no JSON, kind canonico) — na ordem de precedencia.
    const PRECEDENCIA: &[(&str, &str)] = &[
        ("tvdb", "tvdb"),
        ("tvdb_id", "tvdb"),
        ("tvdbId", "tvdb"),
        ("tmdb", "tmdb"),
        ("tmdb_id", "tmdb"),
        ("tmdbId", "tmdb"),
        ("imdb", "imdb"),
        ("imdb_id", "imdb"),
        ("imdbId", "imdb"),
        ("hash", "torrent"),
        ("hashString", "torrent"),
        ("download_id", "torrent"),
        ("path", "path"),
    ];

    for (nome, kind) in PRECEDENCIA {
        if let Some((_, v)) = e.valores.iter().find(|(n, _)| n == nome) {
            if !v.is_empty() {
                return (Some(v.clone()), Some((*kind).to_string()));
            }
        }
    }
    (None, None)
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
                request_truncated, response_truncated, body_encoding, \
                correlation_key, correlation_kind, extracted \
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
