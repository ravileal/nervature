//! Dashboard de conexoes do hub: uma pagina unica (`GET /`) alimentada por `GET /status`.
//!
//! O que a pagina mostra: cada topic e cada subscriber (o ponto de conexao de saida), com o
//! estado do destino **medido** na hora do pedido, nao inferido do historico. O probe e' feito
//! daqui de dentro da rede do Docker — os names (`translator`, `sonarr`, ...) so' resolvem ali,
//! entao o navegador/celular nao consegue sonda-los sozinho.
//!
//! Regras do probe (o que conta como "online"):
//! - `webhook`: HTTP GET na raiz da origem do `url` (scheme://host:porta/), timeout curto. Resposta
//!   HTTP de qualquer status = online (404/405 tambem provam que tem alguem escutando);
//!   erro de conexao/timeout = offline. Nao seguimos redirect e nao usamos o path do subscriber:
//!   o alvo e' o servico, nao o endpoint (que pode recusar GET e parecer fora do ar).
//! - `command`: nao ha' destino de rede. O estado vem da ULTIMA delivery (delivered/failed/pending)
//!   e o container do executor nao e' sondado.
//! - subscriber aposentado (`active = 0`) nunca e' sondado.
use std::collections::HashMap;
use std::error::Error as _;
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use reqwest::Url;
use serde::Serialize;
use serde_json::{json, Value};
use sqlx::SqlitePool;

use crate::db;
use crate::models::SubscriberSummary;

/// A pagina em si. Embutida no binario (`include_str!`) de proposito: um arquivo a menos para
/// montar no container, e a pagina nunca dessincroniza da versao da API.
pub const HTML: &str = include_str!("../static/dashboard.html");

/// Timeout do probe. Curto porque a pagina e' interativa: 3s por subscriber, em paralelo, e'
/// o teto de espera do pior caso quando o destino esta' pendurado (host que nao responde).
const PROBE_TIMEOUT: Duration = Duration::from_secs(3);

#[derive(Debug, Serialize)]
pub struct Probe {
    pub online: bool,
    pub ms: Option<u128>,
    pub detail: Option<String>,
}

impl Probe {
    fn fora(motivo: impl Into<String>) -> Self {
        Self {
            online: false,
            ms: None,
            detail: Some(motivo.into()),
        }
    }
}

/// Sonda a origem do `url` (nao o path): o objetivo e' saber se tem servico escutando ali.
pub async fn probe(http: &reqwest::Client, url: &str) -> Probe {
    let mut alvo = match Url::parse(url.trim()) {
        Ok(url) => url,
        Err(e) => return Probe::fora(format!("url invalida: {e}")),
    };
    alvo.set_query(None);
    alvo.set_path("/");

    let inicio = Instant::now();
    match http.get(alvo).send().await {
        Ok(resposta) => Probe {
            online: true,
            ms: Some(inicio.elapsed().as_millis()),
            detail: Some(format!("HTTP {}", resposta.status().as_u16())),
        },
        Err(e) => Probe {
            online: false,
            ms: Some(inicio.elapsed().as_millis()),
            detail: Some(motivo_probe(&e)),
        },
    }
}

/// `reqwest::Error` sozinho diz pouco ("error sending request for url (...)") e esconde a causa.
/// A pagina mostra o motivo em uma linha, entao vale descer um nivel.
fn motivo_probe(e: &reqwest::Error) -> String {
    if e.is_timeout() {
        "timeout".to_string()
    } else if e.is_connect() {
        let base = e.to_string();
        let causa = e
            .source()
            .map(|s| s.to_string())
            .unwrap_or_else(|| "conexao recusada".to_string());
        // A mensagem do reqwest ja' e' longa; a causa e' o que importa.
        if base.len() < 80 {
            format!("{base} ({causa})")
        } else {
            causa
        }
    } else {
        e.to_string()
    }
}

/// Ultima delivery de cada subscriber, indexada por `subscriber_id`.
async fn ultimas_deliveries(pool: &SqlitePool) -> Result<Vec<(i64, String, String, Option<String>)>> {
    let linhas = sqlx::query_as::<_, (i64, String, String, Option<String>)>(
        "SELECT d.subscriber_id, d.status, d.updated_at, d.last_error \
           FROM deliveries d \
          WHERE d.id IN (SELECT MAX(id) FROM deliveries GROUP BY subscriber_id)",
    )
    .fetch_all(pool)
    .await
    .context("lendo a ultima delivery por subscriber")?;
    Ok(linhas)
}

/// Contadores gerais: o que entrou, o que esta' na fila e o que falhou.
async fn contadores(pool: &SqlitePool) -> Result<Value> {
    let eventos_total = db::count(pool, "SELECT COUNT(*) FROM events").await?;
    let attempts_total = db::count(pool, "SELECT COUNT(*) FROM attempts").await?;
    let proxied_total = db::count(pool, "SELECT COUNT(*) FROM proxied_requests").await?;

    let mut por_status = serde_json::Map::new();
    for (status, total) in db::deliveries_por_status(pool).await? {
        por_status.insert(status, json!(total));
    }

    let ultimo_evento: Option<String> =
        sqlx::query_scalar("SELECT received_em FROM events ORDER BY id DESC LIMIT 1")
            .fetch_optional(pool)
            .await
            .context("lendo o ultimo event")?;

    Ok(json!({
        "events_total": eventos_total,
        "attempts_total": attempts_total,
        "proxied_total": proxied_total,
        "deliveries": Value::Object(por_status),
        "last_event_at": ultimo_evento,
    }))
}

/// Ultimo event recebido por topic (a prova de que a ponta de ENTRADA esta' viva).
async fn ultimo_event_por_topic(pool: &SqlitePool) -> Result<Vec<(i64, String)>> {
    let linhas = sqlx::query_as::<_, (i64, String)>(
        "SELECT topic_id, MAX(received_em) FROM events GROUP BY topic_id",
    )
    .fetch_all(pool)
    .await
    .context("lendo o ultimo event por topic")?;
    Ok(linhas)
}

/// Corpo do `GET /status`.
///
/// Os probes rodam em paralelo (`join_all`): com N subscribers o pior caso e' 3s, nao N x 3s.
pub async fn status(
    pool: &SqlitePool,
    http: &reqwest::Client,
    started: DateTime<Utc>,
    version: &str,
) -> Result<Value> {
    let topics = db::list_topics(pool).await.context("listando topics")?;
    let ultimas = ultimas_deliveries(pool).await?;
    let ultimo_event = ultimo_event_por_topic(pool).await?;
    let stats = contadores(pool).await?;

    let subs: Vec<&SubscriberSummary> = topics.iter().flat_map(|t| t.subscribers.iter()).collect();

    // Um probe por subscriber, todos em voo ao mesmo tempo; o resultado entra num mapa por id
    // porque o mesmo subscriber aparece em varios topics (ex.: jellyfin-refresh em 3).
    let probes: HashMap<i64, Value> = futures_util::future::join_all(subs.iter().map(|s| async move {
        let resultado = match (s.active, s.kind.as_str()) {
            (0, _) => Value::Null,
            (_, "webhook") => match s.url.as_deref() {
                Some(url) if !url.trim().is_empty() => json!(probe(http, url).await),
                _ => json!(Probe::fora("subscriber webhook sem url")),
            },
            _ => Value::Null,
        };
        (s.id, resultado)
    }))
    .await
    .into_iter()
    .collect();

    let mut topics_json = Vec::with_capacity(topics.len());
    for topic in &topics {
        let mut subs_json = Vec::with_capacity(topic.subscribers.len());
        for sub in &topic.subscribers {
            let probe = probes.get(&sub.id).cloned().unwrap_or(Value::Null);

            let ultima = ultimas.iter().find(|(id, ..)| *id == sub.id);
            let destino = if sub.kind == "command" {
                sub.command.clone()
            } else {
                sub.url.clone()
            };

            subs_json.push(json!({
                "id": sub.id,
                "name": sub.name,
                "kind": sub.kind,
                "target": destino,
                "active": sub.active == 1,
                "probe": probe,
                "last": ultima.map(|(_, status, atualizado, erro)| json!({
                    "status": status,
                    "updated_at": atualizado,
                    "error": erro,
                })),
            }));
        }

        topics_json.push(json!({
            "id": topic.id,
            "name": topic.name,
            "description": topic.description,
            "last_event_at": ultimo_event
                .iter()
                .find(|(id, _)| *id == topic.id)
                .map(|(_, quando)| quando.clone()),
            "subscribers": subs_json,
        }));
    }

    let agora = Utc::now();
    Ok(json!({
        "hub": {
            "ok": true,
            "version": version,
            "started_at": started,
            "uptime_s": (agora - started).num_seconds().max(0),
            "checked_at": agora,
        },
        "stats": stats,
        "topics": topics_json,
    }))
}

/// Cliente HTTP dos probes: timeout curto e sem seguir redirect (o redirect poderia sair da rede
/// e "provar" um servico que nao e' o subscriber).
pub fn probe_client() -> Result<reqwest::Client> {
    reqwest::Client::builder()
        .timeout(PROBE_TIMEOUT)
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .context("construindo o cliente de probe")
}
