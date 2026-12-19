//! Dashboard de conexoes do hub: uma pagina unica (`GET /`) alimentada por `GET /status`.
//!
//! O que a pagina mostra: um grafo com o hub no centro, um no' por topic e um no' por subscriber
//! (o ponto de conexao de saida), com o estado do destino **medido** na hora do pedido, nao
//! inferido do historico. Cada pulso animado vale por um event REAL recebido: o `/status` publica
//! o total de events por topic e a pagina anima a diferenca entre dois refreshes. O probe e' feito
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
use serde_json::{json, Map, Value};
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

    // MAX(received_em), nao o ultimo id: o topic publica o mesmo numero (MAX por topic) e as
    // duas pontas tem que concordar mesmo quando um event entra fora de ordem.
    let ultimo_evento: Option<String> =
        sqlx::query_scalar("SELECT MAX(received_em) FROM events")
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

/// `events` total e ultimo event recebido por topic.
///
/// O total importa para a pagina: comparando dois `/status` seguidos ela sabe quantos events
/// entraram desde o ultimo refresh, e cada pulso animado passa a valer por um event REAL
/// recebido (sem numero inventado).
async fn eventos_por_topic(pool: &SqlitePool) -> Result<Vec<(i64, i64, Option<String>)>> {
    let linhas = sqlx::query_as::<_, (i64, i64, Option<String>)>(
        "SELECT topic_id, COUNT(*), MAX(received_em) FROM events GROUP BY topic_id",
    )
    .fetch_all(pool)
    .await
    .context("lendo os events por topic")?;
    Ok(linhas)
}

// ---------------------------------------------------------------------------------------------
// Scheduled activities.
//
// A pure database read: an activity has no network destination of its own (it publishes to a
// topic, and the topic's subscribers are probed in their own section), so this section never
// adds latency to `/status`. `COUNT(*)` of the whole catalogue stays out of the page as well —
// it lists what is about to fire, not everything that exists (`GET /activities` paginates that).
// ---------------------------------------------------------------------------------------------

/// Hard cap of the section: newest slots first, everything beyond that is only in the API.
const ACTIVITIES_LIMIT: i64 = 50;

/// One row of the "Agendamentos" section: when it fires next and how the last slot went.
#[derive(Debug, Serialize)]
pub struct ActivityLine {
    pub slug: String,
    pub name: String,
    pub status: String,
    pub next_run_at: Option<String>,
    pub last_run_at: Option<String>,
    pub runs_count: i64,
    pub max_runs: Option<i64>,
    pub last_run: Option<ActivityLastRun>,
}

/// Outcome of the latest occurrence, already narrowed to what the page prints.
#[derive(Debug, Serialize)]
pub struct ActivityLastRun {
    pub status: String,
    pub started_at: String,
    pub detail: Option<String>,
}

#[derive(Debug, sqlx::FromRow)]
struct ActivitySlot {
    id: i64,
    slug: String,
    name: String,
    status: String,
    next_run_at: Option<String>,
    last_run_at: Option<String>,
    runs_count: i64,
    max_runs: Option<i64>,
}

/// Upcoming slots, soonest first.
///
/// SQLite sorts `NULL` first, so the ordering column is written explicitly as
/// `next_run_at IS NULL` (0 for a real slot, 1 for a paused/finished one) to push the activities
/// that will never fire again to the bottom instead of the top.
async fn upcoming_slots(pool: &SqlitePool) -> Result<Vec<ActivitySlot>> {
    let linhas = sqlx::query_as::<_, ActivitySlot>(
        "SELECT id, slug, name, status, next_run_at, last_run_at, runs_count, max_runs \
           FROM activities \
          ORDER BY (next_run_at IS NULL), next_run_at ASC, id ASC \
          LIMIT ?",
    )
    .bind(ACTIVITIES_LIMIT)
    .fetch_all(pool)
    .await
    .context("lendo os proximos agendamentos")?;
    Ok(linhas)
}

/// Latest run of every activity, keyed by `activity_id`.
///
/// One query for the whole page (same shape as `ultimas_deliveries`): the newest `id` per
/// activity is the run the page shows.
async fn last_runs(pool: &SqlitePool) -> Result<HashMap<i64, ActivityLastRun>> {
    let linhas = sqlx::query_as::<_, (i64, String, String, Option<String>)>(
        "SELECT r.activity_id, r.status, r.started_at, r.detail \
           FROM activity_runs r \
          WHERE r.id IN (SELECT MAX(id) FROM activity_runs GROUP BY activity_id)",
    )
    .fetch_all(pool)
    .await
    .context("lendo a ultima run por activity")?;

    Ok(linhas
        .into_iter()
        .map(|(id, status, started_at, detail)| {
            (id, ActivityLastRun { status, started_at, detail })
        })
        .collect())
}

/// The `activities` key of `/status`.
pub async fn activities(pool: &SqlitePool) -> Result<Vec<ActivityLine>> {
    let slots = upcoming_slots(pool).await?;
    let mut runs = last_runs(pool).await?;

    Ok(slots
        .into_iter()
        .map(|slot| ActivityLine {
            last_run: runs.remove(&slot.id),
            slug: slot.slug,
            name: slot.name,
            status: slot.status,
            next_run_at: slot.next_run_at,
            last_run_at: slot.last_run_at,
            runs_count: slot.runs_count,
            max_runs: slot.max_runs,
        })
        .collect())
}

// ---------------------------------------------------------------------------------------------
// Contagens de runs por status (gate de deploy do hub: leitura exata, sem limite de pagina).
// ---------------------------------------------------------------------------------------------

/// Status reais de `pipeline_runs`: `queued`/`waiting_dependencies`/`waiting_lock` na fila,
/// `running` no claim, `waiting` aguardando aprovacao manual, `succeeded`/`failed`/`interrupted`
/// no fim, `cancelled` por cancelamento.
const PIPELINE_RUN_STATUSES: [&str; 9] = [
    "running",
    "queued",
    "waiting",
    "succeeded",
    "failed",
    "interrupted",
    "waiting_dependencies",
    "waiting_lock",
    "cancelled",
];

/// Status reais de `activity_runs`: `running`, `published`, `error`, `interrupted` (recovery).
const ACTIVITY_RUN_STATUSES: [&str; 4] = ["running", "published", "error", "interrupted"];

/// Contagem exata de runs por status de uma tabela de runs, via `GROUP BY` sobre a tabela
/// inteira — nunca a lista paginada do dashboard (LIMIT 50), que subcontaria `running` num hub
/// cheio. Todo status conhecido entra com 0 quando nao ha' linhas; um status desconhecido que
/// aparecer no banco entra com a contagem dele. `tabela` e' literal interno (so' os dois
/// chamadores em `status`), nunca entrada do usuario.
async fn contagem_runs(pool: &SqlitePool, tabela: &str, conhecidos: &[&str]) -> Result<Value> {
    let linhas: Vec<(String, i64)> = sqlx::query_as(&format!(
        "SELECT status, COUNT(*) FROM {tabela} GROUP BY status"
    ))
    .fetch_all(pool)
    .await
    .context("contando runs por status")?;
    let mut contagens = Map::new();
    for status in conhecidos {
        contagens.insert((*status).to_string(), json!(0));
    }
    for (status, total) in linhas {
        contagens.insert(status, json!(total));
    }
    Ok(Value::Object(contagens))
}

// ---------------------------------------------------------------------------------------------
// Recent anchors (the entry point of the trace waterfall).
// ---------------------------------------------------------------------------------------------

/// How many distinct anchors the picker offers — enough to find the episode you just watched,
/// few enough to stay readable on a phone.
const ANCHORS_LIMIT: i64 = 20;

/// How far back the picker looks. The whole table would be scanned on every `/status`; two days
/// covers "something I just watched" without the cost.
const ANCHORS_DAYS: i64 = 2;

/// One anchor the proxy actually extracted (`correlation_kind` + `correlation_key`).
///
/// Why it lives here: `/status` talks about topics and subscribers, not about titles — the page
/// has no way to know what to anchor a trace on. Rather than asking the operator to type a
/// 40-char torrent hash on a phone, the hub publishes what the extractor REALLY saw.
#[derive(Debug, Serialize)]
pub struct Anchor {
    pub kind: String,
    pub value: String,
    pub requests: i64,
    pub last_seen: String,
}

/// Distinct anchors, most recent first.
async fn anchors(pool: &SqlitePool) -> Result<Vec<Anchor>> {
    let desde = db::formatar(Utc::now() - chrono::Duration::days(ANCHORS_DAYS));
    let linhas = sqlx::query_as::<_, (String, String, i64, String)>(
        "SELECT correlation_kind, correlation_key, COUNT(*), MAX(created_at) \
           FROM (SELECT correlation_kind, correlation_key, created_at \
                   FROM proxied_requests \
                  WHERE created_at >= ? AND correlation_key IS NOT NULL AND correlation_key <> '' \
                  ORDER BY created_at DESC LIMIT 2000) \
          GROUP BY correlation_kind, correlation_key \
          ORDER BY MAX(created_at) DESC \
          LIMIT ?",
    )
    .bind(desde)
    .bind(ANCHORS_LIMIT)
    .fetch_all(pool)
    .await
    .context("lendo as ancoras recentes do proxy")?;

    Ok(linhas
        .into_iter()
        .map(|(kind, value, requests, last_seen)| Anchor {
            kind,
            value,
            requests,
            last_seen,
        })
        .collect())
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
    let por_topic = eventos_por_topic(pool).await?;
    let stats = contadores(pool).await?;
    let agendamentos = activities(pool).await?;
    let ancoras = anchors(pool).await?;
    let contagem_pipelines = contagem_runs(pool, "pipeline_runs", &PIPELINE_RUN_STATUSES).await?;
    let contagem_activity_runs =
        contagem_runs(pool, "activity_runs", &ACTIVITY_RUN_STATUSES).await?;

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

        let entrada = por_topic.iter().find(|(id, ..)| *id == topic.id);

        topics_json.push(json!({
            "id": topic.id,
            "name": topic.name,
            "description": topic.description,
            "events": entrada.map(|(_, total, _)| *total).unwrap_or(0),
            "last_event_at": entrada.and_then(|(_, _, quando)| quando.clone()),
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
        "activities": agendamentos,
        "activity_runs": contagem_activity_runs,
        "pipelines": contagem_pipelines,
        "anchors": ancoras,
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

#[cfg(test)]
mod tests {
    use super::*;
    use sqlx::SqlitePool;

    async fn pool_temporario() -> (SqlitePool, tempfile::TempDir) {
        let dir = tempfile::tempdir().expect("diretorio temporario");
        let pool = db::init(dir.path().join("dashboard-unit.db").to_str().unwrap())
            .await
            .expect("abrindo sqlite temporario");
        (pool, dir)
    }

    /// Inserts an activity straight into the table: the tests own the derived columns
    /// (`next_run_at`, `runs_count`), which the scheduler would compute in production.
    async fn semear(
        pool: &SqlitePool,
        slug: &str,
        name: &str,
        status: &str,
        next_run_at: Option<&str>,
        runs_count: i64,
        max_runs: Option<i64>,
    ) -> i64 {
        sqlx::query_scalar(
            "INSERT INTO activities \
                 (slug, name, topic, schedule_kind, status, next_run_at, runs_count, max_runs, \
                  created_at, updated_at) \
             VALUES (?, ?, 'hub.test', 'interval', ?, ?, ?, ?, \
                     '2026-10-26T12:00:00Z', '2026-10-26T12:00:00Z') \
             RETURNING id",
        )
        .bind(slug)
        .bind(name)
        .bind(status)
        .bind(next_run_at)
        .bind(runs_count)
        .bind(max_runs)
        .fetch_one(pool)
        .await
        .expect("inserindo activity")
    }

    async fn semear_run(pool: &SqlitePool, activity_id: i64, scheduled_for: &str, status: &str, detail: Option<&str>) {
        sqlx::query(
            "INSERT INTO activity_runs (activity_id, scheduled_for, started_at, status, detail) \
             VALUES (?, ?, ?, ?, ?)",
        )
        .bind(activity_id)
        .bind(scheduled_for)
        .bind(scheduled_for)
        .bind(status)
        .bind(detail)
        .execute(pool)
        .await
        .expect("inserindo run");
    }

    #[tokio::test]
    async fn activities_ordena_pelo_proximo_disparo_e_traz_a_ultima_run() {
        let (pool, _dir) = pool_temporario().await;
        let cedo = semear(&pool, "cedo", "Early", "active", Some("2026-10-26T12:30:00Z"), 2, Some(5)).await;
        let tarde = semear(&pool, "tarde", "Late", "active", Some("2026-10-27T09:00:00Z"), 0, None).await;
        let dormindo = semear(&pool, "dormindo", "Sleeping", "paused", None, 1, None).await;

        semear_run(&pool, cedo, "2026-10-26T11:30:00Z", "published", None).await;
        semear_run(&pool, cedo, "2026-10-26T12:00:00Z", "error", Some("HTTP 500")).await;
        semear_run(&pool, dormindo, "2026-10-25T08:00:00Z", "published", None).await;
        let _ = tarde;

        let linhas = activities(&pool).await.expect("activities");
        let slugs: Vec<&str> = linhas.iter().map(|linha| linha.slug.as_str()).collect();
        assert_eq!(
            slugs,
            vec!["cedo", "tarde", "dormindo"],
            "soonest first, a null next_run_at (paused) last"
        );

        assert_eq!(linhas[0].runs_count, 2);
        assert_eq!(linhas[0].max_runs, Some(5));
        assert_eq!(linhas[0].last_run_at, None);
        let ultima = linhas[0].last_run.as_ref().expect("ultima run da activity cedo");
        assert_eq!(ultima.status, "error");
        assert_eq!(ultima.started_at, "2026-10-26T12:00:00Z");
        assert_eq!(ultima.detail.as_deref(), Some("HTTP 500"));

        assert!(linhas[1].last_run.is_none(), "activity sem run nao inventa resultado");
        assert_eq!(linhas[2].status, "paused");
        assert_eq!(
            linhas[2].last_run.as_ref().map(|run| run.status.as_str()),
            Some("published")
        );
    }

    #[tokio::test]
    async fn sem_activity_a_lista_e_vazia() {
        let (pool, _dir) = pool_temporario().await;
        assert!(activities(&pool).await.expect("activities").is_empty());
    }

    #[tokio::test]
    async fn status_publica_a_chave_activities_sem_probe() {
        let (pool, _dir) = pool_temporario().await;
        semear(&pool, "cedo", "Early", "active", Some("2026-10-26T12:30:00Z"), 0, Some(10)).await;

        let cliente = probe_client().expect("cliente de probe");
        let corpo = status(&pool, &cliente, Utc::now(), "test")
            .await
            .expect("corpo do /status");
        let lista = corpo["activities"].as_array().expect("chave activities");
        assert_eq!(lista.len(), 1);
        assert_eq!(lista[0]["slug"], json!("cedo"));
        assert_eq!(lista[0]["next_run_at"], json!("2026-10-26T12:30:00Z"));
        assert_eq!(lista[0]["last_run"], Value::Null);
        assert_eq!(lista[0]["runs_count"], json!(0));
    }
}
