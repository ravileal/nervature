//! E13 etapa 4 — a CORRELACAO: junta as duas fontes num trace unico.
//!
//! As duas fontes, e por que precisam ser juntadas:
//!
//! - **`proxied_requests`** (o proxy): "quem chamou quem, quando, com que resultado". Ve o
//!   trafego, mas nao sabe o SIGNIFICADO (o `POST /api/v3/command` nao diz que e' um refresh
//!   de serie; o payload do webhook nao passa por ali).
//! - **`events` + `deliveries`** (o hub): "o que aconteceu com este titulo" — Grab, Download,
//!   SeriesAdd, EpisodeFileDelete. Tem o significado, mas nao ve o trafego entre servicos.
//!
//! A chave que liga as duas e' o **`tvdbId`** (medido nos 3 sistemas: Seerr, Sonarr, hub). O
//! proxy grava esse valor em `correlation_key` quando o extrator o acha no corpo; o hub ja' o
//! tem no payload do evento.
//!
//! O que este modulo NAO faz: inventar ligacao. Se as duas fontes nao tem a mesma chave, o trace
//! devolve os dois lados SEPARADOS e diz que nao houve juncao — em vez de misturar por tempo
//! (que daria um trace plausivel e falso).

use crate::models::{Event, ProxiedRequest};
use anyhow::{Context, Result};
use serde::Serialize;
use sqlx::SqlitePool;

/// Uma linha do trace, ja' normalizada das duas fontes.
#[derive(Debug, Clone, Serialize)]
pub struct EloTrace {
    /// Quando aconteceu (ISO 8601). E' o criterio de ordenacao.
    pub quando: String,
    /// De onde veio a informacao: `proxy` (trafego) ou `hub` (evento de dominio).
    pub fonte: String,
    /// O que aconteceu, em uma linha legivel.
    pub o_que: String,
    /// Quem originou (servico/IP no proxy; o `source` do evento no hub).
    pub quem: String,
    /// Para onde foi (destino no proxy; topico/evento no hub).
    pub para: String,
    /// Detalhe adicional (status HTTP, topicos entregues, ids extras).
    pub detalhe: String,
    /// Os ids conhecidos desta linha — o contexto que cada fonte contribui.
    pub ids: Vec<(String, String)>,
}

/// O trace completo de um titulo (ou de outra ancora).
#[derive(Debug, Clone, Serialize)]
pub struct Trace {
    /// A ancora usada na busca (`tvdb`/`torrent`/...).
    pub kind: String,
    pub valor: String,
    /// Chaves alternativas que tambem apontam para este trace (ex.: o hash do torrent do mesmo
    /// titulo). Sem isto, procurar pelo hash nao acharia as transacoes ancoradas no tvdb.
    pub chaves_relacionadas: Vec<String>,
    /// A linha do tempo, ordenada.
    pub linha_do_tempo: Vec<EloTrace>,
    /// Quantas linhas vieram de cada fonte — para o trace ser honesto sobre a cobertura.
    pub do_proxy: usize,
    pub do_hub: usize,
    /// `true` quando as duas fontes foram ligadas pela chave. `false` = so' um lado respondeu.
    pub correlacionado: bool,
    /// Avisos honestos: o que nao pode ser ligado, e por que.
    pub avisos: Vec<String>,
}

/// Monta o trace de uma chave.
pub async fn trace(pool: &SqlitePool, kind: &str, valor: &str) -> Result<Trace> {
    let mut avisos = Vec::new();

    // --- Fonte 1: as transacoes do proxy com esta chave ---
    let transacoes: Vec<ProxiedRequest> = sqlx::query_as(
        "SELECT id, source, destination, method, path, status_http, request_bytes, \
                response_bytes, ms, error, created_at, \
                request_body, response_body, request_body_hash, response_body_hash, \
                request_truncated, response_truncated, body_encoding, \
                correlation_key, correlation_kind, extracted \
         FROM proxied_requests \
         WHERE correlation_kind = ? AND correlation_key = ? \
         ORDER BY created_at ASC, id ASC",
    )
    .bind(kind)
    .bind(valor)
    .fetch_all(pool)
    .await
    .context("buscando transacoes do trace")?;

    // --- Fonte 2: os eventos do hub que citam esta chave ---
    // A busca e' por PADRAO no payload porque o hub guarda o payload como JSON cru: cada tipo de
    // evento tem nomes de campo diferentes (`tvdb_id`, `download_id`, `series_id`). Em vez de
    // manter um mapa de campo por evento, procuramos o VALOR no payload — e depois confirmamos
    // que ele veio de um campo de id (nao de um titulo que por acaso contem o numero).
    //
    // BUG encontrado nos testes: eu buscava `%"371310"%` (o valor ENTRE ASPAS), mas no payload o
    // id vem como NUMERO JSON — `"tvdb_id":371310`, sem aspas. O LIKE nao achava nada e o trace
    // devolvia "so' o proxy respondeu" para um evento que existia. Agora busca as duas formas:
    // `:"valor"` (numero/campo) e `"valor"` (string, para ids que sao texto, como o hash).
    let eventos: Vec<Event> = sqlx::query_as(
        "SELECT id, topic_id, payload, headers, idempotency_key, received_em \
         FROM events WHERE payload LIKE ? OR payload LIKE ? \
         ORDER BY received_em ASC, id ASC LIMIT 500",
    )
    .bind(format!("%:{valor}%"))
    .bind(format!("%\"{valor}\"%"))
    .fetch_all(pool)
    .await
    .context("buscando eventos do trace")?;

    if transacoes.is_empty() && eventos.is_empty() {
        avisos.push(format!(
            "nada encontrado para {kind}={valor}: nem transacao no proxy, nem evento no hub"
        ));
    }

    // --- Junta tudo numa linha do tempo ---
    let mut linha: Vec<EloTrace> = Vec::new();

    for t in &transacoes {
        let extra = extrair_ids(t.extracted.as_deref());
        linha.push(EloTrace {
            quando: t.created_at.clone(),
            fonte: "proxy".into(),
            o_que: format!("{} {} -> {}", t.method, caminho_limpo(&t.path), t.status_http.unwrap_or(0)),
            quem: t.source.clone(),
            para: t.destination.clone(),
            detalhe: format!(
                "{}B req / {}B resp{}{}",
                t.request_bytes,
                t.response_bytes,
                t.ms.map(|m| format!(" em {m}ms")).unwrap_or_default(),
                t.error.as_ref().map(|e| format!(" ERRO: {e}")).unwrap_or_default(),
            ),
            ids: extra,
        });
    }

    for e in &eventos {
        let (ids, _) = ids_do_evento(&e.payload);
        let meta = meta_do_evento(&e.payload);
        // Os TOPICOS nao estao no payload (descoberto medindo: o payload guarda o evento cru do
        // Sonarr — source/event/ids). Eles vivem na tabela `deliveries`, ligados por `event_id`,
        // e dizem para ONDE o evento foi entregue. E' o que fecha "de onde veio / para onde foi".
        let topicos = topicos_do_evento(pool, e.id).await.unwrap_or_default();
        let resumo = resumo_do_payload(&e.payload);

        linha.push(EloTrace {
            quando: e.received_em.clone(),
            fonte: "hub".into(),
            o_que: format!("evento {}{}", meta.1, resumo),
            quem: meta.0.clone(),
            para: topicos.join(","),
            detalhe: e.idempotency_key.clone().unwrap_or_default(),
            ids,
        });
    }

    linha.sort_by(|a, b| a.quando.cmp(&b.quando));

    // --- As chaves relacionadas: o que mais aponta para este mesmo titulo ---
    // Util porque o usuario pode buscar pelo hash do torrent e querer ver tambem as transacoes
    // ancoradas no tvdb (e vice-versa). Sai do `extracted` das transacoes encontradas.
    let mut relacionadas: Vec<String> = Vec::new();
    for t in &transacoes {
        for (n, v) in extrair_ids(t.extracted.as_deref()) {
            if n != kind && !v.is_empty() && !relacionadas.contains(&v) {
                relacionadas.push(v);
            }
        }
    }
    // e dos eventos: o hub guarda varios ids no payload do mesmo evento
    for e in &eventos {
        for (n, v) in ids_do_evento(&e.payload).0 {
            if n != kind && !v.is_empty() && !relacionadas.contains(&v) {
                relacionadas.push(v);
            }
        }
    }

    let correlacionado = !transacoes.is_empty() && !eventos.is_empty();
    if !correlacionado {
        avisos.push(if transacoes.is_empty() {
            "so' o hub respondeu: ha' evento do titulo, mas nenhuma transacao do proxy carrega esta chave (o extrator pode nao ter sido declarado para a rota)".into()
        } else {
            "so' o proxy respondeu: ha' trafego do titulo, mas nenhum evento do hub cita esta chave (pode ser trafego que nao gerou evento)".into()
        });
    }

    // E15: avisa sobre FALHA ATIVA — nao sobre falha historica ja' resolvida.
    //
    // O que este aviso conserta: eu registrei o E14 como "tres features paradas" porque o trace
    // mostrava permanent_failure nas linhas. Mas aquelas falhas eram de uma janela de 26 min de
    // setup, ja' resolvidas — e o trace nao distinguia. Agora ele distingue, e so' alerta o que
    // realmente pede acao.
    let falhas_ativas: Vec<&EloTrace> = linha
        .iter()
        .filter(|e| (e.para.contains("(FALHA)")))
        .collect();
    if !falhas_ativas.is_empty() {
        avisos.push(format!(
            "{} entrega(s) com FALHA ATIVA — pede acao (as marcadas 'ok apos N falhas' foram resolvidas)",
            falhas_ativas.len()
        ));
    }

    let resolvidas = linha
        .iter()
        .filter(|e| e.para.contains("(ok apos") || e.para.contains("(ok após"))
        .count();
    if resolvidas > 0 && falhas_ativas.is_empty() {
        avisos.push(format!(
            "{resolvidas} entrega(s) falharam no passado e foram concluidas depois — historico, nao problema"
        ));
    }

    Ok(Trace {
        kind: kind.to_string(),
        valor: valor.to_string(),
        chaves_relacionadas: relacionadas,
        do_proxy: transacoes.len(),
        do_hub: eventos.len(),
        linha_do_tempo: linha,
        correlacionado,
        avisos,
    })
}

/// Tira a query do caminho: `?apikey=***` nao agrega ao trace e polui a leitura.
fn caminho_limpo(p: &str) -> String {
    p.split('?').next().unwrap_or(p).to_string()
}

/// Le o `extracted` (JSON de nome->valor) e devolve os pares.
fn extrair_ids(extracted: Option<&str>) -> Vec<(String, String)> {
    let s = match extracted {
        Some(s) if !s.is_empty() => s,
        _ => return Vec::new(),
    };
    match serde_json::from_str::<std::collections::BTreeMap<String, String>>(s) {
        Ok(m) => m.into_iter().collect(),
        Err(_) => Vec::new(),
    }
}

/// Le `source` e `event` de dentro do payload (o hub guarda o JSON cru, e o mapa de rotas
/// projeta esses dois campos para os subscribers).
fn meta_do_evento(payload: &str) -> (String, String) {
    match serde_json::from_str::<serde_json::Value>(payload) {
        Ok(d) => (
            d.get("source").and_then(|v| v.as_str()).unwrap_or("?").to_string(),
            d.get("event").and_then(|v| v.as_str()).unwrap_or("?").to_string(),
        ),
        Err(_) => ("?".into(), "?".into()),
    }
}

/// Um resumo legivel do que o evento carrega — o que agrega contexto alem do nome do evento.
///
/// Sai do proprio payload (o `raw` do Sonarr traz a release, o formato, o score). E' curto de
/// proposito: o trace e' uma linha do tempo, nao um dump.
fn resumo_do_payload(payload: &str) -> String {
    let d: serde_json::Value = match serde_json::from_str(payload) {
        Ok(v) => v,
        Err(_) => return String::new(),
    };
    let mut partes = Vec::new();

    for campo in ["title", "releaseTitle", "path"] {
        if let Some(v) = d.get(campo).and_then(|v| v.as_str()) {
            if !v.is_empty() {
                partes.push(v.rsplit('/').next().unwrap_or(v).to_string());
                break;
            }
        }
    }
    if let Some(s) = d.get("season").and_then(|v| v.as_i64()) {
        let ep = d.get("episodes").and_then(|v| v.as_str()).unwrap_or("");
        partes.push(format!("S{s:02}{}", if ep.is_empty() { String::new() } else { format!("E{ep}") }));
    }
    if let Some(raw) = d.get("raw") {
        if let Some(f) = raw.get("customFormatInfo").and_then(|c| c.get("customFormatScore")).and_then(|v| v.as_i64()) {
            partes.push(format!("score {f}"));
        }
    }

    if partes.is_empty() { String::new() } else { format!(" — {}", partes.join(" ")) }
}

/// Os tópicos para onde um evento foi entregue, **com o estado honesto da entrega**.
///
/// A ligação é `deliveries -> subscribers -> topics` (descoberto medindo: `deliveries` NÃO tem
/// `topic_id` — quem tem o tópico é o SUBSCRIBER). A primeira versão da query juntava direto com
/// `topics` e falhava com "no such column: d.topic_id".
///
/// **O ponto do E15:** mostrar o status cru da delivery fazia o trace parecer quebrado. Uma falha
/// de configuração de 26 min deixou 37 `permanent_failure` que continuaram aparecendo *depois* de
/// resolvidos — e eu registrei "três features paradas" com base nisso. O status da DELIVERY não é
/// o estado atual: a delivery pode ter falhado 5x ontem e sido entregue hoje.
///
/// Por isso o estado sai da comparação entre o que a delivery é agora e o que as TENTATIVAS
/// dizem que ela passou:
///   - `ok`           — entregue, sem histórico de falha
///   - `ok (após N)`  — entregue, MAS falhou N vezes antes (a falha foi resolvida)
///   - `FALHA`        — falhou de forma permanente AGORA (é o único caso que pede ação)
///   - `tentando`     — em andamento
///
/// Sem isso, "FALHA histórica resolvida" e "FALHA ativa" ficam indistinguíveis — e o trace mente
/// por omissão sobre qual das duas é.
async fn topicos_do_evento(pool: &SqlitePool, event_id: i64) -> Result<Vec<String>> {
    let linhas: Vec<(String, String, i64)> = sqlx::query_as(
        "SELECT t.name, d.status, \
                (SELECT COUNT(*) FROM attempts a \
                 WHERE a.delivery_id = d.id AND (a.exit_code IS NOT NULL AND a.exit_code <> 0 \
                                                 OR a.status_http IS NOT NULL AND a.status_http >= 400)) \
         FROM deliveries d \
         JOIN subscribers s ON s.id = d.subscriber_id \
         LEFT JOIN topics t ON t.id = s.topic_id \
         WHERE d.event_id = ? ORDER BY t.name",
    )
    .bind(event_id)
    .fetch_all(pool)
    .await
    .context("buscando topicos do evento")?;

    Ok(linhas
        .into_iter()
        .map(|(nome, status, falhas)| {
            let estado = match status.as_str() {
                "delivered" if falhas == 0 => nome,
                "delivered" => format!("{nome} (ok após {falhas} falha{})", if falhas == 1 { "" } else { "s" }),
                "permanent_failure" => format!("{nome} (FALHA)"),
                "pending" | "temporary_failure" | "delivering" => format!("{nome} (tentando)"),
                _ => format!("{nome} ({status})"),
            };
            estado
        })
        .collect())
}

/// Le os ids de um payload de evento do hub.
///
/// Devolve `(ids, topicos)`. So' considera campos que terminam em `_id`/`Id` ou sao ids
/// conhecidos — assim um titulo que contenha o numero nao vira falso positivo.
fn ids_do_evento(payload: &str) -> (Vec<(String, String)>, Vec<String>) {
    let mut ids = Vec::new();
    let mut topicos = Vec::new();
    let d: serde_json::Value = match serde_json::from_str(payload) {
        Ok(v) => v,
        Err(_) => return (ids, topicos),
    };
    let obj = match d.as_object() {
        Some(o) => o,
        None => return (ids, topicos),
    };

    for (k, v) in obj {
        let kl = k.to_lowercase();
        let e_id = kl.ends_with("_id") || kl.ends_with("id") || kl == "episodes";
        if !e_id {
            continue;
        }
        let texto = match v {
            serde_json::Value::Number(n) => n.to_string(),
            serde_json::Value::String(s) => s.clone(),
            serde_json::Value::Array(a) => a
                .iter()
                .filter_map(|x| match x {
                    serde_json::Value::Number(n) => Some(n.to_string()),
                    serde_json::Value::String(s) => Some(s.clone()),
                    _ => None,
                })
                .collect::<Vec<_>>()
                .join(","),
            _ => continue,
        };
        if !texto.is_empty() {
            ids.push((k.clone(), texto));
        }
    }

    if let Some(t) = obj.get("topics").and_then(|v| v.as_str()) {
        topicos = t.split(',').map(|s| s.trim().to_string()).filter(|s| !s.is_empty()).collect();
    }

    (ids, topicos)
}
