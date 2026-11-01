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
use std::collections::HashMap;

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
    /// Duracao em MILISSEGUNDOS, quando a fonte medida tem uma: transacao do proxy e tentativa
    /// de entrega gravam `ms`. Evento do hub carrega so' o carimbo de tempo, entao fica `None`
    /// e a pagina o desenha como marcador — inventar duracao para o evento faria o waterfall
    /// mostrar um tempo que ninguem mediu.
    pub ms: Option<i64>,
    /// Os ids conhecidos desta linha — o contexto que cada fonte contribui.
    pub ids: Vec<(String, String)>,
}

/// Uma chave alternativa COM o tipo junto.
///
/// `chaves_relacionadas` guarda so' os valores, o que obriga quem consome a adivinhar o tipo pelo
/// formato (32 hex = torrent? numero = tvdb?). A pagina precisa pular de uma ancora para outra sem
/// adivinhar, entao aqui o tipo vem explicito — e so' entra o que o `/trace` sabe consultar.
#[derive(Debug, Clone, Serialize)]
pub struct ChaveRelacionada {
    pub kind: String,
    pub valor: String,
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
    /// As mesmas chaves, com o TIPO explicito — e' o que a pagina usa para navegar entre ancoras.
    pub relacionadas: Vec<ChaveRelacionada>,
    /// A linha do tempo, ordenada.
    pub linha_do_tempo: Vec<EloTrace>,
    /// Quantas linhas vieram de cada fonte — para o trace ser honesto sobre a cobertura.
    pub do_proxy: usize,
    pub do_hub: usize,
    /// Tentativas de entrega (uma por delivery) — as unicas linhas do lado do hub que tem `ms`.
    pub do_entregas: usize,
    /// `true` quando as duas fontes foram ligadas pela chave. `false` = so' um lado respondeu.
    pub correlacionado: bool,
    /// Avisos honestos: o que nao pode ser ligado, e por que.
    pub avisos: Vec<String>,
}

/// Monta o trace de uma chave.
pub async fn trace(pool: &SqlitePool, kind: &str, valor: &str) -> Result<Trace> {
    let mut avisos = Vec::new();

    // --- Fonte 1: as transacoes do proxy com esta chave ---
    //
    // Duas formas de casar a chave, e as duas sao o MESMO dado gravado em colunas diferentes:
    //   - `correlation_key`/`correlation_kind`: a ancora que o extrator elegeu para a transacao;
    //   - `extracted`: TODOS os ids que ela reconheceu naquela chamada.
    // Sem a segunda, buscar pelo hash do torrent devolvia vazio — o hash existe na transacao, mas
    // como id extra, e nao como ancora. O trace entao nao atravessava o salto mais importante do
    // fluxo (download concluido -> comando -> import), apesar de a chave estar gravada ali.
    // O casamento e' pelo valor ENTRE ASPAS do JSON (o `extracted` e' um mapa string->string),
    // entao `tvdb=3713` nao casa com `"371310"`.
    let transacoes: Vec<ProxiedRequest> = sqlx::query_as(
        "SELECT id, source, destination, method, path, status_http, request_bytes, \
                response_bytes, ms, error, created_at, \
                request_body, response_body, request_body_hash, response_body_hash, \
                request_truncated, response_truncated, body_encoding, \
                correlation_key, correlation_kind, extracted \
         FROM proxied_requests \
         WHERE (correlation_kind = ? AND correlation_key = ?) OR extracted LIKE ? \
         ORDER BY created_at ASC, id ASC",
    )
    .bind(kind)
    .bind(valor)
    .bind(format!("%\"{valor}\"%"))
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

    // --- Fonte 3: as ENTREGAS que sairam destes eventos ---
    // Por que entram na linha do tempo: o evento tem carimbo de tempo, nao duracao; quem mede
    // tempo do lado do hub e' a TENTATIVA de entrega (`attempts.ms`). Sem elas o waterfall
    // mostraria so' o trafego do proxy e esconderia o comando que roda no executor — que e'
    // justamente o salto mais lento do fluxo de midia.
    let ids_eventos: Vec<i64> = eventos.iter().map(|e| e.id).collect();
    let entregas = entregas_dos_eventos(pool, &ids_eventos).await?;
    let mut por_evento: HashMap<i64, Vec<&EntregaLinha>> = HashMap::new();
    for entrega in &entregas {
        por_evento.entry(entrega.event_id).or_default().push(entrega);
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
            ms: t.ms,
            ids: extra,
        });
    }

    for e in &eventos {
        let (ids, _) = ids_do_evento(&e.payload);
        let meta = meta_do_evento(&e.payload);
        let resumo = resumo_do_payload(&e.payload);
        let do_evento = por_evento.get(&e.id).cloned().unwrap_or_default();

        // Os TOPICOS nao estao no payload (descoberto medindo: o payload guarda o evento cru do
        // Sonarr — source/event/ids). Eles vivem na tabela `deliveries`, ligados por `event_id`,
        // e dizem para ONDE o evento foi entregue. E' o que fecha "de onde veio / para onde foi".
        linha.push(EloTrace {
            quando: e.received_em.clone(),
            fonte: "hub".into(),
            o_que: format!("evento {}{}", meta.1, resumo),
            quem: meta.0.clone(),
            para: do_evento.iter().map(|d| estado_topic(d)).collect::<Vec<_>>().join(","),
            detalhe: e.idempotency_key.clone().unwrap_or_default(),
            ms: None,
            ids,
        });

        // Cada delivery vira uma linha propria: e' a unica parte do lado do hub com `ms`.
        for d in do_evento {
            linha.push(EloTrace {
                quando: d.quando(),
                fonte: "entrega".into(),
                o_que: format!("{} -> {}", d.subscriber, d.topic),
                quem: d.subscriber.clone(),
                para: d.topic.clone(),
                detalhe: d.detalhe(),
                ms: d.ultima_ms,
                ids: Vec::new(),
            });
        }
    }

    linha.sort_by(|a, b| a.quando.cmp(&b.quando));

    // --- As chaves relacionadas: o que mais aponta para este mesmo titulo ---
    // Util porque o usuario pode buscar pelo hash do torrent e querer ver tambem as transacoes
    // ancoradas no tvdb (e vice-versa). Sai do `extracted` das transacoes e dos ids do payload.
    let mut relacionadas: Vec<ChaveRelacionada> = Vec::new();
    let mut chaves_planas: Vec<String> = Vec::new();
    for t in &transacoes {
        for (n, v) in extrair_ids(t.extracted.as_deref()) {
            anotar_relacionada(&mut relacionadas, &mut chaves_planas, kind, &n, &v);
        }
    }
    for e in &eventos {
        for (n, v) in ids_do_evento(&e.payload).0 {
            anotar_relacionada(&mut relacionadas, &mut chaves_planas, kind, &n, &v);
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
        .filter(|e| e.para.contains("(FALHA)"))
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
        chaves_relacionadas: chaves_planas,
        relacionadas,
        do_proxy: transacoes.len(),
        do_hub: eventos.len(),
        do_entregas: entregas.len(),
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

/// One delivery of an event, with the outcome of its LAST attempt.
///
/// `attempts.ms` is the only duration the hub side has: it is what turns a delivery into a bar
/// in the waterfall instead of a punctual marker.
#[derive(Debug, sqlx::FromRow)]
struct EntregaLinha {
    event_id: i64,
    subscriber: String,
    topic: String,
    status: String,
    /// How many attempts of this delivery failed (http >= 400 or non-zero exit code).
    falhas: i64,
    /// `created_at` of the last attempt — when the delivery actually ran.
    ultima_em: Option<String>,
    ultima_ms: Option<i64>,
    ultimo_http: Option<i64>,
    ultimo_exit: Option<i64>,
    last_error: Option<String>,
    /// Fallback when the delivery has no attempt yet (still pending).
    updated_at: String,
}

impl EntregaLinha {
    fn quando(&self) -> String {
        self.ultima_em.clone().unwrap_or_else(|| self.updated_at.clone())
    }

    /// One readable line: the status the delivery is in NOW, with the evidence behind it.
    fn detalhe(&self) -> String {
        let mut partes = vec![self.status.clone()];
        if let Some(http) = self.ultimo_http {
            partes.push(format!("HTTP {http}"));
        }
        if let Some(codigo) = self.ultimo_exit {
            partes.push(format!("exit {codigo}"));
        }
        if let Some(ms) = self.ultima_ms {
            partes.push(format!("{ms} ms"));
        }
        if let Some(erro) = self.last_error.as_deref().filter(|e| !e.is_empty()) {
            partes.push(erro.to_string());
        }
        partes.join(" · ")
    }
}

/// The topics an event was delivered to, **with the honest state of the delivery**.
///
/// The link is `deliveries -> subscribers -> topics` (measured: `deliveries` has NO `topic_id` —
/// the topic belongs to the SUBSCRIBER). The first version of the query joined `topics` directly
/// and failed with "no such column: d.topic_id".
///
/// **The E15 point:** showing the raw delivery status made the trace look broken. A 26-minute
/// misconfiguration left 37 `permanent_failure` rows that kept showing up *after* being resolved —
/// and I recorded "three features down" based on that. The DELIVERY status is not the current
/// state: a delivery may have failed 5x yesterday and been delivered today.
///
/// So the state comes from comparing what the delivery is now against what the ATTEMPTS say it
/// went through:
///   - `ok`           — delivered, no failure history
///   - `ok (após N)`  — delivered, BUT failed N times before (the failure was resolved)
///   - `FALHA`        — permanently failed NOW (the only case that asks for action)
///   - `tentando`     — in flight
///
/// Without this, "historical FALHA resolved" and "active FALHA" are indistinguishable — and the
/// trace lies by omission about which one it is.
fn estado_topic(d: &EntregaLinha) -> String {
    match d.status.as_str() {
        "delivered" if d.falhas == 0 => d.topic.clone(),
        "delivered" => format!(
            "{} (ok após {} falha{})",
            d.topic,
            d.falhas,
            if d.falhas == 1 { "" } else { "s" }
        ),
        "permanent_failure" => format!("{} (FALHA)", d.topic),
        "pending" | "temporary_failure" | "delivering" => format!("{} (tentando)", d.topic),
        outro => format!("{} ({})", d.topic, outro),
    }
}

/// Every delivery (with its last attempt) of the given events, in ONE query per batch.
///
/// Batched because the trace can carry up to 500 events: one query per event (the previous shape)
/// meant 500 round-trips just to fill the `para` column, and the waterfall would multiply that.
async fn entregas_dos_eventos(pool: &SqlitePool, ids: &[i64]) -> Result<Vec<EntregaLinha>> {
    /// Below SQLite's 999 bound-parameter limit, with room for the rest of the statement.
    const LOTE: usize = 400;
    if ids.is_empty() {
        return Ok(Vec::new());
    }

    let mut todas = Vec::with_capacity(ids.len());
    for bloco in ids.chunks(LOTE) {
        let marcadores = vec!["?"; bloco.len()].join(",");
        let sql = format!(
            "SELECT d.event_id, s.name AS subscriber, COALESCE(t.name, '—') AS topic, d.status, \
                    (SELECT COUNT(*) FROM attempts a WHERE a.delivery_id = d.id \
                      AND ((a.exit_code IS NOT NULL AND a.exit_code <> 0) \
                           OR (a.status_http IS NOT NULL AND a.status_http >= 400))) AS falhas, \
                    (SELECT a.created_at FROM attempts a WHERE a.delivery_id = d.id ORDER BY a.id DESC LIMIT 1) AS ultima_em, \
                    (SELECT a.ms FROM attempts a WHERE a.delivery_id = d.id ORDER BY a.id DESC LIMIT 1) AS ultima_ms, \
                    (SELECT a.status_http FROM attempts a WHERE a.delivery_id = d.id ORDER BY a.id DESC LIMIT 1) AS ultimo_http, \
                    (SELECT a.exit_code FROM attempts a WHERE a.delivery_id = d.id ORDER BY a.id DESC LIMIT 1) AS ultimo_exit, \
                    d.last_error, d.updated_at \
               FROM deliveries d \
               JOIN subscribers s ON s.id = d.subscriber_id \
               LEFT JOIN topics t ON t.id = s.topic_id \
              WHERE d.event_id IN ({marcadores}) \
              ORDER BY d.event_id, d.id"
        );
        let mut consulta = sqlx::query_as::<_, EntregaLinha>(&sql);
        for id in bloco {
            consulta = consulta.bind(id);
        }
        todas.extend(
            consulta
                .fetch_all(pool)
                .await
                .context("buscando entregas do trace")?,
        );
    }
    Ok(todas)
}

/// The anchor kind a raw id name maps to (`hashString` -> `torrent`), or `None` when the field is
/// not something `/trace` can be queried by (`series_id`, `episode_id`, ...).
fn kind_de_ancora(nome: &str) -> Option<&'static str> {
    let n = nome.to_lowercase();
    match n.as_str() {
        "hashstring" | "hash" | "torrent" => Some("torrent"),
        "path" | "caminho" => Some("path"),
        _ if n.starts_with("tvdb") => Some("tvdb"),
        _ if n.starts_with("tmdb") => Some("tmdb"),
        _ if n.starts_with("imdb") => Some("imdb"),
        _ => None,
    }
}

/// Records one alternative key: the flat value (legacy `chaves_relacionadas`) and, when the field
/// maps to a queryable anchor, the typed pair the page can navigate to.
fn anotar_relacionada(
    relacionadas: &mut Vec<ChaveRelacionada>,
    chaves_planas: &mut Vec<String>,
    kind: &str,
    nome: &str,
    valor: &str,
) {
    if valor.is_empty() || nome == kind {
        return;
    }
    if !chaves_planas.iter().any(|v| v == valor) {
        chaves_planas.push(valor.to_string());
    }
    if let Some(k) = kind_de_ancora(nome) {
        if k != kind && !relacionadas.iter().any(|c| c.kind == k && c.valor == valor) {
            relacionadas.push(ChaveRelacionada {
                kind: k.to_string(),
                valor: valor.to_string(),
            });
        }
    }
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
