//! E4 — proxy transparente: o servidor que intercepta e encaminha, registrando METADADOS.
//!
//! Escopo (decisao do usuario): **tudo que nao sai da rede**, menos o `bypass` declarado na
//! config. Log = metadados (sem corpo). Sempre ligado. Tabela de rotas em arquivo proprio.
//!
//! Como a interceptacao e' transparente: o cliente continua pedindo o MESMO host de sempre
//! (ex.: `sonarr:8989`), e o registro de rede do Docker aponta esse nome para o proxy. O
//! proxy le o `Host` original, consulta o `destinations` da config para achar o alvo real,
//! encaminha, e grava a transacao. **Nenhum container cliente e' editado.**
//!
//! O que se grava por transacao: `source` (quem pediu), `destination` (para onde FOI de
//! verdade), metodo, caminho, status, bytes de request/response, ms e erro de conexao.
//! Corpo NUNCA — nem de request nem de response.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

use axum::body::{to_bytes, Body};
use axum::extract::{ConnectInfo, State};
use axum::http::{HeaderMap, Request, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Router;
use sqlx::SqlitePool;
use std::net::SocketAddr;
use tracing::{warn, Instrument};

use crate::db;
use crate::proxy::ProxyConfig;

/// Teto do corpo que aceitamos bufferizar. Acima disso devolvemos 413 em vez de estourar
/// memoria: o proxy e' de **metadados** — nao e' caminho para trafego pesado (midia).
const MAX_BODY: usize = 8 * 1024 * 1024;

/// Copia os headers do cliente para o request outbound. `propagar` indica que o POC OTel
/// vai injetar o contexto: nesse caso os headers W3C recebidos não podem ser copiados.
fn repassar_headers(
    headers: &HeaderMap,
    mut pedido: reqwest::RequestBuilder,
    origem: &str,
    esquema: &str,
    propagar: bool,
) -> reqwest::RequestBuilder {
    for (nome, valor) in headers.iter() {
        let n = nome.as_str().to_lowercase();
        if matches!(
            n.as_str(),
            "host" | "connection" | "content-length" | "transfer-encoding"
        ) {
            continue;
        }
        // Com o POC ligado o proxy é a borda de trace: copiar o W3C recebido e depois
        // injetar o contexto gerado aqui deixaria DOIS traceparent; o mock leria o primeiro.
        if propagar && matches!(n.as_str(), "traceparent" | "tracestate") {
            continue;
        }
        if let Ok(v) = valor.to_str() {
            pedido = pedido.header(nome.as_str(), v);
        }
    }
    pedido = pedido.header("X-Forwarded-For", origem);
    pedido = pedido.header("X-Forwarded-Proto", esquema);
    pedido
}

#[derive(Clone)]
pub struct ProxyState {
    pub pool: SqlitePool,
    pub config: Arc<ProxyConfig>,
    pub client: reqwest::Client,
}

impl ProxyState {
    pub fn novo(pool: SqlitePool, config: ProxyConfig) -> Self {
        // Redirect: o proxy nao segue sozinho. Se o destino responde 3xx, o cliente decide —
        // seguir aqui trocaria o alvo do log (e o `Location` e' do cliente, nao nosso).
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(std::time::Duration::from_secs(60))
            .build()
            .expect("cliente HTTP do proxy");

        Self {
            pool,
            config: Arc::new(config),
            client,
        }
    }
}

pub fn router(state: ProxyState) -> Router {
    Router::new().fallback(encaminhar).with_state(state)
}

/// Toda e qualquer request cai aqui (fallback): e' o que a torna "transparente".
async fn encaminhar(
    State(state): State<ProxyState>,
    ConnectInfo(remoto): ConnectInfo<SocketAddr>,
    req: Request<Body>,
) -> Response {
    let inicio = Instant::now();
    let (partes, corpo) = req.into_parts();

    let metodo = partes.method.clone();
    let caminho = partes
        .uri
        .path_and_query()
        .map(|pq| pq.as_str().to_string())
        .unwrap_or_else(|| "/".into());
    // O que PERSISTIMOS e' mascarado; o que ENCAMINHAMOS e' o original (o destino precisa da
    // credencial real para autenticar). A separacao e' proposital e e' o ponto todo.
    let caminho_log = mascarar_sensiveis(&caminho);

    // O alvo NAO pode vir do `ConnectInfo`: ali a porta e' a do CLIENTE (efemera, tipo 57942),
    // nao a porta do nosso socket. Descoberto instrumentando o E2E.
    // O que temos de confiavel: o `Host` (que traz `bus:9090` ou `vpn:9091`) e o mapa da config.
    let host_recebido = header_host(&partes.headers).unwrap_or_default();
    let origem = format!("{}", remoto.ip());

    // Resolucao do alvo, em ordem:
    //   1. a porta declarada no proprio `Host` (ex.: `bus:9090` -> a 9090 significa `vpn`)
    //   2. o nome do `Host` (modo transparente por alias: `sonarr:8989` -> `sonarr-real:8989`)
    let porta_no_host = host_recebido
        .rsplit(':')
        .next()
        .and_then(|p| p.parse::<u16>().ok());

    let mut host = match porta_no_host.and_then(|p| state.config.destino_por_porta(p)) {
        Some(alvo) => alvo,
        None => host_recebido.clone(),
    };

    // Se o que sobrou e' o proprio proxy (e o Host nao trouxe porta util), tenta pela
    // `listen_port` — o caso de o cliente ter usado o nome do proxy sem porta.
    if state.config.e_proprio(&host) {
        if let Some(alvo) = state.config.destino_por_porta(state.config.listen_port) {
            host = alvo;
        }
    }

    // A regra do escopo, em codigo: intercepta tudo que nao sai da rede (menos o bypass).
    // Avaliada sobre o DESTINO RESOLVIDO — nao sobre o nome que o cliente usou.
    if host.is_empty() || !state.config.deve_interceptar(&host) {
        warn!(
            host_recebido = %host_recebido,
            alvo_resolvido = %host,
            portas_conhecidas = ?state.config.ports.keys().collect::<Vec<_>>(),
            "proxy: fora do escopo (bypass) — nao interceptado"
        );
        return (StatusCode::BAD_GATEWAY, "proxy: destino fora do escopo").into_response();
    }

    // O alvo REAL (host:porta) vai para a URL e para o log. As REGRAS (`capture_body`,
    // `extract_fields`) sao declaradas pelo NOME LOGICO do destino — a chave de `destinations` —,
    // nao pelo endereco resolvido. Passar o `destino` resolvido para elas fazia a regra declarada
    // como "sonarr" nunca casar quando `destinations` mapeia "sonarr" -> "sonarr-real:8989":
    // extracao vazia e captura silenciosamente desligada, sem erro nenhum no boot.
    let destino = state.config.destino_real(&host);
    let destino_logico = host.clone();
    let esquema = if partes.uri.scheme_str() == Some("https") {
        "https"
    } else {
        "http"
    };
    let url = format!("{esquema}://{destino}{caminho}");

    let corpo = match to_bytes(corpo, MAX_BODY).await {
        Ok(b) => b,
        Err(_) => {
            registrar_log(
                &state, &origem, &destino, metodo.as_str(), &caminho_log, None, 0, 0,
                Some(inicio.elapsed().as_millis() as i64), Some("corpo acima do limite (413)"),
                CapturaCorpo::default(),
                None,
            );
            return (StatusCode::PAYLOAD_TOO_LARGE, "corpo acima do limite do proxy").into_response();
        }
    };
    let request_bytes = corpo.len() as i64;

    // E13 etapa 2: a captura do REQUEST precisa ser feita AQUI, antes do corpo ser movido para
    // o `pedido.body(corpo)` (o `Bytes` nao e' `Copy`). Custa um clone do recorte de 4 KB — e so'
    // quando a rota esta' declarada em `capture_body`.
    let (cap_req, cap_resp) = state.config.captura_corpo(&destino_logico, &caminho);
    let captura_request = cap_req.then(|| state.config.preparar_corpo(&corpo));
    let pedido = state.client.request(
        reqwest::Method::from_bytes(metodo.as_str().as_bytes()).unwrap_or(reqwest::Method::GET),
        &url,
    );

    let mut pedido = repassar_headers(
        &partes.headers,
        pedido,
        &origem,
        esquema,
        crate::otel::enabled(),
    );

    // POC OTel: span client cobre o request externo e injeta o contexto no outbound.
    // Sem opt-in o span é `none()` e o propagator global é noop — nenhum header muda.
    let client_span = crate::otel::proxy_client_span();
    if client_span.is_some() {
        let _entered = client_span.as_ref().expect("span do proxy").enter();
        let mut injected: HashMap<String, String> = HashMap::new();
        crate::otel::inject_current(&mut injected);
        for (nome, valor) in injected {
            pedido = pedido.header(&nome, valor);
        }
    }
    let client_span = client_span.unwrap_or_else(tracing::Span::none);

    let resposta = match pedido.body(corpo).send().instrument(client_span).await {
        Ok(r) => r,
        Err(e) => {
            let ms = inicio.elapsed().as_millis() as i64;
            warn!(alvo = %destino, erro = %e, "proxy: falha ao alcancar o destino");
            registrar_log(
                &state, &origem, &destino, metodo.as_str(), &caminho_log, None,
                request_bytes, 0, Some(ms), Some(&e.to_string()),
                CapturaCorpo::default(),
                None,
            );
            return (StatusCode::BAD_GATEWAY, "proxy: destino inalcancavel").into_response();
        }
    };

    let status = resposta.status().as_u16() as i64;
    let headers_resp = resposta.headers().clone();

    // O corpo da RESPOSTA e' lido para contar bytes e repassado. A partir do E13 etapa 2 ele
    // TAMBEM pode ser persistido — mas so' se a rota estiver declarada em `capture_body` (e o
    // `response: true`), sempre com teto e sempre com o hash do corpo completo.
    let bytes_resp = match resposta.bytes().await {
        Ok(b) => b,
        Err(e) => {
            registrar_log(
                &state, &origem, &destino, metodo.as_str(), &caminho_log, Some(status),
                request_bytes, 0, Some(inicio.elapsed().as_millis() as i64), Some(&e.to_string()),
                CapturaCorpo::default(),
                None,
            );
            return (StatusCode::BAD_GATEWAY, "proxy: erro lendo a resposta").into_response();
        }
    };
    let response_bytes = bytes_resp.len() as i64;

    // E13 etapa 3: EXTRAIR antes de truncar. O extrator ve' o corpo COMPLETO (onde o `tvdbId`
    // esta' no offset 4134); o que se guarda e' o recorte. Se a extracao viesse depois do
    // `preparar_corpo`, o campo que ancora o trace seria perdido pelo teto de 4 KB.
    let extraido = state
        .config
        .extrair_corpo(&destino_logico, &caminho, &String::from_utf8_lossy(&bytes_resp));

    // E13 etapa 2: a captura do request ja' foi montada acima (antes do corpo ser movido).
    let captura = CapturaCorpo {
        request: captura_request,
        response: cap_resp.then(|| state.config.preparar_corpo(&bytes_resp)),
    };

    let ms = inicio.elapsed().as_millis() as i64;

    registrar_log(
        &state, &origem, &destino, metodo.as_str(), &caminho_log, Some(status),
        request_bytes, response_bytes, Some(ms), None,
        captura,
        extraido,
    );

    let mut saida = Response::builder()
        .status(StatusCode::from_u16(status as u16).unwrap_or(StatusCode::OK));
    for (nome, valor) in headers_resp.iter() {
        let n = nome.as_str().to_lowercase();
        // Filtra pelo nome normalizado (case-insensitive, correto), mas REPASSA o nome
        // ORIGINAL. Bug encontrado no E2E: eu mandava o nome em minusculas, e o handshake do
        // Transmission no Sonarr faz match EXATO de `X-Transmission-Session-Id` — com o header
        // em minusculas ele nao reconhecia a sessao e o download client nao conectava.
        // HTTP/1.1 diz que o nome e' case-insensitive, mas cliente real nao perdoa.
        if matches!(n.as_str(), "connection" | "content-length" | "transfer-encoding") {
            continue;
        }
        saida = saida.header(nome.as_str(), valor);
    }
    saida.body(Body::from(bytes_resp)).unwrap_or_else(|_| {
        (StatusCode::INTERNAL_SERVER_ERROR, "proxy: erro montando a resposta").into_response()
    })
}

fn header_host(headers: &HeaderMap) -> Option<String> {
    headers
        .get(axum::http::header::HOST)
        .and_then(|v| v.to_str().ok())
        .map(|s| s.to_string())
}

/// Mascara valores sensiveis na query string antes de gravar.
///
/// Motivo (achado ao ligar o fluxo real): a decisao do usuario foi "metadados, nao corpo" —
/// mas METADADO inclui o PATH, e o Seerr chama o Sonarr com `?apikey=<chave>` na URL. Sem isto,
/// 15 de 20 transacoes ficavam com a chave da API em texto claro no SQLite. Ou seja: a decisao
/// "nao guardar corpo" NAO protege sozinha, porque a credencial esta' no caminho.
///
/// Mascara o VALOR e preserva a chave (saber que houve `apikey` e' util; saber qual e' e' risco).
fn mascarar_sensiveis(caminho: &str) -> String {
    const SENSIVEIS: &[&str] = &[
        "apikey", "api_key", "token", "access_token", "password", "passwd",
        "secret", "auth", "session", "sig", "signature",
    ];

    let (base, query) = match caminho.split_once('?') {
        Some((b, q)) => (b, Some(q)),
        None => (caminho, None),
    };
    let Some(query) = query else {
        return caminho.to_string();
    };

    let partes: Vec<String> = query
        .split('&')
        .map(|par| {
            let (chave, valor) = match par.split_once('=') {
                Some((c, v)) => (c, Some(v)),
                None => (par, None),
            };
            let chave_lower = chave.to_lowercase();
            if valor.is_some() && SENSIVEIS.iter().any(|s| chave_lower == *s || chave_lower.contains(s)) {
                format!("{chave}=***")
            } else {
                par.to_string()
            }
        })
        .collect();

    format!("{base}?{}", partes.join("&"))
}

/// A escrita do log e' o ponto que NAO pode derrubar o encaminhamento: se o SQLite falhar,
/// a transacao ja' aconteceu — o erro fica no log do processo, nao na resposta ao cliente.
/// E13 etapa 2 — o corpo capturado de uma transacao (ja' truncado e com hash).
///
/// Cada campo e' `Option<(texto, hash_do_completo, truncado, encoding)>`:
/// `None` = a rota nao estava declarada em `capture_body` (o padrao).
#[derive(Debug, Clone, Default)]
pub struct CapturaCorpo {
    pub request: Option<(String, String, bool, String)>,
    pub response: Option<(String, String, bool, String)>,
}

// One parameter per column/field mirrored from the DB row; a struct here would only add noise.
#[allow(clippy::too_many_arguments)]
fn registrar_log(
    state: &ProxyState,
    origem: &str,
    destino: &str,
    metodo: &str,
    caminho: &str,
    status: Option<i64>,
    request_bytes: i64,
    response_bytes: i64,
    ms: Option<i64>,
    erro: Option<&str>,
    captura: CapturaCorpo,
    extraido: Option<crate::extract::Extraido>,
) {
    // E13 etapa 1: a decisao de REGISTRAR e' tomada AQUI, num lugar so' — vale para as 4
    // chamadas, e a request ja' foi encaminhada antes disto (o fluxo nunca depende do log).
    //
    // E13 etapa 3 — CONFLITO RESOLVIDO: antes, o `ignore_paths` fazia `return` e levava a
    // EXTRACAO junto, entao uma rota ignorada nunca extraia — mesmo com `extract_fields`
    // declarado. Isso tornava inuteis as duas declaracoes na rota que mais precisa delas
    // (`/transmission/rpc`: volumosa e com credencial, mas dona do `hashString`).
    //
    // Agora sao coisas separadas: `ignore_paths` controla o CORPO/linha; a extracao e'
    // independente. Extrair o que INTERESSA de uma rota que nao se quer guardar e' exatamente o
    // ponto — o valor e' pequeno (40 chars de hash), o corpo e' que e' grande.
    //
    // Quando a rota e' ignorada MAS tem valor extraido, a linha AINDA e' gravada — porem magra:
    // sem corpo, sem a rota no `path` normal (marcada como `extraido:` para nao poluir a leitura
    // de quem procura trafego). E' o preco de nao perder a correlacao.
    let registra = state.config.deve_registrar(destino, caminho);
    if !registra && extraido.is_none() {
        return;
    }
    let so_extracao = !registra;

    let pool = state.pool.clone();
    let (o, d, m) = (
        origem.to_string(),
        destino.to_string(),
        metodo.to_string(),
    );
    // A rota ignorada nao polui o campo `path` do log: fica marcada, com o valor extraido.
    let c = if so_extracao {
        format!("extraido:{caminho}")
    } else {
        caminho.to_string()
    };
    let erro = erro.map(|s| s.to_string());

    tokio::spawn(async move {
        if let Err(e) = db::registrar_proxied(
            &pool, &o, &d, &m, &c, status, request_bytes, response_bytes, ms, erro.as_deref(),
            &captura, extraido.as_ref(),
        )
        .await
        {
            warn!(erro = %e, "proxy: falha ao registrar a transacao (encaminhamento nao afetado)");
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::HeaderValue;
    use std::sync::Mutex;

    const INBOUND_TRACEPARENT: &str = "00-11111111111111111111111111111111-2222222222222222-01";

    fn inbound_headers() -> HeaderMap {
        let mut headers = HeaderMap::new();
        headers.insert("traceparent", HeaderValue::from_static(INBOUND_TRACEPARENT));
        headers.insert("tracestate", HeaderValue::from_static("vendor=abc"));
        headers.insert("x-custom", HeaderValue::from_static("ok"));
        headers
    }

    fn builder() -> reqwest::RequestBuilder {
        reqwest::Client::new().get("http://127.0.0.1:1/")
    }

    #[test]
    fn inbound_trace_headers_are_dropped_when_poc_propagates() {
        let pedido = repassar_headers(&inbound_headers(), builder(), "10.0.0.1", "http", true)
            .build()
            .expect("request build");
        let headers = pedido.headers();
        assert_eq!(
            headers.get_all("traceparent").iter().count(),
            0,
            "o traceparent inbound não pode sobreviver ao repasse: {headers:?}"
        );
        assert_eq!(headers.get_all("tracestate").iter().count(), 0);
        assert_eq!(headers.get("x-custom").and_then(|v| v.to_str().ok()), Some("ok"));
        assert_eq!(headers.get("x-forwarded-for").and_then(|v| v.to_str().ok()), Some("10.0.0.1"));
    }

    #[test]
    fn inbound_trace_headers_are_kept_when_poc_is_off() {
        let pedido = repassar_headers(&inbound_headers(), builder(), "10.0.0.1", "http", false)
            .build()
            .expect("request build");
        let headers = pedido.headers();
        assert_eq!(
            headers.get("traceparent").and_then(|v| v.to_str().ok()),
            Some(INBOUND_TRACEPARENT)
        );
        assert_eq!(
            headers.get("tracestate").and_then(|v| v.to_str().ok()),
            Some("vendor=abc")
        );
    }

    #[test]
    fn strip_plus_inject_leaves_exactly_one_traceparent() {
        static POC_LOCK: Mutex<()> = Mutex::new(());
        let _lock = POC_LOCK
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());

        let runtime = tokio::runtime::Runtime::new().expect("runtime para o exporter SQLite");
        let _runtime = runtime.enter();
        std::env::set_var("NERVATURE_OTEL_POC", "1");
        let guard = crate::otel::configure(true, None, 1.0)
            .expect("configure do POC")
            .expect("guard do POC");
        std::env::remove_var("NERVATURE_OTEL_POC");
        // Writer escalado antes do shutdown incondicional do provider.
        runtime.block_on(async { tokio::task::yield_now().await });

        let span = tracing::info_span!("nervature.proxy.client");
        let entered = span.enter();
        let mut injected: HashMap<String, String> = HashMap::new();
        crate::otel::inject_current(&mut injected);
        drop(entered);
        assert!(
            injected.contains_key("traceparent"),
            "inject não gerou traceparent"
        );

        let mut pedido = repassar_headers(&inbound_headers(), builder(), "10.0.0.1", "http", true);
        for (nome, valor) in injected {
            pedido = pedido.header(nome, valor);
        }
        let pedido = pedido.build().expect("request build");
        let headers = pedido.headers();
        let traceparents: Vec<&str> = headers
            .get_all("traceparent")
            .iter()
            .filter_map(|value| value.to_str().ok())
            .collect();
        assert_eq!(
            traceparents.len(),
            1,
            "strip + inject devem deixar UM traceparent: {headers:?}"
        );
        assert_ne!(
            traceparents[0], INBOUND_TRACEPARENT,
            "o traceparent inbound venceu"
        );
        assert!(
            traceparents[0].starts_with("00-"),
            "traceparent injetado inválido: {}",
            traceparents[0]
        );
        assert_eq!(
            headers
                .get("tracestate")
                .and_then(|value| value.to_str().ok())
                .unwrap_or_default(),
            "",
            "tracestate vazio é aceitável; inbound com valor não é"
        );
        drop(guard);
    }
}
