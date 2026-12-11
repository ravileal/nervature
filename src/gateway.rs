//! Gateway TPROXY (opcao B): L4 transparente dentro do hub Rust.
//!
//! Substitui o sidecar Python (`gateway/hub-proxy.py`) mantendo o contrato:
//! parse de `GATEWAY_TARGETS`, render nftables por alvo, relay TCP cru com
//! `SO_ORIGINAL_DST` e span sintetico `gateway.hop` escrito direto no
//! `SpanStore` (sem HTTP de loopback).

use serde_json::Value;

/// Um par virtual -> backend. `(vip, dport)` e a chave unica do mapa.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GatewayTarget {
    pub vip: String,
    pub dport: u16,
    pub backend_host: String,
    pub backend_port: u16,
}

impl GatewayTarget {
    /// Rotulo `host:porta` do backend, igual ao `backend` do sidecar Python.
    pub fn backend(&self) -> String {
        format!("{}:{}", self.backend_host, self.backend_port)
    }
}

/// Regra de captura por IP real (east-west): o destino e' o proprio backend.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CaptureRule {
    pub ip: String,
    pub port: u16,
}

impl CaptureRule {
    pub fn backend(&self) -> String {
        format!("{}:{}", self.ip, self.port)
    }
}

/// Configuracao do gateway: lista de alvos + captura por IP real + porta TPROXY.
#[derive(Clone, Debug)]
pub struct GatewayConfig {
    pub targets: Vec<GatewayTarget>,
    pub capture: Vec<CaptureRule>,
    pub listen_port: u16,
}

impl GatewayConfig {
    /// Parse do JSON de `--gateway-targets` com a mesma validacao do parser
    /// Python (F1): JSON malformado, lista vazia, item incompleto, porta fora de
    /// 1..=65535 e par `(vip, dport)` duplicado. Nao aceita o formato documento
    /// `{project, targets}` do rollout — so lista, como o sidecar.
    pub fn parse(json: &str, listen_port: u16) -> Result<Self, String> {
        let parsed: Value = serde_json::from_str(json)
            .map_err(|_| "GATEWAY_TARGETS invalido: JSON malformado".to_string())?;
        let items = match parsed {
            Value::Array(items) if !items.is_empty() => items,
            _ => return Err("GATEWAY_TARGETS invalido: lista vazia".to_string()),
        };

        let mut targets = Vec::with_capacity(items.len());
        for (index, item) in items.iter().enumerate() {
            targets.push(parse_item(item, index)?);
        }

        let mut keys = std::collections::HashSet::with_capacity(targets.len());
        for target in &targets {
            if !keys.insert((target.vip.clone(), target.dport)) {
                return Err("GATEWAY_TARGETS invalido: par vip+dport duplicado".to_string());
            }
        }

        Ok(Self {
            targets,
            capture: Vec::new(),
            listen_port,
        })
    }

    /// Parse do JSON de `--gateway-capture`: lista `[{ip,port}]` de destinos
    /// east-west capturados por IP real. Vazio na flag = captura desligada; um
    /// valor nao vazio e' validado fail-fast (IP IPv4, porta 1..=65535, par
    /// duplicado).
    pub fn parse_capture(json: &str) -> Result<Vec<CaptureRule>, String> {
        let parsed: Value = serde_json::from_str(json)
            .map_err(|_| "GATEWAY_CAPTURE invalido: JSON malformado".to_string())?;
        let items = match parsed {
            Value::Array(items) if !items.is_empty() => items,
            _ => return Err("GATEWAY_CAPTURE invalido: lista vazia".to_string()),
        };

        let mut rules = Vec::with_capacity(items.len());
        for (index, item) in items.iter().enumerate() {
            rules.push(parse_capture_item(item, index)?);
        }
        let mut keys = std::collections::HashSet::with_capacity(rules.len());
        for rule in &rules {
            if !keys.insert((rule.ip.clone(), rule.port)) {
                return Err("GATEWAY_CAPTURE invalido: par ip+port duplicado".to_string());
            }
        }
        Ok(rules)
    }

    /// Config de boot aceitando targets OU capture como fonte: sem targets o
    /// `--gateway-targets` fica vazio, mas a captura por IP real ainda sobe o
    /// listener. `parse` continua exigindo lista de targets nao vazia.
    pub fn from_flags(
        targets_json: &str,
        capture: Vec<CaptureRule>,
        listen_port: u16,
    ) -> Result<Self, String> {
        let mut cfg = if targets_json.trim().is_empty() {
            Self {
                targets: Vec::new(),
                capture: Vec::new(),
                listen_port,
            }
        } else {
            Self::parse(targets_json, listen_port)?
        };
        cfg.capture = capture;
        Ok(cfg)
    }

    /// Destinos unicos que precisam de policy route e drop-invalid: VIPs e IPs
    /// de captura, na ordem de declaracao e sem repetir IP.
    pub fn destinations(&self) -> Vec<String> {
        let mut destinos = self.vips();
        for rule in &self.capture {
            if !destinos.contains(&rule.ip) {
                destinos.push(rule.ip.clone());
            }
        }
        destinos
    }

    /// VIPs unicos na ordem de declaracao (drop e policy route por VIP).
    pub fn vips(&self) -> Vec<String> {
        let mut vips: Vec<String> = Vec::new();
        for target in &self.targets {
            if !vips.contains(&target.vip) {
                vips.push(target.vip.clone());
            }
        }
        vips
    }
}

fn parse_item(item: &Value, index: usize) -> Result<GatewayTarget, String> {
    let object = item
        .as_object()
        .ok_or_else(|| format!("GATEWAY_TARGETS[{index}] deve ser objeto"))?;

    let text_field = |key: &str| -> Result<String, String> {
        match object.get(key).and_then(Value::as_str) {
            Some(value) if !value.trim().is_empty() => Ok(value.trim().to_string()),
            _ => Err(format!("GATEWAY_TARGETS[{index}].{key} ausente ou vazio")),
        }
    };
    let port_field = |key: &str| -> Result<u16, String> {
        let raw = object
            .get(key)
            .ok_or_else(|| format!("GATEWAY_TARGETS[{index}].{key} nao e inteiro"))?;
        let number = match raw {
            // `int()` do Python aceita float e string numerica; paridade mantida.
            Value::Number(number) => number
                .as_i64()
                .or_else(|| number.as_f64().map(|value| value.trunc() as i64)),
            Value::String(text) => text.trim().parse::<i64>().ok(),
            _ => None,
        }
        .ok_or_else(|| format!("GATEWAY_TARGETS[{index}].{key} nao e inteiro"))?;
        u16::try_from(number)
            .ok()
            .filter(|port| (1..=65535).contains(port))
            .ok_or_else(|| format!("GATEWAY_TARGETS[{index}].{key} fora de 1..65535"))
    };

    Ok(GatewayTarget {
        vip: text_field("vip")?,
        dport: port_field("dport")?,
        backend_host: text_field("backend_host")?,
        backend_port: port_field("backend_port")?,
    })
}

fn parse_capture_item(item: &Value, index: usize) -> Result<CaptureRule, String> {
    let object = item
        .as_object()
        .ok_or_else(|| format!("GATEWAY_CAPTURE invalido: [{index}] deve ser objeto"))?;
    let ip = match object.get("ip").and_then(Value::as_str) {
        Some(value) if value.trim().parse::<Ipv4Addr>().is_ok() => value.trim().to_string(),
        _ => return Err(format!("GATEWAY_CAPTURE invalido: [{index}].ip invalido")),
    };
    let port = match object.get("port").and_then(Value::as_u64) {
        Some(port) if (1..=65535).contains(&port) => port as u16,
        _ => return Err(format!("GATEWAY_CAPTURE invalido: [{index}].port fora de 1..65535")),
    };
    Ok(CaptureRule { ip, port })
}

/// O gateway sobe quando ha targets OU captura; sem nenhum dos dois o boot e'
/// byte-identico ao hub sem a feature.
pub fn gateway_boot_enabled(targets_json: &str, capture_json: &str) -> bool {
    !targets_json.trim().is_empty() || !capture_json.trim().is_empty()
}

/// Esqueleto unico das regras nft (mesmo de `gateway/nftables.conf`): o hub
/// gera drop/tproxy/DNAT por alvo e substitui os marcadores.
const NFTABLES_TEMPLATE: &str = r#"# Esqueleto unico das regras nft do hub gateway. O hub gera as linhas
# de drop/tproxy/DNAT a partir de GATEWAY_TARGETS (lista {vip,dport,backend_host,
# backend_port}) e substitui os marcadores antes de aplicar; nao existe dport
# nem destino fixo neste arquivo.
#
# Loop: o pacote redirecionado reaparece com o mesmo daddr/dport e ct invalid;
# o drop por VIP vem antes dos accepts, escopado ao VIP, sem tocar outro trafego.
# Sem marca de fw: a policy rule e por entrada + destino (ip rule iif eth0 to VIP).
table ip hub_gateway {
  chain prerouting {
    type filter hook prerouting priority -150; policy accept;
@@GATEWAY_PREROUTING@@
  }

  chain relay_output {
    type nat hook output priority dstnat; policy accept;
    # O relay diala o original_dst (VIP:dport); o DNAT entrega ao backend real.
@@GATEWAY_RELAY_OUTPUT@@
  }
}
"#;

/// Instancia o template sobre os alvos: um drop por IP de destino (VIPs e
/// capturas, dedupado), um tproxy por `(ip, dport)` e um DNAT por alvo VIP.
/// Legs capturados por IP real sao identidade: sem DNAT (o relay diala o
/// original_dst direto), o que tambem evita fwmark.
pub fn render_nftables(config: &GatewayConfig) -> String {
    let mut prerouting: Vec<String> = config
        .destinations()
        .into_iter()
        .map(|ip| format!("    ip daddr {ip} ct state invalid counter drop"))
        .collect();
    prerouting.extend(config.targets.iter().map(|target| {
        format!(
            "    ip daddr {} tcp dport {} counter tproxy to :{} accept",
            target.vip, target.dport, config.listen_port
        )
    }));
    prerouting.extend(config.capture.iter().map(|rule| {
        format!(
            "    ip daddr {} tcp dport {} counter tproxy to :{} accept",
            rule.ip, rule.port, config.listen_port
        )
    }));
    let relay_output: Vec<String> = config
        .targets
        .iter()
        .map(|target| {
            format!(
                "    ip daddr {} tcp dport {} dnat to {}",
                target.vip,
                target.dport,
                target.backend()
            )
        })
        .collect();

    NFTABLES_TEMPLATE
        .replace("@@GATEWAY_PREROUTING@@", &prerouting.join("\n"))
        .replace("@@GATEWAY_RELAY_OUTPUT@@", &relay_output.join("\n"))
}

// ---------------------------------------------------------------------------
// Helpers puros (testaveis sem socket) + relay L4
// ---------------------------------------------------------------------------

use crate::spanstore::{self, SpanRow, SpanStore};
use std::io;
use std::net::Ipv4Addr;
use std::os::raw::{c_int, c_void};
use std::os::unix::io::AsRawFd;
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::OnceLock;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::{mpsc, watch};

/// Teto do acumulo de cabecalho para extracao do traceparent (paridade Python).
pub const MAX_HEAD_BYTES: usize = 65_536;
/// Fila limitada: o relay nunca bloqueia na escrita do span (incidente de pile-up).
pub const SPAN_QUEUE_CAPACITY: usize = 2048;
/// Lote maximo por INSERT do worker de spans.
const SPAN_BATCH: usize = 64;
/// `SOL_IP`/`SO_ORIGINAL_DST`/`IP_TRANSPARENT` no Linux. O repo pina em teste
/// que `Cargo.toml` nao ganha `libc` (mdns_lifecycle), entao as duas syscalls
/// sao declaradas direto no ABI do sistema — sem dependencia nova.
const SOL_IP: c_int = 0;
const SO_ORIGINAL_DST: c_int = 80;
const IP_TRANSPARENT: c_int = 19;

extern "C" {
    fn setsockopt(
        fd: c_int,
        level: c_int,
        optname: c_int,
        optval: *const c_void,
        optlen: u32,
    ) -> c_int;
    fn getsockopt(
        fd: c_int,
        level: c_int,
        optname: c_int,
        optval: *mut c_void,
        optlen: *mut u32,
    ) -> c_int;
}
const SERVICE_NAME: &str = "nervature-hub-gateway";
const SPAN_NAME: &str = "gateway.hop";

/// Desempacota o `sockaddr_in` de `SO_ORIGINAL_DST`: family (le), porta (be), IPv4.
pub fn parse_original_dst(raw: &[u8]) -> Option<(Ipv4Addr, u16)> {
    if raw.len() < 16 {
        return None;
    }
    let port = u16::from_be_bytes([raw[2], raw[3]]);
    Some((Ipv4Addr::new(raw[4], raw[5], raw[6], raw[7]), port))
}

/// Extrai `(trace_id, parent_id)` do W3C `traceparent` do head HTTP, sem tocar
/// nos bytes. So aceita IDs W3C validos (hex minusculo) — o `SpanStore` rejeita
/// o resto e um span invalido derrubaria o lote inteiro.
pub fn extract_traceparent(head: &[u8]) -> Option<(String, String)> {
    let fim = head.windows(4).position(|janela| janela == b"\r\n\r\n")?;
    for line in head[..fim].split(|byte| *byte == b'\n') {
        let line = line.strip_suffix(b"\r").unwrap_or(line);
        // Nome do header case-insensitive; valor preservado (IDs W3C sao minusculos).
        let Some(sep) = line.iter().position(|byte| *byte == b':') else {
            continue;
        };
        if !line[..sep].eq_ignore_ascii_case(b"traceparent") {
            continue;
        }
        let valor = String::from_utf8_lossy(&line[sep + 1..]);
        let partes: Vec<&str> = valor.trim().split('-').collect();
        if partes.len() < 3 || partes[0].len() != 2 {
            continue;
        }
        if crate::spanstore::is_valid_trace_id(partes[1])
            && crate::spanstore::is_valid_span_id(partes[2])
        {
            return Some((partes[1].to_string(), partes[2].to_string()));
        }
    }
    None
}

/// Decisao unica do mapeamento: `(vip, dport) -> backend`. Sem destino original,
/// so o fallback legado de exatamente 1 alvo; fora disso, falha fechado.
pub fn resolve(config: &GatewayConfig, orig: Option<(Ipv4Addr, u16)>) -> Option<GatewayTarget> {
    match orig {
        Some((ip, port)) => {
            let vip = ip.to_string();
            config
                .targets
                .iter()
                .find(|target| target.vip == vip && target.dport == port)
                .cloned()
        }
        None if config.targets.len() == 1 => config.targets.first().cloned(),
        None => None,
    }
}

/// Captura por IP real: match exato `(ip, port)`, sem fallback.
pub fn resolve_capture(
    config: &GatewayConfig,
    orig: Option<(Ipv4Addr, u16)>,
) -> Option<CaptureRule> {
    let (ip, port) = orig?;
    let ip = ip.to_string();
    config
        .capture
        .iter()
        .find(|rule| rule.ip == ip && rule.port == port)
        .cloned()
}

/// Rota decidida: VIP tem precedencia (guard anti-duplicata); so depois a
/// captura por IP real.
#[derive(Clone, Debug)]
pub enum Resolved {
    Vip(GatewayTarget),
    Capture(CaptureRule),
}

pub fn resolve_route(config: &GatewayConfig, orig: Option<(Ipv4Addr, u16)>) -> Option<Resolved> {
    if let Some(target) = resolve(config, orig) {
        return Some(Resolved::Vip(target));
    }
    resolve_capture(config, orig).map(Resolved::Capture)
}

/// IP do hub para as rotas de peer: `HUB_IP` ou a rota default (mesma identidade
/// do atributo `gateway.hub`).
pub fn hub_address() -> String {
    hub_identity().to_string()
}

/// Rotas de peer (`<ip>=<hub> ...`) derivadas da captura. `GATEWAY_PEER_ROUTES`
/// continua override manual; sem override e sem captura, vazio (captura off).
/// Um mesmo IP de captura vira uma unica rota, mesmo com varios dports.
pub fn peer_routes(rules: &[CaptureRule], hub: &str, env_override: Option<&str>) -> String {
    // Sem captura habilitada nao ha rota de peer: rotear peers para o hub sem
    // TPROXY criaria blackhole. O override so vale junto da captura.
    if rules.is_empty() {
        return String::new();
    }
    if let Some(value) = env_override {
        if !value.trim().is_empty() {
            return value.trim().to_string();
        }
    }
    let hub = hub.trim();
    if hub.is_empty() {
        return String::new();
    }
    let mut ips: Vec<&str> = Vec::new();
    for rule in rules {
        if !ips.contains(&rule.ip.as_str()) {
            ips.push(rule.ip.as_str());
        }
    }
    ips.iter()
        .map(|ip| format!("{ip}={hub}"))
        .collect::<Vec<_>>()
        .join(" ")
}

/// Span sintetico de um hop, enfileirado sem bloquear o relay.
#[derive(Clone, Debug)]
pub struct SpanEvent {
    pub trace_id: String,
    pub parent_id: String,
    pub start_ns: i64,
    pub duration_ns: i64,
    pub status: String,
    pub original: String,
    pub vip: String,
    pub backend: String,
    pub capture: bool,
}

/// Resultado observavel de uma conexao relayada (log + testes).
#[derive(Clone, Debug)]
pub struct RelayOutcome {
    pub trace_id: Option<String>,
    pub header_too_large: bool,
    pub original: String,
    pub vip: String,
    pub backend: String,
    pub via: &'static str,
    pub up: u64,
    pub down: u64,
}

struct HeadTap {
    buf: Vec<u8>,
    head_bytes: usize,
    trace: Option<(String, String)>,
    done: bool,
    too_large: bool,
}

impl HeadTap {
    fn new() -> Self {
        Self {
            buf: Vec::new(),
            head_bytes: 0,
            trace: None,
            done: false,
            too_large: false,
        }
    }

    /// Acumula so ate `\r\n\r\n`/64 KiB; nao altera nem atrasa os bytes.
    fn feed(&mut self, chunk: &[u8]) {
        if self.done || self.too_large {
            return;
        }
        if self.buf.len() + chunk.len() > MAX_HEAD_BYTES {
            self.head_bytes = self.buf.len();
            self.too_large = true;
            self.buf.clear();
            return;
        }
        self.buf.extend_from_slice(chunk);
        if self.buf.windows(4).any(|janela| janela == b"\r\n\r\n") {
            self.head_bytes = self.buf.len();
            self.trace = extract_traceparent(&self.buf);
            self.done = true;
            self.buf.clear();
        }
    }
}

fn now_ns() -> i64 {
    match SystemTime::now().duration_since(UNIX_EPOCH) {
        Ok(duration) => i64::try_from(duration.as_nanos()).unwrap_or(i64::MAX),
        Err(error) => -i64::try_from(error.duration().as_nanos()).unwrap_or(i64::MAX),
    }
}

/// Copia crua nos dois sentidos; a direcao cliente->backend alimenta o tap do
/// cabecalho. Retorna o desfecho da conexao e enfileira o span quando valido.
pub async fn relay_conn<S, B>(
    client: S,
    backend: B,
    target: GatewayTarget,
    via: &'static str,
    original: String,
    span_tx: &mpsc::Sender<SpanEvent>,
) -> io::Result<RelayOutcome>
where
    S: AsyncRead + AsyncWrite + Unpin,
    B: AsyncRead + AsyncWrite + Unpin,
{
    let start_ns = now_ns();
    let began = Instant::now();
    let backend_label = target.backend();
    let vip = target.vip.clone();

    let (client_read, client_write) = tokio::io::split(client);
    let (backend_read, backend_write) = tokio::io::split(backend);

    let mut tap = HeadTap::new();
    let up_counter = AtomicU64::new(0);
    let down_counter = AtomicU64::new(0);

    let up = async {
        let mut reader = client_read;
        let mut writer = backend_write;
        let mut buf = vec![0u8; 16 * 1024];
        loop {
            let lidos = reader.read(&mut buf).await?;
            if lidos == 0 {
                break;
            }
            tap.feed(&buf[..lidos]);
            writer.write_all(&buf[..lidos]).await?;
            up_counter.fetch_add(lidos as u64, Ordering::Relaxed);
        }
        writer.shutdown().await?;
        Ok::<(), io::Error>(())
    };
    let down = async {
        let mut reader = backend_read;
        let mut writer = client_write;
        let mut buf = vec![0u8; 16 * 1024];
        loop {
            let lidos = reader.read(&mut buf).await?;
            if lidos == 0 {
                break;
            }
            writer.write_all(&buf[..lidos]).await?;
            down_counter.fetch_add(lidos as u64, Ordering::Relaxed);
        }
        writer.shutdown().await?;
        Ok::<(), io::Error>(())
    };

    // Guarda o desfecho do I/O: mesmo com erro, o log e o span saem antes de
    // propagar, como o `finally` do sidecar Python.
    let desfecho_io = tokio::select! {
        resultado = up => resultado,
        resultado = down => resultado,
    };

    let up_bytes = up_counter.load(Ordering::Relaxed);
    let down_bytes = down_counter.load(Ordering::Relaxed);
    let head_bytes = tap.head_bytes;
    let header_too_large = tap.too_large;
    let trace = tap.trace.take();

    tracing::info!(
        original_dst = %original,
        via,
        vip = %vip,
        backend = %backend_label,
        up = up_bytes,
        down = down_bytes,
        "relay"
    );
    if header_too_large {
        tracing::info!(
            original_dst = %original,
            head_bytes,
            "span skip reason=header-too-large"
        );
    } else if trace.is_none() {
        tracing::info!(
            original_dst = %original,
            head_bytes,
            "span skip reason=no-traceparent"
        );
    }

    let trace_id = trace.as_ref().map(|(trace_id, _)| trace_id.clone());
    if let Some((trace_id, parent_id)) = trace {
        let evento = SpanEvent {
            trace_id,
            parent_id,
            start_ns,
            duration_ns: i64::try_from(began.elapsed().as_nanos()).unwrap_or(i64::MAX),
            status: if down_bytes > 0 { "ok" } else { "error" }.to_string(),
            original: original.clone(),
            vip: vip.clone(),
            backend: backend_label.clone(),
            capture: via == "capture",
        };
        if span_tx.try_send(evento).is_err() {
            spanstore::note_span_dropped();
            tracing::warn!("span drop reason=queue_full");
        }
    }

    desfecho_io?;
    Ok(RelayOutcome {
        trace_id,
        header_too_large,
        original,
        vip,
        backend: backend_label,
        via,
        up: up_bytes,
        down: down_bytes,
    })
}

/// Erro de `accept` e' transiente (EMFILE, ConnectionAborted): loga e devolve
/// `None` para o laco seguir servindo as conexoes ja' aceitas.
fn aceitar<T>(resultado: io::Result<T>) -> Option<T> {
    match resultado {
        Ok(valor) => Some(valor),
        Err(error) => {
            tracing::warn!(error = ?error.kind(), "gateway accept error; seguindo");
            None
        }
    }
}

/// Identidade do hub no atributo `gateway.hub`: `HUB_IP` ou o IP da rota default.
fn hub_identity() -> &'static str {
    static HUB_IDENTITY: OnceLock<String> = OnceLock::new();
    HUB_IDENTITY
        .get_or_init(|| {
            if let Ok(valor) = std::env::var("HUB_IP") {
                if !valor.trim().is_empty() {
                    return valor.trim().to_string();
                }
            }
            std::net::UdpSocket::bind("0.0.0.0:0")
                .and_then(|socket| {
                    socket.connect("10.255.255.255:1")?;
                    socket.local_addr()
                })
                .map(|endereco| endereco.ip().to_string())
                .unwrap_or_else(|_| "127.0.0.1".to_string())
        })
        .as_str()
}

fn span_event_to_row(evento: SpanEvent) -> SpanRow {
    let mut attributes = serde_json::json!({
        "gateway.hub": hub_identity(),
        "original_dst": evento.original,
        "gateway.backend": evento.backend,
    });
    if evento.capture {
        // Contrato da captura por IP real: sem `gateway.vip` (nao ha VIP na leg).
        attributes["gateway.capture"] = serde_json::json!("real_ip");
    } else {
        attributes["gateway.vip"] = serde_json::json!(evento.vip);
    }
    SpanRow {
        trace_id: evento.trace_id,
        span_id: uuid::Uuid::new_v4().simple().to_string()[..16].to_string(),
        parent_span_id: Some(evento.parent_id),
        name: SPAN_NAME.to_string(),
        start_ns: evento.start_ns,
        duration_ns: evento.duration_ns,
        status: evento.status,
        attributes_json: attributes.to_string(),
        service: SERVICE_NAME.to_string(),
        created_at: crate::db::now(),
    }
}

/// Worker unico: drena a fila em lotes e escreve direto no SpanStore.
async fn span_worker(mut rx: mpsc::Receiver<SpanEvent>, store: SpanStore) {
    let mut eventos: Vec<SpanEvent> = Vec::with_capacity(SPAN_BATCH);
    loop {
        let recebidos = rx.recv_many(&mut eventos, SPAN_BATCH).await;
        if recebidos == 0 {
            break;
        }
        let rows: Vec<SpanRow> = eventos.drain(..).map(span_event_to_row).collect();
        let trace_ids: Vec<String> = rows.iter().map(|row| row.trace_id.clone()).collect();
        if let Err(error) = store.insert_batch(rows).await {
            for trace_id in trace_ids {
                tracing::warn!(error = %error, trace_id = %trace_id, "span post error");
            }
        }
    }
}

fn run_cmd(argv: &[&str]) {
    match Command::new(argv[0]).args(&argv[1..]).status() {
        Ok(status) if status.success() => {}
        Ok(_) => tracing::warn!(cmd = argv[0], error = "CalledProcessError", "setup warn"),
        Err(error) => tracing::warn!(cmd = argv[0], error = %error.kind(), "setup warn"),
    }
}

/// Entrega cada VIP no hub e aplica o TPROXY escopado por destino. Falha de
/// comando e' warn: o listener ainda sobe (paridade com o sidecar Python).
fn setup_network(config: &GatewayConfig) {
    for vip in config.destinations() {
        let cidr = format!("{vip}/32");
        run_cmd(&[
            "/sbin/ip", "rule", "add", "iif", "eth0", "to", &cidr, "lookup", "100",
        ]);
        run_cmd(&[
            "/sbin/ip", "route", "add", "local", &cidr, "dev", "lo", "table", "100",
        ]);
    }
    let path = "/tmp/hub-gateway-nftables.conf";
    match std::fs::write(path, render_nftables(config)) {
        Ok(()) => run_cmd(&["/usr/sbin/nft", "-f", path]),
        Err(error) => tracing::warn!(cmd = "/usr/sbin/nft", error = %error.kind(), "setup warn"),
    }
}

fn bind_transparent(port: u16) -> anyhow::Result<std::net::TcpListener> {
    let socket = socket2::Socket::new(
        socket2::Domain::IPV4,
        socket2::Type::STREAM,
        Some(socket2::Protocol::TCP),
    )?;
    socket.set_reuse_address(true)?;
    let ligado: c_int = 1;
    // SAFETY: fd valido do socket recem-criado; ponteiro/len de um c_int local.
    let rc = unsafe {
        setsockopt(
            socket.as_raw_fd(),
            SOL_IP,
            IP_TRANSPARENT,
            &ligado as *const c_int as *const c_void,
            std::mem::size_of::<c_int>() as u32,
        )
    };
    if rc != 0 {
        return Err(io::Error::last_os_error().into());
    }
    let endereco = std::net::SocketAddr::from((Ipv4Addr::UNSPECIFIED, port));
    socket.bind(&endereco.into())?;
    socket.listen(128)?;
    socket.set_nonblocking(true)?;
    Ok(socket.into())
}

fn original_dst_of<S: AsRawFd>(stream: &S) -> Option<(Ipv4Addr, u16)> {
    let mut raw = [0u8; 16];
    let mut len = raw.len() as u32;
    // SAFETY: buffer fixo de 16 bytes e len coerente com ele.
    let rc = unsafe {
        getsockopt(
            stream.as_raw_fd(),
            SOL_IP,
            SO_ORIGINAL_DST,
            raw.as_mut_ptr() as *mut c_void,
            &mut len,
        )
    };
    if rc != 0 {
        return None;
    }
    parse_original_dst(&raw[..len as usize])
}

/// Sobe o gateway: rede (warn-not-die), listener transparente, relay por
/// conexao e worker unico de spans. Sai no sinal de shutdown do hub.
pub async fn serve(
    config: GatewayConfig,
    store: SpanStore,
    mut shutdown: watch::Receiver<bool>,
) -> anyhow::Result<()> {
    setup_network(&config);
    let (span_tx, span_rx) = mpsc::channel(SPAN_QUEUE_CAPACITY);
    let worker = tokio::spawn(span_worker(span_rx, store));
    let listener = tokio::net::TcpListener::from_std(bind_transparent(config.listen_port)?)?;
    tracing::info!(
        listen = config.listen_port,
        vips = %config.vips().join(","),
        targets = config.targets.len(),
        captures = config.capture.len(),
        tproxy = 1,
        "gateway TPROXY ouvindo"
    );

    loop {
        tokio::select! {
            _ = shutdown.changed() => break,
            aceito = listener.accept() => {
                let Some((stream, _peer)) = aceitar(aceito) else {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    continue;
                };
                let orig = original_dst_of(&stream);
                let original = orig
                    .map(|(ip, porta)| format!("{ip}:{porta}"))
                    .unwrap_or_else(|| "unavailable".to_string());
                let (target, via) = match resolve_route(&config, orig) {
                    Some(Resolved::Vip(target)) => {
                        let via = if orig.is_some() { "original_dst" } else { "fallback" };
                        (target, via)
                    }
                    Some(Resolved::Capture(rule)) => (
                        GatewayTarget {
                            vip: rule.ip.clone(),
                            dport: rule.port,
                            backend_host: rule.ip.clone(),
                            backend_port: rule.port,
                        },
                        "capture",
                    ),
                    None => {
                        if orig.is_some() {
                            tracing::warn!(
                                original_dst = %original,
                                targets = config.targets.len(),
                                captures = config.capture.len(),
                                "relay error=unmapped_target"
                            );
                        } else {
                            tracing::warn!(
                                targets = config.targets.len(),
                                captures = config.capture.len(),
                                "relay error=no_original_dst"
                            );
                        }
                        continue;
                    }
                };
                let span_tx = span_tx.clone();
                tokio::spawn(async move {
                    let backend_label = target.backend();
                    let backend = match tokio::time::timeout(
                        Duration::from_secs(5),
                        tokio::net::TcpStream::connect((
                            target.backend_host.as_str(),
                            target.backend_port,
                        )),
                    )
                    .await
                    {
                        Ok(Ok(stream)) => stream,
                        Ok(Err(error)) => {
                            tracing::warn!(
                                error = ?error.kind(),
                                original_dst = %original,
                                via,
                                backend = %backend_label,
                                "relay error=connect"
                            );
                            return;
                        }
                        Err(_) => {
                            tracing::warn!(
                                original_dst = %original,
                                via,
                                backend = %backend_label,
                                "relay error=connect timeout"
                            );
                            return;
                        }
                    };
                    if let Err(error) =
                        relay_conn(stream, backend, target, via, original.clone(), &span_tx).await
                    {
                        tracing::warn!(
                            error = ?error.kind(),
                            original_dst = %original,
                            "relay error"
                        );
                    }
                });
            }
        }
    }

    drop(span_tx);
    let _ = tokio::time::timeout(Duration::from_secs(5), worker).await;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use sha2::Digest;
    use tokio::io::DuplexStream;

    #[test]
    fn parse_rejeita_json_invalido_e_item_incompleto() {
        assert!(GatewayConfig::parse("not-json", 18081)
            .unwrap_err()
            .starts_with("GATEWAY_TARGETS invalido: "));
        assert!(GatewayConfig::parse(r#"{"targets":[]}"#, 18081)
            .unwrap_err()
            .contains("lista vazia"));
        assert!(GatewayConfig::parse(
            r#"[{"vip":"10.99.0.100","dport":70000,"backend_host":"172.23.0.9","backend_port":8481}]"#,
            18081
        )
        .is_err());
        assert!(GatewayConfig::parse(
            r#"[{"vip":"10.99.0.100","dport":8481,"backend_host":"172.23.0.9","backend_port":8481},{"vip":"10.99.0.100","dport":8481,"backend_host":"172.23.0.3","backend_port":80}]"#,
            18081
        )
        .is_err()); // par duplicado
    }

    #[test]
    fn parse_espelha_mensagens_do_parser_python() {
        assert_eq!(
            GatewayConfig::parse(
                r#"[{"vip":"","dport":8481,"backend_host":"h","backend_port":1}]"#,
                18081
            )
            .unwrap_err(),
            "GATEWAY_TARGETS[0].vip ausente ou vazio"
        );
        assert_eq!(
            GatewayConfig::parse(
                r#"[{"vip":"10.99.0.100","dport":"x","backend_host":"h","backend_port":1}]"#,
                18081
            )
            .unwrap_err(),
            "GATEWAY_TARGETS[0].dport nao e inteiro"
        );
        assert_eq!(
            GatewayConfig::parse(
                r#"[{"vip":"10.99.0.100","dport":0,"backend_host":"h","backend_port":1}]"#,
                18081
            )
            .unwrap_err(),
            "GATEWAY_TARGETS[0].dport fora de 1..65535"
        );
        assert_eq!(
            GatewayConfig::parse(
                r#"[{"vip":"10.99.0.100","dport":8481,"backend_host":"","backend_port":1}]"#,
                18081
            )
            .unwrap_err(),
            "GATEWAY_TARGETS[0].backend_host ausente ou vazio"
        );
    }

    #[test]
    fn render_gera_tproxy_por_vip_e_dnat_por_item() {
        let cfg = GatewayConfig::parse(
            r#"[{"vip":"10.99.0.100","dport":8481,"backend_host":"172.23.0.9","backend_port":8481},{"vip":"10.99.0.100","dport":9091,"backend_host":"172.23.0.7","backend_port":9091}]"#,
            18081,
        )
        .unwrap();
        let nft = render_nftables(&cfg);
        assert!(nft.contains("ip daddr 10.99.0.100 tcp dport 8481 counter tproxy to :18081"));
        assert!(nft.contains("dnat to 172.23.0.9:8481"));
        assert!(nft.contains("ct state invalid counter drop"));
        // Um drop por VIP (nao um por dport) e um DNAT por item.
        assert_eq!(nft.matches("ct state invalid counter drop").count(), 1);
        assert_eq!(nft.matches("dnat to 172.23.0.9:8481").count(), 1);
        assert_eq!(nft.matches("dnat to 172.23.0.7:9091").count(), 1);
        assert!(!nft.contains("@@GATEWAY_"));
    }

    fn two_target_config() -> GatewayConfig {
        GatewayConfig::parse(
            r#"[{"vip":"10.99.0.100","dport":8481,"backend_host":"172.23.0.9","backend_port":8481},{"vip":"10.99.0.100","dport":9091,"backend_host":"172.23.0.7","backend_port":9091}]"#,
            18081,
        )
        .unwrap()
    }

    #[test]
    fn original_dst_desempacota_sockaddr_in() {
        // bytes de sockaddr_in para 10.99.0.101:8080 (porta big-endian na rede)
        let raw = [2, 0, 0x1F, 0x90, 10, 99, 0, 101, 0, 0, 0, 0, 0, 0, 0, 0];
        assert_eq!(
            parse_original_dst(&raw),
            Some((Ipv4Addr::new(10, 99, 0, 101), 8080))
        );
        assert_eq!(parse_original_dst(&raw[..8]), None);
    }

    #[test]
    fn traceparent_extraido_do_head_sem_alterar_bytes() {
        let head = b"POST /health HTTP/1.1\r\nHost: x\r\nTraceParent: 00-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-bbbbbbbbbbbbbbbb-01\r\n\r\n";
        assert_eq!(
            extract_traceparent(head),
            Some((
                "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".to_string(),
                "bbbbbbbbbbbbbbbb".to_string()
            ))
        );
        assert_eq!(extract_traceparent(b"GET / HTTP/1.1\r\n\r\n"), None);
    }

    #[test]
    fn traceparent_so_vale_com_id_w3c_valido() {
        // header valido so quando trace/parent sao hex minusculo (SpanRow rejeitaria o resto).
        let invalido = b"GET / HTTP/1.1\r\nTraceParent: 00-ZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZ-bbbbbbbbbbbbbbbb-01\r\n\r\n";
        assert_eq!(extract_traceparent(invalido), None);
        let maiusculo = b"GET / HTTP/1.1\r\nTraceParent: 00-AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA-bbbbbbbbbbbbbbbb-01\r\n\r\n";
        assert_eq!(extract_traceparent(maiusculo), None);
    }

    #[test]
    fn resolve_falha_fechado_em_destino_nao_mapeado() {
        let cfg = two_target_config();
        assert_eq!(
            resolve(&cfg, Some((Ipv4Addr::new(10, 99, 0, 100), 7000))),
            None
        );
        assert_eq!(resolve(&cfg, None), None);
        assert_eq!(
            resolve(&cfg, Some((Ipv4Addr::new(10, 99, 0, 100), 8481)))
                .map(|target| target.backend()),
            Some("172.23.0.9:8481".to_string())
        );
    }

    #[test]
    fn resolve_fallback_legado_so_sem_original_dst_e_um_alvo() {
        let unico = GatewayConfig::parse(
            r#"[{"vip":"10.99.0.100","dport":8481,"backend_host":"172.23.0.9","backend_port":8481}]"#,
            18081,
        )
        .unwrap();
        assert_eq!(
            resolve(&unico, None).map(|target| target.backend()),
            Some("172.23.0.9:8481".to_string())
        );
    }

    struct RelayFixture {
        client: DuplexStream,
        backend: DuplexStream,
        relay: tokio::task::JoinHandle<RelayOutcome>,
        spans: tokio::sync::mpsc::Receiver<SpanEvent>,
    }

    fn spawn_relay() -> RelayFixture {
        let (client, relay_client) = tokio::io::duplex(128 * 1024);
        let (relay_backend, backend) = tokio::io::duplex(128 * 1024);
        let (span_tx, spans) = tokio::sync::mpsc::channel(8);
        let cfg = two_target_config();
        let orig = Some((Ipv4Addr::new(10, 99, 0, 100), 8481));
        let target = resolve(&cfg, orig).expect("alvo mapeado");
        let relay = tokio::spawn(async move {
            relay_conn(
                relay_client,
                relay_backend,
                target,
                "original_dst",
                "10.99.0.100:8481".to_string(),
                &span_tx,
            )
            .await
            .expect("relay duplex")
        });
        RelayFixture {
            client,
            backend,
            relay,
            spans,
        }
    }

    #[tokio::test]
    async fn relay_duplex_preserva_payload_e_emite_span() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let mut fixture = spawn_relay();
        let request = b"POST /health HTTP/1.1\r\nHost: x\r\nTraceParent: 00-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-bbbbbbbbbbbbbbbb-01\r\n\r\nhello";
        let reply = b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok";

        fixture.client.write_all(request).await.unwrap();
        let mut chegou = vec![0u8; request.len()];
        fixture.backend.read_exact(&mut chegou).await.unwrap();
        // Bytes inalterados nos dois sentidos (relay e copia crua).
        assert_eq!(
            hex::encode(sha2::Sha256::digest(&chegou)),
            hex::encode(sha2::Sha256::digest(request))
        );

        fixture.backend.write_all(reply).await.unwrap();
        fixture.backend.shutdown().await.unwrap();
        let mut voltou = Vec::new();
        fixture.client.read_to_end(&mut voltou).await.unwrap();
        assert_eq!(voltou, reply);

        let outcome = fixture.relay.await.unwrap();
        assert_eq!(outcome.up, request.len() as u64);
        assert_eq!(outcome.down, reply.len() as u64);
        assert_eq!(outcome.via, "original_dst");
        assert_eq!(outcome.vip, "10.99.0.100");
        assert_eq!(outcome.backend, "172.23.0.9:8481");

        let span = fixture.spans.recv().await.expect("span emitido");
        assert_eq!(span.trace_id, "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa");
        assert_eq!(span.parent_id, "bbbbbbbbbbbbbbbb");
        assert_eq!(span.status, "ok");
        assert_eq!(span.original, "10.99.0.100:8481");
        assert_eq!(span.vip, "10.99.0.100");
        assert_eq!(span.backend, "172.23.0.9:8481");
        assert!(fixture.spans.try_recv().is_err(), "span duplicado");
    }

    #[tokio::test]
    async fn relay_sem_traceparent_nao_emite_span() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let mut fixture = spawn_relay();
        let request = b"GET / HTTP/1.1\r\nHost: x\r\n\r\n";
        let reply = b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n";
        fixture.client.write_all(request).await.unwrap();
        let mut chegou = vec![0u8; request.len()];
        fixture.backend.read_exact(&mut chegou).await.unwrap();
        fixture.backend.write_all(reply).await.unwrap();
        fixture.backend.shutdown().await.unwrap();
        let mut voltou = Vec::new();
        fixture.client.read_to_end(&mut voltou).await.unwrap();

        let outcome = fixture.relay.await.unwrap();
        assert!(outcome.trace_id.is_none());
        assert!(!outcome.header_too_large);
        assert!(
            fixture.spans.try_recv().is_err(),
            "trafego sem traceparent nao pode gerar span"
        );
    }

    #[tokio::test]
    async fn relay_head_acima_de_64k_pula_span_e_encaminha_bytes() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let mut fixture = spawn_relay();
        // Sem \r\n\r\n: acumular passaria de 64 KiB e o span e pulado, sem afetar o trafego.
        let request = vec![b'A'; 70_000];
        fixture.client.write_all(&request).await.unwrap();
        let mut chegou = vec![0u8; request.len()];
        fixture.backend.read_exact(&mut chegou).await.unwrap();
        assert_eq!(chegou, request);
        fixture.backend.write_all(b"ok").await.unwrap();
        fixture.backend.shutdown().await.unwrap();
        let mut voltou = Vec::new();
        fixture.client.read_to_end(&mut voltou).await.unwrap();
        assert_eq!(voltou, b"ok");

        let outcome = fixture.relay.await.unwrap();
        assert!(outcome.header_too_large);
        assert!(outcome.trace_id.is_none());
        assert_eq!(outcome.up, request.len() as u64);
        assert!(
            fixture.spans.try_recv().is_err(),
            "header grande demais nao pode gerar span"
        );
    }

    /// Backend que nunca responde e falha em qualquer escrita: injeta o erro de
    /// I/O no sentido cliente->backend sem depender de corrida com EOF.
    struct BackendQueFalhaAoEscrever;

    impl AsyncRead for BackendQueFalhaAoEscrever {
        fn poll_read(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
            _buf: &mut tokio::io::ReadBuf<'_>,
        ) -> std::task::Poll<io::Result<()>> {
            std::task::Poll::Pending
        }
    }

    impl AsyncWrite for BackendQueFalhaAoEscrever {
        fn poll_write(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
            _buf: &[u8],
        ) -> std::task::Poll<io::Result<usize>> {
            std::task::Poll::Ready(Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "backend caiu",
            )))
        }

        fn poll_flush(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<io::Result<()>> {
            std::task::Poll::Ready(Ok(()))
        }

        fn poll_shutdown(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<io::Result<()>> {
            std::task::Poll::Ready(Ok(()))
        }
    }

    #[tokio::test]
    async fn relay_em_erro_de_io_ainda_registra_span() {
        use tokio::io::AsyncWriteExt;

        // Request ja' bufferizado no duplex: o tap ve o traceparent antes do erro.
        let (mut client, relay_client) = tokio::io::duplex(128 * 1024);
        let request = b"GET /health HTTP/1.1\r\nTraceParent: 00-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-bbbbbbbbbbbbbbbb-01\r\n\r\n";
        client.write_all(request).await.unwrap();

        let (tx, mut rx) = tokio::sync::mpsc::channel(8);
        let cfg = two_target_config();
        let target = resolve(&cfg, Some((Ipv4Addr::new(10, 99, 0, 100), 8481))).expect("alvo");
        let erro = relay_conn(
            relay_client,
            BackendQueFalhaAoEscrever,
            target,
            "original_dst",
            "10.99.0.100:8481".to_string(),
            &tx,
        )
        .await;
        assert!(erro.is_err(), "erro de I/O deve ser devolvido ao chamador");

        // Paridade com o `finally` do Python: o span sai mesmo com erro de I/O.
        let span = rx
            .try_recv()
            .expect("span enfileirado mesmo quando o relay termina em erro");
        assert_eq!(span.trace_id, "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa");
        assert_eq!(span.status, "error");
        assert_eq!(span.backend, "172.23.0.9:8481");
    }

    #[test]
    fn aceitar_loga_e_segue_em_erro_transiente() {
        let decisao: Option<u8> = aceitar(Err(io::Error::from(io::ErrorKind::ConnectionAborted)));
        assert!(
            decisao.is_none(),
            "erro transiente de accept nao pode encerrar o laco"
        );
        assert_eq!(aceitar(Ok(7u8)), Some(7));
    }

    #[test]
    fn hub_identity_cacheada_devolve_o_mesmo_buffer() {
        let primeira = hub_identity();
        let segunda = hub_identity();
        assert!(!primeira.is_empty());
        // Mesmo ponteiro = inicializada uma vez (nao abre socket UDP por span).
        assert!(
            std::ptr::eq(primeira.as_ptr(), segunda.as_ptr()),
            "hub_identity deve ser cacheada, nao recalculada por span"
        );
    }

    fn cfg_com_captura() -> GatewayConfig {
        let mut cfg = GatewayConfig::parse(
            r#"[{"vip":"10.99.0.100","dport":80,"backend_host":"172.23.0.3","backend_port":80}]"#,
            18081,
        )
        .unwrap();
        cfg.capture = vec![
            CaptureRule {
                ip: "172.23.0.9".to_string(),
                port: 8481,
            },
            CaptureRule {
                ip: "172.23.0.9".to_string(),
                port: 9091,
            },
        ];
        cfg
    }

    #[test]
    fn capture_parse_rejeita_ip_ou_porta_invalida_e_duplicado() {
        assert!(GatewayConfig::parse_capture(r#"[{"ip":"999.0.0.1","port":80}]"#).is_err());
        assert!(GatewayConfig::parse_capture(r#"[{"ip":"172.23.0.2","port":0}]"#).is_err());
        assert!(GatewayConfig::parse_capture(
            r#"[{"ip":"172.23.0.2","port":80},{"ip":"172.23.0.2","port":80}]"#
        )
        .is_err());
        assert!(GatewayConfig::parse_capture("not-json")
            .unwrap_err()
            .starts_with("GATEWAY_CAPTURE invalido"));
        let ip_err = GatewayConfig::parse_capture(r#"[{"ip":"999.0.0.1","port":80}]"#).unwrap_err();
        assert!(ip_err.starts_with("GATEWAY_CAPTURE invalido"), "{ip_err}");
        let port_err = GatewayConfig::parse_capture(r#"[{"ip":"172.23.0.2","port":0}]"#).unwrap_err();
        assert!(port_err.starts_with("GATEWAY_CAPTURE invalido"), "{port_err}");
    }

    #[test]
    fn capture_render_tproxy_por_ip_real_sem_fwmark() {
        let nft = render_nftables(&cfg_com_captura());
        assert!(nft.contains("ip daddr 172.23.0.9 tcp dport 8481 counter tproxy to :18081"));
        assert!(!nft.contains("mark"));
        // Captura e' identidade: sem DNAT para o proprio IP capturado.
        assert!(!nft.contains("dnat to 172.23.0.9:8481"));
        // Um drop-invalid por IP de destino, mesmo com dois dports.
        assert_eq!(
            nft.matches("ip daddr 172.23.0.9 ct state invalid counter drop")
                .count(),
            1
        );
    }

    #[test]
    fn capture_resolve_e_exato_e_vip_tem_precedencia() {
        let mut cfg = cfg_com_captura();
        cfg.capture.push(CaptureRule {
            ip: "10.99.0.100".to_string(),
            port: 80,
        });
        assert!(matches!(
            resolve_route(&cfg, Some((Ipv4Addr::new(10, 99, 0, 100), 80))),
            Some(Resolved::Vip(_))
        ));
        assert!(matches!(
            resolve_route(&cfg, Some((Ipv4Addr::new(172, 23, 0, 9), 8481))),
            Some(Resolved::Capture(_))
        ));
        assert!(resolve_capture(&cfg, Some((Ipv4Addr::new(172, 23, 0, 9), 8482))).is_none());
    }

    #[test]
    fn boot_liga_por_targets_ou_captura_e_from_flags_aceita_so_captura() {
        assert!(gateway_boot_enabled("", r#"[{"ip":"172.23.0.9","port":8481}]"#));
        assert!(gateway_boot_enabled(
            r#"[{"vip":"10.99.0.100","dport":80,"backend_host":"172.23.0.3","backend_port":80}]"#,
            ""
        ));
        assert!(!gateway_boot_enabled("", ""));
        let capture = GatewayConfig::parse_capture(r#"[{"ip":"172.23.0.9","port":8481}]"#).unwrap();
        let cfg = GatewayConfig::from_flags("", capture, 18081).unwrap();
        assert!(cfg.targets.is_empty());
        assert_eq!(cfg.capture.len(), 1);
        let cfg2 = GatewayConfig::from_flags(
            r#"[{"vip":"10.99.0.100","dport":80,"backend_host":"172.23.0.3","backend_port":80}]"#,
            Vec::new(),
            18081,
        )
        .unwrap();
        assert_eq!(cfg2.targets.len(), 1);

    }

    #[test]
    fn peer_routes_derivam_da_captura_e_env_e_override() {
        let rules = vec![
            CaptureRule { ip: "172.23.0.9".to_string(), port: 8481 },
            CaptureRule { ip: "172.23.0.9".to_string(), port: 9091 },
            CaptureRule { ip: "172.23.0.6".to_string(), port: 8080 },
        ];
        assert_eq!(
            peer_routes(&rules, "172.23.0.2", None),
            "172.23.0.9=172.23.0.2 172.23.0.6=172.23.0.2"
        );
        assert_eq!(
            peer_routes(&rules, "172.23.0.2", Some(" 10.0.0.9=10.0.0.2 ")),
            "10.0.0.9=10.0.0.2"
        );
        assert_eq!(peer_routes(&[], "172.23.0.2", None), "");
        // Override nao liga captura sozinho: sem regras, sem rotas.
        assert_eq!(peer_routes(&[], "172.23.0.2", Some("10.0.0.9=10.0.0.2")), "");
    }

    #[test]
    fn capture_span_marca_gateway_capture_real_ip() {
        let evento = SpanEvent {
            trace_id: "a".repeat(32),
            parent_id: "b".repeat(16),
            start_ns: 1,
            duration_ns: 1,
            status: "ok".to_string(),
            original: "172.23.0.9:8481".to_string(),
            vip: "172.23.0.9".to_string(),
            backend: "172.23.0.9:8481".to_string(),
            capture: true,
        };
        let row = span_event_to_row(evento);
        let attrs: serde_json::Value = serde_json::from_str(&row.attributes_json).unwrap();
        assert_eq!(attrs["gateway.capture"], "real_ip");
        assert!(
            attrs.get("gateway.vip").is_none(),
            "captura nao deve carregar gateway.vip: {attrs}"
        );

        let evento_vip = SpanEvent {
            trace_id: "a".repeat(32),
            parent_id: "b".repeat(16),
            start_ns: 1,
            duration_ns: 1,
            status: "ok".to_string(),
            original: "10.99.0.100:80".to_string(),
            vip: "10.99.0.100".to_string(),
            backend: "172.23.0.3:80".to_string(),
            capture: false,
        };
        let row_vip = span_event_to_row(evento_vip);
        let attrs_vip: serde_json::Value = serde_json::from_str(&row_vip.attributes_json).unwrap();
        assert!(attrs_vip.get("gateway.capture").is_none());
        assert_eq!(attrs_vip["gateway.vip"], "10.99.0.100");
    }
}
