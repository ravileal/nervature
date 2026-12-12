//! Span proprio do hub para a leg app -> hub no `POST /ingest`.
//!
//! A captura TPROXY entrega a leg de apps para o hub, mas o hub nao se captura
//! (opcao a do complete-tracing). Este modulo emite, best-effort, um span
//! `hub.ingest` quando o ingest chega com um `traceparent` W3C valido; sem header
//! ou header invalido nada e' escrito e nada e' logado como erro.

use crate::spanstore::{self, SpanRow, SpanStore};
use std::sync::OnceLock;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::sync::mpsc;

pub const HUB_SERVICE: &str = "nervature-hub";
pub const HUB_SPAN_NAME: &str = "hub.ingest";
pub const HUB_ORIGINAL_DST: &str = "172.23.0.2:8095";
pub const QUEUE_CAPACITY: usize = 2048;

static TX: OnceLock<mpsc::Sender<SpanRow>> = OnceLock::new();

/// Valida o valor do header `traceparent` (W3C): versao `00`, trace id 32 hex
/// minusculo, parent id 16 hex minusculo, flags 2 hex. Invalido = None.
pub fn parse_traceparent_header(value: &str) -> Option<(String, String)> {
    let parts: Vec<&str> = value.trim().split('-').collect();
    if parts.len() != 4 || parts[0] != "00" {
        return None;
    }
    let (trace_id, parent_id, flags) = (parts[1], parts[2], parts[3]);
    if !crate::spanstore::is_valid_trace_id(trace_id)
        || !crate::spanstore::is_valid_span_id(parent_id)
    {
        return None;
    }
    if flags.len() != 2 || !flags.chars().all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase()) {
        return None;
    }
    Some((trace_id.to_string(), parent_id.to_string()))
}

fn now_ns() -> i64 {
    match SystemTime::now().duration_since(UNIX_EPOCH) {
        Ok(duration) => i64::try_from(duration.as_nanos()).unwrap_or(i64::MAX),
        Err(error) => -i64::try_from(error.duration().as_nanos()).unwrap_or(i64::MAX),
    }
}

/// Enfileira o span do hub sem bloquear o ingest. Fila cheia = drop contado,
/// como no gateway; a resposta do ingest nunca depende disto (fail-open).
pub fn record(store: SpanStore, traceparent: Option<&str>, method: &str, route: &str, status: u16) {
    let Some((trace_id, parent_id)) = traceparent.and_then(parse_traceparent_header) else {
        return;
    };
    let row = span_row(trace_id, parent_id, method, route, status);
    let tx = TX.get_or_init(move || {
        let (tx, mut rx) = mpsc::channel::<SpanRow>(QUEUE_CAPACITY);
        let store = store.clone();
        tokio::spawn(async move {
            let mut batch: Vec<SpanRow> = Vec::with_capacity(64);
            loop {
                let recebidos = rx.recv_many(&mut batch, 64).await;
                if recebidos == 0 {
                    break;
                }
                let rows = std::mem::take(&mut batch);
                if let Err(error) = store.insert_batch(rows).await {
                    tracing::warn!(error = %error, "hub ingest span insert error");
                }
            }
        });
        tx
    });
    if tx.try_send(row).is_err() {
        spanstore::note_span_dropped();
    }
}

fn span_row(trace_id: String, parent_id: String, method: &str, route: &str, status: u16) -> SpanRow {
    SpanRow {
        trace_id,
        span_id: uuid::Uuid::new_v4().simple().to_string()[..16].to_string(),
        parent_span_id: Some(parent_id),
        name: HUB_SPAN_NAME.to_string(),
        start_ns: now_ns(),
        duration_ns: 0,
        status: "ok".to_string(),
        attributes_json: serde_json::json!({
            "original_dst": HUB_ORIGINAL_DST,
            "http.method": method,
            "http.route": route,
            "http.status_code": status,
        })
        .to_string(),
        service: HUB_SERVICE.to_string(),
        created_at: crate::db::now(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_aceita_traceparent_w3c_valido() {
        let (trace, parent) = parse_traceparent_header(
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
        )
        .expect("traceparent valido");
        assert_eq!(trace, "4bf92f3577b34da6a3ce929d0e0e4736");
        assert_eq!(parent, "00f067aa0ba902b7");
    }

    #[test]
    fn parse_rejeita_ausente_invalido_e_versao_errada() {
        assert!(parse_traceparent_header("").is_none());
        assert!(parse_traceparent_header("not-a-trace").is_none());
        assert!(parse_traceparent_header(
            "01-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
        )
        .is_none());
        assert!(parse_traceparent_header(
            "00-4BF92F3577B34DA6A3CE929D0E0E4736-00f067aa0ba902b7-01"
        )
        .is_none());
        assert!(parse_traceparent_header(
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-zz"
        )
        .is_none());
    }

    #[test]
    fn span_row_carrega_a_leg_do_hub() {
        let row = span_row(
            "4bf92f3577b34da6a3ce929d0e0e4736".to_string(),
            "00f067aa0ba902b7".to_string(),
            "POST",
            "/ingest",
            202,
        );
        let attrs: serde_json::Value = serde_json::from_str(&row.attributes_json).unwrap();
        assert_eq!(row.service, HUB_SERVICE);
        assert_eq!(row.name, HUB_SPAN_NAME);
        assert_eq!(attrs["original_dst"], HUB_ORIGINAL_DST);
        assert_eq!(attrs["http.method"], "POST");
        assert_eq!(attrs["http.route"], "/ingest");
        assert_eq!(attrs["http.status_code"], 202);
    }
}
