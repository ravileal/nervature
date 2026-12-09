//! Formatter Prometheus puro: converte o `Value` de `api::coletar_metrics` em texto
//! exposition 0.0.4. Nenhuma query, nenhum I/O, nenhuma dependência nova.
//!
//! Decisão de cardinalidade (ver spec §Formato): `destination` em `proxied_requests`
//! é arbitrário (host:porta/URL vindos do proxy), então o label `destino` é **omitido**:
//! expor cada destino criaria uma série por URL e quebraria o contrato de baixa
//! cardinalidade. O total é publicado como `nervature_proxied_requests_total` sem
//! label (alias de `nervature_proxied_total`), preservando os dois nomes do contrato.
//! `status` de `deliveries` vem de um conjunto fechado e mantém o label, escapado.

use serde_json::Value;
use std::fmt::Write as _;

const PREFIX: &str = "nervature_";

/// Escapa valor de label segundo Prometheus: apenas `\\`, `\"` e `\n`.
/// CR não tem escape definido no formato: permanece literal (nunca vira `\r` escapado).
pub fn escape_label_value(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}

fn int_field(value: &Value, key: &str) -> Option<i64> {
    value.get(key).and_then(Value::as_i64)
}

fn push_type(out: &mut String, name: &str, kind: &str) {
    let _ = writeln!(out, "# TYPE {PREFIX}{name} {kind}");
}

/// Contadores escalares e gauges: TYPE + valor, ou nada quando o campo é inválido.
fn push_scalar(out: &mut String, name: &str, total: Option<i64>, kind: &str) {
    let Some(total) = total else { return };
    push_type(out, name, kind);
    let _ = writeln!(out, "{PREFIX}{name} {total}");
}

/// `deliveries` agrupado por status: conjunto fechado, label mantido e escapado.
/// Ordenação por status torna a saída determinística mesmo se o mapa mudar de ordem.
fn push_deliveries(out: &mut String, deliveries: Option<&Value>) {
    let Some(Value::Object(map)) = deliveries else {
        return;
    };
    let mut rows: Vec<(&str, i64)> = map
        .iter()
        .filter_map(|(status, total)| total.as_i64().map(|n| (status.as_str(), n)))
        .collect();
    rows.sort_by(|a, b| a.0.cmp(b.0));
    if rows.is_empty() {
        return;
    }
    push_type(out, "deliveries_total", "counter");
    for (status, total) in rows {
        let _ = writeln!(
            out,
            "{PREFIX}deliveries_total{{status=\"{}\"}} {total}",
            escape_label_value(status)
        );
    }
}

/// Converte o JSON de `coletar_metrics` em linhas de texto Prometheus.
/// Entrada inválida é ignorada campo a campo: nunca faz panic.
pub fn to_prometheus(value: &Value) -> String {
    let mut out = String::new();
    push_scalar(
        &mut out,
        "events_total",
        int_field(value, "events_total"),
        "counter",
    );
    push_scalar(
        &mut out,
        "attempts_total",
        int_field(value, "attempts_total"),
        "counter",
    );
    // Entidades presentes agora são gauges, não contadores monotônicos.
    push_scalar(&mut out, "topics", int_field(value, "topics"), "gauge");
    push_scalar(
        &mut out,
        "subscribers",
        int_field(value, "subscribers"),
        "gauge",
    );
    push_scalar(
        &mut out,
        "proxied_total",
        int_field(value, "proxied_total"),
        "counter",
    );
    // Ver decisão de cardinalidade no cabeçalho do módulo: sem label `destino`.
    push_scalar(
        &mut out,
        "proxied_requests_total",
        int_field(value, "proxied_total"),
        "counter",
    );
    push_deliveries(&mut out, value.get("deliveries"));
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn sample() -> Value {
        json!({
            "events_total": 3,
            "attempts_total": 7,
            "topics": 2,
            "subscribers": 5,
            "proxied_total": 11,
            "deliveries": {"pending": 4, "done": 2, "x\"y\nz": 1},
            "proxied": {"http://example.invalid:8080": 11}
        })
    }

    #[test]
    fn counters_have_prefix_and_identical_values() {
        let out = to_prometheus(&sample());
        for line in [
            "nervature_events_total 3",
            "nervature_attempts_total 7",
            "nervature_topics 2",
            "nervature_subscribers 5",
            "nervature_proxied_total 11",
            "nervature_proxied_requests_total 11",
        ] {
            assert!(out.lines().any(|l| l == line), "faltou {line:?} em {out:?}");
        }
    }

    #[test]
    fn type_lines_distinguish_counters_from_gauges() {
        let out = to_prometheus(&sample());
        for line in [
            "# TYPE nervature_events_total counter",
            "# TYPE nervature_attempts_total counter",
            "# TYPE nervature_proxied_total counter",
            "# TYPE nervature_proxied_requests_total counter",
            "# TYPE nervature_deliveries_total counter",
            "# TYPE nervature_topics gauge",
            "# TYPE nervature_subscribers gauge",
        ] {
            assert!(out.contains(line), "faltou {line:?} em {out:?}");
        }
    }

    #[test]
    fn delivery_label_is_escaped_and_sorted() {
        let out = to_prometheus(&sample());
        assert!(
            out.contains("nervature_deliveries_total{status=\"x\\\"y\\nz\"} 1"),
            "label escapado ausente em {out:?}"
        );
        let done = out.find("{status=\"done\"}").expect("status done");
        let pending = out.find("{status=\"pending\"}").expect("status pending");
        let quoted = out.find("{status=\"x\\\"y").expect("status com aspas");
        assert!(
            done < pending && pending < quoted,
            "ordem instável em {out:?}"
        );
    }

    #[test]
    fn high_cardinality_destino_label_is_absent() {
        let out = to_prometheus(&sample());
        assert!(
            out.lines()
                .any(|l| l == "nervature_proxied_requests_total 11"),
            "teste vacuo: total proxied deve existir: {out:?}"
        );
        assert!(
            !out.contains("destino="),
            "label de alta cardinalidade vazou: {out:?}"
        );
        assert!(
            !out.contains("example.invalid"),
            "destino arbitrário vazou: {out:?}"
        );
    }

    #[test]
    fn output_is_deterministic() {
        let first = to_prometheus(&sample());
        assert!(
            !first.is_empty(),
            "teste vacuo: formatter deve emitir linhas"
        );
        assert_eq!(first, to_prometheus(&sample()));
    }

    #[test]
    fn malformed_json_does_not_panic_or_emit_fake_values() {
        let out = to_prometheus(&json!({
            "events_total": 9,
            "attempts_total": "x",
            "topics": null,
            "deliveries": [1, 2],
            "proxied": 5
        }));
        assert!(
            out.lines().any(|l| l == "nervature_events_total 9"),
            "campo válido sumiu: {out:?}"
        );
        assert!(
            !out.contains("nervature_attempts_total"),
            "valor falso: {out:?}"
        );
        assert!(
            !out.contains("nervature_deliveries_total"),
            "série inválida: {out:?}"
        );
    }

    #[test]
    fn escapes_only_valid_prometheus_sequences() {
        let out = escape_label_value("a\\b\"c\nd\re");
        assert!(out.contains("\\\\"), "escape de \\ ausente: {out:?}");
        assert!(out.contains("\\\""), "escape de \" ausente: {out:?}");
        assert!(out.contains("\\n"), "escape de \\n ausente: {out:?}");
        assert!(!out.contains("\\r"), "escape inválido de \\r: {out:?}");
        assert!(out.contains('\r'), "CR deve permanecer literal: {out:?}");
    }

    #[test]
    fn formatter_emits_only_valid_label_escapes() {
        let value = json!({
            "events_total": 1,
            "deliveries": {"x\"y\nz\rw": 1}
        });
        let out = to_prometheus(&value);
        assert!(
            out.contains("status=\"x\\\"y\\nz"),
            "escapes válidos ausentes: {out:?}"
        );
        assert!(
            !out.contains("\\r"),
            "escape inválido de \\r na saída: {out:?}"
        );
        assert!(out.contains('\r'), "CR deve permanecer literal: {out:?}");
    }
}
