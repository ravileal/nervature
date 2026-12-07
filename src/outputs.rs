//! Saídas declarativas de um subscriber `kind=command`.
//!
//! O stdout de um command pode ir para N destinos, cada um declarado como
//! `{"kind": "event" | "stream", "topic": "<topico>"}`:
//!
//! - `stream` — fan-out ao vivo, fire-and-forget (o antigo `output_kind=stream`);
//! - `event`  — um event DURÁVEL por elemento do stdout, pelo caminho normal de ingestão
//!   (`service::ingest_event`), com idempotency key estável por (subscriber, event de origem,
//!   índice) — replay/retry não duplica.
//!
//! O par legado (`output_kind`/`output_topic`) continua aceito e é NORMALIZADO para um único sink
//! `{"kind":"stream","topic":<output_topic>}`. Declarar `outputs` e o par legado no mesmo
//! subscriber é ambíguo e vira erro — melhor recusar do que adivinhar qual dos dois manda.
//!
//! Regras de validação (create/PATCH e boot):
//! - `kind` fora de `{event, stream}` → erro;
//! - `topic` que não passa em `stream::valid_topic` → erro;
//! - lista vazia = ausente (não é erro);
//! - duplicata `(kind, topic)` → erro;
//! - `kind=event` exige topic que exista na tabela `topics`: um event publicado num tópico
//!   inexistente cairia em `unclassified` silencioso, que é exatamente o bug a evitar.

use serde::{Deserialize, Serialize};
use sqlx::SqlitePool;

use crate::models::NewSubscriberRequest;

pub const EVENT: &str = "event";
pub const STREAM: &str = "stream";

/// Um destino declarado para o stdout de um command.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct OutputSink {
    pub kind: String,
    pub topic: String,
}

/// Valida e normaliza (trim) a lista declarada. Lista vazia = "sem output", não é erro.
pub fn validate(sinks: &[OutputSink]) -> Result<Vec<OutputSink>, String> {
    let mut normalizados: Vec<OutputSink> = Vec::with_capacity(sinks.len());
    for sink in sinks {
        let kind = sink.kind.trim();
        let topic = sink.topic.trim();
        match kind {
            EVENT | STREAM => {}
            outro => {
                return Err(format!(
                    "outputs: kind invalid '{outro}' (use 'event' or 'stream')"
                ))
            }
        }
        if !crate::stream::valid_topic(topic) {
            return Err(format!(
                "outputs: topic invalid '{topic}' for kind={kind}: use letters, digits, '.', '_' or '-'"
            ));
        }
        let normalizado = OutputSink {
            kind: kind.to_string(),
            topic: topic.to_string(),
        };
        if normalizados.contains(&normalizado) {
            return Err(format!(
                "outputs: duplicated sink kind={kind} topic='{topic}'"
            ));
        }
        normalizados.push(normalizado);
    }
    Ok(normalizados)
}

/// Converte o par legado no sink único que ele sempre significou.
///
/// `output_kind` vazio com `output_topic` preenchido é o antigo "requires output_kind"; aqui vira
/// erro para o chamador decidir o código HTTP.
fn legacy_sinks(kind: Option<&str>, topic: Option<&str>) -> Result<Vec<OutputSink>, String> {
    let kind = kind.map(str::trim).unwrap_or_default();
    let topic = topic.map(str::trim).unwrap_or_default();

    if kind.is_empty() {
        if !topic.is_empty() {
            return Err("output_topic requires output_kind".to_string());
        }
        return Ok(Vec::new());
    }

    if kind != STREAM {
        return Err(format!(
            "output_kind invalid: '{kind}' (use 'stream'; other kinds belong in `outputs`)"
        ));
    }
    if topic.is_empty() {
        return Err("output_topic is required for output_kind=stream".to_string());
    }

    Ok(vec![OutputSink {
        kind: STREAM.to_string(),
        topic: topic.to_string(),
    }])
}

/// Resolve os sinks declarados por um subscriber.
///
/// Fonte única usada pelo create da API e pelo reconcile do boot: aceita `outputs` ou o par
/// legado, nunca os dois.
pub fn resolve(
    kind: &str,
    outputs: Option<&[OutputSink]>,
    output_kind: Option<&str>,
    output_topic: Option<&str>,
) -> Result<Vec<OutputSink>, String> {
    let declarou_outputs = outputs.is_some();
    let declarou_legado = output_kind.is_some() || output_topic.is_some();

    if declarou_outputs && declarou_legado {
        return Err(
            "outputs and output_kind/output_topic cannot be declared together (use `outputs`)"
                .to_string(),
        );
    }

    let sinks = match outputs {
        Some(outputs) => validate(outputs)?,
        None => legacy_sinks(output_kind, output_topic)?,
    };

    if !sinks.is_empty() && kind.trim() != "command" {
        return Err("outputs require kind=command".to_string());
    }

    Ok(sinks)
}

/// Sinks de um `NewSubscriberRequest` (create/PATCH).
pub fn from_request(req: &NewSubscriberRequest) -> Result<Vec<OutputSink>, String> {
    resolve(
        &req.kind,
        req.outputs.as_deref(),
        req.output_kind.as_deref(),
        req.output_topic.as_deref(),
    )
}

/// Sinks de uma linha JÁ GRAVADA: a coluna `outputs` quando presente, senão o par legado.
///
/// Nunca falha: uma linha antiga (ou torta) não pode derrubar o boot nem o dispatcher. JSON
/// inválido vira WARN e cai no par legado.
pub fn from_stored(
    outputs: Option<&str>,
    output_kind: Option<&str>,
    output_topic: Option<&str>,
) -> Vec<OutputSink> {
    if let Some(raw) = outputs.map(str::trim).filter(|s| !s.is_empty()) {
        match serde_json::from_str::<Vec<OutputSink>>(raw) {
            Ok(sinks) => match validate(&sinks) {
                Ok(sinks) if !sinks.is_empty() => return sinks,
                Ok(_) => {}
                Err(e) => tracing::warn!(
                    "outputs stored is invalid ({e}); falling back to output_kind/output_topic"
                ),
            },
            Err(e) => tracing::warn!(
                "outputs stored is not a JSON array ({e}); falling back to output_kind/output_topic"
            ),
        }
    }
    legacy_sinks(output_kind, output_topic).unwrap_or_default()
}

/// Serializa a lista para a coluna `outputs`. Lista vazia = NULL (mesmo que ausente).
pub fn to_json(sinks: &[OutputSink]) -> Option<String> {
    if sinks.is_empty() {
        None
    } else {
        serde_json::to_string(sinks).ok()
    }
}

/// Compara dois conjuntos de sinks ignorando a ordem: reordenar a lista no arquivo não é
/// divergência (a ordem de publicação é fixa: `event` antes de `stream`).
pub fn same(a: &[OutputSink], b: &[OutputSink]) -> bool {
    let mut a = a.to_vec();
    let mut b = b.to_vec();
    a.sort();
    b.sort();
    a == b
}

/// `kind=event` só publica num tópico que existe na tabela `topics`.
///
/// Sem esta checagem o event seria aceito e cairia em `unclassified`, ou seja, o stdout do
/// command "sumiria" num tópico que ninguém declarou — falha silenciosa, a pior espécie.
pub async fn validate_event_topics(
    pool: &SqlitePool,
    sinks: &[OutputSink],
) -> Result<(), String> {
    for sink in sinks.iter().filter(|s| s.kind == EVENT) {
        match crate::db::find_topic_por_name(pool, &sink.topic).await {
            Ok(Some(_)) => {}
            Ok(None) => {
                return Err(format!(
                    "outputs: topic '{}' does not exist (kind=event requires a provisioned topic)",
                    sink.topic
                ))
            }
            Err(e) => {
                return Err(format!(
                    "outputs: failure to check topic '{}': {e}",
                    sink.topic
                ))
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sink(kind: &str, topic: &str) -> OutputSink {
        OutputSink {
            kind: kind.to_string(),
            topic: topic.to_string(),
        }
    }

    fn request(
        outputs: Option<Vec<OutputSink>>,
        output_kind: Option<&str>,
        output_topic: Option<&str>,
    ) -> NewSubscriberRequest {
        NewSubscriberRequest {
            name: "cmd".to_string(),
            url: None,
            secret: None,
            max_attempts: None,
            backoff_ms: None,
            kind: "command".to_string(),
            command: Some("x".to_string()),
            timeout_ms: None,
            outputs,
            output_kind: output_kind.map(str::to_string),
            output_topic: output_topic.map(str::to_string),
        
            docker: None,
            env: Vec::new(),
            data_dir: None,
}
    }

    #[test]
    fn kind_invalido_e_recusado() {
        let req = request(Some(vec![sink("queue", "a.b")]), None, None);
        let erro = from_request(&req).expect_err("kind invalido deveria falhar");
        assert!(erro.contains("kind invalid 'queue'"), "{erro}");
        assert!(erro.contains("event"), "{erro}");
        assert!(erro.contains("stream"), "{erro}");
    }

    #[test]
    fn topic_invalido_e_recusado() {
        let req = request(Some(vec![sink("stream", "a/b")]), None, None);
        let erro = from_request(&req).expect_err("topic invalido deveria falhar");
        assert!(erro.contains("topic invalid 'a/b'"), "{erro}");
    }

    #[test]
    fn duplicata_kind_topic_e_recusada() {
        let req = request(
            Some(vec![sink("event", "b"), sink("event", " b ")]),
            None,
            None,
        );
        let erro = from_request(&req).expect_err("duplicata deveria falhar");
        assert!(erro.contains("duplicated"), "{erro}");
    }

    #[test]
    fn outputs_e_par_legado_juntos_e_ambiguo() {
        let req = request(
            Some(vec![sink("stream", "s")]),
            Some("stream"),
            Some("s"),
        );
        let erro = from_request(&req).expect_err("ambiguidade deveria falhar");
        assert!(erro.contains("cannot be declared together"), "{erro}");
    }

    #[test]
    fn lista_vazia_e_o_mesmo_que_ausente() {
        assert!(from_request(&request(Some(Vec::new()), None, None))
            .expect("lista vazia")
            .is_empty());
        assert!(from_request(&request(None, None, None))
            .expect("ausente")
            .is_empty());
    }

    #[test]
    fn par_legado_normaliza_para_um_sink_de_stream() {
        let sinks = from_request(&request(None, Some("stream"), Some("anime.progress")))
            .expect("legado valido");
        assert_eq!(sinks, vec![sink(STREAM, "anime.progress")]);
    }

    #[test]
    fn legado_sem_topic_ou_com_topic_orfao_e_recusado() {
        assert!(from_request(&request(None, Some("stream"), None)).is_err());
        assert!(from_request(&request(None, None, Some("s"))).is_err());
        assert!(from_request(&request(None, Some("event"), Some("b"))).is_err());
    }

    #[test]
    fn output_exige_kind_command() {
        let mut req = request(Some(vec![sink("stream", "s")]), None, None);
        req.kind = "webhook".to_string();
        assert!(from_request(&req).is_err());
    }

    #[test]
    fn from_stored_prefere_outputs_e_cai_no_legado_quando_nao_ha_json() {
        assert_eq!(
            from_stored(Some(r#"[{"kind":"event","topic":"b"}]"#), Some("stream"), Some("s")),
            vec![sink(EVENT, "b")]
        );
        assert_eq!(
            from_stored(None, Some("stream"), Some("s")),
            vec![sink(STREAM, "s")]
        );
        assert_eq!(from_stored(Some("not json"), Some("stream"), Some("s")), vec![sink(STREAM, "s")]);
        assert!(from_stored(None, None, None).is_empty());
    }

    #[test]
    fn same_ignora_a_ordem() {
        assert!(same(
            &[sink("event", "b"), sink("stream", "s")],
            &[sink("stream", "s"), sink("event", "b")]
        ));
        assert!(!same(&[sink("event", "b")], &[sink("event", "c")]));
    }

    #[tokio::test]
    async fn event_para_topico_inexistente_e_recusado() {
        let dir = tempfile::tempdir().expect("dir");
        let pool = crate::db::init(dir.path().join("outputs.db").to_str().unwrap())
            .await
            .expect("banco");
        crate::db::create_topic(&pool, "existe", None)
            .await
            .expect("topic");

        validate_event_topics(&pool, &[sink("event", "existe"), sink("stream", "livre")])
            .await
            .expect("topic existente e stream livre passam");

        let erro = validate_event_topics(&pool, &[sink("event", "nao_existe")])
            .await
            .expect_err("topic inexistente deveria falhar");
        assert!(erro.contains("nao_existe"), "{erro}");
    }
}
