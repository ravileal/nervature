//! Journal JSONL do canal ao vivo `/stream`.
//!
//! Cobertura: ordem por seq, contadores, canal cheio sem bloquear, lote e o envelope inalterado.

use std::path::PathBuf;
use std::time::Duration;

use nervature::stream::{StreamHub, StreamMessage};
use serde_json::{json, Value};

/// Contrato do canal do journal (distinto de `stream::CAPACITY`, que é o do broadcast/SSE).
const JOURNAL_CAPACITY: usize = 4096;

/// Lê o journal depois de o writer ter tido tempo de descarregar o canal.
fn journal_lines(path: &PathBuf) -> Vec<Value> {
    let texto = std::fs::read_to_string(path).expect("journal legível");
    texto
        .lines()
        .map(|linha| serde_json::from_str::<Value>(linha).expect("linha é JSON válido"))
        .collect()
}

#[tokio::test]
async fn journal_grava_em_ordem_de_seq() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("journal.jsonl");
    let (hub, writer) = nervature::stream::StreamHub::with_journal(path.clone());
    let task = tokio::spawn(async move { writer.run().await });
    for i in 0..10 {
        hub.publish("agent.chat", json!({"i": i}));
    }
    tokio::time::sleep(Duration::from_millis(200)).await;
    task.abort();

    let lines = journal_lines(&path);
    assert_eq!(lines.len(), 10);
    let seqs: Vec<u64> = lines
        .iter()
        .map(|l| l["seq"].as_u64().expect("seq numérico"))
        .collect();
    assert!(seqs.windows(2).all(|w| w[0] < w[1]), "seqs: {seqs:?}");
}

#[test]
fn sem_journal_nenhum_arquivo_e_contadores_zero() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("sem-journal.jsonl");

    let hub = StreamHub::new();
    let out = hub.publish("agent.chat", json!({"i": 0}));

    assert_eq!(out.journaled, 0);
    assert_eq!(out.journal_dropped, 0);
    assert!(!path.exists(), "StreamHub::new() não cria arquivo");
}

#[test]
fn canal_cheio_descarta_sem_bloquear_e_contabiliza() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cheio.jsonl");
    // Sem writer: o canal enche e o try_send descarta o excedente.
    let (hub, _writer) = StreamHub::with_journal(path);

    let mut journaled = 0;
    let mut dropped = 0;
    for i in 0..=JOURNAL_CAPACITY {
        let out = hub.publish("agent.chat", json!({"i": i}));
        journaled += out.journaled;
        dropped += out.journal_dropped;
    }

    assert_eq!(journaled, JOURNAL_CAPACITY as u64);
    assert_eq!(dropped, 1);
    assert_eq!(hub.presence().published, (JOURNAL_CAPACITY + 1) as u64);
}

#[tokio::test]
async fn lote_usa_to_json_e_mantem_envelope() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("lote.jsonl");
    let (hub, writer) = StreamHub::with_journal(path.clone());
    let task = tokio::spawn(async move { writer.run().await });
    let mut conexao = hub.connect(vec![]);

    let out = hub.publish_batch(
        "agent.chat",
        vec![json!({"i": 1}), json!({"i": 2}), json!({"i": 3})],
    );
    tokio::time::sleep(Duration::from_millis(200)).await;
    task.abort();

    assert_eq!(out.journaled, 3);
    assert_eq!(out.journal_dropped, 0);

    let esperadas: Vec<Value> = Vec::from_iter(
        std::iter::from_fn(|| conexao.rx.try_recv().ok()).map(|msg| StreamMessage::to_json(&msg)),
    );
    let lines = journal_lines(&path);
    assert_eq!(lines, esperadas);
    assert_eq!(lines.len(), 3);
    assert_eq!(lines[0]["payload"], json!({"i": 1}));
    assert_eq!(
        lines[0].as_object().expect("linha é objeto").keys().len(),
        4,
        "envelope continua {{topic, seq, received_em, payload}}"
    );
}

#[tokio::test]
async fn publicadores_concorrentes_gravam_80_seq_em_ordem() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("concorrente.jsonl");
    let (hub, writer) = StreamHub::with_journal(path.clone());
    let task = tokio::spawn(async move { writer.run().await });

    std::thread::scope(|scope| {
        for _ in 0..4 {
            let hub = hub.clone();
            scope.spawn(move || {
                for _ in 0..20 {
                    let out = hub.publish("agent.chat", json!({"concorrente": true}));
                    assert_eq!(out.journaled, 1);
                    assert_eq!(out.journal_dropped, 0);
                }
            });
        }
    });

    // Polling com deadline: o writer roda no mesmo runtime e precisa ceder para drenar o canal.
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        let escritas = std::fs::read_to_string(&path)
            .map(|texto| texto.lines().count())
            .unwrap_or(0);
        if escritas == 80 {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "writer não gravou 80 linhas antes do deadline (vistas: {escritas})"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    // Fechar o canal drena o que ficou na fila e encerra o writer sem sleep fixo.
    hub.close_journal();
    task.await.expect("writer encerra após close_journal");

    let lines = journal_lines(&path);
    assert_eq!(lines.len(), 80);
    let seqs: Vec<u64> = lines
        .iter()
        .map(|l| l["seq"].as_u64().expect("seq numérico"))
        .collect();
    assert!(seqs.windows(2).all(|w| w[0] < w[1]), "seqs: {seqs:?}");
    assert_eq!(seqs, (1..=80).collect::<Vec<u64>>());
}
