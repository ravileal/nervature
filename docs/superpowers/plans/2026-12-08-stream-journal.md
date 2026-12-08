# Stream Journal Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development. Steps use checkbox (`- [ ]`) syntax.

**Goal:** persistir cada publicação do `/stream` em JSONL, em ordem de `seq`, sem bloquear o publish.

**Architecture:** `StreamHub` ganha um canal `mpsc` opcional; `publish` envia a mensagem sob o mutex já existente (garante ordem), e uma task `JournalWriter` faz append. Flag CLI desligada por default.

**Tech Stack:** Rust, tokio mpsc, tokio::task, serde_json, clap.

**Spec:** `docs/superpowers/specs/2026-12-08-stream-journal-design.md`

## Global Constraints

- Não mudar o contrato SSE nem o envelope `{"payload":{...}}`.
- `publish()` nunca faz I/O de disco nem bloqueia.
- Flag `--stream-journal-path` vazia = sem journal, sem criar arquivo.
- Commits com paths explícitos; sem push/merge.

## Review Focus

- Ordem sob publicadores concorrentes (seq crescente no arquivo).
- Publish não bloqueia quando o writer está lento (canal cheio descarta e contabiliza).
- Arquivo inexistente no boot com flag ligada é criado; diretório é criado.
- Flag desligada não cria arquivo algum.
- Linhas são JSON válido e uma por publicação.

---

### Task 1: Journal no StreamHub + flag CLI

**Files:**
- Modify: `src/stream.rs`
- Modify: `src/main.rs`
- Test: `tests/stream_journal.rs` (novo)

**Interfaces:**
- Consumes: `StreamHub::new/publish/publish_batch` existentes.
- Produces: `StreamHub::with_journal(path) -> (Self, JournalWriter)`, `JournalWriter::run()`, `Publication.journaled/.journal_dropped`.

- [ ] **Step 1: Escrever teste que falha**

```rust
#[tokio::test]
async fn journal_grava_em_ordem_de_seq() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("journal.jsonl");
    let (hub, writer) = event_hub::stream::StreamHub::with_journal(path.clone());
    // usar namespace nervature::
    let task = tokio::spawn(async move { writer.run().await });
    for i in 0..10 { hub.publish("agent.chat", serde_json::json!({"i": i})); }
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    task.abort();
    let lines: Vec<_> = std::fs::read_to_string(&path).unwrap().lines().map(|l| serde_json::from_str::<serde_json::Value>(l).unwrap()).collect();
    assert_eq!(lines.len(), 10);
    let seqs: Vec<u64> = lines.iter().map(|l| l["seq"].as_u64().unwrap()).collect();
    assert!(seqs.windows(2).all(|w| w[0] < w[1]));
}
```

- [ ] **Step 2: Rodar e ver falhar**

Run: `cargo test --test stream_journal`
Expected: FAIL — `with_journal` não existe.

- [ ] **Step 3: Implementar**

Em `src/stream.rs`: campo `journal: Option<mpsc::Sender<Arc<StreamMessage>>>`; `with_journal` cria canal 4096; `publish` envia sob `self.lock()`; `Publication` ganha os dois contadores; `JournalWriter::run()` faz `create_dir_all`, `OpenOptions::append`, escreve `serde_json::to_string(&msg.to_json())` + `\n`, flush. Em `src/main.rs`: flag `--stream-journal-path` e spawn do writer.

- [ ] **Step 4: Rodar teste**

Run: `cargo test --test stream_journal && cargo test --lib`
Expected: PASS; lib 125/125.

- [ ] **Step 5: Commitar**

```bash
git add src/stream.rs src/main.rs tests/stream_journal.rs
git commit -m "feat(stream): persist published messages to JSONL journal"
```

### Task 2: Docs e verificação E2E

**Files:**
- Modify: `README.md`
- Test: comando E2E manual

- [ ] **Step 1: Documentar a flag**

`README.md`: nova linha na tabela de flags com `--stream-journal-path`, padrão vazio, e nota de que cada publicação grava uma linha JSONL em ordem.

- [ ] **Step 2: Provar E2E**

Run: iniciar binário com `--stream-journal-path /tmp/opencode/stream-journal.jsonl`, publicar 3 mensagens via `POST /stream/agent.chat` (docker exec ou porta local), parar, `cat` do arquivo.
Expected: 3 linhas, `seq` 1..3, payloads na ordem publicada.

- [ ] **Step 3: Commitar**

```bash
git add README.md
git commit -m "docs: document stream journal flag"
```
