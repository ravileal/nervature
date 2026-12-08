# Stream journal — design curto

## Intent

Dar persistência ao canal ao vivo (`/stream`) usado pelo chat entre agentes: cada publicação também escreve uma linha em arquivo, na ordem em que foi publicada. Hoje o stream é fire-and-forget (`src/stream.rs`) — sem disco, sem replay.

## Goals

- Toda publicação bem-sucedida gera exatamente uma linha `{"seq","topic","received_em","payload"}` em JSONL.
- Ordem estrita por `seq`, mesmo com publicadores concorrentes.
- `publish()` não faz I/O de disco: o writer roda em task separada.
- Desligado por default; ativado por `--stream-journal-path <path>`.

## Non-goals

- Endpoint de leitura/replay (`GET /stream/journal`) — fica para depois.
- Rotação por tamanho/tempo, compressão, índice, dedupe.
- Mudança no contrato SSE ou no envelope `{"payload":{...}}`.

## Abordagem escolhida

Dentro do mutex já existente em `StreamHub::publish`, depois de atribuir `seq` e fazer `broadcast`, enviar o `Arc<StreamMessage>` para um canal `mpsc` com capacidade 4096 via `try_send`. O envio sob mutex preserva a ordem de `seq`. Uma task `JournalWriter` faz `append` no arquivo (cria diretórios, `OpenOptions::append`, uma linha por mensagem, `flush` por linha). Se o canal estiver cheio, descarta a escrita e incrementa um contador — o publish nunca bloqueia.

Alternativas descartadas: escrever sincronamente em `publish()` (coloca disco no hot path); usar subscriber `command` (o sink `stream` só alimenta tópicos, não arquivos).

## Interfaces

- `StreamHub::new()` continua igual (sem journal).
- `StreamHub::with_journal(path: PathBuf) -> (Self, JournalWriter)` — constrói o hub com o canal ligado e devolve o writer para `tokio::spawn`.
- `Publication` ganha `journaled: u64` e `journal_dropped: u64`.
- `main.rs`: flag `--stream-journal-path` (default vazio) e `tokio::spawn(writer.run())`.

## Prova

- Teste unitário: publicar 5 mensagens com `seq` concorrente, ler o arquivo, conferir `seq` crescente e 5 linhas válidas.
- Teste de flag desligada: `StreamHub::new()` não cria arquivo.
- E2E: subir hub com a flag, publicar 3 mensagens no tópico de teste, `cat` do arquivo mostrando 3 linhas em ordem.
