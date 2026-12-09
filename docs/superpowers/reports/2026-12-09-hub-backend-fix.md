# Review whole-branch — hub as trace backend: dono único do span do executor

Data: 2026-12-09. Lane: `feat/hub-backend`, worktree `~/projects/.worktrees/nervature-hub-backend`, HEAD de partida `c7f7727`. Artefato `.superpowers/sdd` inexistente; relatório neste caminho.

## Decisão executada

O executor é o dono único de `nervature.executor.task`: o entrypoint mede `/runner.py` e posta o span em `POST /trace/spans/ingest`. O hub gera e propaga o `TRACEPARENT` no `docker run`, mas não cria nem insere esse span. Antes do fix, o trace de um run amostrado continha dois spans (`api.rs` + entrypoint) e `/wide` somava `phases_ms.executor` duas vezes.

## Findings → correção

1. **Critical — span duplicado:** removidos `child_pending`, `executor_child_span` e o `insert_batch` do `run_command` (`src/api.rs`). Removido o helper `executor_child_span` e o contador `spans_dropped_unsampled_total` de `src/otel.rs` (ponto de decisão duplicado extinto). `tests/spanstore_ingest.rs` agora afirma zero linhas de executor antes/durante/depois de `/run` (sucesso e falha). `scripts/hub-backend-e2e.sh` acrescenta o caminho real `POST /run`.
2. **Important — exceções não capturadas:** todo o POST (URL, Request e urlopen) passou a estar sob `try/except Exception`; URL sem scheme e header com newline viram `drop reason=ingest_excecao` e o exit code do runner segue intacto.
3. **Minor — TRACEPARENT vazio:** `parse_traceparent` trata vazio/ausente como no-op silencioso (sem aviso, sem POST).
4. **Minor — resposta e drop:** 2xx `{"enabled":false,"accepted":0}` virou `drop reason=ingest_desabilitado`; corpo de `HTTPError` é fechado em `finally`; `DROP_COUNT/total` redundante foi removido.
5. **Comentário obsoleto:** doc de `post_trace_spans_ingest` e comentário do `docker run` atualizados; spec, plano, `roadmap-next.md` e docs da fase anterior receberam o ruling de dono único (com nota de supersessão onde o texto é histórico).

## Medições

- RED Rust: `cargo test --test spanstore_ingest ingest_and_executor_child_cover_all_states` EXIT=101, 0 passed / 1 failed — `left: 1, right: 0` em `DURANTE: o hub gravou span do executor no /run`. Primeira tentativa do teste foi inválida (tabela `spans` ainda não criada) e foi corrigida no helper antes de re-medir.
- RED entrypoint: `bash tests/hub-backend-entrypoint.sh` EXIT=1, 45 PASS / 8 FAIL (`empty_tp`, `bad_url`, `bad_header`, `ingest_disabled`). `bash -n` EXIT=0; `py_compile` EXIT=0.
- RED E2E: `bash scripts/hub-backend-e2e.sh` EXIT=1 — `FALHA: /run gravou 2 spans do executor (esperado 1)`.
- GREEN focado: Rust 1 passed / 0 failed; entrypoint EXIT=0 com `RESULT PASS checks=53` (53 PASS / 0 FAIL).
- GREEN suíte: `cargo test --workspace` 608 passed / 0 failed; `cargo test --workspace --features otel-mock` 609 passed / 0 failed. Uma rodada paralela teve `nrv_chat_wait::json_output_has_stable_structure` flaky sob contenção com `docker build`; o teste isolado e as duas rodadas seriais seguintes passaram.
- GREEN E2E: imagem local nova `hub-executor:local-otel-fix` (build, sem push) → `E2E_OK flags01_db_rows=1 flags00_spans=0 flags00_db_rows=0 run_task_spans=1 run_trace_spans=1 run_port=47047 token_leak=no`.
- Estáticos: `git diff --check` EXIT=0; `bash -n` dos dois scripts EXIT=0; `python3 -m py_compile` EXIT=0; `cargo fmt --check` sem diffs em `src/otel.rs` e `tests/spanstore_ingest.rs` (diffs pré-existentes em `api.rs:81,664` e outros arquivos intactos).

## Como o E2E prova um span por run via `/run`

O hub é subido com `--executor-image`, `--executor-network host`, `--executor-scripts` e `--executor-env` para `NERVATURE_TOKEN`, `NERVATURE_HUB_URL` e `EVENT_HUB_SCRIPTS_DIR`, num DB novo e porta dinâmica. Um `POST /run` real dispara o `docker run` da imagem; o hub gera o `TRACEPARENT` amostrado e só o entrypoint posta o span. A prova é dupla: `SELECT COUNT(*) ... WHERE name='nervature.executor.task'` no DB do run retorna 1, e `/trace/<id>/spans` devolve exatamente 1 span desse nome com `status=ok`, `parent_span_id` válido e `trace_id` igual ao do DB. `/wide` é conferido contra a soma das durações dos spans `nervature.executor.*` lidos em `/spans` (`phases_ms.executor` bate com um span, não com o dobro). O RED do mesmo cenário gravou 2, tornando a asserção não-circular.

## Self-review e escopo

Diff revisado por arquivo: nenhuma remoção fora do ruling; apenas o helper do hub e seu contador saíram, com os testes correspondentes. Fonte embutida no Dockerfile confere byte a byte com `docker/hub-executor-ingest.py`. Nenhuma porta nova de serviço, backend externo, push, deploy, merge em `develop`/`main`, recreate, plex ou host 8097. Nenhum container de produção tocado.

## Concerns

- `nrv_chat_wait` é intermitente sob carga (múltiplos processos CLI com timeout de 1–5 s); passou isolado e nas suítes seriais. Não é regressão desta frente.
- `cargo fmt --check` já tinha diffs pré-existentes em vários arquivos, inclusive `src/api.rs`; nenhum deles está nas linhas alteradas aqui.
- A imagem `hub-executor:local-otel-fix` existe só no Docker local para o E2E; o rollout (rebuild/recreate do `hub`) segue como decisão do operador.
