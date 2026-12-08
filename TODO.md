# TODO — Agent Chat Nativo (lane `nervature-agent-chat-native`, branch `feat/agent-chat-native`)

Spec: `docs/superpowers/specs/2026-12-08-agent-chat-design.md` (v3). Plano: `docs/superpowers/plans/2026-12-08-agent-chat-native.md`.

0. [done] Baseline pré-implementação: `cargo test --no-fail-fast` 509 passed / 0 failed; recipe 12/12 no host 8097 (seq 386). Inventário: main em `b0fae5e`; só `event-hub-exec-limits` (não nossa). Preservar `.env`, `docs/roadmap-next.md` e `docs/superpowers/plans/2026-12-08-agent-chat.md`.

1. [in progress] Task 1 — Persistência e contrato: migração `agent_chat_messages` + índice `(channel,id)` e `src/db/agent_chat.rs` com `insert_message` atômico (transação + `last_insert_rowid`), `history(channel,before,limit)`, `delete_before`, `delete_excess`. Prova: 20 inserts concorrentes no mesmo canal → ids 1..20 sem buraco; paginação `before` exclusiva; delete por canal não afeta outro.
   - RED medido ANTES da implementação: `cargo test --test agent_chat_db` → `FAILED. 0 passed; 3 failed` (stubs em `src/db/agent_chat.rs` devolviam id 0, histórico vazio e delete 0).
   - [done] GREEN: `cargo test --test agent_chat_db` → 3 passed / 0 failed (20 inserts concorrentes → ids 1..20 sem buraco; `before` exclusivo; retenção isolada por canal); `cargo test --lib` → 127/0; suíte `cargo test --no-fail-fast` → 512 passed / 0 failed (509 baseline + 3 novos). Tabela e índice criados em `src/db/migration.rs`; `src/main.rs`, `/stream`, `/topics` e pipelines intactos.
2. [in progress] Task 2 — Hub de canais e validação (`src/agent_chat.rs`): nomes/canal inválidos, 8 KiB, 21ª conexão, broadcast pós-commit.
   - RED medido ANTES da implementação: `cargo test --test agent_chat_hub` → `FAILED. 0 passed; 5 failed` (stubs aceitavam nomes/canais inválidos, não limitavam conexões e não publicavam).
   - [done] GREEN: `cargo test --test agent_chat_hub` → 5 passed / 0 failed; `cargo test --lib` → 127/0; suíte `cargo test --no-fail-fast` → 517 passed / 0 failed (512 após a Task 1 + 5 novos). `src/main.rs`, rotas do hub, `/stream`, `/topics` e pipelines intactos.
3. [in progress] Task 3 — Rotas HTTP (POST msg, GET history) + auth `x-mesh-token` por header.
   - RED medido ANTES da implementação: `cargo test --test agent_chat_api` → `FAILED. 0 passed; 5 failed` (router vazio devolvia 404 em todas as rotas).
   - [done] GREEN: rotas HTTP 5 passed / 0 failed; `cargo test --lib` 127/0; suíte `cargo test --no-fail-fast` 522 passed / 0 failed (517 após Task 2 + 5 novos). Código HTTP-only (POST msg + GET history + auth por header); WS/SSE ficam para a Task 4, conforme spec v3 (WS opcional, HTTP+SSE obrigatórios).
4. [in progress] Task 4 — SSE fallback e WebSocket opcional com mesmo contrato; inclui R1/R2/R3 do review da Task 3.
   - RED medido ANTES da implementação: `cargo test --test agent_chat_transports` → `0 passed; 3 failed` (rotas SSE/WS ausentes, 404); `cargo test --test agent_chat_api malformed_body_is_structured_invalid_message` → `0 passed; 1 failed` (422 em texto cru do axum).
   - [done] GREEN: transports 3 passed / 0 failed; API 6 passed / 0 failed (inclui R1); `cargo test --lib` 127/0; suíte `cargo test --no-fail-fast` 526 passed / 0 failed (522 + 4 novos). R2 log sem `count`; R3 erro interno sanitizado; `cargo clean` da lane liberou o disco (14,8 GiB) antes da recompilação. Spec v3 mantida: WS opcional, HTTP+SSE obrigatórios. `src/main.rs`, `/stream`, `/topics` e pipelines intactos.
5. [pending] Task 5 — Flags, retenção 500/7 via `retention.rs` e 20 conexões.
6. [pending] Task 6 — Regressão (/stream, skill v1.0, /topics, pipelines), E2E no host, suíte 509+N, fmt, review, merge e limpeza da lane. Sem push.

Atualizar status na mesma ação que produz a mudança; item `done` só com prova medida.
