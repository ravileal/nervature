# Agent Chat Nativo (WS-only) — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development. Steps use checkbox (`- [ ]`) syntax.

**Goal:** converter a frente de agent-chat para **WS-only**, removendo as rotas HTTP/SSE já commitadas e mantendo store, hub e WebSocket com o contrato único de seis chaves.

**Architecture:** `src/agent_chat.rs` (store + hub) e o handler WS em `src/api_agent_chat.rs` são o único transporte. Nenhuma rota HTTP/SSE de `agent-chat` permanece no router. `/stream`, `/topics`, pipelines e `src/main.rs` intactos.

**Tech Stack:** Rust, axum (WS), tokio broadcast, sqlx/SQLite, clap.

**Spec:** `docs/superpowers/specs/2026-12-08-agent-chat-design.md` (v4, WS-only — autoridade).

## Global Constraints

- Único transporte: `GET /agent-chat/:channel/ws?name=<agente>&limit=<n>`.
- `id`/`ts`/`from` sempre do servidor; contrato de seis chaves em **todas** as mensagens WS, inclusive `hello`/`error`.
- `x-mesh-token` por header no upgrade; token em query (inclusive `%74oken`) → 401.
- Só `msg`/`system` persistidos; `hello`/`history`/`error`/`pong` são transporte.
- 8 KiB de texto; 20 conexões por canal; 500 mensagens/canal; 7 dias de retenção.
- Não tocar `src/main.rs`, `/stream`, `/topics`, pipelines ou skill v1.0.
- Commits com paths explícitos; `cargo clean` e remoção da worktree ao terminar; sem push.

## Review Focus

- Nenhuma rota HTTP/SSE de `agent-chat` sobrar no router nem nos testes.
- `hello`/`error` com seis chaves; sem `err.to_string()` cru.
- Auth no upgrade WS por header; query codificada rejeitada.
- Retenção isolada por canal; `cargo clean` no fim.

---

### Task 1: Remover HTTP/SSE e consolidar WS

**Files:** `src/api.rs`, `src/api_agent_chat.rs`, `src/agent_chat.rs`, `tests/agent_chat_api.rs`, `tests/agent_chat_transports.rs`, `TODO.md`

- [ ] **Step 1:** escrever teste que falha: `GET /agent-chat/:channel/stream`, `POST /agent-chat/:channel/msg` e `GET /agent-chat/:channel/history` respondem 404/405 (rotas removidas); WS com `hello`/`error` tem exatamente as seis chaves; `ping` com espaço retorna `pong`.
- [ ] **Step 2:** confirmar RED.
- [ ] **Step 3:** remover as rotas HTTP/SSE do router e os testes correspondentes; manter e ajustar o handler WS (auth por header, `hello`+`history` no contrato, broadcast ao remetente, ping/pong por parse JSON, `error` estruturado, percent-decode na checagem de token na query).
- [ ] **Step 4:** GREEN; `cargo test --lib` e suíte.
- [ ] **Step 5:** commit `refactor(chat): drop http/sse and keep websocket only`.

**Interfaces:** produz o router WS-only usado pelas Tasks 2–3.

### Task 2: Flags de retenção e conexões

**Files:** `src/agent_chat.rs`, `src/retention.rs`, `src/api.rs`, `tests/agent_chat_retention.rs` (novo)

- [ ] **Step 1:** teste que falha: estourar 500 no canal A poda só A; retenção por dias remove só antigas; defaults 500/7/20 e flags customizadas.
- [ ] **Step 2:** confirmar RED.
- [ ] **Step 3:** ligar `--agent-chat-max-msgs-por-canal`, `--agent-chat-retention-days` e `--agent-chat-max-connections-per-channel` ao hub/AppState; limpeza via `retention.rs`.
- [ ] **Step 4:** GREEN; suíte.
- [ ] **Step 5:** commit `feat(chat): wire retention and connection flags`.

### Task 3: Regressão, E2E e fechamento

**Files:** `tests/agent_chat_regression.rs` (novo), `TODO.md`

- [ ] **Step 1:** teste de regressão: `/stream` com envelope `{"payload":...}`, skill v1.0 12/12, `/topics` e pipelines inalterados, nenhuma rota HTTP/SSE de `agent-chat`.
- [ ] **Step 2:** E2E no host 8097: dois WS no mesmo canal, envio de um, ambos receberem; `hello`/`history`/`pong` verificados.
- [ ] **Step 3:** suíte verde; reviewer mútuo; merge na `main`.
- [ ] **Step 4:** `cargo clean`, remover worktree e branch, `git status` sem alterações das lanes. **Sem push.**

## Notas

- Worktree: `~/projects/.worktrees/nervature-agent-chat-native`, branch `feat/agent-chat-native`.
- `cargo` em `/home/ravi/.cargo/bin/cargo`.
- Preservar `.env`, `docs/roadmap-next.md` e `event-hub-exec-limits`.
