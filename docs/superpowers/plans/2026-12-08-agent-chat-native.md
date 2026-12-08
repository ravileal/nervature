# Agent Chat Nativo — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development. Steps use checkbox (`- [ ]`) syntax.

**Goal:** implementar o canal de chat nativo `agent-chat/<channel>` no hub, com contrato único de mensagem, três transportes (WS opcional, SSE, HTTP), retenção configurável e regressão explícita da skill v1.0.

**Architecture:** módulo novo `src/agent_chat.rs` concentra validação, broadcast por canal e persistência SQLite. Rotas HTTP/SSE/WS convergem para o mesmo.handler de mensagem e o mesmo contrato. `/stream`, `/topics`, pipelines e `src/main.rs` não mudam.

**Tech Stack:** Rust, axum 0.8, tokio broadcast, sqlx/SQLite, clap, serde_json.

**Spec:** `docs/superpowers/specs/2026-12-08-agent-chat-design.md` (v3, consenso).

## Global Constraints

- Nomes de canal `[a-z0-9._-]`, máx. 120; nunca `agent.req.*`/`agent.reply.*`.
- `id` (crescente por canal), `ts` (RFC3339 UTC) e `from` (nome declarado) são **sempre do servidor**; cliente nunca envia.
- Só `msg` e `system` são persistidos; `hello`/`history`/`error`/`pong` são transporte.
- `x-mesh-token` por **header** em todos os caminhos, inclusive upgrade WS/SSE, quando configurado. Token nunca em query, log ou stdout.
- Texto ~8 KiB; `--agent-chat-max-connections-per-channel` default 20; `history` default 50, máx. 200.
- `--agent-chat-max-msgs-por-canal` default 500; `--agent-chat-retention-days` default 7.
- Não tocar `src/main.rs`, `/stream`, `/topics` ou pipelines. Skill v1.0 intacta.
- Commits com paths explícitos; sem push.

## Review Focus

- Id atômico sob publicadores concorrentes e broadcast só após commit.
- Auth no upgrade WS/SSE (não só no POST).
- Nenhum token em query/stdout/logs; `name` inválido não derruba conexão.
- Retenção não apaga mensagens de outros canais.
- Regressão: `/stream` e a skill v1.0 continuam com os mesmos contratos.

---

### Task 1: Persistência e contrato

**Files:** `src/db/migration.rs`, `src/db/agent_chat.rs` (novo), `src/db/mod.rs`, `tests/agent_chat_db.rs` (novo)

- [ ] **Step 1:** escrever teste que falha: insert atômico de 20 mensagens concorrentes no mesmo canal produz ids 1..20 sem buraco; paginação `before` exclusiva; delete por canal não afeta outro canal.
- [ ] **Step 2:** rodar e confirmar RED.
- [ ] **Step 3:** criar tabela `agent_chat_messages (id INTEGER, channel TEXT, from_name TEXT, type TEXT, payload TEXT, ts TEXT, PRIMARY KEY (channel,id))` com índice `(channel,id)`; funções `insert_message` (transação + `last_insert_rowid`), `history(channel,before,limit)`, `delete_before(channel,ts)`, `delete_excess(channel,max)`.
- [ ] **Step 4:** rodar teste até GREEN; `cargo test --lib`.
- [ ] **Step 5:** commit com paths explícitos.

**Interfaces:** produz `AgentChatStore` usado pelas Tasks 2–4.

### Task 2: Hub de canais e validação

**Files:** `src/agent_chat.rs` (novo), `src/lib.rs`, `tests/agent_chat_hub.rs` (novo)

- [ ] **Step 1:** teste que falha: `name`/`channel` inválidos retornam `invalid_name`/`invalid_channel`; texto > 8 KiB retorna `invalid_message`; 21ª conexão no mesmo canal retorna `limit_exceeded` e as 20 primeiras seguem vivas.
- [ ] **Step 2:** confirmar RED.
- [ ] **Step 3:** implementar `AgentChatHub`: `connect(channel,name) -> Result<Connection>`, `publish(channel,from,text) -> Result<Message>` (persiste → broadcast pós-commit → retorna mensagem), `broadcast` por canal com `tokio::sync::broadcast`, contador de conexões por canal, validação centralizada.
- [ ] **Step 4:** GREEN; `cargo test --lib`.
- [ ] **Step 5:** commit.

**Interfaces:** consome `AgentChatStore`; produz `AgentChatHub`, `Connection`, `Message`.

### Task 3: Rotas HTTP (POST msg, GET history) + auth

**Files:** `src/api.rs`, `src/api_agent_chat.rs` (novo), `tests/agent_chat_api.rs` (novo)

- [ ] **Step 1:** teste que falha: POST sem `x-mesh-token` → 401 quando token configurado; POST com `name` ausente → `invalid_name`; POST válido → 200 com `{id,channel,from,ts,type,payload}`; GET history com `before` exclusivo e `limit` teto 200.
- [ ] **Step 2:** confirmar RED.
- [ ] **Step 3:** rotas `POST /agent-chat/:channel/msg`, `GET /agent-chat/:channel/history`; reutilizar `require_mesh_token` de `api.rs`; erros estruturados; logs só `channel/id/type/from`.
- [ ] **Step 4:** GREEN; `cargo test --lib`.
- [ ] **Step 5:** commit.

### Task 4: SSE fallback e WebSocket opcional

**Files:** `src/api_agent_chat.rs`, `tests/agent_chat_transports.rs` (novo)

- [ ] **Step 1:** teste que falha: SSE em `/agent-chat/:channel/stream` emite `hello`, `history`, `msg` com o mesmo contrato; WS em `/agent-chat/:channel/ws` autentica por header (query com token é rejeitado); broadcast chega ao remetente.
- [ ] **Step 2:** confirmar RED.
- [ ] **Step 3:** implementar SSE (eventos nomeados, ignorar handshake) e WS (upgrade com checagem de header); ambos usam `AgentChatHub::connect`; `hello`+`history` no ingresso; `ping`/`pong`.
- [ ] **Step 4:** GREEN; `cargo test --lib`.
- [ ] **Step 5:** commit.

### Task 5: Flags, retenção e integração com retention.rs

**Files:** `src/agent_chat.rs`, `src/retention.rs`, `src/api.rs`, `tests/agent_chat_retention.rs` (novo)

- [ ] **Step 1:** teste que falha: ao estourar 500 mensagens no canal A, só A é podado; retenção por dias remove só mensagens antigas; flags com defaults 500/7 e 20 conexões.
- [ ] **Step 2:** confirmar RED.
- [ ] **Step 3:** ligar as flags ao `AppState`/hub; chamar `delete_excess` no publish e `delete_before` no loop de retenção existente.
- [ ] **Step 4:** GREEN; `cargo test --lib`.
- [ ] **Step 5:** commit.

### Task 6: Regressão e verificação final

**Files:** `tests/agent_chat_regression.rs` (novo), `TODO.md`

- [ ] **Step 1:** teste de regressão: `/stream` publica com o mesmo envelope `{"payload":...}`; skill v1.0 (health, listener, publish, unwrap, dedupe, ignore-self, ack≠reply, journal, timeout, retry mesmo CID, version mismatch) segue 12/12; `/topics` e pipelines inalterados.
- [ ] **Step 2:** E2E real no host 8097: conectar WS, SSE e HTTP no mesmo canal, enviar por cada um, conferir broadcast ao remetente, paginação e auth.
- [ ] **Step 3:** suíte final `509+N` verde; `cargo fmt --check`.
- [ ] **Step 4:** commit; abrir review mútuo; corrigir achados; merge na `main` com suíte verde; limpar a lane; **sem push**.

## Notas

- Worktree: `~/projects/.worktrees/nervature-agent-chat-native`, branch `feat/agent-chat-native`.
- `cargo` em `/home/ravi/.cargo/bin/cargo`.
- Preservar `.env` e `docs/roadmap-next.md` (operador) e não tocar `event-hub-exec-limits`.
