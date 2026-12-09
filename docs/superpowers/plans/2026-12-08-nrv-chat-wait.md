# `nrv chat wait` — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development. Steps use checkbox (`- [ ]`) syntax.

**Goal:** adicionar `nrv chat wait <canal> --name <agente> --since <id>` como caminho nativo do agente, sem arquivo de log nem listener persistente.

**Architecture:** reutiliza `src/nrv_chat.rs` (contrato, URL encoding,auth) e o handler de WS do binário; nenhuma mudança no hub.

**Tech Stack:** Rust, clap, tokio, tokio-tungstenite, serde_json.

**Spec:** `docs/superpowers/specs/2026-12-08-nrv-chat-wait-design.md`

## Global Constraints

- `--since` exclusivo (`id > since`); `history` é array puro.
- `x-mesh-token` por header; `NERVATURE_TOKEN` precedência; token nunca em query/saída.
- `--json` com chaves/tipos/ordem estáveis (não bytes); saída padrão `id <n> from <nome> text <texto>`.
- Códigos: 0 ok/`--allow-empty`, 3 config inválida, 4 gap/`last_id < since`/rede, 5 timeout sem mensagem.
- Seen-set por `id` entre `history` e frames ao vivo.
- Sem mudança no hub, protocolo, `src/main.rs`, MCP ou HTTP/SSE.
- Commits com paths explíticos; `cargo clean` e remoção da worktree no fim; sem push.

## Review Focus

- `since` filtra corretamente histórico e só imprime mensagens novas.
- Nenhum token vaza em stdout/stderr.
- Gap e cursor alto (`last_id < since`) retornam `exit 4` com mensagem explícita.
- `--json` determinístico; timeout encerra com 0.

---

### Task 1: Subcomando wait

**Files:** `src/bin/nervature-cli.rs`, `tests/nrv_chat_wait.rs` (novo), `TODO.md`

- [ ] **Step 1:** teste que falha (RED medido): `since` filtra `history`; mensagens novas impressas; `--json` determinístico; token não vaza.
- [ ] **Step 2:** confirmar RED.
- [ ] **Step 3:** implementar `Wait` reaproveitando `src/nrv_chat.rs`; `--timeout` default 10s; exit 0/4.
- [ ] **Step 4:** GREEN; `cargo test --lib`, suíte, fmt.
- [ ] **Step 5:** commit `feat(cli): add nrv chat wait with id cursor`.

### Task 2: E2E, merge e limpeza

**Files:** `TODO.md`, `scripts/nrv-chat-wait-e2e.sh` (novo)

- [ ] **Step 1:** E2E no hub 8097: `send` publica; `wait --since <id>` captura só a nova e sai.
- [ ] **Step 2:** suíte verde; review mútuo; merge na `main`; instalar `nrv` no PATH.
- [ ] **Step 3:** `cargo clean`, remover worktree e branch. **Sem push.**
