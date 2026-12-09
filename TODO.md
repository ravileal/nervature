# TODO — `nrv chat` (lane `nervature-cli-chat`, branch `feat/nrv-chat`)

Spec: `docs/superpowers/specs/2026-12-08-nrv-chat-design.md` (contrato WS nativo, sem MCP/HTTP/SSE/endpoint novo). Plano: `docs/superpowers/plans/2026-12-08-nrv-chat.md`.

1. [done] Task 1 — Dependência `tokio-tungstenite` e helpers de contrato. GREEN: contrato 4/0, lib 127/0, suíte 538/0. Commit 3003f06.
2. [done] Task 2 — Revisão aplicada: M1 `join` imprime `msg` do history; M2 teste assere mesmo `id` nos dois processos; B1 `name`/`channel` codificados na URL (percent-encode em `channel_endpoint` e `name` no query); B2 `ping --json` com chaves `{type,latency_ms}` determinísticas.
   - RED medido ANTES da correção: `cargo test --test nrv_chat_contract` → `3 passed; 1 failed` (url_encode); `cargo test --test nrv_chat_e2e` → `4 passed; 2 failed` (history não replicado e ping --json não é JSON). O teste M2 (mesmo `id`) já passava com a saída atual.
   - GREEN (medido): `cargo test --test nrv_chat_contract -v` → 4 passed; 0 failed. `cargo test --test nrv_chat_e2e -v` → 6 passed; 0 failed. `cargo test --lib -q` → 127 passed; 0 failed. `rustfmt --edition 2024 --check` nos arquivos tocados → EXIT 0. Nenhuma mudança no hub ou `src/main.rs`.
3. [in progress] Task 3 — E2E real no hub 8097 com dois processos, deploy da CLI no PATH, suíte verde, review, merge e limpeza da lane. Sem push.

Regras: não tocar `src/main.rs`, hub, `/stream`, `/topics`, pipelines ou skill v1.0. Atualizar status na mesma ação que produz a mudança; item `done` só com prova medida.
