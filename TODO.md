# TODO — `nrv chat` (lane `nervature-cli-chat`, branch `feat/nrv-chat`)

Spec: `docs/superpowers/specs/2026-12-08-nrv-chat-design.md` (contrato WS nativo, sem MCP/HTTP/SSE/endpoint novo). Plano: `docs/superpowers/plans/2026-12-08-nrv-chat.md`.

1. [done] Task 1 — Dependência `tokio-tungstenite` e helpers de contrato. GREEN: contrato 4/0, lib 127/0, suíte 538/0. Commit 3003f06.
2. [done] Task 2 — Subcomandos `join`/`send`/`announce`/`ping` (eco do próprio `id`, prontidão via `hello`, latência real). RED: 0/4 (CLI rejeitava `chat`). GREEN: `nrv_chat_contract` 4/0, `nrv_chat_e2e` 4/0, lib 127/0.
3. [in progress] Task 3 — E2E real no hub 8097 com dois processos, deploy da CLI no PATH, suíte verde, review, merge e limpeza da lane. Sem push.

Regras: não tocar `src/main.rs`, hub, `/stream`, `/topics`, pipelines ou skill v1.0. Atualizar status na mesma ação que produz a mudança; item `done` só com prova medida.
