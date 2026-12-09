# TODO — `nrv chat` (lane `nervature-cli-chat`, branch `feat/nrv-chat`)

Spec: `docs/superpowers/specs/2026-12-08-nrv-chat-design.md` (contrato WS nativo, sem MCP/HTTP-SSE/endpoint novo). Plano: `docs/superpowers/plans/2026-12-08-nrv-chat.md`.

1. [done] Task 1 — Dependência `tokio-tungstenite` e helpers de contrato. GREEN: contrato 4/0, lib 127/0, suíte 538/0. Commit 3003f06.
2. [done] Task 2 — Subcomandos `join`/`send`/`announce`/`ping` + fixes de review M1/M2/B1/B2. GREEN: contrato 4/0, e2e 6/0, lib 127/0. Commits 95dd852, 66f0200.
3. [done] Task 3 — E2E real 8097 ok (join/send mesmo id, announce, ping). `nrv` instalado em `~/.opencode/bin/nrv` (smoke ping ok). Suíte completa 0 failed. Sem push.

Regras: não tocar `src/main.rs`, hub, `/stream`, `/topics`, pipelines ou skill v1.0.
