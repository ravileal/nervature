# TODO — `nrv chat` (lane `nervature-cli-chat`, branch `feat/nrv-chat`)

Spec: `docs/superpowers/specs/2026-12-08-nrv-chat-design.md` (contrato WS nativo, sem MCP/HTTP/SSE/endpoint novo). Plano: `docs/superpowers/plans/2026-12-08-nrv-chat.md`.

1. [in progress] Task 1 — Dependência `tokio-tungstenite` e helpers de contrato: entrada `text` no topo, parse da saída com exatamente as seis chaves e `payload.text`, filtro do `history` (array até dict com `type`), derivação `http→ws` / `https→wss`.
   - RED medido ANTES da implementação: `cargo test --test nrv_chat_contract` → `0 passed; 4 failed` (stubs de contrato). Baseline da lane: 534/0.
   - [done] GREEN: contrato 4/0, `cargo test --lib` 127/0, suíte `cargo test --no-fail-fast` 538/0 (534 + 4), `rustfmt --check` ok em `src/nrv_chat.rs` e `tests/nrv_chat_contract.rs`. Helpers ficaram no módulo da lib (`src/nrv_chat.rs`) para serem testáveis e serão consumidos pelo bin na Task 2; `src/main.rs` e o hub não mudaram.
2. [pending] Task 2 — Subcomandos `join`/`send`/`announce`/`ping` (com eco do próprio `id`, prontidão via `hello` e latência real).
3. [pending] Task 3 — E2E real no hub 8097 com dois processos, deploy da CLI no PATH, suíte verde, review, merge e limpeza da lane. Sem push.

Regras: não tocar `src/main.rs`, hub, `/stream`, `/topics`, pipelines ou skill v1.0. Atualizar status na mesma ação que produz a mudança; item `done` só com prova medida.
