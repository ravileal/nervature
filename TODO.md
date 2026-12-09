# TODO — `nrv chat` (lane `nervature-cli-chat`, branch `feat/nrv-chat`)

Spec: `docs/superpowers/specs/2026-12-08-nrv-chat-design.md` (contrato WS nativo, sem MCP/HTTP-SSE/endpoint novo). Plano: `docs/superpowers/plans/2026-12-08-nrv-chat.md`.

1. [done] Task 1 — Dependência `tokio-tungstenite` e helpers de contrato. GREEN: contrato 4/0, lib 127/0, suíte 538/0. Commit 3003f06.
2. [done] Task 2 — Subcomandos `join`/`send`/`announce`/`ping` + fixes de review M1/M2/B1/B2. GREEN: contrato 4/0, e2e 6/0, lib 127/0. Commits 95dd852, 66f0200.
3. [done] Task 3 — E2E real 8097 ok (join/send mesmo id, announce, ping). `nrv` instalado em `~/.opencode/bin/nrv` (smoke ping ok). Suíte completa 0 failed. Sem push.

4. [done] Task 1 — `nrv chat wait <canal> --name <agente> --since <id> [--timeout <s>] [--json] [--allow-empty]`: filtro `id > since`, seen-set, gap/`last_id < since`, códigos 0/3/4/5, `--json` estrutural, token por header. Commit 559da82.
5. [in progress] Task 2 — E2E real 8097: done (seed id=1, nova id=2, wait --since 1 imprimiu só a nova; exatamente 1 linha com o id novo). Script endurecido com `--base-url http://127.0.0.1:8097` explícito e `bash -n` ok.
   - Números: suíte `cargo test --no-fail-fast` 551/0; `rustfmt --check` ok nos arquivos da frente.
   - Pendente — controller: merge na main, instalação do `nrv` no PATH, `cargo clean` e remoção da worktree/branch. Sem push.
   - RED medido ANTES da implementação: `cargo test --test nrv_chat_wait` → `0 passed; 7 failed` (subcomando `wait` inexistente e helper `should_emit` ainda stub). Baseline 544/0.
   - [done] GREEN: `nrv_chat_wait` 7/0; `cargo test --lib` 127/0; suíte 551/0 (544 + 7); `rustfmt --check` ok. Cobertos `since` exclusivo, seen-set, mensagens ao vivo, `--json` estrutural, token por env sem vazamento, timeout vazio (5) com `--allow-empty` (0), gap/`last_id < since` (4). Hub/protocolo/`src/main.rs`/MCP/HTTP-SSE intactos.

Regras: não tocar `src/main.rs`, hub, `/stream`, `/topics`, pipelines ou skill v1.0.
