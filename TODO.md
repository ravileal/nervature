# TODO — aliases curtos na CLI (lane `nervature-cli-aliases`, branch `feat/cli-aliases`)

Briefing: CID `ad9a3277-c565-4e86-a931-525caa92865a` no host hub 8097.

1. [done] Baseline pré-implementação: suíte `cargo test` 479 passed / 0 failed; recipe 12/12 no host 8097 (seq 360). `cargo` em `/home/ravi/.cargo/bin/cargo`.
2. [done] Inventário: main em `3ed35f2`; apenas `event-hub-exec-limits` (não nossa); abrir lane `~/projects/.worktrees/nervature-cli-aliases` em `feat/cli-aliases`. Preservar `.env`, `docs/roadmap-next.md` e `docs/superpowers/specs/2026-12-08-agent-chat-design.md`.
3. [in progress] TDD RED: aliases visíveis, `env!("CARGO_BIN_NAME")` no help/version e token fora de Debug/saída.
   - RED medido ANTES da implementação: `cargo test --bin nervature-cli` → `FAILED. 22 passed; 3 failed` (help sem aliases e aliases não parseavam); `cargo test --test cli_integration` com token → `FAILED. 2 passed; 2 failed` (bin `nrv` ausente no Cargo.toml). Teste de Debug sem token permanece verde.
4. [done] Implementado: `[[bin]] nrv` no Cargo.toml apontando ao mesmo source (e entrada explícita para `nervature-cli`), `visible_alias` para h/cfg/st/p/a/rb/v e `name = env!("CARGO_BIN_NAME")`. `src/main.rs` intacto.
5. [done] GREEN: `--bin` 25 passed / 0 failed (testes compilados também para o bin `nrv`); `--lib` 127/0; suíte integral 509 passed / 0 failed (455 baseline + 25 + 25 + 4 integração, pois o mesmo source é compilado em dois bins); recipe 12/12 (seq 361). `./target/release/nrv --version` → `nrv 1.1.0`; `./target/debug/nervature-cli --version` → `nervature-cli 1.1.0`; `--help` raiz e `cfg` exibem `[alias: ...]`; integração real `nrv cfg p ... --namespace couple-finance --json` → exit 0, `dry_run:true`, `changed:false`, config status idêntico antes/depois, e nome longo `config plan` segue exit 0. Debug sem token permanece verde.
6. [pending] Commit com paths explíticos e checkpoint no CID do briefing; aguardar review, merge na main com suíte verde, limpeza da lane. Sem push.

Atualizar status na mesma ação que produz a mudança; item `done` só com prova medida.
