# TODO - Ephemeral services

- [x] Criar worktree `feat/ephemeral-services` a partir de `main`
- [x] Escrever design doc curto
- [x] Escrever plano de implementação
- [x] Implementar modelo/config + migration + DB
- [x] Implementar reconcile/provision + validação
- [x] Implementar manager (touch access, wake/stop docker, state)
- [x] Implementar gate HTTP (A) + touch de acesso no hub (B)
- [x] Implementar reaper + wiring no main
- [x] Implementar endpoints de status/wake/sleep
- [x] Testes (config/DB/manager/gate/reaper) — 3 testes passam (validação, DB round-trip/touch, manager touch namespace)
- [x] Rodar suíte (cargo test --test ephemeral: 3/3 pass; suíte completa: falha única pré-existente run_api::run_returns_stdout_and_exit_code_of_the_command), revisar diff, commit

## Rename Task 2 — crate e binário (branch docs/nervature-rename)

- [x] Renomear `[package]`, `[lib]` e `[[bin]]` para `nervature` em `Cargo.toml` — prova: `cargo metadata --no-deps --format-version 1` → pacote `nervature 1.1.0`, targets lib/bin `nervature` + bin `event-hub`.
- [x] Substituir `event_hub::` por `nervature::` em `src/` e `tests/` — prova: `grep -rn 'event_hub::' src tests` sem saída; diff de `tests/` e `src/main.rs` contém só essa substituição literal.
- [x] Criar `src/bin/event-hub.rs` com aviso na stderr + exec do binário irmão resolvido via `current_exe().with_file_name("nervature")` — prova: aviso medido na stderr; exit 2 propagado em `--flag-inexistente`.
- [x] Declarar `[[bin]] name = "event-hub"` apontando para o wrapper — prova: `target/release/event-hub` (519 KB) e `target/release/nervature` (25,8 MB) existem.
- [x] Ajustar `#[command(name = ...)]` em `src/main.rs` para `nervature` — prova: `./target/release/nervature --version` → `nervature 1.1.0`.
- [x] Rodar `cargo test && cargo build --release` — resultado: `cargo test` FAIL (exit 101) por erro pré-existente `missing field limits` em 5 fixtures de teste, medido ANTES das edições; `cargo build --release` PASS (exit 0); `cargo test --lib` PASS (125/125).
- [x] Provar wrapper: `./target/release/event-hub --version` — prova: stdout `nervature 1.1.0`, stderr `aviso: 'event-hub' foi renomeado para 'nervature'; use o novo comando`, exit 0.
- [x] Commitar com paths explícitos e self-review do diff — prova: `git diff --check` limpo; `git status` limpo após o commit.
