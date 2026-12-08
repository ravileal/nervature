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

## Rename Task 3 — repositório, README, docs e front (branch docs/nervature-rename)

- [x] Renomear repo GitHub para `ravileal/nervature` e atualizar remote — prova: `gh repo rename nervature --yes` exit 0; `gh repo view --json name,nameWithOwner,url` → `nervature`, `ravileal/nervature`, `https://github.com/ravileal/nervature`; `git remote -v` → `https://github.com/ravileal/nervature.git`.
- [x] Rebrand README (título, tagline exata na linha 2, badges, nomes de comando/imagem/pacotes) mantendo contratos (headers, env, `.event-hub.yml`, `event-hub.db`, serviço compose).
- [x] Rebrand front: `index.html`, `package.json`, `front/README.md`, texto visível em `Shell.tsx` e placeholder de imagem em `MeshView.tsx`.
- [x] Rebrand docs/`*.md` e docs/superpowers/**, exceto design doc e plano; contratos preservados (`.event-hub.yml`, `X-Event-Hub-*`, `~/.config/event-hub/`, paths históricos).
- [x] Rebuild do bundle: `cd front && pnpm install --frozen-lockfile && npm run build`; prova: build exit 0, `front/dist/dashboard.html` (306859 bytes) com 2× `Nervature`, `<title>Nervature — live graph</title>`, 0× `Event Hub`; `npm test` 124/124 e `npm run typecheck` exit 0.
- [x] Gate adaptado (resolução 1): grep com exclusão de design doc/plano/node_modules/dist; restam apenas contratos (`X-Event-Hub-*`, `.event-hub.yml`, `event-hub.db`, serviço compose, `~/.config/event-hub/`, paths históricos) e falsos positivos de classe CSS (`hub-event hub-event--`). Gate original segue RED só em npm/PyPI (Task 4).
- [x] Commitar com paths explícitos e self-review do diff — prova: `git diff --check` limpo; diff revisado item a item; commit com `git add README.md TODO.md docs front`.
