# TODO — submódulo `mdns` (lane `nervature-mdns`, branch `feat/mdns`)

Spec: `docs/superpowers/specs/2026-12-08-mdns-design.md` (D1–D5 aplicadas). Plano: `docs/superpowers/plans/2026-12-08-mdns.md`.

1. [in progress] Task 1 — fix do review (id=32/33): A1 warn estruturado + evento observável, A2 detecção real de duplicata vai para Task 2, A3 sem `exit_code()` público, A4 `cleanup` completo, A5 `announce` só de `Disabled`, A6 `start_kill` sem libc e fake por feature.
   - RED medido ANTES da implementação: `cargo test --test mdns_lifecycle` → `1 passed; 4 failed` (seleção/nome/falha ainda stubs). Baseline 551/0.
   - GREEN anterior: `mdns_lifecycle` 5/0, lib 127/0, suíte 556/0.
   - RED do fix medido ANTES da correção: `cargo test --features mdns-fake --test mdns_lifecycle` → `4 passed; 3 failed` (sem warn observável, announce repetido aceito, sem start_kill).
   - [done] GREEN: `mdns_lifecycle` 7/0; lib 127/0; suíte serial `--features mdns-fake -- --test-threads=1` 558/0 (556 + 2); `cargo check --features mdns-avahi,mdns-bonjour,mdns-fake` ok; fmt ok. A6: `std::ChildExt::start_kill` é instável nesta toolchain (E0658), então KILL usa `Child::kill()` no handle; TERM via `kill -TERM` externo; nenhuma dependência `libc`. Spec/plano ajustados com duplicata real na Task 2, runtime sem exit code e transição `announce` só de `Disabled`.
2. [pending] Task 2 — Flags `--mdns-backend`/`--mdns-name` e integração `bind → announce → serve` + `withdraw()` no shutdown (mínimo em `src/main.rs`).
3. [pending] Task 3 — E2E local (`none`, `/health`, shutdown limpo), review, merge, `cargo clean` e remoção da lane. Sem push.

Regras: falha de runtime = `tracing::warn!` sem panic; config inválida = `exit 3`; `src/main.rs` só na Task 2; nada de `/stream`, chat, pipelines, mesh, config, protocolo ou imagem dos hubs.
