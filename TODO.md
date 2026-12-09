# TODO — submódulo `mdns` (lane `nervature-mdns`, branch `feat/mdns`)

Spec: `docs/superpowers/specs/2026-12-08-mdns-design.md` (D1–D5 aplicadas). Plano: `docs/superpowers/plans/2026-12-08-mdns.md`.

1. [done] Task 1 — `src/mdns.rs`: trait `Backend`, estados `Disabled`/`Active`/`Failed`, backends `none`/`fake`, feature flags, erro de config vs runtime, nome com precedência e limite 63 bytes.
   - RED medido ANTES da implementação: `cargo test --test mdns_lifecycle` → `1 passed; 4 failed` (seleção/nome/falha ainda stubs). Baseline 551/0.
   - GREEN: `mdns_lifecycle` 5/0 (ANTES/DURANTE/DEPOIS com asserção negativa: `none` não cria subprocess, `Failed` não chama `withdraw`), `cargo test --lib` 127/0, suíte 556/0 (551 + 5), `cargo check --features mdns-avahi,mdns-bonjour` ok, fmt ok. `src/main.rs` não tocado.
2. [pending] Task 2 — Flags `--mdns-backend`/`--mdns-name` e integração `bind → announce → serve` + `withdraw()` no shutdown (mínimo em `src/main.rs`).
3. [pending] Task 3 — E2E local (`none`, `/health`, shutdown limpo), review, merge, `cargo clean` e remoção da lane. Sem push.

Regras: falha de runtime = `tracing::warn!` sem panic; config inválida = `exit 3`; `src/main.rs` só na Task 2; nada de `/stream`, chat, pipelines, mesh, config, protocolo ou imagem dos hubs.
