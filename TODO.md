# TODO — submódulo `mdns` (lane `nervature-mdns`, branch `feat/mdns`)

Spec: `docs/superpowers/specs/2026-12-08-mdns-design.md`. Plano: `docs/superpowers/plans/2026-12-08-mdns.md`.

1. [done] Task 1 — abstração, estados `Disabled`/`Active`/`Failed`, backends `none`/`fake`, gate com contagem nos modos padrão e feature. Provas: `mdns_lifecycle` 7/0, gate 5/0 (padrão) e 8/0 (feature), lib 127/0, suíte 559/0, fmt e `cargo check` com três features ok. Revisões A1-A6 e W1-W5 aplicadas; `InvalidState` vira warn; runtime nunca é `exit 3`; `Child::kill()` no handle (start_kill instável).
2. [done] Task 2 — flags `--mdns-backend`/`--mdns-name`, validação pré-`db::init`, ordem `bind → announce → serve` com `listener.local_addr().port()` e `withdraw()` no shutdown. Provas: `mdns_cli` 7/0 (help, config→3, fake falho com `/health` e warn único), gate 5/0 e 8/0, lib 127/0, suíte serial 566/0, fmt e cargo check ok.
3. [done] E2E da Task 3 — `scripts/mdns-e2e.sh`: `--mdns-backend none`, `--port 18095`, db temporário; prontidão por polling de `GET /health` (200), SIGTERM, exit 0, sem `mdns runtime failure`, `trap` limpa processo e tempdir. Medido: `port=18095 health={"ok":true,"version":"1.1.0"} exit=0`. Gate 5/0 e 8/0, suíte serial 566/0, `cargo fmt --check` ok.
   - Pendente — controller: merge na `main`, `cargo clean`, remoção da worktree/branch. Sem push.

Regras: falha de runtime = `tracing::warn!` sem panic; config inválida = `exit 3`; nada de `/stream`, chat, pipelines, mesh, config, protocolo ou imagem dos hubs.
