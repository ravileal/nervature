# Spec 22 — relatório: guarda de pid colhido no teste default

## Status

DONE — guarda pinada no `cargo test` default, com RED/GREEN medidos.

## Mudança

- `src/mdns.rs`: `ProcessBackend::signal_only_with` delega a
  `terminate_child_with(child, false, send_term)`; a guarda duplicada
  (`if child_running(child) { send_term(child.id()) }`) foi removida. O ponto de
  decisão (pid colhido não recebe TERM) passa a existir só em
  `terminate_child_with`, que é ungated.
- `src/mdns.rs` (`mod minors_tests`, ungated): dois testes novos usando a
  assinatura existente de `terminate_child_with`:
  - `reaped_child_is_not_signaled_without_wait` — filho colhido antes, TERM
    injetável não é chamado (`recorded` vazio); filho continua colhido.
  - `live_child_is_signaled_once_without_wait` — filho vivo recebe exatamente
    `vec![pid]`; `wait=false` não colhe o filho.

## TDD medido

- RED (guarda de `terminate_child_with` temporariamente desligada, teste novo no
  lugar): `cargo test --lib minors_tests -v` →
  `test result: FAILED. 3 passed; 2 failed; 0 ignored; 0 measured; 149 filtered out`,
  EXIT=101. Falha do teste novo:
  `pid colhido não pode receber TERM no caminho wait=false: [pid]`.
- GREEN (delegação aplicada): mesmo comando →
  `test result: ok. 5 passed; 0 failed; 0 ignored; 0 measured; 149 filtered out`,
  EXIT=0.

## Suíte e gates

- `CARGO_TARGET_DIR=/home/ravi/projects/.worktrees/nervature-mdns-minors/target cargo test --no-fail-fast`
  → EXIT=0 em duas execuções consecutivas, 700 passed / 0 failed por execução
  (baseline `7128694`: 698/0, diferença = 2 testes novos).
- `rustfmt --edition 2021 --check src/mdns.rs` → EXIT=0 (sem diff, baseline limpo).
- `git diff --check` → EXIT=0.

## Auto-revisão

- Feature gates intactos; `ProcessBackend` continua `#[cfg(any(...))]`, mas a
  guarda que ele consome agora é testada sem feature.
- Ban list respeitada: nenhum toque em `Cargo.toml`, features, `src/main.rs`,
  API, CLI, chat, config, compose ou Dockerfile. Sem push/merge/deploy.

## Concerns

- As duas primeiras execuções da suíte completa falharam em
  `tests/nrv_chat_wait.rs::cursor_ahead_of_hub_is_a_gap_error`: `send` contra o
  hub real estourou 10 s. O teste passa serial (`--test-threads=1`), passa no
  HEAD (`7128694`, suíte completa 698/0) e passou nas 2 execuções finais com a
  mudança; é flake intermitente alheio a mDNS, nenhum código desse teste foi
  tocado.
- `target/` cresce no worktree; limpar com `cargo clean` quando a frente for
  descartada.
