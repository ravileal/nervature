# Report — provision-executor-scripts (`HUB_SCRIPTS_DIR` no `.env` gerado)

Branch `fix/provision-executor-scripts`, base `origin/develop` (`b7f48f6`), worktree
`.worktrees/nervature-provision-executor-scripts`. Spec:
`docs/superpowers/specs/2026-12-13-provision-executor-scripts.md`.

## Status

DONE — contrato 1–3 implementado e medido; sem push/merge/publish/deploy; sem tocar
media-stack, `/opt/stacks` real, `.env` de produção ou imagens `hub-executor:*`.

## Mudanças

- `src/provision_engine.rs` — `build_anideck_env` grava `HUB_SCRIPTS_DIR` com o path
  absoluto do host (`normalize_lexical(<host_root>/executor/scripts)`) e falha por nome
  quando `executor/scripts` não existe na raiz do run, antes de artefatos/`.env`/compose.
- `src/provision_engine.rs` — `sync_production`/`write_sync_file`: na promoção, o `.env`
  do destino tem só `HUB_SCRIPTS_DIR` reescrito para `<stack_dir>/executor/scripts`
  (`stack_hub_scripts_dir` + `rewrite_env_hub_scripts_dir`); demais chaves/linhas ficam
  byte-idênticas, a chave é acrescentada se ausente, `sha256_after` e verificação
  pós-rename usam os bytes promovidos, e o backup guarda o `.env` antigo intacto.
- Testes: 3 novos em `tests/provision_engine.rs` (path absoluto existente + lista fechada
  de chaves; falha nomeada pré-up sem compose/`.env`; promoção reescreve para o stack sem
  vazar o run e sem tocar o resto) + asserção de acréscimo no sync existente; fixtures
  de `tests/provision_engine.rs` e `tests/provision_e2e_sim.rs` semeiam `executor/scripts`
  como o clone real do workspace.

## RED medido (antes do fix, `src/provision_engine.rs` revertido)

Comando: `cargo test --test provision_engine --quiet` (PATH com `~/.cargo/bin`, sem shim
de `~/.local/bin`).

- `test result: FAILED. 69 passed; 4 failed; 0 ignored` — `EXIT=101`.
- Falhas: `provision_env_records_absolute_hub_scripts_dir_and_no_other_key` (`.env must
  carry HUB_SCRIPTS_DIR`), `provision_refuses_named_before_up_when_executor_scripts_dir_is_missing`
  (`unwrap_err()` recebeu `Ok` com stack subindo), `production_sync_rewrites_hub_scripts_dir_to_stack_without_touching_other_env_keys`
  (`left` run workspace path, `right` stack path), `production_sync_promotes_allowlist_with_backup_and_restarts_hub`
  (chave ausente no `.env` promovido).

## GREEN medido (cinco suítes focadas)

Comando: `cargo test --test provision --test provision_e2e_sim --test provision_engine --test provision_spec --test run_workspace --quiet`
— `EXIT=0`:

| suíte | passed | failed | ignored |
|---|---:|---:|---:|
| `provision` | 12 | 0 | 0 |
| `provision_e2e_sim` | 10 | 0 | 0 |
| `provision_engine` | 73 | 0 | 0 |
| `provision_spec` | 24 | 0 | 0 |
| `run_workspace` | 12 | 0 | 0 |

Total: **131 passed, 0 failed, 0 ignored**.

- `rustfmt --edition 2021 --check` nos 3 arquivos tocados: 57 diffs, todos pré-existentes
  (46 em `src/provision_engine.rs` + `tests/provision_engine.rs` no HEAD, 11 em
  `tests/provision_e2e_sim.rs` no HEAD); zero diff novo nas regiões acrescentadas.
- `git diff --check`: `EXIT=0`.

## Concerns

- Nenhum run real de stack/Docker foi executado (ban-list); a prova é unit/integração
  com fake transport/fixtures, e os três testes novos + asserção acrescentada cobrem o contrato, não um `up`
  real com bind mount do daemon.
- Testes existentes que usam `make_ctx`/`setup_source_with` passaram a semear
  `executor/scripts` vazio; o requisito novo de presença do diretório é exercitado pelo
  teste negativo dedicado.
