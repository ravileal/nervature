Leia `/home/ravi/AGENTS-DEVELOPMENT.md` inteiro antes de começar.

# 56 — Teste do endpoint GET /update

## Contexto
Commit `ff71586` adicionou `GET /update` (`src/api.rs`) e CLI `nrv update` usando `hub_update`. Falta teste do endpoint.

## Objetivo
Adicionar teste de integração para `GET /update` cobrindo:
- 200 OK sem token (read-only)
- presença de `version`
- presença de `hub_update.pipeline`, `hub_update.environment`, `hub_update.namespace`
- `hub_update.config` pode ser null (quando sem env e sem arquivo) ou string
- `config_candidates` é array de strings

## Owner paths
- `tests/ready_api.rs` ou novo `tests/update_info_api.rs` (preferir novo arquivo para isolar)

## Ban list
- Não tocar em `src/` (endpoint já existe)
- Não tocar em `src/bin/nervature-cli.rs`

## Aceite
1. Teste passa com `cargo test --test update_info_api`
2. Teste cobre antes/durante/depois se necessário (não há transição de estado aqui, só leitura)
3. Assertiva positiva e negativa (version presente, hub_update presente, config pode ser null ou string)

## Prova
- `cargo test --test update_info_api` output

## Resultado
Teste único sequencial `update_info_reports_defaults_env_overrides_and_deploy_project_fallback`
em `tests/update_info_api.rs` (padrão `ready_api.rs`: `app_state` + `router`, one-shot no router).
Estados cobertos, cada um com asserção positiva e negativa:
1. Sem env: 200 OK sem token, `version == CARGO_PKG_VERSION`, top-level com exatamente
   `version`+`hub_update` (sem `error`), defaults `nervature-release`/`release`/`anime2`,
   `config` null ou primeiro arquivo existente (medido no disco), `config_candidates` array
   de 2 strings na ordem do handler.
2. Env `HUB_UPDATE_*`: override em pipeline/environment/namespace, `config` string do env sem
   checagem de existência, 3 candidatos com o env no início; negativas de que defaults não vazam.
3. Sem `HUB_UPDATE_NAMESPACE` + `DEPLOY_PROJECT`: namespace cai no fallback (negativa: != `anime2`),
   pipeline/environment voltam ao default, `config` volta a espelhar o disco.
Env original capturado e restaurado via `Drop` (mesmo em panic).

Prova medida: `PATH=/home/ravi/.cargo/bin:$PATH CARGO_TARGET_DIR=/home/ravi/projects/nervature/target
cargo test --test update_info_api` → `test result: ok. 1 passed; 0 failed; 0 ignored` (EXIT=0).
Repetido com env host contaminado (`HUB_UPDATE_PIPELINE=leak HUB_UPDATE_NAMESPACE=leak-ns
DEPLOY_PROJECT=leak-proj`) → `1 passed`. `rustfmt --edition 2021 --check` sem diff no arquivo novo;
`git diff --check` EXIT=0. Commit `03d9360` (spec + teste + TODO, caminhos explícitos); sem
push/merge/deploy.

