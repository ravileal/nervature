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

