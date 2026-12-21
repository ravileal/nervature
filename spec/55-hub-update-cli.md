Leia `/home/ravi/AGENTS-DEVELOPMENT.md` inteiro antes de começar.

# 55 — Hub update via CLI (mínimo)

## Contexto
Spec de negócio: `~/projects/specs/nervature/hub-update.md` (HU-01..HU-04).
Direção aprovada: CLI detecta mismatch de versão do hub conectado e aciona update pelo canal suportado (pipeline), sem mexer no runtime do host.

## Objetivo
Adicionar comandos explícitos no `nrv hub` para (1) comparar versão do hub conectado com versão alvo e (2) acionar update por pipeline do hub.

## Contrato

### `nrv hub version [--target <VERSION>]`
- Consulta `GET /health` no hub base (`--url`/default) e lê `version`.
- Sem `--target`: imprime versão conectada e `comparison=not_comparable` com motivo `target version not provided`.
- Com `--target`: compara igualdade semântica simples por string normalizada (`v` prefix opcional) e retorna `comparison=up_to_date|outdated|not_comparable`.
- Saída JSON inclui: `hub_url`, `hub_version`, `target_version`, `comparison`, `reason` (quando não comparável), `update_available` (bool quando comparável).
- Nunca confunde versão da CLI com versão do hub. Nunca declara atualizado sem ler versão do hub.

### `nrv hub update --pipeline <SLUG> --target-version <VERSION> [--commit <COMMIT>] [--ref <REF>] [--environment <ENV>] [--yes]`
- Ação explícita. Sem `--yes` falha com erro nomeado pedindo confirmação (`--yes`).
- Antes de disparar, consulta `/health` para obter versão conectada (falha nomeada se não conseguir). Se `--target-version` igual à versão conectada, não dispara e reporta `already_up_to_date`.
- Dispara `POST /pipelines/{slug}/run` no hub com input contendo pelo menos `PIPELINE_RELEASE_VERSION` (=target) e, quando informados, `PIPELINE_RELEASE_COMMIT`/`PIPELINE_RELEASE_REF`; respeita `--environment`.
- Não executa docker/systemd/local runtime. Só API do hub.
- Saída JSON inclui: `hub_url`, `hub_version_before`, `target_version`, `pipeline`, `run_id` (quando disparado), `status` (`dispatched|already_up_to_date`).

## Owner paths
- `src/bin/nervature-cli.rs`
- `tests/` (novo teste de CLI/hub version-update, se houver padrão; ou teste unitário no bin/module conforme viável)
- `TODO.md`

## Ban list
- Não tocar em `src/pipelines.rs`/engine/provision.
- Não tocar em docker-compose, scripts de deploy, `.env`.
- Não fazer push/merge/deploy.
- Não implementar auto-update em background.

## Aceite
1. `hub version` reporta versão do hub conectado e comparação explícita (up_to_date/outdated/not_comparable).
2. `hub update` sem `--yes` recusa com erro nomeado; com `--yes` dispara pipeline via API do hub (canal suportado) e retorna run_id.
3. `hub update` não chama docker/systemd; só HTTP na API do hub.
4. Testes cobrem: comparação, recusa sem --yes, já atualizado não dispara, disparo monta request correto.
5. `cargo test` relevante passa.

## Prova
- saída de `cargo test` dos testes novos + existentes afetados.
- `git diff --stat`.
