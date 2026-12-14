# Report — frente `provision-prod-sync` (sync de produção no engine)

## Resultado medido

Cinco suítes focadas, um comando, EXIT=0 — **116 passed, 0 failed**:

| suite | passed |
|---|---|
| `provision_spec` | 23 |
| `provision_engine` | 58 |
| `provision_e2e_sim` | 10 |
| `run_workspace` | 12 |
| `docker_adapter` | 13 |

Baseline antes da frente: 111 (23 + 54 + 10 + 12 + 12). Delta: +5
(engine +4, docker_adapter +1). `git diff --check` limpo.

## Contrato implementado

**Destino (dono único: `resolve_sync_target`).** Um environment selecionado
com `stack_dir` próprio vira o destino de produção; sem ele (ou com o
`stack_dir` apontando para a raiz do run) o `SyncStack` permanece local.
`STACK_DIR` explícito só é aceito quando coincide com o `stack_dir` do
environment, e todo destino passa por `assert_destination_allowed`
(o caminho de produção continua exigindo o environment dono). A costura
já levava o environment ao engine: `SeamPlan.environment_stack_dir` →
`ENVIRONMENT_STACK_DIR` no `BuiltinCtx` (`src/pipelines.rs`).

**Pipeline de produção (`sync_production`), nesta ordem:**

1. **Cópia do repo:** `executor/scripts/` recursivo (enumeração ordenada,
   arquivos regulares; symlink é resolvido e recusado se o alvo escapar da
   fonte, e symlink para diretório interna é recusado para não recursar) +
   `docker-compose.hub.yml` da raiz do run.
2. **Promoção por allowlist exata:** `.env`, `events.json`,
   `nginx/nginx.generated.conf`, `nginx/nginx.player.conf`,
   `nginx/nginx.lan.conf`, `nginx/nginx.headless.conf`,
   `transmission/config/settings.json` — só os existentes, preservando o
   caminho relativo.
3. **Backup + manifesto:** destino que será substituído é lido antes e
   gravado em `<run_root>/backup/<timestamp UTC>/<rel>`; toda escrita usa
   tmp no mesmo diretório + rename; `.provision-sync-backup.json` na raiz do
   run registra por arquivo `path`, `destination`, `backup`,
   `existed_before`, `sha256_before` e `sha256_after`, mais `backup_dir` e
   `stack_dir`. Erro no meio das escritas já dispara rollback das escritas
   anteriores.
4. **Rebuild:** `docker build -t hub-executor:local <stack_dir>/executor`
   por argv tipado no sibling (`CommandRequest`/`SiblingCommandRunner`,
   bind identidade do stack dir + socket), nunca shell.
5. **Restart + saúde:** compose `up -d --no-deps --force-recreate hub` no
   stack dir com o projeto do environment e os arquivos de `DEPLOY_FILES`
   (fallback: `COMPOSE_FILE` do `.env` promovido, nomes relativos
   validados); espera de saúde via `ServiceHealthProbe` com deadline
   nomeado (`HUB_HEALTH_TIMEOUT_SECS`, default 120 s) e candidatos de
   container (`NAME_PREFIX`+`hub`, `<projeto>-hub-1`, `<projeto>-hub`).
   Timeout é erro nomeado (`deadline hub-health`) com rollback.

**Rollback:** qualquer falha depois da primeira escrita restaura os
substituídos a partir do backup (escrita atômica) e remove os arquivos
criados por esta tentativa; falhas do próprio rollback aparecem na
mensagem como "rollback also failed for: …". O manifesto do backup fica no
run root como registro da tentativa.

**Modo local:** `sync_act` valida `.env`/portas, roda `config --quiet` no
transport e grava o mesmo marcador JSON de antes — comportamento e bytes
preservados (testes antigos e a simulação E2E continuam verdes).

## Prova por teste (engine, sem Docker real, destino em tempdir)

- `production_sync_promotes_allowlist_with_backup_and_restarts_hub`:
  allowlist exata promovida, arquivos fora dela ausentes, arquivo de
  destino fora do conjunto intocado, cópia recursiva de `executor/scripts`,
  backup com o conteúdo OLD, manifesto com sha256 pré/pós conferidos contra
  os bytes reais, argv do build exato (`build -t hub-executor:local
  <stack>/executor`, workdir = stack), restart exato (`up -d --no-deps
  --force-recreate hub`, projeto e `COMPOSE_FILE` promovido), probe de
  saúde no `<prefix>hub`, marcador com `stack_dir` e ausência de summary.
- `production_sync_restores_replaced_files_when_a_later_step_fails`: build
  com exit 1 → erro nomeia `hub-executor:local`/`exited 1` e o rollback;
  todos os substituídos voltam ao conteúdo OLD, os criados somem, `keep.txt`
  fica, backup/manifesto permanecem, restart nunca roda e o marcador não
  aparece.
- `production_sync_refuses_a_source_symlink_that_escapes`: symlink de
  `executor/scripts` para fora → erro `escapes the source root` **antes da
  primeira escrita**: destino intacto, sem `executor/`, sem backup, sem
  manifesto, sem build/restart e o arquivo de fora intacto.
- `production_sync_names_the_health_deadline_and_rolls_back`: saúde sempre
  falsa com `HUB_HEALTH_TIMEOUT_SECS=0` → erro `did not become healthy
  within 0s (deadline hub-health)`; build e restart capturados, promoção
  restaurada, sem marcador.
- `seam_plan_respects_environment_and_manifest_preferences` (estendido):
  `environment_stack_dir` vem do environment (`/opt/stacks/anime2` com
  `anime2`, `None` sem environment) — a única fonte do destino de produção.
- `docker_adapter::command_sibling_spec_binds_workdir_and_runs_argv_verbatim`:
  config do sibling de comando com argv verbatim (sem `sh -c`), workdir e
  socket como binds identidade, env do request, e recusa de workdir relativo
  e argv vazio.

## O que NÃO foi provado aqui

- Daemon Docker real: criação do sibling, `docker build` de verdade,
  recreate do hub e leitura de saúde via `inspect` real.
- Sync real contra `/opt/stacks/anime2` — proibido nesta rodada (ban-list);
  fica para o run gated do operador.
- Drift externo durante o sync (container recriado por outro ator) não tem
  snapshot/gate próprio nesta versão; o rollback cobre falha do passo, não
  corrida com terceiros.
- Limitação conhecida: um symlink de **diretório** pré-existente dentro do
  destino não é revalidado; a recusa de symlink cobre a fonte (requisito do
  spec), não o destino.

## Arquivos

- `src/provision_engine.rs` — `resolve_sync_target`, `sync_production`,
  cópia/allowlist, backup+manifesto, rollback, rebuild/restart/saúde,
  `SeamPlan.environment_stack_dir`, `BuiltinCtx.{sibling_runner,service_health}`.
- `src/docker_adapter.rs` — `CommandRequest`, `SiblingCommandRunner`,
  `build_command_sibling_config`, `DockerSiblingCommandRunner`,
  `ServiceHealthProbe`, `DockerServiceHealthProbe`.
- `src/pipelines.rs` — `ENVIRONMENT_STACK_DIR` e os dois contextos tipados
  no seam.
- `tests/provision_engine.rs`, `tests/docker_adapter.rs`,
  `tests/provision_e2e_sim.rs` (campo novo do ctx), `TODO.md` (PPS1) e o
  spec `docs/superpowers/specs/2026-12-13-provision-prod-sync.md`.
