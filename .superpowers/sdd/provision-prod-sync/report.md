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

## Fix round 1 (review)

1. FAIL cópia segura: `docker-compose.hub.yml` só passa por `is_file()` e é lido seguindo symlink externo (`src/provision_engine.rs:1334-1342,1398-1401`) — exigir fonte canônica contida na raiz do run, igual ao `executor/scripts`.
2. PARTIAL permissões: `write_atomic` não preserva o modo do destino/fonte — `.env` restrito pode ficar legível pela umask. Preservar permissões da fonte (e do destino quando existir) no tmp antes do rename.
3. FAIL rollback: erro de leitura de fonte/destino após escritas e falha ao gravar o marcador retornam sem restaurar. Qualquer erro após a primeira escrita ou criação de backup dispara rollback nomeado preservando o erro primário.
4. BLOQUEANTE p/ sync real: symlink pré-existente no destino pode redirecionar escrita para fora do stack — conter pais canonicalizados dentro do stack_dir por arquivo; snapshot de drift dos alvos no início (sha256) com rechecagem antes de cada escrita e aborto nomeado em divergência.
5. Higiene: linhas cruzadas no report da frente anterior ficam só registradas aqui, sem nova edição fora dos owners.

## Fix round 1 (executor)

Medido: cinco suítes focadas, um comando, EXIT=0 — **122 passed, 0
failed** (`provision_engine` 64, `provision_spec` 23,
`provision_e2e_sim` 10, `run_workspace` 12, `docker_adapter` 13).
`git diff --check` limpo. Baseline 116 → delta +6 (todos no engine).

1. **Fonte do hub compose contida:** `plan_production_sync` canonicaliza a
   raiz do run e o `docker-compose.hub.yml` antes de qualquer leitura
   (`canonical_source_inside`) e recusa symlink que escape com erro nomeado
   (`escapes the source root ... docker-compose.hub.yml`), a mesma regra de
   `executor/scripts`. Teste:
   `production_sync_refuses_a_hub_compose_symlink_that_escapes` (destino
   intacto, sem backup/manifesto/build/restart, arquivo de fora intacto).
2. **Permissões preservadas:** `write_atomic` recebe as permissões e as
   aplica ao temporário **antes** do rename; arquivo de destino existente
   mantém o próprio modo, destino novo herda o da fonte. O rollback também
   reaplica o modo registrado em `SyncWrite.permissions_before`. Teste:
   `production_sync_preserves_file_permissions` (`.env` 0600 preservado,
   arquivo novo com 0640 da fonte, zero bits de grupo/mundo).
3. **Rollback em todo erro pós-escrita:** a promoção foi quebrada em
   `write_sync_file` (uma unidade por arquivo, dona do rollback list) e o
   laço de `apply_production_sync` converte qualquer erro em rollback
   nomeado com o erro primário na mensagem (`sync aborted at <rel>`);
   falha ao gravar o manifesto e falha ao gravar o marcador também
   disparam rollback. A leitura da fonte e do destino acontece **antes**
   daquele arquivo, então erro de leitura no meio restaura os anteriores.
   Testes: `production_sync_rolls_back_when_a_later_source_read_fails`
   (primeiro criado removido, destino antigo intacto) e
   `production_sync_rolls_back_when_the_marker_write_fails` (build e
   restart rodaram, promoção toda desfeita).
4. **Symlink no destino + drift:** antes de escrever cada arquivo,
   `ensure_destination_contained` canonicaliza o ancestral existente mais
   próximo do pai e exige contenção no `stack_dir` canônico; no início do
   sync `snapshot_destinations` guarda o sha256 de cada alvo (ou ausência)
   e cada escrita recheca imediatamente antes de sobrescrever — divergência
   aborta nomeando o arquivo e disparando rollback. Testes:
   `production_sync_refuses_a_destination_dir_symlink_that_escapes` (nada
   escrito no diretório de fora, `.env` restaurado) e
   `production_sync_aborts_on_drift_named_by_file` (drift determinístico:
   `events.json` é alias de `.env`, que é promovido antes; o erro nomeia
   `drift detected for events.json` e não sobrescreve).
5. **Higiene:** as linhas cruzadas do report da frente anterior
   (`provision-profiles`) ficam apenas registradas aqui, sem nova edição
   fora dos owner paths desta frente.

Sem mudança de contrato do manifesto; nenhum campo novo. Continua fora
desta rodada: daemon/compose/build reais, sync em `/opt/stacks/anime2` e
snapshot de drift de containers (só arquivos).

## Fix round 2 (re-review)

1. `snapshot_destinations` lê o alvo antes da contenção do ancestral (`src/provision_engine.rs:1481-1504`): com symlink de diretório para fora, há leitura externa antes da recusa. Contenção do pai primeiro, leitura só depois.
2. Janela entre compare do hash e a escrita (`:1523-1574`): re-checar contenção+hash imediatamente antes do rename de cada arquivo e verificar o hash pós-rename; divergência = rollback + erro nomeado. Residual TOCTOU entre recheck e rename é documentado (sem openat2 na std) e detectado pós-escrita.

## Fix round 2 (executor)

Medido: cinco suítes focadas, um comando, EXIT=0 — **123 passed, 0
failed** (`provision_engine` 65, `provision_spec` 23,
`provision_e2e_sim` 10, `run_workspace` 12, `docker_adapter` 13).
`git diff --check` limpo. Baseline 122 → delta +1.

1. **Contenção antes de qualquer leitura:** `snapshot_destinations`
   resolve o `stack_dir` canônico uma vez e, **para cada alvo**, chama
   `ensure_parent_contained` (ancestral existente mais próximo do pai,
   canonicalizado e exigido dentro do stack) antes de qualquer
   `symlink_metadata`/`read`/hash. O `canonical_stack_dir` agora é
   calculado em `apply_production_sync` antes do snapshot e antes mesmo de
   criar o diretório de backup. Teste discriminante:
   `production_sync_checks_destination_containment_before_reading` coloca
   o alvo externo atrás do symlink com modo 0000 e assere que o erro é o
   de contenção (`escapes the stack dir`), que a mensagem **não** contém
   "permission denied", que nada foi escrito dos dois lados e que o
   arquivo externo manteve o conteúdo.
2. **Janela de drift minimizada e detectada:** `write_atomic` recebe um
   gate `pre_rename`, executado depois de gravar o tmp (e aplicar as
   permissões) e imediatamente antes do rename — `recheck_before_rename`
   revalida a contenção do pai e o hash atual contra o snapshot (ausência
   inesperada também é drift). Depois do rename o engine relê o destino e
   compara com o sha256 da fonte (`drift detected for <rel> after
   writing`); o `SyncWrite` é registrado antes dessa verificação, então
   uma divergência pós-rename também rollback o próprio arquivo. O
   **residual TOCTOU é inevitável sem `openat2`** (a std não expõe esse
   open): resta a janela de um `rename`, e uma troca dentro dela é
   detectada pela verificação pós-escrita, não "eliminada" — documentado
   no comentário de `write_atomic` e aqui.
3. O teste de drift existente continua sendo a prova do recheck (alias
   `events.json` → `.env`, promovido antes); nada mudou de contrato.

## Fix round 3 (re-review)

1. Verificação pós-rename só compara hash (`src/provision_engine.rs:1540-1578,1655-1685`): pai virando symlink para fora entre gate e rename escreve fora e a releitura pelo mesmo path encontra os bytes esperados sem detectar. Pós-rename deve re-checar contenção do pai + hash.
2. Rollback escreve/remove pelo path sem gate de contenção (`:1461-1479`): se o pai seguir redirecionado, atua fora do stack. Toda escrita/remoção do rollback passa pela mesma contenção; sem contenção comprovada, não toca no path e a falha de limpeza entra como erro secundário nomeado sem mascarar o primário. Comentário de residual ajustado ao comportamento real.

## Fix round 3 (executor)

Medido: cinco suítes focadas, um comando, EXIT=0 — **125 passed, 0
failed** (`provision_engine` 67, `provision_spec` 23,
`provision_e2e_sim` 10, `run_workspace` 12, `docker_adapter` 13).
`git diff --check` limpo. Baseline 123 → delta +2.

1. **Verificação pós-rename completa:** depois do rename, `write_sync_file`
   revalida primeiro a contenção do pai (`ensure_parent_contained` — se o
   pai foi redirecionado entre o gate e o rename, o erro é
   `drift detected for <rel> after writing: destination parent escaped the
   stack dir`, mesmo que os bytes lidos pelo mesmo path coincidam) e só
   então relê o destino e compara o sha256 com o da fonte. Teste:
   `production_sync_detects_parent_escape_after_the_pre_rename_gate` — o
   hook troca o pai por symlink externo exatamente no gate do
   `nginx/nginx.generated.conf`; o rename cai fora, o erro é o drift
   nomeado pós-rename e o rollback não toca o arquivo externo (ele
   continua lá).
2. **Rollback contido:** `rollback_sync_writes` recebe o `stack_dir`
   canônico e, para cada entrada, roda `ensure_parent_contained` **antes**
   de restaurar ou remover. Sem contenção comprovada, o path não é tocado e
   a limpeza pulada entra na mensagem como erro secundário nomeado
   (`rollback secondary errors: <rel>: cleanup skipped (parent not
   contained): …`), sempre depois do erro primário. Teste:
   `rollback_skips_a_redirected_parent_and_keeps_the_primary_error` — build
   falha (erro primário preservado), o pai do `nginx.generated.conf` foi
   redirecionado antes, e o decoy externo mantém conteúdo **e mtime**;
   `.env` e os demais contidos são restaurados normalmente. O teste de
   rollback normal (`production_sync_restores_replaced_files_when_a_later_step_fails`)
   continua verde, cobrindo (c).
3. **Residual documentado com precisão:** sem `openat2`, o que sobra é a
   janela do próprio `rename`. Agora o que é **detectado** é exatamente:
   (a) pai redirecionado nessa janela (contenção pós-rename) e (b)
   conteúdo divergente no destino (hash pós-escrita contra a fonte). O que
   **continua não eliminável**: o rename pode já ter caído fora do stack
   antes da detecção — o rollback então recusa tocar no caminho e reporta
   a limpeza pulada; não há como impedir o efeito físico sem `openat2`.
   Comentário em `write_atomic` ajustado a esse comportamento.
