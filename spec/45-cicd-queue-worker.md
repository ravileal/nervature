# 45 — Fila CI/CD: scheduler do worker, locks/TTL e dependências

Leia `/home/ravi/AGENTS-DEVELOPMENT.md` inteiro antes de começar.

Worktree: `/home/ravi/projects/.worktrees/nervature-cicd-queue` (branch `feat/cicd-queue`).
Ler antes: `docs/superpowers/specs/2026-12-19-cicd-queue-design.md` (inteiro), `docs/superpowers/plans/2026-12-19-cicd-queue.md` (Task 2 + Review Focus) e `spec/44-cicd-queue-db.md` (interfaces produzidas na Task 1 já commitadas).

## Contrato

Substituir o claim simples do worker por um scheduler de fila usando as primitivas da Task 1, sem ainda eventos estruturados (Task 5) nem cancelamento de execução (Task 3):

1. Loop do worker (`src/pipelines.rs`): tick configurável `NERVATURE_PIPELINE_QUEUE_TICK_MS` (default 500) + notificação/wake existente; shutdown limpo pelo `watch` atual (parar workers de heartbeat/entrega e não vazar tasks). Manter semáforo global `max_runs` (default 2) respeitado: permit só é tomado para run que será reivindicado imediatamente.
2. Cabeça de fila: runs não terminais ordenados por `id`; por pipeline, apenas o primeiro run não terminal é "cabeça" (FIFO; run posterior do mesmo pipeline permanece `queued` sem ser reivindicado; single-flight existente continua valendo).
3. Avaliação da cabeça:
   - Dependências (`depends_on`): pipeline prerequisito precisa ter run mais recente já finalizado (`succeeded|failed|interrupted|cancelled`) com `status='succeeded'`; com `health_url`, exigir também `GET` 2xx dentro de `health_timeout_ms` (default 2000ms) via reqwest client do hub. Motivo legível e `blocked_on` JSON conforme desenho. Se insatisfeita → `set_run_waiting(waiting_dependencies, reason, blocked_on)`.
   - Dependências ok e locks (`locks` normalizados) indisponíveis → `set_run_waiting(waiting_lock, reason, blocked_on)` com blockers de `acquire_locks`/`claim_run_with_locks`.
   - Dependências ok e locks livres e permit disponível → `claim_run_with_locks` atômico; se `Busy` atualizar waiting_lock; se `Acquired` spawn `supervise_run`.
   - Ordem: avaliar deps antes de locks; não adquirir nenhum lock antes de ter o permit e deps satisfeitas.
4. Heartbeat de locks: task periódica renova (`renew_locks`) a cada `TTL/3` (mínimo 50ms); `NERVATURE_PIPELINE_LOCK_TTL_MS` default 60000. Em todo caminho terminal (sucesso, falha, panic, shutdown/recovery) liberar locks (`release_locks`) — integrar com `finish_run`/`close_failed_run` existentes; garantir que run finalizado não deixa lock.
5. Expiração: no tick, `expire_locks(now)`; para cada holder devolvido, se o run ainda está `running|waiting`, fechar como `failed` com erro/código `lock lease expired`, steps abertos `interrupted`, `finished_at`, sem retry; depois remover locks e reevaluar fila. Se holder já terminal, só remover locks.
6. Validação de config no `POST /pipelines/{slug}/run` e no caminho de criação/salvamento de pipeline: usar `validate_dependency_graph` da Task 1 e rejeitar com HTTP 400 e corpo de erro nomeado (`dependency_missing: ...` / `dependency_cycle: ...`) quando houver dependência ausente/desabilitada/ciclo; erro não derruba o boot do hub. Config sem dependências continua aceita.
7. Estender `GET /pipeline-runs/{id}` (e shapes de run em `api_pipelines.rs`) com `commit`, `environment`, `waiting_reason`, `blocked_on`, `cancel_requested`, preservando os campos atuais. `environment` = input.environment/`EVENT_HUB_INPUT_ENVIRONMENT` ou default_environment do pipeline (escolher regra única e testar).
8. `/status`: incluir contagens dos novos status (`waiting_dependencies`, `waiting_lock`, `cancelled`) no map `pipelines` (via lista de conhecidos em `dashboard.rs`), sem mexer no gate existente além disso.

## Owner paths (permitidos)

- `src/pipelines.rs`, `src/main.rs`, `src/api_pipelines.rs`, `src/db/pipelines.rs`, `src/dashboard.rs`
- `src/pipeline_queue.rs`, `src/db/pipeline_queue.rs` (ajustes necessários às interfaces)
- `tests/pipeline_queue_worker.rs` (novo), `tests/pipeline_queue_api.rs` (novo), testes existentes estritamente necessários se assinatura mudar (justificar)

## Ban-list

- Não implementar eventos estruturados/SSE/inscrições (Task 5/6), cancelamento de run em execução (Task 3), commit pinado (Task 4), CLI/MCP/front.
- Não enfraquecer/remover testes existentes de `pipeline_worker.rs`/`pipelines_api.rs`; se algum teste existente depender do claim antigo, adaptar mantendo a intenção e reportar.
- Sem segredo em log/argv; sem push/merge/deploy.

## Critério de aceite (com antes/durante/depois e negativas)

- [x] CHK-1: Testes escritos primeiro e vistos falhando. Os dois arquivos de teste já existiam (trabalho parcial anterior, não commitados) e falhavam ao compilar nesta retomada: `cargo test --test pipeline_queue_worker --test pipeline_queue_api --no-run` => erro `E0425` (scheduler chamava `db::pipelines::get_run` inexistente) / antes disso o estado parcial tinha `run_loop` sem `options` (E0061, conforme contexto da retomada).
- [x] CHK-2 (locks): `locks_serialize_two_pipelines_without_overlap_and_name_blocker` (ANTES: primeiro running + lock holder; DURANTE: segundo `waiting_lock` com reason/blocked_on citando `stack:anime2`, run holder e pipeline `locker-a`, contagem running=1, sem trace do segundo; DEPOIS: ambos `succeeded`, sem overlap). `multiple_locks_are_all_or_none_and_blockers_name_each_resource` cobre locks múltiplos/all-or-none. `failed_run_releases_locks_and_next_run_acquires` cobre liberação em falha.
- [x] CHK-3 (dependência): `dependency_without_health_blocks_until_prereq_succeeds` (sem health: bloqueado enquanto prereq sem sucesso; último `failed`/`cancelled` mantém bloqueado — `failed_last_prerequisite_*`, `cancelled_last_prerequisite_*`; depois sucesso promove e completa). `health_url_503_blocks_and_200_promotes` (503 bloqueado com blocker pipeline/service/url/run_id; 200 promove; estado waiting some). `health_url_timeout_and_refused_keep_dependent_blocked` (timeout/recusa bloqueiam, sem execução).
- [x] CHK-4 (validação): `missing_dependency_returns_400_naming_slug`, `disabled_dependency_returns_400_naming_slug`, `dependency_cycle_returns_400_naming_the_path` (400 com slug/caminho), `valid_dependency_graph_is_accepted_with_202`. `provision_rejects_invalid_graph_without_breaking_boot` (config inválida não derruba boot / mantém pipelines armazenados).
- [x] CHK-5 (lease/crash): `expired_lease_fails_holder_interrupts_steps_and_next_run_acquires` (holder `running` + lock vencido + step aberto => holder `failed` com `lock lease expired`, step `interrupted`, finished_at, lock removido, waiter adquire e conclui). `heartbeat_renews_lease_during_script_longer_than_ttl` prova renovação (script maior que TTL, run sucede).
- [x] CHK-6: `fifo_per_pipeline_and_global_max_runs` (somente cabeça por pipeline; ordem FIFO por id; max_runs=1 sem overlap). `shutdown_joins_heartbeat_and_in_flight_run_releases_locks` cobre shutdown/heartbeat/liberação de lock; o teste existente `pipeline_worker::shutdown_drains_the_in_flight_run` não foi tocado (permanece verde na suíte). API/run detail expõe novos campos (`run_detail_exposes_queue_fields_and_preserves_existing`).
- [x] CHK-7: `status_counts_new_queue_statuses_without_changing_existing` confirma chaves existentes + `waiting_dependencies/waiting_lock/cancelled` com contagens reais.
- [x] CHK-8: focados verdes; suíte completa sem falha nova contra base (6 pré-existentes conhecidas do spec 44); `git diff --check` EXIT=0; commits explícitos.

## Resultado

- Worktree/branch: `/home/ravi/projects/.worktrees/nervature-cicd-queue` (`feat/cicd-queue`).
- Inspeção inicial: havia trabalho parcial não commitado (`src/db/migration.rs`, `src/db/pipelines.rs`, `src/pipeline_queue.rs`, `src/pipelines.rs`, `src/provision.rs`, `TODO.md` modificado; `tests/pipeline_queue_api.rs` e `tests/pipeline_queue_worker.rs` untracked). Retomada sobre o parcial (sem recomeçar). Causa do E0061 confirmada: `run_loop` chamado com `options` mas assinatura sem `options`.

### Comandos / contagens reais

- `PATH=$HOME/.cargo/bin:$PATH cargo test --test pipeline_queue_worker --test pipeline_queue_api --no-run` (antes da correção) => **falhou** (`E0425`: `db::pipelines::get_run` não encontrado; evidência de falha ao compilar os testes focados).
- `PATH=$HOME/.cargo/bin:$PATH cargo test --test pipeline_queue_api` => **ok. 7 passed; 0 failed; 0 ignored**.
- `PATH=$HOME/.cargo/bin:$PATH cargo test --test pipeline_queue_worker` => **ok. 12 passed; 0 failed; 0 ignored**.
- `PATH=$HOME/.cargo/bin:$PATH cargo test --test pipeline_worker --test pipelines_api` (regressão dos testes existentes afetados pela mudança de forma) => **ok. 20 passed; 0 failed; 0 ignored** (`pipeline_worker`) + **ok. 6 passed; 0 failed; 0 ignored** (`pipelines_api`).
- `PATH=$HOME/.cargo/bin:$PATH cargo test --no-fail-fast` (suíte completa, log `/tmp/opencode/cicd-queue-full4.log`) => **123 test binaries, 1663 passed; 6 failed; 0 ignored**. Falhas (todas pré-existentes, mesmas do spec 44 / base):
  - `mcp_integration::embedded_skill_served_and_listed_with_empty_skills_dir`
  - `nrv_config_reload::reload_without_a_token_is_exit_3_and_never_calls_the_hub`
  - `nrv_mdns_address::missing_token_is_config_error_3_and_never_calls_the_hub`
  - `nrv_nginx::missing_token_is_config_error_3_and_never_calls_the_hub`
  - `nrv_pipeline_run::ctrl_c_detaches_with_run_id_instruction`
  - `nrv_update::missing_token_exits_3_without_requests`
- `git diff --check` => **EXIT=0**.

### Arquivos alterados (Task 2)

- Código: `src/pipelines.rs`, `src/api_pipelines.rs`, `src/db/pipelines.rs`, `src/dashboard.rs`, `src/db/pipeline_queue.rs`, `src/db/migration.rs`, `src/pipeline_queue.rs`, `src/provision.rs`.
- Testes novos (Task 2): `tests/pipeline_queue_worker.rs`, `tests/pipeline_queue_api.rs`.
- Teste existente adaptado (intenção preservada, assinatura ampliada pelo spec): `tests/pipelines_api.rs`.
- Registro: `spec/45-cicd-queue-worker.md`.

### Commits (locais, caminhos explícitos)

- `98c4a96` `feat(queue): schedule pipeline runs with locks deps and expiry` — `src/api_pipelines.rs src/dashboard.rs src/db/migration.rs src/db/pipeline_queue.rs src/db/pipelines.rs src/pipeline_queue.rs src/pipelines.rs src/provision.rs tests/pipeline_queue_api.rs tests/pipeline_queue_worker.rs tests/pipelines_api.rs`
- Commit de registro (este spec) separado, caminhos explícitos.

### Desvios / limitações medidas

- `src/pipeline_queue.rs`, `src/db/migration.rs`, `src/provision.rs` estavam no diff parcial e foram mantidos/completados por serem necessários ao contrato da Task 2 (config de fila persistida, colunas, validação de dependência no caminho de salvamento/boot). Owner paths do spec permitem ajustes em `src/pipeline_queue.rs`/`src/db/pipeline_queue.rs`; migration/provision foram mudanças mínimas de suporte ao contrato.
- `renew_locks` passou a renovar só leases não expirados (`expires_at > now`) para não ressuscitar holder crashado; preserva renovação de lease vivo (teste de heartbeat verde).
- Adaptações em testes (sem enfraquecer intenção): `tests/pipelines_api.rs` ampliou o shape esperado com os 5 campos novos exigidos pelo spec 45 (ainda sem `steps`/`pipeline_id`); `tests/pipeline_queue_worker.rs` ganhou shutdown do 1º worker antes do bloco capped para evitar corrida entre dois workers no mesmo DB (o teste continuava validando FIFO e max_runs); `tests/pipeline_queue_api.rs` corrigiu quoting de `"commit"` em SQL bruto (keyword). Nenhum teste existente removido/enfraquecido.
- `main.rs` não precisou ajuste.
- Sem push/merge/deploy. `TODO.md` não foi alterado.
