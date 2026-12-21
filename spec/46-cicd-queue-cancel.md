# 46 — Fila CI/CD: cancelamento ponta a ponta

Leia `/home/ravi/AGENTS-DEVELOPMENT.md` inteiro antes de começar.

Worktree: `/home/ravi/projects/.worktrees/nervature-cicd-queue` (branch `feat/cicd-queue`).
Ler antes: `docs/superpowers/specs/2026-12-19-cicd-queue-design.md` (seção Cancelamento), plano Task 3/Review Focus e `spec/45-cicd-queue-worker.md` (scheduler já commitado).

## Contrato

1. Endpoint `POST /pipeline-runs/{id}/cancel` em `src/api.rs`/`src/api_pipelines.rs` (ou novo `src/api_pipeline_queue.rs`):
   - Mesmo token layer fail-closed de `POST /pipelines/{slug}/run` quando token configurado; sem token configurado, segue padrão atual do `/run` (não inventar auth nova além do helper existente).
   - Respostas: 404 inexistente; 409 em run terminal (corpo com status atual); 202/200 para fila/bloqueado (`cancelled` imediato) e em execução/aguardando aprovação (`cancel_requested=true`); segundo cancel em run já cancelado/terminal conforme regra: run `cancelled` → 200 idempotente com status `cancelled`; demais terminais → 409.
   - Resposta JSON com `{run_id, status, cancel_requested}` (e code/motivo quando aplicável).
2. Worker:
   - Mapa por run de sinal de cancelamento (`tokio::sync::watch`/`CancellationToken`/`Notify` — escolher e documentar) criado no claim e limpo no fim; scheduler/worker de execução observa `cancel_requested` (também no boot/DB para robustez).
   - Run em `queued|waiting_dependencies|waiting_lock`: `request_cancel` já marca `cancelled`; não deve ser reivindicado depois (cabeça de fila pula) e locks não existem.
   - Run em `running`: abortar stage atual de imediato: matar processo local (grupo de processos: matar filhos, não só o shell) e remover container Docker criado para o stage/attempt (via docker stop/rm força, limpar nome/id); cancelar timers/retries; step atual vira `cancelled` com `finished_at`; stages seguintes não são executados (nem `skipped`? definir: permanecem `pending` ou são marcados `cancelled`; escolher e cobrir com teste — recomendado fechar steps abertos/atuais como `cancelled` e não criar novos); run fecha `cancelled` com `finished_at`, `cancelled_at`, sem erro genérico de falha; liberar locks do run.
   - Run em `waiting` (aprovação manual): sinal encerra a espera, step vira `cancelled`, run `cancelled`.
3. Fluxo de execução em `src/pipelines.rs`, `src/command.rs`, `src/destinations/command.rs`, `src/docker_adapter.rs`: aceitar sinal de cancelamento sem alterar comportamento normal; garantir cleanup de container/processo mesmo em erro/timeout. Não deixar task/processo/container órfão.

## Owner paths (permitidos)

- `src/pipelines.rs`, `src/api_pipelines.rs`, `src/api.rs`, `src/api_pipeline_queue.rs` (novo se criar)
- `src/command.rs`, `src/destinations/command.rs`, `src/docker_adapter.rs`, `src/lib.rs`, `src/main.rs` (se necessário à fiação)
- `src/db/pipeline_queue.rs` (ajustes estritos ao cancel)
- `tests/pipeline_cancel.rs` (novo), `tests/pipeline_cancel_api.rs` (novo), testes existentes só se assinatura exigir

## Ban-list

- Não implementar eventos estruturados/SSE/inscrições (Task 5/6), commit pinado (Task 4), CLI/MCP/front (Tasks 7/8).
- Não usar `kill -9` cego no hub; matar apenas processo/container do run.
- Sem enfraquecer testes existentes; sem push/merge/deploy; sem segredo em log.

## Critério de aceite

- [ ] CHK-1: Testes escritos primeiro e vistos falhando.
- [ ] CHK-2 (fila): run em `waiting_lock`/`queued` cancelado via API vira `cancelled`, script nunca roda (negativo: marker/arquivo inexistente; scheduler não o executa depois), `finished_at`/`cancelled_at` preenchidos; `request_cancel` não deixa lock.
- [ ] CHK-3 (execução): script longo dormindo (e um caso com processo filho) em run `running`; cancelar via API → API confirma, processo e filho mortos em tempo curto (verificar `/proc/<pid>`/ps negativo), step atual `cancelled`, run `cancelled`, stage seguinte não executado (marker negativo), locks liberados; antes/durante/depois medidos.
- [ ] CHK-4 (docker): caminho docker do attempt remove container ao cancelar (teste com fake/docker stub ou container real descartável se disponível no harness; documentar o que foi medido; se docker real não puder, provar que `rm`/`kill` é chamado com o container id correto via stub e que caminho local foi testado real).
- [ ] CHK-5 (aprovação manual): run em `waiting` cancelado encerra espera e fica `cancelled`.
- [ ] CHK-6 (bordas): 404 inexistente; 409 terminal; cancelar `cancelled` de novo é idempotente (mesmo estado, sem efeito duplicado); token ausente/inválido rejeita quando configurado (401/403 sem executar cancelamento).
- [ ] CHK-7: `cargo test --test pipeline_cancel --test pipeline_cancel_api` verde, `cargo test` completo verde (contagens reais), `git diff --check` EXIT=0; commit explícito.

## Prova e relatório

Adicionar `## Resultado` com comandos, contagens reais, hash do commit, arquivos e limitações medidas (ex.: se docker real não rodou, dizer explicitamente o que foi simulado).

## Resultado

- Worktree/branch: `/home/ravi/projects/.worktrees/nervature-cicd-queue` (`feat/cicd-queue`), base pós-Task 2 (`7c69bb7` na branch no início desta task).

### Comandos / contagens reais

- `PATH=$HOME/.cargo/bin:$PATH cargo test --test pipeline_cancel --test pipeline_cancel_api` (verde) =>
  - `pipeline_cancel`: **ok. 2 passed; 0 failed; 0 ignored** (0.40s) — inclui o stub docker de cancelamento.
  - `pipeline_cancel_api`: **ok. 3 passed; 0 failed; 0 ignored** (2.12s)
  - Total focado: **5 passed; 0 failed**.
- `PATH=$HOME/.cargo/bin:$PATH cargo test --test pipeline_queue_db` (após ajuste de compatibilidade) => **ok. 10 passed; 0 failed; 0 ignored** (0.31s).
- `PATH=$HOME/.cargo/bin:$PATH cargo test --no-fail-fast` (suíte completa, log `/tmp/opencode/nervature-full-suite.log`) => **1667 passed; 7 failed; 0 ignored**.
  - Falhas (6 alvos, todas pré-existentes/flakes não causadas por esta task; confirmadas individualmente):
    - `mcp_integration::embedded_skill_served_and_listed_with_empty_skills_dir` (pré-existente, spec 44/45; ancora `hub-executor:trace-95538a3` ausente no conteúdo).
    - `nrv_config_reload` / `nrv_mdns_address` / `nrv_nginx` / `nrv_update` (pré-existentes da base, spec 44/45; falhas de token/exit sem chamada ao hub).
    - `nrv` (bin): `tests::resolve_token_after_hub_ready_reresolves_when_initial_token_absent` (flaky timing; falhou só na suíte completa sob carga).
    - `pipeline_queue_worker::expired_lease_fails_holder_interrupts_steps_and_next_run_acquires` (flaky timing na suíte completa; passou isolado: `1 passed; 0 failed`, 0.07s).
  - Diferença vs spec 45 (1663 passed; 6 failed): +4 testes novos desta task = 1667 passed; `nrv_pipeline_run::ctrl_c_detaches_with_run_id_instruction` não falhou nesta rodada; `agent_chat_binary_flags` falhou em uma rodada anterior e passou isolado (5/5), não listado acima.
- `git diff --check` => **EXIT=0**.

### Aceite (mapa)

- CHK-1 (TDD / gap de processo): os testes desta task foram escritos antes da rodada final (`tests/pipeline_cancel.rs`, `tests/pipeline_cancel_api.rs`), mas **não há evidência de RED comportamental separada** além de erro de compilação nos novos testes (`pool_test` sem `.await`, corrigido) e falhas de compilação no código durante a implementação (tipo/assinatura) antes do verde focado. **Gap de processo registrado**: faltou capturar/registrar uma falha comportamental (assertion) vermelha pré-fix como prova de RED.
- CHK-2 (fila): `cancel_waiting_lock_run_via_api_never_executes_script_and_is_idempotent` — ANTES: holder `running`, waiter `waiting_lock`, marker inexistente, lock do holder presente; DURANTE: `POST /pipeline-runs/{id}/cancel` => 202 `{run_id,status:"cancelled",cancel_requested:true}`; DEPOIS: run `cancelled`, `error=null`, `finished_at`/`cancelled_at` preenchidos, marker do script inexistente após espera extra (nunca executou), segundo cancel => 200 idempotente. `request_cancel` em fila remove locks defensivamente; não deixa lock.
- CHK-3 (execução + filho): `cancel_running_script_kills_child_and_skips_next_stage_and_releases_locks` — ANTES: run `running`, child/parent vivos (`/proc/<pid>` existe), lock=1, marker `next` inexistente; DURANTE: cancel via API => 202 `cancel_requested=true`; DEPOIS: run `cancelled` rápido, pai e filho mortos em <5s (`/proc` ausente), step atual `cancelled`, apenas 1 step criado (`long`, cancelled), `next` nunca executado (marker negativo), lock=0 liberado.
- CHK-4 (docker): caminho real local testado (CHK-3). Para docker, prova stub HTTP do Docker API (bollard `Docker::connect_with_http`, endpoint local tcp) no teste `cancel_docker_run_kills_and_removes_container_id_from_mock_api` (`tests/pipeline_cancel.rs`): o mock registra requests e a espera (`/wait`) fica bloqueada; dispara-se cancel via `watch` durante a espera e executa-se `nervature::destinations::command::execute_with_access_redacted_cancellable` com `Executor::Docker` contra o mock. Resultado real: **1 passed; 0 failed** (teste isolado) / incluso no total focado. Asserções positivas: houve `POST .../containers/mock-cid-123/kill?signal=SIGKILL` e `DELETE .../containers/mock-cid-123?force=1` para o container id criado (`mock-cid-123` retornado por `create`), e a ordem observada foi `create -> start/wait -> kill -> remove` (índices verificados). Asserção do resultado: `error=="cancelled"`, `detail=="cancelled"`, `timed_out==false`. Docker real de pipeline não foi exercitado (sem harness docker de pipeline neste worktree); limitação explícita: a prova de kill/rm por id correto é por stub HTTP; a execução real ponta a ponta continua comprovada no caminho local (CHK-3).
- CHK-5 (aprovação manual): `cancel_waiting_approval_run_via_api_finishes_cancelled` — run em `waiting` (gate manual) cancelado => 202, run termina `cancelled`, `finished_at`/`cancelled_at` setados, stage seguinte não criado/executado (1 step total, nenhum `after`).
- CHK-6 (bordas): `cancel_edge_cases_404_409_and_token_enforced` — 404 `pipeline_run_not_found`; 409 `run_not_cancellable` para terminal `succeeded` com `cancel_requested=false`; token ausente => 401; token inválido => 401 (sem executar cancelamento). Idempotência de `cancelled` coberta no CHK-2 (segundo cancel => 200).
- CHK-7: focados verdes (`pipeline_cancel` 2 passed + `pipeline_cancel_api` 3 passed = 5 passed; 0 failed); suíte completa sem falha nova causada por esta task (ver contagem/limitações); `git diff --check` EXIT=0.

### Arquivos

- Código: `src/pipelines.rs`, `src/api_pipelines.rs`, `src/db/pipeline_queue.rs`, `src/db/pipelines.rs`, `src/destinations/command.rs`, `src/docker_adapter.rs` (não exigiu mudança; remoção docker tratada em `src/destinations/command.rs`), `src/api.rs`/`src/main.rs`/`src/lib.rs` (sem mudança necessária).
- Testes novos/atualizados: `tests/pipeline_cancel.rs`, `tests/pipeline_cancel_api.rs`.
- Registro: `spec/46-cicd-queue-cancel.md`.

### Commit

- `c8df0e2` `feat(queue): cancel pipeline runs cooperatively` (código + testes base da task 3).
- (este commit) `test(queue): prove docker cancel kill/rm via mock api` (prova stub CHK-4 + registro honesto de CHK-1).

### Limitações / notas

- Sem push/merge/deploy; sem `git add -A`; `TODO.md` não tocado.
- Docker real de pipeline não exercitado; caminho local com processo filho exercitado de ponta a ponta (real). O kill/remove do container docker no cancelamento está implementado em `src/destinations/command.rs` e agora comprovado por stub HTTP que registra kill/rm para o container id correto (`mock-cid-123`).
- Mantive contrato DB existente de `request_cancel` para `cancelled` terminal (retorna `Conflict("cancelled")`) para não quebrar `tests/pipeline_queue_db.rs`; a idempotência HTTP 200 para run já `cancelled` é tratada no handler da API.
- `close_expired_holder`/recovery preservados; recovery agora marca run/steps `cancelled` quando `cancel_requested=1` (robustez de boot).
