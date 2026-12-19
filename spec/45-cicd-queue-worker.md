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

- [ ] CHK-1: Testes escritos primeiro e vistos falhando.
- [ ] CHK-2 (locks): dois runs com `locks:["stack:anime2"]` e scripts que registram início/fim: primeiro `running`; segundo `waiting_lock` com `waiting_reason`/`blocked_on` nomeando `stack:anime2`, holder e pipeline; **nenhum** intervalo de execução sobreposto (negativa) e nunca dois `running` no mesmo recurso; após fim do primeiro, segundo executa e ambos terminam `succeeded`. Cobertura também de locks múltiplos e liberação em falha.
- [ ] CHK-3 (dependência): pipeline A `depends_on` B sem health: run de A fica `waiting_dependencies` enquanto B não tem run `succeeded` (inclui caso de último run de B `failed`/`cancelled` mantendo bloqueado); quando B sucede, A transita e completa. Com `health_url` apontando para servidor HTTP local: começa 503 → A bloqueado; vira 200 → A promove; timeout/recusa mantém bloqueado. Medir ANTES (status/bloqueador), DURANTE (não executou; sem efeito colateral; label negativa) e DEPOIS (rodou e concluiu; status antigo sumiu).
- [ ] CHK-4 (validação): `POST /pipelines/{slug}/run` com dependência ausente/desabilitada → 400 citando slug; ciclo `a→b→a` → 400 citando caminho; configs válidas seguem 202.
- [ ] CHK-5 (lease/crash): com `NERVATURE_PIPELINE_LOCK_TTL_MS` curto, simular crash do holder (parar/abortar task sem finish ou inserir lock vencido + run running): lock vence, holder vira `failed` com `lock lease expired` e steps abertos `interrupted`, locks removidos, run em espera adquire e completa; heartbeat ativo não expira lock durante script mais longo que o TTL (prova positiva de renovação).
- [ ] CHK-6: FIFO por pipeline e limite global `max_runs` preservados; shutdown limpo (join das tasks) nos testes; `pipeline_runs`/API expõem novos campos.
- [ ] CHK-7: `/status` contém contagens dos novos status sem remover/alterar chaves atuais.
- [ ] CHK-8: `cargo test --test pipeline_queue_worker --test pipeline_queue_api` verde, suíte completa `cargo test` sem falha nova contra a base `origin/develop@55c5f4d` (6 falhas pré-existentes conhecidas e registradas no `spec/44-cicd-queue-db.md`, contagens reais), `git diff --check` EXIT=0; commit explícito.

## Prova e relatório

Adicionar `## Resultado` ao final com comandos, contagens reais pass/fail, hash do commit, arquivos alterados e desvios/limitações medidos.
