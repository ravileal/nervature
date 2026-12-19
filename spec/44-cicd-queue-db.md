# 44 — Fila CI/CD: schema, config e DB

Leia `~/AGENTS-DEVELOPMENT.md` inteiro antes de começar.

Worktree: `/home/ravi/projects/.worktrees/nervature-cicd-queue` (branch `feat/cicd-queue`, base `origin/develop`).
Ler antes: `docs/superpowers/specs/2026-12-19-cicd-queue-design.md` (inteiro) e `docs/superpowers/plans/2026-12-19-cicd-queue.md` (Global Constraints, Review Focus, Task 1).

## Contrato

Entregar somente schema/migração, config de pipeline de fila e camada DB (sem scheduler, sem API nova, sem CLI/front):

1. Migração aditiva em `src/db/migration.rs`:
   - `pipeline_runs`: `commit TEXT`, `environment TEXT`, `waiting_reason TEXT`, `blocked_on TEXT`, `cancel_requested INTEGER NOT NULL DEFAULT 0`, `cancelled_at TEXT` (via helpers existentes de `add_column`, idempotente em DB já migrado).
   - Tabelas `pipeline_run_locks`, `pipeline_run_events`, `pipeline_event_subscriptions`, `pipeline_event_deliveries` exatamente como no desenho (incluindo `UNIQUE(subscription_id,event_id)`, `UNIQUE` de `idempotency_key`, índices por `run_id`/`type`). Não alterar apaga/destrói o índice `idx_pipeline_runs_one_running`; se necessário recriar índice compatível apenas para incluir estados, justificar e testar DB antigo.
2. `src/routes.rs`: `PipelineConfig` ganha campos opcionais com serde default: `service: Option<String>`, `stack: Option<String>`, `locks: Vec<String>`, `depends_on: Vec<PipelineDependency>`; `StageConfig` ganha `deploy: bool` default false. Novo `PipelineDependency { pipeline: String, service: Option<String>, health_url: Option<String>, health_timeout_ms: Option<u64> }` (default timeout tratado na lógica). Configs antigas (sem campos) continuam parseando e serializando sem quebrar; incluir teste com um JSON realista de pipeline.
3. `src/pipeline_queue.rs`:
   - `normalize_locks(&[String]) -> Vec<String>`: trim, remove vazios, dedup determinístico.
   - `validate_dependency_graph(entries: &[(String, bool, PipelineConfig)]) -> Result<(), QueueConfigError>`: entradas `(slug, enabled, config)`. Erros com `Display` obrigatoriamente contendo `dependency_missing: <slug>` (prerequisito inexistente ou desabilitado) e `dependency_cycle: a -> b -> a` (caminho completo, incluindo auto-dependência). `validate_pipeline_dependencies` pode ser wrapper de conveniência.
4. `src/db/pipeline_queue.rs` (exportado em `src/db/mod.rs`):
   - Structs `LockBlocker { resource, run_id, pipeline, expires_at }`, `LockRow { resource, run_id, pipeline, acquired_at, renewed_at, expires_at }`, `CancelOutcome { NotFound, Conflict(String), CancelledImmediate, Requested }`.
   - `acquire_locks(pool, run_id, resources, ttl_ms, now) -> Result<LockAcquire>` com enum `Acquired` / `Busy(Vec<LockBlocker>)`; transação `BEGIN IMMEDIATE`; adquire todos ou nenhum; lock existente de outro run com `expires_at > now` bloqueia; `resource` normalizado.
   - `claim_run_with_locks(pool, run_id, resources, ttl_ms, now)`: transação que só age se o run existir e estiver em `queued|waiting_dependencies|waiting_lock`; adquire todos os locks (ou retorna `Busy` sem mudar o run); atualiza `status='running', started_at=now, waiting_reason=NULL, blocked_on=NULL`; retorna `Acquired/Busy`.
   - `expire_locks(pool, now) -> Result<Vec<i64>>`: apaga locks com `expires_at <= now` e devolve run_ids distintos dos holders (não fecha runs; quem fecha é o scheduler).
   - `renew_locks(pool, now, ttl_ms) -> Result<u64>`: renova `renewed_at/expires_at` dos locks cujos runs estão em `running|waiting`; devolve quantos locks renovou.
   - `release_locks(pool, run_id) -> Result<u64>`.
   - `list_locks(pool) -> Result<Vec<LockRow>>` (ordenado por resource).
   - `set_run_waiting(pool, run_id, status, reason, blocked_on_json: Option<&str>) -> Result<bool>`: só aceita `status` `waiting_dependencies|waiting_lock`; só transiciona de `queued|waiting_dependencies|waiting_lock`; grava `waiting_reason`/`blocked_on`; retorna `true` somente se mudou estado ou motivo (para emitir evento uma vez; nada de evento nesta task).
   - `request_cancel(pool, run_id) -> Result<CancelOutcome>`: inexistente `NotFound`; `queued|waiting_dependencies|waiting_lock` → `status='cancelled', finished_at=now` imediato (`CancelledImmediate`); `running|waiting` → `cancel_requested=1` (`Requested`); terminais → `Conflict(status)`.
   - `cancel_requested(pool, run_id) -> Result<bool>`.
   - Todas as funções recebem `now` explícito (string RFC3339 ou epoch ms — escolha e documente em comentário; mantenha o mesmo formato usado pelo código atual para `created_at`/`started_at`/`finished_at`, que é RFC3339).
5. Migração/testes devem rodar em SQLite temporário real do projeto (seguir padrão de `tests/pipelines_db.rs`).

## Owner paths (permitidos)

- `src/db/migration.rs`, `src/db/mod.rs`, `src/db/pipeline_queue.rs` (novo)
- `src/pipeline_queue.rs` (novo), `src/routes.rs`, `src/lib.rs`
- `tests/pipeline_queue_db.rs` (novo), `tests/pipeline_config_queue.rs` (novo)
- `src/mesh.rs` (divergência justificada aprovada pelo gestor: literais de fixture de `PipelineConfig`/`StageConfig` precisaram dos campos novos para o crate compilar, sem alterar asserções)

## Ban-list

- Não editar `src/pipelines.rs`, `src/api_pipelines.rs`, `src/executor_bootstrap.rs`, CLI/MCP/front, nem specs/docs do `media-stack`.
- Não remover/enfraquecer testes existentes; não usar `git add -A`; não fazer push/merge/deploy.
- Não criar scheduler/worker/eventos nesta task; só as funções listadas acima.

## Critério de aceite

- [x] CHK-1: Testes escritos antes e observados falhando por ausência de código/migração.
- [x] CHK-2: Upgrade de DB antigo (tabelas/índices atuais com pipeline run existente) mantém o run e cria colunas/tabelas novas; idempotente ao rodar init/migração de novo.
- [x] CHK-3: Locks: run A adquire `stack:x` + `stack:y`; run B com qualquer um deles recebe `Busy` com blocker nomeando resource/run/pipeline/expires_at e **nenhum** lock fica preso a B (asserção negativa); A libera e B adquire; `acquire_locks` com dois recursos onde o segundo está ocupado não adquire o primeiro.
- [x] CHK-4: `expire_locks` devolve somente holders de locks vencidos (`expires_at <= now`) e remove esses locks; lock ainda válido permanece; `renew_locks` estende só runs em `running|waiting` e não mexe em terminais; `release_locks` remove só do run informado.
- [x] CHK-5: `claim_run_with_locks` só promove run de status permitido; concorrente/duplicado não reivindica duas vezes; em `Busy` o run permanece com status/waiting inalterados; no sucesso locks + `running/started_at` ficam na mesma transação.
- [x] CHK-6: `set_run_waiting` grava status/motivo/blocked_on, retorna `true` na primeira transição e `false` repetindo os mesmos dados; não altera run terminal; `request_cancel` cobre 4 casos + `cancel_requested`.
- [x] CHK-7: Config antiga parseia/serializa; `locks` normalizados; validação missing/disabled/ciclo/auto-ciclo retorna erros com os nomes/substrings exigidos.
- [x] CHK-8: `cargo test --test pipeline_queue_db --test pipeline_config_queue` verde e `cargo test` completo verde (reportar contagem real passada/falhada); `git diff --check` EXIT=0.
- [x] CHK-9: Commit local com caminhos explícitos; relatório com números medidos e qualquer divergência.

Decisão do gestor (CHK-8): exceção aprovada explicitamente para as 6 falhas pré-existentes da base `origin/develop@55c5f4d`, reproduzidas sem as mudanças desta frente (`mcp_integration::embedded_skill_served_and_listed_with_empty_skills_dir`, 4 testes CLI de token herdado do ambiente e `nrv_pipeline_run::ctrl_c_detaches_with_run_id_instruction` sob carga). O critério segue sendo suíte completa sem nenhuma falha nova da frente; falha pré-existente não pode ser mascarada nem o critério original reescrito pelo executor.

## Prova e relatório

Preencher no final deste arquivo uma seção `## Resultado` com: comandos rodados, contagens reais (pass/fail), hash do commit e arquivos alterados. Não afirmar nada sem número medido.

## Resultado

- Commit de código: `ee5d63a954aa5aeee3c1cf38da76ea6f5ea320c7` (`feat(queue): add CI/CD queue schema, config and DB primitives`), com caminhos explícitos:
  `src/db/migration.rs`, `src/db/mod.rs`, `src/db/pipeline_queue.rs`, `src/lib.rs`, `src/mesh.rs`, `src/routes.rs`, `src/pipeline_queue.rs`, `tests/pipeline_queue_db.rs`, `tests/pipeline_config_queue.rs`.
- Divergência de owner path: `src/mesh.rs` foi ajustado (literals de `PipelineConfig`/`StageConfig` ganharam os campos novos) porque sem isso o crate não compila; mudança mecânica de 5 linhas no teste existente, nenhuma asserção alterada. `add_column` em `src/db/migration.rs` passou a citar o nome da coluna (`"{column}"`) para aceitar `commit` com segurança em todos os usos do helper.
- Testes focados (reexecutados após `rustfmt --edition 2021` nos arquivos novos):
  - `cargo test --test pipeline_config_queue`: 6 passed / 0 failed.
  - `cargo test --test pipeline_queue_db`: 10 passed / 0 failed.
- Ordem TDD (CHK-1): cobertura de testes verificada pelo reviewer no diff; a ordem "falhou antes" não é auditável pelo histórico do git.
- Suíte completa: `cargo test --no-fail-fast` (log `/tmp/opencode/cicd-queue-cargo-test-full.log`): 1644 passed / 6 failed / 0 ignored em 121 binários de teste.
  - Falhas pré-existentes reproduzidas em `origin/develop@55c5f4d` (main repo): `mcp_integration::embedded_skill_served_and_listed_with_empty_skills_dir` (âncora `hub-executor:trace-95538a3` removida da skill em `3c5f83c`) e 4 testes CLI de token ausente (`nrv_config_reload`, `nrv_mdns_address`, `nrv_nginx`, `nrv_update`) que herdam token local do ambiente.
  - `nrv_pipeline_run::ctrl_c_detaches_with_run_id_instruction` falhou sob carga da suíte completa; isolado passou 3/3 (`cargo test --test nrv_pipeline_run ctrl_c_detaches_with_run_id_instruction -- --exact`), e passou no run da base.
- `rustfmt --edition 2021 --check` nos 4 arquivos novos: EXIT=0. `git diff --check`: EXIT=0.
- Sem push, merge ou deploy. `TODO.md` mantido fora do commit (alteração de CQ-0 de outra lane).
