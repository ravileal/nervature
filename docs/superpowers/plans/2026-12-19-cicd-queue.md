# Fila de CI/CD do hub — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Dar ao hub do `nervature` uma fila de runs com locks por recurso, dependências entre pipelines/serviços, commit pinado, cancelamento, eventos duráveis com cursor/SSE e inscrições chat/http, expostos em API, CLI, MCP e dashboard.

**Architecture:** O scheduler vive no worker do hub sobre SQLite (transações `BEGIN IMMEDIATE` para locks/transições, heartbeat de lease, avaliação periódica de dependências e saúde). Eventos ficam num log SQLite com cursor monotônico servido por listagem e SSE; inscrições geram deliveries idempotentes para chat (via `AgentChatHub`) e webhook HTTP assinado. Config de pipeline ganha campos opcionais (`service`, `stack`, `locks`, `depends_on`, `stage.deploy`).

**Tech Stack:** Rust (axum/sqlx SQLite/tokio/reqwest), React+Vite (front existente), `nrv` CLI, MCP stdio.

**Spec:** `docs/superpowers/specs/2026-12-19-cicd-queue-design.md` (base `origin/develop`, worktree `~/projects/.worktrees/nervature-cicd-queue`, branch `feat/cicd-queue`).

## Global Constraints

- Ler `/home/ravi/AGENTS-DEVELOPMENT.md` inteiro antes de começar; um escritor por worktree; sem push/merge/deploy sem ok explícito do operador.
- TDD: teste falhando primeiro, depois código mínimo, depois suíte focada + suíte completa do crate onde aplicável; nenhum teste pode ser enfraquecido/removido.
- Nunca imprimir segredo/token em argv, URL, log ou teste; segredos só via arquivo/env; `x-mesh-token` nunca em query.
- Migração SQLite aditiva; não alterar `idx_pipeline_runs_one_running` de forma destrutiva; manter compatibilidade dos endpoints/status existentes.
- Env defaults: `NERVATURE_PIPELINE_LOCK_TTL_MS=60000`, `NERVATURE_PIPELINE_QUEUE_TICK_MS=500`, `NERVATURE_PIPELINE_EVENTS_RETENTION_DAYS=7` (<=0 desliga), `NERVATURE_PIPELINE_DELIVERY_TICK_MS=500`.
- Códigos fixos: `dependency_unmet`, `lock_busy`, `lock_expired`, `cancelled`, `pinned_commit_mismatch`, `dependency_missing`, `dependency_cycle`.
- Front: carregar skill `web-design-guidelines` antes de codar, validar contra ela e levar prints dos estados no review.
- Não tocar `/opt/stacks`, containers protegidos, imagens `hub-executor:local`/`trace-95538a3`; nada de deploy nesta frente.

## Review Focus

- Dependência/prerequisito cujo último run foi `failed`/`cancelled` ou não existe, ou health endpoint lento/503/timeout: run deve permanecer `waiting_dependencies` com motivo nomeado, nunca iniciar.
- Lock vencido concorrente com heartbeat/finish: holder vira `failed` com `lock_expired`, lock liberado uma única vez, próximo run adquire sem dois `running` no mesmo recurso.
- Cancelar durante retry/entre stages/aguardando aprovação: nenhum stage seguinte dispara, processo/container não fica órfão, run fecha `cancelled` uma vez; cancelar terminal/inexistente responde 409/404.
- Ref móvel ou commit explícito inválido: commit pinado não muda durante retries/stages; `HEAD` divergente falha nomeado; URL/ref ausente não inventa commit.
- SSE/replay/inscrição: evento entre replay e live não pode sumir nem duplicar; reconexão com `Last-Event-ID`/`since`; retry de webhook não duplica `event_id`; DELETE para entregas; segredo nunca aparece.
- Regressão: suíte existente de pipeline/worker/chat/CLI/MCP/dashboard continua verde; `/status` e gate do `hub-deploy.sh` continuam funcionando; tokens de escrita fail-closed.

---

### Task 0: Specs de domínio (`PQ`/`PE`) — lane paralela `specs-cicd-queue`

**Files:**
- Create: `/home/ravi/projects/specs/media-stack/pipeline-queue.md`
- Create: `/home/ravi/projects/specs/media-stack/pipeline-events.md`
- Modify: `/home/ravi/projects/specs/media-stack/index.md`

**Interfaces:** consome o desenho aprovado; produz regras `PQ-*`, `PE-*` e índice atualizado.

- [ ] Autor subagent escreve as regras no formato de `writing-specs` e commita local no worktree de specs.
- [ ] Reviewer separado confere: cinco campos por regra, sem mecanismo na regra, transições completas, lacunas, índice e `git diff --check`.

### Task 1: Schema, config de fila e camada DB (`spec/44-cicd-queue-db.md`)

**Files:**
- Modify: `src/db/migration.rs`, `src/db/mod.rs`, `src/routes.rs`, `src/lib.rs`
- Create: `src/db/pipeline_queue.rs`, `src/pipeline_queue.rs`
- Test: `tests/pipeline_queue_db.rs`, `tests/pipeline_config_queue.rs`

**Interfaces (Produz):**
- `PipelineConfig` ganha `service: Option<String>`, `stack: Option<String>`, `locks: Vec<String>`, `depends_on: Vec<PipelineDependency>` (serde defaults); `StageConfig` ganha `deploy: bool` default false.
- `pipeline_queue::normalize_locks(&[String]) -> Vec<String>` (trim/dedup preservando ordem ou ordenado).
- `pipeline_queue::validate_dependency_graph(entries: &[(String, bool, PipelineConfig)]) -> Result<(), QueueConfigError>` com `Display` contendo `dependency_missing: <slug>` / `dependency_cycle: a -> b -> a`.
- `db::pipeline_queue`: `LockBlocker{resource,run_id,pipeline,expires_at}`, `acquire_locks(pool, run_id, resources, ttl_ms, now) -> {Acquired|Busy(Vec<LockBlocker>)}`, `claim_run_with_locks(pool, run_id, resources, ttl_ms, now)`, `expire_locks(pool, now) -> Vec<run_id>`, `renew_locks(pool, now, ttl_ms)`, `release_locks(pool, run_id)`, `set_run_waiting(pool, run_id, status, reason, blocked_on_json) -> bool` (só transição de/para waiting), `list_locks(pool)`, `request_cancel(pool, run_id) -> CancelOutcome{NotFound,Conflict(status),CancelledImmediate,Requested}`, `cancel_requested(pool, run_id) -> bool`.
- Migração aditiva: colunas em `pipeline_runs`, tabelas `pipeline_run_locks`, `pipeline_run_events`, `pipeline_event_subscriptions`, `pipeline_event_deliveries`.

- [ ] Escrever testes DB falhando (upgrade de DB antigo preserva runs; lock exclusivo + busy blockers; claim atômico; release; expire devolve holders; waiting só grava em não terminal; cancel fila vs running vs terminal vs ausente; config parse/serialize e validação missing/cycle com nomes).
- [ ] Rodar testes e ver falhar por ausência de código.
- [ ] Implementar migração, structs, validação e funções DB mínimas.
- [ ] Rodar `cargo test --test pipeline_queue_db --test pipeline_config_queue` e depois `cargo test` completo; commit explícito.

### Task 2: Scheduler do worker com locks, dependências e health (`spec/45-cicd-queue-worker.md`)

**Files:**
- Modify: `src/pipelines.rs`, `src/main.rs`, `src/api_pipelines.rs`, `src/db/pipelines.rs`
- Test: `tests/pipeline_queue_worker.rs`, `tests/pipeline_queue_api.rs`

**Interfaces:** consome Task 1; produz loop de fila, transições e validação no `POST /pipelines/{slug}/run` (400 nomeado para missing/cycle), extensão de `GET /pipeline-runs/{id}` com `commit`, `environment`, `waiting_reason`, `blocked_on`, `cancel_requested`.

- [ ] Testes falhando cobrindo: (a) dois runs com `locks:["stack:anime2"]` nunca simultâneos, segundo em `waiting_lock` com blocker nomeando recurso/holder e depois ambos sucedem; (b) dependência sem health e com health_url (sobe 503, fica `waiting_dependencies`, depois 200 promove e completa; último run prerequisito failed mantém bloqueado); (c) ausência e ciclo retornam 400 citando slug/caminho; (d) TTL curto sem heartbeat: holder vira `failed`/`lock_expired` e espera adquire; (e) FIFO por pipeline e respeito ao `max_runs`.
- [ ] Implementar scheduler: tick configurável + notify, cabeça de fila por pipeline, avaliação de deps/saúde (probe com timeout), aquisição atômica de locks, spawn com permit só após claim, heartbeat periódico e shutdown limpo, expiração de locks fechando holder (`lock_expired`) e steps abertos como `interrupted`, release em todo caminho terminal. Integrar validação de config no request.
- [ ] Rodar testes focados + suíte completa; commit explícito.

### Task 3: Cancelamento ponta a ponta (`spec/46-cicd-queue-cancel.md`)

**Files:**
- Modify: `src/pipelines.rs`, `src/api_pipelines.rs` (ou novo `src/api_pipeline_queue.rs` + `src/api.rs`), `src/command.rs`, `src/destinations/command.rs`, `src/docker_adapter.rs`
- Test: `tests/pipeline_cancel.rs`, `tests/pipeline_cancel_api.rs`

**Interfaces:** consome `request_cancel` da Task 1; produz `POST /pipeline-runs/{id}/cancel` com mesmo token layer de `POST /pipelines/{slug}/run`; sinal por run (`tokio_util::sync::CancellationToken` ou `Notify` mapa `run_id→handle`).

- [ ] Testes falhando: queued/waiting_* cancela imediato (script nunca roda; evento/DB `cancelled`); running com script longo é morto (PID/processo-filho não sobrevive, step `cancelled`, run `cancelled`, sem stages seguintes); aguardando aprovação cancela; terminal → 409; inexistente → 404; segundo cancel idempotente 200; docker container removido no cancel (teste com fake/docker onde aplicável); token ausente/inválido rejeita quando configurado.
- [ ] Implementar cancelamento no worker/command/docker e handler; não deixar tasks/containers órfãos.
- [ ] Rodar testes focados + suíte completa; commit explícito.

### Task 4: Commit pinado ponta a ponta (`spec/47-cicd-queue-commit-pin.md`)

**Files:**
- Modify: `src/pipelines.rs`, `src/executor_bootstrap.rs`, `src/api_pipelines.rs`, `src/db/pipelines.rs`, `src/pipeline_queue.rs`
- Test: `tests/pipeline_commit_pin.rs`

**Interfaces:** resolve commit em `request` (input.commit hex ou `git ls-remote` de input.ref/ref padrão contra URL de origem disponível) e persiste; se não resolvível, worker resolve uma vez no claim e persiste; `EVENT_HUB_PINNED_COMMIT` em todo stage; artefato `kind:source` semeado com commit pinado quando ausente; bootstrap usa commit pinado e verifica `HEAD == commit` senão falha `pinned_commit_mismatch`.

- [ ] Testes falhando com repo git local: run com ref `develop` grava commit A; branch avança para B entre criação/claim/execução; script registra commit recebido (artifact/env) e HEAD checkouts; todos os stages usam A; run API mostra commit A; commit explícito inválido/divergente falha nomeado; input sem fonte não inventa commit.
- [ ] Implementar resolução/persistência, injeção de env/artefato e verificação no bootstrap.
- [ ] Rodar testes focados + suíte completa (inclui `tests/executor_bootstrap.rs`); commit explícito.

### Task 5: Eventos estruturados, cursor, SSE e retenção (`spec/48-cicd-queue-events.md`)

**Files:**
- Create: `src/db/pipeline_events.rs`, `src/pipeline_events.rs`, `src/api_pipeline_events.rs`
- Modify: `src/db/mod.rs`, `src/lib.rs`, `src/api.rs`, `src/pipelines.rs`, `src/db/pipelines.rs`, `src/dashboard.rs` (status counts novos)
- Test: `tests/pipeline_events.rs`, `tests/pipeline_events_api.rs`

**Interfaces:** `record_event` grava na mesma transação da transição (claim/wait/finish/cancel); envelope `{id,type,timestamp,run_id,pipeline,service,stack,environment,commit,stage,status,error,code,blocked_on?}`; eventos `pipeline.queued|blocked|started|stage|waiting_approval|finished`, `deploy.started|succeeded|failed` (stage.deploy); `GET /pipeline-events?since=&limit=&pipeline=&service=&environment=&run_id=&status=&type=&stage=`; `GET /pipeline-events/stream` SSE com `ready`, replay dedup e live; retenção apaga vencidos+deliveries; `/status` inclui novos status com 0.

- [ ] Testes falhando: sequência completa de uma run via API (`queued→blocked→started→stage→finished`) em ordem de id; filtros combinados; `since`/`next_since`/`has_more`; SSE replay após `since` + reconexão `Last-Event-ID` sem duplicar/pular evento emitido na janela; deploy.* só para stage `deploy:true`; `blocked` emitido uma vez por entrada; waiting_approval; retenção remove antigos e deliveries; `/status` keys.
- [ ] Implementar gravação nas transições, API list/SSE, retenção e status.
- [ ] Rodar testes focados + suíte completa; commit explícito.

### Task 6: Inscrições e entrega chat/http (`spec/49-cicd-queue-subscriptions.md`)

**Files:**
- Create: `src/pipeline_delivery.rs` (ou extensão `src/pipeline_events.rs`), `src/api_pipeline_subscriptions.rs` (ou extensão `src/api_pipeline_events.rs`)
- Modify: `src/db/pipeline_events.rs`, `src/api.rs`, `src/main.rs`, `src/lib.rs`, `src/agent_chat.rs` (se necessário helper de publicação)
- Test: `tests/pipeline_subscriptions.rs`, `tests/pipeline_subscriptions_api.rs`

**Interfaces:** `POST/GET/DELETE /pipeline-events/subscriptions` (escrita com token layer); filtros `pipeline,service,stack,environment,run_id,status,types`; criação idempotente por `idempotency_key`; deliveries `UNIQUE(subscription_id,event_id)`; chat publica `msg` normal de `nervature-events` com `payload.text` = JSON do evento; http POST com `X-Nervature-Event-Id` e `X-Event-Hub-Signature: sha256=<hmac>` (quando secret), até 3 tentativas, marca delivered/failed; DELETE remove pendentes e para entregas.

- [ ] Testes falhando: inscrição chat recebe sequência completa via WS com cursor; inscrição http recebe POSTs em ordem, assinatura confere, retry/reenvio não duplica event_id, filtro exclui não casados; idempotency_key repetido devolve mesma inscrição; DELETE 204 e para entrega (404 depois); token/auth; segredo não aparece em log/evento; entregas vencidas removidas pela retenção.
- [ ] Implementar DB/worker de entrega/endpoints e integração chat.
- [ ] Rodar testes focados + suíte completa; commit explícito.

### Task 7: CLI `nrv` e MCP (`spec/50-cicd-queue-cli-mcp.md`)

**Files:**
- Modify: `src/bin/nervature-cli.rs`, `src/mcp_hub.rs`, `src/mcp_read.rs`, `src/mcp_gated.rs`
- Test: `tests/nrv_pipeline_queue.rs`, `tests/mcp_pipeline_queue.rs`

**Interfaces:** CLI `pipeline queue [--json]`, `pipeline cancel <run_id> [--json]`, `pipeline events [--since N] [filtros] [--json]`, `pipeline subscriptions [--json]`, `pipeline subscribe ...`, `pipeline unsubscribe <id>`; MCP leitura `pipelines.queue`, `pipeline_events.list`, `pipeline_events.subscriptions`; MCP escrita gated `pipeline.cancel`, `pipeline_events.subscribe`, `pipeline_events.unsubscribe` (env `NERV_MCP_ENABLE_WRITE_ACTIONS=1` + `confirm:true`).

- [ ] Testes falhando seguindo padrões de `tests/nrv_pipeline_run.rs`/`tests/mcp_*`: comandos imprimem fila/bloqueadores/locks/eventos/cancelamento; `--json` determinístico; erros/exit codes; token nunca em argv/URL/log; MCP lista tools/schemas e gating nega sem env/confirm.
- [ ] Implementar comandos e tools.
- [ ] Rodar testes focados + suíte completa; commit explícito.

### Task 8: Dashboard — painel Fila CI/CD (`spec/51-cicd-queue-dashboard.md`)

**Files:**
- Modify: `front/src/api.ts`, `front/src/App.tsx`, `front/src/views.ts`, `front/src/...` (novo componente/view), `front/src/__tests__/*`, `front/dist`/`static/dashboard.html` conforme build existente.
- Test: testes front em `front/src/__tests__` (vitest) + prints via navegador.

**Interfaces:** consome `GET /pipeline-queue` e `GET /pipeline-events`; adiciona view "Fila" com runs por estado, bloqueadores/locks, grafo textual de dependências, últimas entradas de eventos, estados carregando/vazio/erro e acessibilidade.

- [ ] Carregar skill `web-design-guidelines` antes de codar; mapear o fluxo existente de abas/views e componentes `@ravileal/ui`.
- [ ] Testes falhando (render por props/estados, ausência, interação, async loading/erro/vazio, dados degradados, acessibilidade, determinismo).
- [ ] Implementar, rodar `pnpm test`, `pnpm typecheck`, `pnpm build`; subir preview e tirar prints dos estados (vazio, fila com bloqueios/locks, erro) com Playwright; revisar visual contra skill.
- [ ] Commit explícito (incluindo artefato gerado se versionado).

### Task 9: Docs, merge do roadmap e fechamento

**Files:**
- Create/Modify: `docs/CICD-QUEUE.md` (ou seção README), `README.md`, `docs/roadmap-next.md` (item 10 via cherry-pick de `docs/ci-cd-queue-backlog`), `TODO.md`
- Test: suíte completa `cargo test`; front `pnpm test/typecheck/build`; `bash -n` scripts se houver; `git diff --check`.

- [ ] Documentar campos de config (`service`, `stack`, `locks`, `depends_on`, `stage.deploy`), envs, endpoints, CLI/MCP e semântica de estados/erros; exemplos sem segredos.
- [ ] Cherry-pick/merge do commit do roadmap (item 10) para a branch; atualizar `TODO.md` com todas as provas medidas (não declarar antes de medir).
- [ ] Rodar suíte completa e revisão final whole-branch por reviewer separado (por item de aceite, arquivo:linha); corrigir achados e re-revisar.
- [ ] Apresentar relatório ao operador; merge/push/deploy só com ok explícito.

## Self-Review (feito antes de despachar)

- Cobertura do desenho: fila/locks/TTL/DAG/health → Tasks 1–2; cancel → 3; commit pin → 4; eventos/cursor/SSE/retenção → 5; inscrições chat/http → 6; superfícies API/CLI/MCP/dashboard → 2/5/6/7/8; specs → 0; docs/fechamento → 9.
- Interfaces entre tasks: nomes de funções DB e campos de config fixados nas Tasks 1/2; Tasks 3–6 consomem essas primitivas; Task 6 consome `record_event`/tabela de eventos da Task 5; Task 7 consome endpoints das Tasks 2/3/5/6; Task 8 consome endpoints das Tasks 2/5.
- Review Focus: cada linha tem teste nomeado na task dona (Task 2 health/failed/lease; Task 3 cancel; Task 4 ref móvel; Task 5 SSE/replay; Task 6 webhook/idempotência/segredo; Task 8 acessibilidade/estados).
- Passos de teste sempre antes da implementação e suíte completa ao fim de cada task.
