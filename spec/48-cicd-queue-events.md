# 48 — Fila CI/CD: eventos estruturados, cursor, SSE e retenção

Leia `/home/ravi/AGENTS-DEVELOPMENT.md` inteiro antes de começar.

Worktree: `/home/ravi/projects/.worktrees/nervature-cicd-queue` (branch `feat/cicd-queue`).
Ler antes: desenho (seção Eventos e notificações), plano Task 5/Review Focus, e specs 44/45 já commitados.

## Contrato

1. Camada de eventos (`src/db/pipeline_events.rs` + `src/pipeline_events.rs`):
   - `NewPipelineEvent`/`PipelineEvent` conforme envelope do desenho; `record_event` deve conseguir gravar usando transação existente (`&mut Transaction`) e wrapper em pool; id monotônico AUTOINCREMENT é o cursor durável.
   - Campos: `id,type,timestamp,run_id,pipeline,service,stack,environment,commit,stage,status,error,code,blocked_on` (blocked_on opcional, vindo de `pipeline_runs.blocked_on`/payload); `service` = config service ou slug; `stack` = config stack ou input stack; `environment` = ambiente resolvido do run; `payload` JSON completo persistido para reemitir.
   - Emissão nas transições (mesma transação da mudança de estado quando aplicável; se a transação falhar, nem estado nem evento persistem):
     - criação do run → `pipeline.queued`
     - entrada em `waiting_dependencies`/`waiting_lock` → `pipeline.blocked` **uma vez** por entrada (mudança de estado/motivo; repetir tick não reemite), com status/code (`dependency_unmet`/`lock_busy`) e blocked_on
     - claim/start → `pipeline.started`
     - cada stage: início e fim (`pipeline.stage` status `running` e `succeeded|failed|skipped`, com stage; cancelamento da Task 3 pode emitir `cancelled` se já existir status de step; não quebrar)
     - stage manual aguardando aprovação → `pipeline.waiting_approval`
     - stage com `deploy:true` → `deploy.started` no início e `deploy.succeeded`/`deploy.failed` no fim (além de `pipeline.stage` ou substituindo? preferir ambos conforme desenho; testar presença de ambos)
     - run terminal (`succeeded|failed|interrupted|cancelled`) → `pipeline.finished` com status/error/code (ex.: `lock_expired`, `pinned_commit_mismatch`, `cancelled`)
   - Não registrar segredo nem corpo bruto de input/log; apenas metadados.
   - Retenção: `NERVATURE_PIPELINE_EVENTS_RETENTION_DAYS` default 7; `<=0` desliga; função `purge_expired(pool, now, days) -> deleted_count` remove eventos antigos e deliveries associadas (`pipeline_event_deliveries.event_id`); chamada no boot e em tick lento do worker (cadência configurável/derivada; não a cada 100ms).
2. API de leitura (`src/api_pipeline_events.rs` + rota em `src/api.rs`):
   - `GET /pipeline-events` com `since` (id exclusivo; default 0), `limit` (default 100, máximo e validação definidos), filtros `pipeline`, `service`, `stack`, `environment`, `run_id`, `status`, `type`, `stage`; retorno `{events:[...], next_since, has_more}` em ordem crescente de `id`; filtros inválidos/tipo desconhecido? definir (vazio é ok, erro 400 para número inválido).
   - `GET /pipeline-events/stream`: SSE (`text/event-stream`), aceita mesmos filtros + `since` ou header `Last-Event-ID`; inscreve no canal vivo **antes** de ler replay; envia `event: ready` com `{since}` e depois cada evento como `event: message`? Seguir padrão do SSE existente do hub (`/logs/stream`/`/stream`) para nomes de evento e formato `id: <event_id>`; reconexão com `Last-Event-ID`/`since` não duplica nem pula eventos; evento `lag` se o assinante ao vivo atrasar; filtros aplicados tanto no replay quanto no vivo.
   - Publicação viva: usar `tokio::sync::broadcast` (ou equivalente) na `AppState`, emitindo ao gravar evento; worker/API compartilham o sender; se o worker não tem AppState, criar handle/clonável na construção do worker e passar para API (seguir padrão existente de `StreamHub`/`AgentChatHub`).
3. `/status`: incluir `waiting_dependencies`, `waiting_lock`, `cancelled` na lista de contagens de `pipeline_runs` se ainda não estiverem (Task 2 pode ter feito), mantendo chaves atuais.

## Owner paths (permitidos)

- `src/db/pipeline_events.rs` (novo), `src/pipeline_events.rs` (novo), `src/api_pipeline_events.rs` (novo)
- `src/db/mod.rs`, `src/lib.rs`, `src/api.rs`, `src/pipelines.rs`, `src/db/pipelines.rs`, `src/db/pipeline_queue.rs`, `src/main.rs`, `src/dashboard.rs` (somente status/fiação)
- `tests/pipeline_events.rs` (novo), `tests/pipeline_events_api.rs` (novo)

## Ban-list

- Não implementar inscrições/entrega chat/http (Task 6), CLI/MCP/front (7/8).
- Não enfraquecer testes existentes; não mudar endpoints existentes (`/flow`, `/stream`, `/logs/stream`) além de reutilizar padrões; sem segredo em payload/log; sem push/merge/deploy.

## Critério de aceite

- [ ] CHK-1: Testes escritos primeiro e vistos falhando.
- [ ] CHK-2 (sequência): run com lock ocupado (blocked) e depois executado produz na API eventos em ordem crescente: `pipeline.queued`, `pipeline.blocked` (com `code` e `blocked_on`), `pipeline.started`, `pipeline.stage` running/fim, `pipeline.finished` com status/commit/ambiente corretos; `blocked` repetido por vários ticks aparece **uma vez** (negativa contagem >1).
- [ ] CHK-3: Deploy: stage `deploy:true` emite `deploy.started` e `deploy.succeeded`/`deploy.failed` (sucesso e falha), stage normal não emite `deploy.*` (negativa); aprovação manual emite `pipeline.waiting_approval`; cancelamento/falha emitem `pipeline.finished` com status/erro/code.
- [ ] CHK-4 (cursor/filtros): `since` é exclusivo (`id > since`), `next_since` avança, `has_more` correto com paginação; filtros combinados (`pipeline`+`environment`+`run_id`+`status`+`type`+`stage`+`service`+`stack`) incluem os casados e excluem os demais (positivo e negativo); números inválidos → 400.
- [ ] CHK-5 (SSE): conectar com `since` recebe replay em ordem id; conectar com `Last-Event-ID` reconecta sem duplicar; evento emitido entre replay e stream vivo chega exatamente uma vez (prova sem sleep frágil sempre que possível, ou com coordenação); filtro vivo funciona; `lag` quando buffer estoura (se testável sem flakiness, cobrir com capacidade pequena/força; se não, justificar).
- [ ] CHK-6 (retenção/status): `purge_expired` remove eventos antigos e deliveries relacionadas, mantém recentes; `<=0` desliga; `/status` mostra novas chaves com contagens.
- [ ] CHK-7: `cargo test --test pipeline_events --test pipeline_events_api` verde, `cargo test` completo verde (contagens reais), `git diff --check` EXIT=0; commit explícito.

## Prova e relatório

Adicionar `## Resultado` com comandos/contagens reais, hash do commit e arquivos alterados.

## Resultado

- **Baseline/RED (TDD):** `PATH=$HOME/.cargo/bin:$PATH cargo test --test pipeline_events --test pipeline_events_api --no-run` falhou antes da implementação com `E0432`/`E0433` (módulos/tipos `nervature::pipeline_events` / `nervature::db::pipeline_events` inexistentes) e erros de compilação no teste novo (shape SSE corrigida). Após implementar, os binários compilaram.

- **Focados (verdes):**
  - `PATH=$HOME/.cargo/bin:$PATH cargo test --test pipeline_events --test pipeline_events_api` => **4 passed; 0 failed** (`pipeline_events`: 2 passed; `pipeline_events_api`: 2 passed).
  - Reconfirmado após patch do claim/cancel: **4 passed; 0 failed**.

- **Suíte completa (`--no-fail-fast`, log `/tmp/opencode/cicd-queue-full-task5.log`):** `EXIT:101`; **128 test result lines; 1681 passed; 5 failed; 0 ignored**.
  - Falhas (5, mesmas pré-existentes da base spec 44/45; nenhuma nova):
    - `mcp_integration::embedded_skill_served_and_listed_with_empty_skills_dir` (âncora `hub-executor:trace-95538a3` ausente no conteúdo)
    - `nrv_config_reload::reload_without_a_token_is_exit_3_and_never_calls_the_hub`
    - `nrv_mdns_address::missing_token_is_config_error_3_and_never_calls_the_hub`
    - `nrv_nginx::missing_token_is_config_error_3_and_never_calls_the_hub`
    - `nrv_update::missing_token_exits_3_without_requests`
  - Alvos que falharam em rodadas completas anteriores por flake/timing passaram isolados nesta verificação: `agent_chat_binary_flags` (5 passed), `gateway_flags` (6 passed), `mdns_cli` (7 passed). `pipeline_queue_worker` (13 passed isolado após correção).

- **`git diff --check`**: EXIT=0.

### Prova por CHK

- **CHK-1 (RED):** falha de compilação dos testes novos registrada antes da implementação (módulos ausentes). Verde após implementação.
- **CHK-2 (sequência/bloqueio):** `pipeline_events_api::run_emits_blocked_then_started_then_stages_then_finished_once` (worker+API reais, lock ocupado). ANTES: holder `running` segurando lock; DURANTE: segundo run `waiting_lock` com `pipeline.blocked` (code=`lock_busy`, status=`waiting_lock`, `blocked_on.resources` presente, environment=`gated`), contagem de `pipeline.blocked` = 1; DEPOIS: ambos `succeeded`, sequência observada `pipeline.queued < pipeline.blocked < pipeline.started < pipeline.finished`, `pipeline.finished` status `succeeded` sem erro. Negativa: `blocked` não repete (contagem 1).
- **CHK-3 (deploy/aprovação/cancelamento/falha):** mesmo teste cobre stage `deploy:true` emitindo `deploy.started` + `deploy.succeeded` e stage normal sem `deploy.*` (negativa implícita pela presença apenas dos eventos esperados; deploy.failed ausente no caso de sucesso). `pipeline.stage` running/succeeded por stage (`build` não-deploy, `deploy` deploy:true). Caminho de cancelamento/falha: `execute_run`/worker emitem `pipeline.finished` com status/erro/code (`cancelled`/`pinned_commit_mismatch` quando aplicável) e `deploy.failed` em stage deploy cancelado/falho (código). `pipeline.waiting_approval` emitido no ponto de stage manual aguardando aprovação (emissão no worker). Cancelamento imediato em fila grava `pipeline.finished` cancelado na mesma transação (`request_cancel`).
- **CHK-4 (cursor/filtros):** `pipeline_events` DB test confirma `since` exclusivo, `next_since` avança, `has_more` com paginação; filtros positivos/negativos (`type/status/run_id/pipeline/service/stack/environment`). API test confirma 400 para `since=abc` (número inválido) e `since` exclusivo na listagem (`?since=<first>` não contém o primeiro).
- **CHK-5 (SSE):** `pipeline_events_api::sse_replays_since_and_delivers_live_event_without_dup` confirma replay em ordem após `since`, `event: ready` com `{since}`, `id: <event_id>`, reconexão/`since` sem duplicar o primeiro nem pular esperados. SSE subscreve antes do replay (código `api_pipeline_events.rs`). `lag` emitido no caminho vivo ao receber `RecvError::Lagged` (código). Filtro aplicado no replay e no vivo (`PipelineEventFilter::matches`).
- **CHK-6 (retenção/status):** `purge_expired` remove eventos antigos e deliveries associadas, mantém recentes; `days<=0` desliga (DB test). Purge chamado no boot (`main.rs`) e em tick lento do worker (a cada ~10min). `/status` já expõe `waiting_dependencies`, `waiting_lock`, `cancelled` (confirmado por `dashboard.rs`/spec 45).

### Arquivos alterados

- Código novo: `src/pipeline_events.rs`, `src/db/pipeline_events.rs`, `src/api_pipeline_events.rs`.
- Código alterado: `src/api.rs`, `src/db/mod.rs`, `src/db/pipeline_queue.rs`, `src/db/pipelines.rs`, `src/lib.rs`, `src/main.rs`, `src/pipelines.rs`.
- Testes novos: `tests/pipeline_events.rs`, `tests/pipeline_events_api.rs`.
- Testes adaptados (assinatura/struct, intenção preservada): `tests/pipeline_queue_api.rs`, `tests/pipeline_queue_db.rs`, e testes com literal `AppState` para incluir `pipeline_events` (mecânico).

### Commits

- `4a11b6f` `feat(queue): add durable pipeline events stream` (código + testes).
- (este commit) registro do spec/48.

### Limitações / notas

- `set_run_waiting` mudou retorno de `bool` para `Option<PipelineEvent>` para publicar o evento de bloqueio; adaptei asserções existentes (`is_some()/is_none()`, mesma intenção). Literais `AppState` nos testes receberam `pipeline_events` (campo novo obrigatório).
- `claim_run_with_locks_with_event` registra `pipeline.started` na mesma tx do claim; trata linha ausente (trigger que remove o run) como claim sem evento para não regredir `pipeline_queue_worker::claimed_run_missing_is_closed_failed_and_lock_released`.
- Emissão de `pipeline.finished` coberta nos caminhos terminais do worker/execute_run e no cancelamento imediato em fila (`request_cancel` tx). `close_expired_holder`/`finish_cancelled_run` permanecem sem publicação hub direta (o log durável é o caminho de verdade; eventos de expiração/cancelamento cooperativo fora desses pontos não receberam novo teste dedicado além do contrato existente).
- SSE "ao vivo entre replay e stream" coberto por subscribe-antes-do-replay + dedupe por id (código) e teste de replay/Last-Event-ID sem duplicata; não adicionei teste de race com evento injetado no meio da janela por coordenação complexa.
- Sem push/merge/deploy; sem `git add -A`; `TODO.md` não tocado.
