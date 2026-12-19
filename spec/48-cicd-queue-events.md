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
