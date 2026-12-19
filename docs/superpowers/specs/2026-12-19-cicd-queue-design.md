# Fila de CI/CD com locks, dependências, commit pinado e notificações — design

Data: 2026-12-19. Repo: `ravileal/nervature`. Branch: `feat/cicd-queue`.

## Intent e por que agora

Os pipelines gated rodam até `max_runs=2` em paralelo, só têm single-flight por
pipeline e um gate de idle externo (`hub-deploy.sh`). Runs concorrentes podem
disputar o mesmo volume mutável (`event-hub-gates-work`), o mesmo stack/serviço e
falhar por referência móvel (`develop` avançando no meio do checkout — caso real
de 2026-12-19). Também não existe evento estruturado com cursor/replay, então
quem opera precisa consultar logs ou fazer polling.

Este desenho entrega, dentro do hub (`nervature`):

1. fila persistente por run com estados explícitos e bloqueador visível;
2. locks exclusivos por recurso nomeado, com lease/TTL e liberação após crash;
3. dependências entre pipelines/serviços (DAG) validadas por nome, com prova de
   saúde opcional, sem execução em ciclo ou com dependência ausente;
4. commit pinado uma vez por run e usado ponta a ponta;
5. cancelamento cooperativo de run (enfileirado, bloqueado ou em execução);
6. log durável de eventos `pipeline.*`/`deploy.*` com cursor monotônico, filtros
   e SSE com replay, mais inscrições opt-in (chat e HTTP/webhook assinado);
7. superfícies API/CLI/MCP/dashboard para inspecionar fila, locks, grafo,
   bloqueadores, histórico e gerenciar inscrições.

## Goals / não-goals

- **Goals:** comportamento acima com provas TDD (unit/integração/HTTP/CLI/WS/
  dashboard), migração aditiva no SQLite existente, compatibilidade com
  `GET /pipeline-runs/{id}`, `/status`, `/ready`, `/stream`, chat WS e com o gate
  do `hub-deploy.sh`.
- **Não-goals:** trocar o motor de execução de stages ou o formato dos scripts do
  executor; criar fila para `activities`/deliveries (continuam como estão);
  mudar `events.json`/`nerv.json` de produção ou fazer deploy do hub; habilitar
  locks/dependências em pipelines reais do `media-stack` (fica para a ativação,
  outro ok explícito); autenticação por escopos (`read`/`run`/`admin`) — só os
  novos endpoints de escrita exigem `x-mesh-token` fail-closed como
  `POST /pipelines/{slug}/run`.
- **Anti-goals:** lock em memória (some no restart); sleep fixo sem condição
  observável; falhar em silêncio quando dependência não existe ou há ciclo;
  duplicar entrega de evento para a mesma inscrição; commit mudar entre stages;
  quebrar o gate de idle do `hub-deploy.sh` (estados bloqueados não podem ser
  confundidos com idle quando há trabalho ativo).

## Abordagens consideradas

1. **Fila no SQLite do hub (escolhida):** scheduler no worker do hub, tabelas
   relacionais para runs/locks/eventos/inscrições, lease com heartbeat e SSE/chat
   reaproveitando o storage existente. Atômico, sobrevive a restart, sem infra
   nova; custa migração + refatoração do loop do worker.
2. **Arquivos/flock + tópicos atuais:** menor código, porém sem visibilidade de
   bloqueador, sem TTL confiável após crash e sem cursor/replay durável — não
   fecha as provas de aceite.
3. **Serviço de fila separado:** isolado, mas exige compose/container/imagem
   novos, deploy próprio e sincronização de estado com o hub; custo alto sem
   ganho para um único hub.

## Configuração de pipeline (aditiva)

`PipelineConfig` ganha campos opcionais (JSON de pipeline/exports `events.json`):

```json
{
  "service": "anideck",
  "stack": "anime2",
  "locks": ["stack:anime2", "volume:event-hub-gates-work"],
  "depends_on": [
    {
      "pipeline": "nervature-release",
      "service": "hub",
      "health_url": "http://anime2-hub:8095/ready",
      "health_timeout_ms": 2000
    }
  ]
}
```

- `service` default = `slug`; `stack` default = `null` (ou input `stack`).
- `locks`: nomes normalizados (trim, dedup); run adquire todos antes de
  iniciar. Sem locks declarados, nada muda.
- `depends_on`: dependências de **pipeline** (o serviço é rótulo do bloqueio).
  Sem `health_url`, satisfeita quando o run mais recente já finalizado do
  pipeline prerequisito tem `succeeded`; com `health_url`, exige também
  `GET` 2xx dentro de `health_timeout_ms` (default 2000).
- Validação nomeada em `POST /pipelines/{slug}/run` e no salvamento/validação
  de config: pipeline prerequisito inexistente/desabilitado → erro citando o
  slug; ciclo → erro citando o caminho (`a -> b -> a`). Um config inválido é
  rejeitado com erro nomeado sem derrubar o boot do hub nem pipelines
  existentes.
- `StageConfig` ganha `deploy: bool` opcional: stages marcados emitem
  `deploy.started`/`deploy.succeeded`/`deploy.failed` além de `pipeline.stage`.

## Modelo de dados (migração aditiva)

- `pipeline_runs` ganha colunas: `commit TEXT`, `environment TEXT`,
  `waiting_reason TEXT`, `blocked_on TEXT` (JSON), `cancel_requested INTEGER
  NOT NULL DEFAULT 0`, `cancelled_at TEXT`.
- `pipeline_run_locks(resource TEXT PRIMARY KEY, run_id INTEGER NOT NULL,
  acquired_at TEXT NOT NULL, renewed_at TEXT NOT NULL, expires_at TEXT NOT NULL)`
  com índice em `run_id`.
- `pipeline_run_events(id INTEGER PRIMARY KEY AUTOINCREMENT, ts TEXT NOT NULL,
  type TEXT NOT NULL, run_id INTEGER, pipeline TEXT, service TEXT, stack TEXT,
  environment TEXT, commit TEXT, stage TEXT, status TEXT, error TEXT,
  code TEXT, payload TEXT NOT NULL)` + índices por `run_id`, `type`.
- `pipeline_event_subscriptions(id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT,
  channel_kind TEXT NOT NULL CHECK(channel_kind IN ('chat','http')),
  channel TEXT NOT NULL, filters TEXT NOT NULL DEFAULT '{}', secret TEXT,
  enabled INTEGER NOT NULL DEFAULT 1, idempotency_key TEXT UNIQUE,
  created_at TEXT NOT NULL, updated_at TEXT NOT NULL)`.
- `pipeline_event_deliveries(id INTEGER PRIMARY KEY AUTOINCREMENT,
  subscription_id INTEGER NOT NULL, event_id INTEGER NOT NULL, status TEXT NOT
  NULL DEFAULT 'pending', attempts INTEGER NOT NULL DEFAULT 0, last_error TEXT,
  created_at TEXT NOT NULL, delivered_at TEXT, UNIQUE(subscription_id, event_id))`.
- `pipeline_steps.status` passa a aceitar `cancelled` (sem CHECK no schema).

Status de run: `queued`, `waiting_dependencies`, `waiting_lock`, `running`,
`waiting` (aprovação manual existente), `succeeded`, `failed`, `interrupted`,
`cancelled`.

Transições:

- `queued` → `waiting_dependencies` (dependência insatisfeita) → `waiting_lock`
  (dependência ok, recurso ocupado) → `running` (dependência ok, todos os locks
  livres e vaga no semáforo) → `waiting` (aprovação manual dentro de stage) →
  `running` → `succeeded|failed|interrupted|cancelled`.
- `queued`/`waiting_dependencies`/`waiting_lock` → `cancelled` imediato.
- `running`/`waiting` → `cancelled` via pedido de cancelamento: aborta stage
  atual, marca step atual `cancelled`, não agenda stages seguintes.
- Lock vencido (lease TTL sem heartbeat): holder `running`/`waiting` vira
  `failed` com erro `lock lease expired`, steps abertos viram `interrupted`,
  locks são removidos e o próximo run elegível adquire.
- Ordem: runs não terminais avaliados por `id` crescente; por pipeline, só o
  primeiro run não terminal é cabeça de fila (FIFO, sem dois runs do mesmo
  pipeline em voo). O semáforo global `max_runs` continua limitando execuções
  simultâneas; permit só é tomado quando o run é reivindicado.
- Bloqueios persistidos em `waiting_reason` (texto legível) e `blocked_on`
  (JSON: `{"resources":[{"resource","run_id","pipeline","expires_at"}]}` ou
  `{"dependencies":[{"pipeline","service","reason","run_id"?,"health_url"?}]}`).
- Checkpoint/liquidação de lock e status final ocorrem na mesma transação;
  heartbeat renova `expires_at` dos runs em `running`/`waiting`.
- Gate de idle `/status`: `PIPELINE_RUN_STATUSES` ganha os novos estados
  (`waiting_dependencies`, `waiting_lock`, `cancelled`) e o `/status` expõe
  contagens para eles com 0 quando ausentes, sem dobrá-los em
  `pipelines.running` (o gate do `hub-deploy.sh` continua lendo
  `pipelines.running`/`activity_runs.running`; mexer no gate do `media-stack`
  fica fora desta frente). As chaves atuais do `/status` não mudam.

## Parâmetros configuráveis

- `NERVATURE_PIPELINE_LOCK_TTL_MS` (default `60000`): validade do lease de
  lock; heartbeat renova a cada `TTL/3` (mínimo 50ms) para runs em
  `running`/`waiting`.
- `NERVATURE_PIPELINE_QUEUE_TICK_MS` (default `500`): cadência do scheduler
  (avaliação de dependências/locks, expiração e promoção de fila).
- `NERVATURE_PIPELINE_EVENTS_RETENTION_DAYS` (default `7`; `<=0` desliga):
  retenção do log de eventos de pipeline, aplicada no boot e no tick lento do
  worker.
- `NERVATURE_PIPELINE_DELIVERY_TICK_MS` (default `500`): cadência do worker
  de entrega de inscrições (chat/http).
- Testes usam valores curtos via env/parâmetro explícito, nunca esperas longas.

## Commit pinado ponta a ponta

- `POST /pipelines/{slug}/run` resolve o commit no pedido quando possível:
  `input.commit` (40/64 hex) tem prioridade; senão resolve `input.ref` /
  `PIPELINE_RELEASE_REF` / `SOURCE_REF` (ou ref padrão do `executor_source`)
  contra a URL de origem disponível (`input.repo_url`/`source_url`/pipeline
  `executor_source.url`) via `git ls-remote`, grava o SHA em
  `pipeline_runs.commit`.
- Se o pedido não traz commit nem URL resolvível, o worker resolve uma única
  vez ao reivindicar o run, persiste em `pipeline_runs.commit` e usa esse SHA
  em todas as fases (bootstrap do executor, artefato `kind:source` semeado em
  `EVENT_HUB_ARTIFACT` e `EVENT_HUB_PINNED_COMMIT` em todo stage). Nenhuma fase
  re-resolve ref móvel; o bootstrap confere `HEAD == commit` pinado e, se
  divergir, o run falha com código `pinned_commit_mismatch`. Se o artefato
  semeado já vier preenchido por input explícito, só é sobrescrito quando
  ausente; `EVENT_HUB_PINNED_COMMIT` é sempre injetado e os scripts do
  `media-stack` não são alterados nesta frente (já leem `.commit` do artefato).
- `commit` aparece em `GET /pipeline-runs/{id}`, na fila e em todos os eventos
  do run.

## Cancelamento

- `POST /pipeline-runs/{id}/cancel` (mesmo helper de token fail-closed usado
  por `POST /pipelines/{slug}/run` quando configurado): run terminal → `409`;
  inexistente → `404`; fila/bloqueado → `cancelled` imediato com
  `pipeline.finished`; em execução/aguardando aprovação → grava
  `cancel_requested=1`, sinaliza o task do run, mata o processo (grupo) ou
  remove o container do attempt em curso e fecha step atual como `cancelled` e
  run como `cancelled` (sem retry nem próximos stages).
- Cancelamento é idempotente: segundo pedido em run já cancelado responde 200
  com estado atual.

## Eventos e notificações

Envelope persistido (cursor = `id` monotônico durável):

```json
{"id": 42, "type": "pipeline.blocked", "timestamp": "2026-12-19T18:00:00Z",
 "run_id": 7, "pipeline": "anideck-release", "service": "anideck",
 "stack": "anime2", "environment": "gated", "commit": "<sha>", "stage": null,
 "status": "waiting_dependencies", "error": null, "code": "dependency_unmet",
 "blocked_on": {"dependencies": [...]}}
```

Eventos emitidos: `pipeline.queued` (criação), `pipeline.blocked` (entrada em
`waiting_dependencies`/`waiting_lock`, com motivo), `pipeline.started`
(claim), `pipeline.stage` (início/fim/`skipped` de stage), 
`pipeline.waiting_approval`, `deploy.started`, `deploy.succeeded`,
`deploy.failed`, `pipeline.finished` (todos os terminais, com erro/código).
Eventos são gravados na mesma transação da transição de estado do run; se a
transação falhar, o estado não muda.

- `GET /pipeline-events?since=<id>&limit=<n>&pipeline=&service=&environment=&run_id=&status=&type=&stage=`
  → `{"events":[...],"next_since":<último id ou since>,"has_more":bool}`,
  ordem crescente por `id`.
- `GET /pipeline-events/stream?...&since=<id>` (SSE): inscreve primeiro, faz
  replay do log durável a partir de `since`/`Last-Event-ID` e emite `ready`
  seguido dos eventos com `id: <event_id>`, sem duplicar nem pular na janela;
  evento `lag` se o assinante ao vivo atrasar; filtros iguais à listagem.
- Retenção: `NERVATURE_PIPELINE_EVENTS_RETENTION_DAYS` (default 7, `<=0`
  desliga limpeza); limpeza remove eventos vencidos e deliveries associadas.
- Inscrições opt-in:
  - `POST /pipeline-events/subscriptions` (token) com
    `{channel_kind, channel, filters?, secret?, name?, idempotency_key?}`:
    `chat` publica no canal de agent chat existente como mensagem `msg` normal
    do remetente `nervature-events` com `payload: {"text": "<JSON do evento>"}`
    (compatível com `nrv chat join/wait`; cursor do próprio chat); `http` faz
    POST JSON para a URL com `X-Event-Hub-Signature: sha256=<hmac>` quando há
    `secret` e `X-Nervature-Event-Id: <event_id>`. `filters` aceita `pipeline`,
    `service`, `stack`, `environment`, `run_id`, `status`, `types`.
    `idempotency_key` repetido devolve a inscrição existente sem duplicar.
  - `GET /pipeline-events/subscriptions` lista; `DELETE .../{id}` remove a
    inscrição e suas deliveries pendentes (para de gerar deliveries; 404 se
    ausente); deliveries já feitas permanecem para auditoria até a retenção.
  - Entrega: ao inserir evento, cria deliveries pendentes para inscrições
    ativas que casam filtro (`UNIQUE(subscription_id,event_id)`); worker de
    entrega drena: chat publica uma vez; http tenta até 3 vezes com backoff
    curto, marca `delivered`/`failed`; retry nunca duplica `event_id`.
    Segredo nunca vai para log, evento persistido ou URL.
- Códigos de bloqueio/erro fixos: `dependency_unmet`, `lock_busy`,
  `lock_expired`, `cancelled`, `pinned_commit_mismatch`,
  `dependency_missing`, `dependency_cycle`. `pipeline.blocked` é emitido uma
  vez por entrada em estado bloqueado (mudança de estado/motivo), não a cada
  passada do scheduler.
- Eventos não carregam segredo nem corpo bruto de log/input; só metadados.

## Superfícies

- API: `GET /pipeline-queue` → `{pipelines:[{slug,service,stack,locks,depends_on}],
  runs:[{id,pipeline,status,commit,environment,waiting_reason,blocked_on}],
  locks:[{resource,run_id,pipeline,expires_at,renewed_at}]}`; extensão de
  `GET /pipeline-runs/{id}`; `POST /pipeline-runs/{id}/cancel`; endpoints de
  eventos/inscrições acima. Escrita usa o mesmo helper de token fail-closed de
  `POST /pipelines/{slug}/run` quando configurado (helper existente no
  `develop`); leitura segue o padrão das rotas de leitura existentes.
- CLI `nrv`: `pipeline queue [--json]`, `pipeline cancel <run_id> [--json]`,
  `pipeline events [--since N] [filtros] [--json]`,
  `pipeline subscriptions`, `pipeline subscribe --channel-kind chat|http
  --channel <valor> [filtros] [--secret-file <path>] [--json]`,
  `pipeline unsubscribe <id> [--json]`.
- MCP: leitura `pipelines.queue`, `pipeline_events.list`,
  `pipeline_events.subscriptions`; escrita gated (confirm=true + env)
  `pipeline.cancel`, `pipeline_events.subscribe`,
  `pipeline_events.unsubscribe`.
- Dashboard: painel "Fila CI/CD" com runs por estado, bloqueadores/locks,
  grafo textual de dependências e últimas entradas de eventos; carrega de
  `/pipeline-queue` + `/pipeline-events`; reusa componentes/estilo existentes e
  valida acessibilidade/estados vazios/erro. Skill `web-design-guidelines`
  carregada antes de codar e prints dos estados no review.

## Provas de aceite

1. Dois runs com o mesmo lock: o segundo fica `waiting_lock` com bloqueador
   nomeando recurso/holder e só roda depois do primeiro terminar; positivo
   (ambos completam em ordem) e negativo (nunca `running` simultâneos).
2. Dependência: run de A fica `waiting_dependencies` enquanto o pipeline B não
   tem run `succeeded` ou o `health_url` responde não-2xx; ao ficar pronto/
   saudável, transita `waiting_lock`/`running` e completa. Ausente e ciclo
   falham nomeando o slug/caminho. Prova antes/durante/depois.
3. Crash/lease: com TTL curto, lock sem heartbeat vence, holder vira
   `failed`/`lock lease expired`, locks removidos e o run à espera adquire e
   roda.
4. Ref móvel: run criado com ref `develop` grava commit A; branch avança para B
   no meio; todos os stages recebem/checam A e o run termina com `commit` A.
5. Cancelamento: run em execução é abortado (processo morto) e fechado
   `cancelled`; run enfileirado vira `cancelled` sem executar; terminal → 409.
6. Eventos: sequência completa de uma run (queued → blocked → started → stage →
   finished) consultada por cursor `since` e por SSE com reconexão
   `Last-Event-ID` sem duplicar/pular; filtros por pipeline/serviço/ambiente/
   run/status; retenção remove antigos.
7. Inscrição: inscrição chat recebe a sequência no canal WS com cursor do chat;
   inscrição http recebe POSTs assinados, idempotentes por `event_id`, e para
   após DELETE; criação repetida com mesma `idempotency_key` não duplica.
8. Superfícies: CLI/MCP/dashboard leem fila/bloqueadores/locks e cancelam/
   inscrevem; dashboard com prints dos estados vazio/carregando/erro/fila.

## Base e operação

- Base de código: `origin/develop` do `nervature` (contém `executor_source`,
  bootstrap do executor, contadores de `/status` e `nrv` de pipeline).
- Nada de chamada externa a `media-stack` nesta frente; a ativação de locks/
  dependências em `events.json` de produção e o deploy do hub exigem ok
  explícito do operador depois da implementação e do review final.
- `nervature/src/db/migration.rs` recebe migração aditiva; rodar a suíte
  completa (`cargo test`) em cada task além dos testes focados.

## Riscos e cuidados

- SQLite `BEGIN IMMEDIATE` nas transações de claim/lock/finish; busy_timeout já
  é 5s; evitar segurar lock de banco durante execução de stage ou health probe.
- Não alterar `idx_pipeline_runs_one_running` de forma destrutiva; se ampliar
  para `waiting`, recriar índice em migração compatível e testar bancos
  existentes com runs nesses estados.
- Heartbeat e scheduler precisam parar limpo no shutdown (`watch`/join) para os
  testes e para não vazar tasks.
- SSE com replay exige assinar o canal vivo antes de ler o replay e deduplicar
  por `id`.
- Dashboard não pode regredir polling de runs nem o mapa existente; mudanças
  visuais exigem print/screenshot no review.
