# Fila CI/CD (hub nervature)

Este documento descreve a fila de CI/CD implementada no hub do `nervature`
(branch `feat/cicd-queue`): configuração, estados, endpoints, CLI/MCP e
notificações. Ele documenta o comportamento entregue no código; **não** declara
deploy/ativação em produção.

## Escopo e ressalva de ativação

- A fila, os eventos e as inscrições existem no código do hub e são cobertos por
  testes automatizados nesta branch.
- **Ativar locks/dependências em `events.json` de produção** e **fazer deploy do
  hub** exigem autorização explícita do operador, depois de revisão final. Este
  documento não autoriza nem presume essa ativação.
- A API/CLI/MCP novas são aditivas: endpoints existentes de pipeline
  (`/pipelines`, `/pipelines/{slug}`, `/pipelines/{slug}/runs`,
  `/pipeline-runs/{id}`, `/pipeline-runs/{id}/approve|reject`, trigger de run)
  permanecem compatíveis.

## Configuração de pipeline (campos novos)

Campos opcionais adicionados ao config declarativo de pipeline (`PipelineConfig`).
Configs antigos (sem esses campos) continuam parseando/serializando sem quebra.

```json
{
  "slug": "anideck-deploy",
  "name": "AniDeck deploy",
  "service": "anideck",
  "stack": "anime2",
  "default_environment": "prod",
  "locks": ["stack:anime2", "service:anideck"],
  "depends_on": [
    {
      "pipeline": "hub-deploy",
      "service": "hub",
      "health_url": "http://127.0.0.1:8095/health",
      "health_timeout_ms": 2000
    }
  ],
  "stages": [
    { "name": "build", "command": "echo", "args": ["build"], "deploy": false },
    { "name": "deploy", "command": "echo", "args": ["deploy"], "deploy": true }
  ]
}
```

Notas de validação/normalização (código: `src/pipeline_queue.rs`, `src/routes.rs`):

- `service` / `stack`: opcionais, trim; vazios viram ausentes.
- `locks`: lista de strings; normalizadas por `normalize_locks` (trim, vazios
  removidos, dedup determinístico preservando a primeira ocorrência).
- `depends_on[].pipeline`: obrigatório por dependência (slug do pré-requisito);
  entradas com pipeline vazio são ignoradas na normalização persistida.
- `depends_on[].service`: opcional (label do pré-requisito).
- `depends_on[].health_url`: opcional; quando presente, a dependência só é
  considerada pronta com run `succeeded` **e** health 2xx.
- `depends_on[].health_timeout_ms`: opcional; quando ausente, o worker usa o
  timeout padrão de health probe (2000 ms).
- `stage.deploy`: `bool`, default `false`.
- Validação de grafo (`validate_dependency_graph`): pré-requisito
  inexistente/desabilitado falha com `dependency_missing: <slug>`; ciclo
  (incluindo auto-dependência) falha com caminho completo
  `dependency_cycle: a -> b -> a`.

## Variáveis de ambiente e defaults

| Variável | Default | Efeito |
|---|---:|---|
| `NERVATURE_PIPELINE_LOCK_TTL_MS` | `60000` | TTL do lease de lock (ms). Valor `<= 0`/inválido cai no default. |
| `NERVATURE_PIPELINE_QUEUE_TICK_MS` | `500` | Cadência do scheduler da fila (ms). Valor `<= 0`/inválido cai no default. |
| `NERVATURE_PIPELINE_EVENTS_RETENTION_DAYS` | `7` | Retenção de eventos de pipeline (dias). `<= 0` desliga a limpeza por retenção. |
| `NERVATURE_PIPELINE_DELIVERY_TICK_MS` | `500` | Cadência do worker de entregas de inscrições (ms). Valor `<= 0`/inválido cai no default. |

Constantes no código: `QUEUE_TICK_DEFAULT_MS`, `LOCK_TTL_DEFAULT_MS`,
`HEALTH_TIMEOUT_DEFAULT_MS=2000`, `RETENTION_DAYS_DEFAULT=7`,
`DELIVERY_TICK_DEFAULT_MS=500`.

## Estados, transições e códigos

### Estados de run (fila/execução)

Estados usados pela fila: `queued`, `waiting_dependencies`, `waiting_lock`,
`running`, `waiting` (aprovação/manual), além dos terminais já existentes
(`succeeded`, `failed`, `cancelled`, `interrupted` conforme o caso).

Transições relevantes (resumo factual):

- `queued|waiting_dependencies|waiting_lock` → `running`: claim atômico com
  aquisição de todos os locks (`claim_run_with_locks`); em busy o run permanece
  no estado de espera com motivo/bloqueador.
- `queued|waiting_dependencies|waiting_lock` → `waiting_dependencies|waiting_lock`:
  `set_run_waiting` grava `waiting_reason`/`blocked_on` (idempotente quando
  motivo/dados não mudam).
- `queued|waiting_dependencies|waiting_lock` + cancelamento → `cancelled`
  imediato.
- `running|waiting` + cancelamento → `cancel_requested=1` (pedido registrado;
  o worker/sinalização interrompe a execução) e o run termina como `cancelled`
  quando o cancelamento é efetivado.
- Lock expirado (`expires_at <= now`) cujo holder ainda está em run não-terminal
  é tratado pelo scheduler como falha nomeada (`lock_expired`) e libera o lock.

### Códigos/erros nomeados

- `dependency_missing: <slug>` — dependência ausente ou desabilitada (config).
- `dependency_cycle: a -> b -> a` — ciclo no grafo de dependências (config).
- `dependency_unmet` — pré-requisito não satisfeito/health não pronto (bloqueio).
- `lock_busy` — recurso de lock ocupado por outro holder (bloqueio).
- `lock_expired` — lease de lock expirado.
- `cancelled` — run cancelado.
- `pinned_commit_mismatch` — HEAD/commit resolvido diverge do commit pinado.
- `invalid_commit` — commit explícito inválido (não é SHA hex 40/64).
- `commit_resolution_failed` — não foi possível resolver commit para URL+ref.

## Semântica de locks, lease, cancelamento e commit pinado

- **Locks**: recursos declarados em `locks` (normalizados). `acquire_locks` é
  transacional (`BEGIN IMMEDIATE`): adquire todos ou nenhum. Se qualquer recurso
  está ocupado por outro run com `expires_at > now`, retorna `Busy` com blocker
  (`resource`, `run_id`, `pipeline`, `expires_at`) e não deixa lock preso ao run
  perdedor.
- **Lease/heartbeat**: locks de runs `running|waiting` são renovados
  (`renewed_at`/`expires_at`) pelo scheduler; `expire_locks` remove locks
  vencidos e devolve os holders afetados (a decisão de falhar o holder é do
  scheduler, não da função de expiração).
- **Liberação**: `release_locks` remove locks do run informado; claim/cancel/final
  de run liberam conforme o fluxo do worker.
- **Cancelamento**: `POST /pipeline-runs/{id}/cancel` retorna 404 se o run não
  existe; 202 para cancelamento imediato (run enfileirado/esperando) ou pedido em
  run ativo (`cancel_requested=true`); 200 se já estava cancelado; 409 para run
  terminal não cancelável. O worker sinaliza o cancelamento para interromper a
  execução em andamento.
- **Commit pinado**: o commit é resolvido/pinado no fluxo de run e propagado aos
  stages/retries. Divergência entre HEAD e commit pinado falha de forma nomeada
  (`pinned_commit_mismatch`); ref móvel não deve mudar o commit do run.

## Endpoints HTTP

### Leitura (sem token de escrita)

| Método | Rota | Auth | Resposta/observações |
|---|---|---|---|
| GET | `/pipeline-queue` | mesma superfície de leitura existente (sem token de escrita) | `200` `{ "pipelines": [...], "runs": [...], "locks": [...] }`. `pipelines`: slugs declarados com `service/stack/locks/depends_on`. `runs`: apenas runs não-terminais (`queued`, `waiting_dependencies`, `waiting_lock`, `running`, `waiting`) com `id,pipeline,status,commit,environment,waiting_reason,blocked_on`. `locks`: `resource,run_id,pipeline,expires_at,renewed_at`. |
| GET | `/pipeline-events` | leitura | `200` `{ "events": [...], "next_since": <id>, "has_more": <bool> }`. |
| GET | `/pipeline-events/stream` | leitura | `200` SSE (`text/event-stream`). |
| GET | `/pipeline-events/subscriptions` | leitura | `200` `{ "subscriptions": [...] }` (sem segredo). |
| GET | `/pipeline-runs/{id}` | leitura | detalhe do run (inclui campos de fila/commit/ambiente quando presentes). |
| GET | `/pipelines/{slug}/runs` | leitura | listagem de runs por pipeline (suporta `?limit=`). |

### Escrita (fail-closed quando token configurado)

As rotas de escrita de pipeline usam o mesmo helper de token fail-closed do hub
(`x-mesh-token`, `ensure_write_access`). Se um token de escrita estiver
configurado, a requisição sem token válido é rejeitada.

| Método | Rota | Status principais | Observações |
|---|---|---:|---|
| POST | `/pipelines/{slug}/run` | `202` aceito / erros de validação/confirmação | Dispara run (contrato existente). |
| POST | `/pipeline-runs/{id}/cancel` | `202`, `200`, `404`, `409` | `202` cancelado imediato ou pedido registrado (`cancel_requested=true`); `200` já cancelado; `404` run inexistente; `409` terminal não cancelável. |
| POST | `/pipeline-runs/{id}/approve` | `200` / `404` | Aprova step em espera (contrato existente). |
| POST | `/pipeline-runs/{id}/reject` | `200` / `404` | Rejeita step em espera (contrato existente). |
| POST | `/pipeline-events/subscriptions` | `201` criada / `200` idempotente | Cria inscrição. Body JSON (ver abaixo). |
| DELETE | `/pipeline-events/subscriptions/{id}` | `204` removida / `404` | Remove inscrição. |

### Filtros e paginação de eventos

`GET /pipeline-events` aceita: `since` (id, default 0), `limit` (default 100),
`pipeline`, `service`, `stack`, `environment`, `run_id`, `status`, `type`,
`stage`. Filtros vazios são ignorados; valores inválidos retornam `400`.

`GET /pipeline-events/stream` usa os mesmos filtros. O cursor pode ser passado
por `since` ou pelo header `Last-Event-ID` (o header tem precedência para
retomada). O servidor assina o canal ao vivo antes do replay para evitar perda
na janela replay/live e deduplica por `id`.

Eventos SSE:
- `event: ready` — `data: {"since": <last_id>}`.
- `event: message` — `id: <event_id>`, `data: <PipelineEvent JSON>`.
- `event: lag` — cliente atrasado; reconectar/resincronizar por `since`/`Last-Event-ID`.
- `: ping` keep-alive (a cada 15s).

Headers de resposta do stream: `Cache-Control: no-cache`, `X-Accel-Buffering: no`.

### Payload de evento (campos)

Cada evento traz: `id`, `type`, `timestamp`, `run_id`, `pipeline`, `service`,
`stack`, `environment`, `commit`, `stage`, `status`, `error`, `code`,
`blocked_on` (quando houver), `payload`. O `id` é cursor monotônico durável
(SQLite).

### Inscrições (subscriptions)

Body de criação (`POST /pipeline-events/subscriptions`):

```json
{
  "name": "ops-chat",
  "channel_kind": "chat",
  "channel": "agent-chat/ops",
  "filters": {
    "pipeline": "anideck-deploy",
    "service": "anideck",
    "stack": "anime2",
    "environment": "prod",
    "run_id": 123,
    "status": "failed",
    "types": ["pipeline.finished", "deploy.failed"]
  },
  "secret": "<somente-para-http>",
  "idempotency_key": "ops-chat-anideck-prod"
}
```

Regras:
- `channel_kind`: `chat` ou `http`.
- `channel`: obrigatório. `chat` valida o nome do canal; `http` exige URL
  `http`/`https`.
- `filters`: objeto opcional; chaves aceitas `pipeline`, `service`, `stack`,
  `environment`, `run_id`, `status`, `types`. `types` aceita prefixos conhecidos
  (`pipeline.*`/`deploy.*`).
- `idempotency_key`: repetição com mesma chave não duplica a inscrição (retorna
  a existente).
- `secret`: usado para assinatura HMAC de webhooks HTTP; **não** é retornado pela
  API de listagem. Não logar nem colocar em URL.
- DELETE remove a inscrição e para entregas futuras.

Entrega: chat via canal do hub (AgentChatHub); HTTP via POST assinado, com
tentativas/retry pelo worker de delivery. Erros de entrega são sanitizados
(segredos/query redigidos).

## CLI (`nrv`)

Comandos adicionados (token de escrita via env/`--token`, enviado só no header
`x-mesh-token`, nunca em URL/argv de log):

```bash
# fila (leitura)
nrv pipeline queue
nrv pipeline queue --json

# cancelar run
nrv pipeline cancel <run_id>
nrv pipeline cancel <run_id> --json

# eventos (leitura; cursor/filtros)
nrv pipeline events --since 0 --limit 100
nrv pipeline events --pipeline anideck-deploy --status failed --type pipeline.finished --json

# inscrições
nrv pipeline subscriptions --json
nrv pipeline subscribe --channel-kind chat --channel agent-chat/ops --pipeline anideck-deploy --json
nrv pipeline unsubscribe <id> --json
```

Inscrição HTTP sem expor segredo (segredo lido de arquivo, enviado só no corpo):

```bash
# criar arquivo de segredo com permissão restrita (conteúdo não vai no argv)
umask 077 && printf '%s' "$WEBHOOK_SECRET" > /tmp/pipeline-hook.secret

nrv pipeline subscribe \
  --channel-kind http \
  --channel https://example.internal/hooks/nervature \
  --pipeline anideck-deploy \
  --secret-file /tmp/pipeline-hook.secret \
  --idempotency-key anideck-http-prod \
  --json

rm -f /tmp/pipeline-hook.secret
```

Exemplo de leitura de eventos sem polling manual em loop (SSE via API; não requer
segredo):

```bash
curl -N -H 'Accept: text/event-stream' \
  'http://127.0.0.1:8095/pipeline-events/stream?pipeline=anideck-deploy&since=0'
```

Notas:
- `--secret-file` é o único caminho para segredo de inscrição no CLI; o segredo
  não aparece em argv/URL/saída.
- `--json` é determinístico para consumo por agente/script.
- O contrato de exit codes do `nrv` segue o padrão existente do CLI.

## MCP (gated)

Ferramentas de leitura (read-only):
- `pipelines.queue` — `GET /pipeline-queue`.
- `pipeline_events.list` — `GET /pipeline-events` (filtros `since/limit/pipeline/service/stack/environment/run_id/status/type/stage`).
- `pipeline_events.subscriptions` — `GET /pipeline-events/subscriptions`.

Ferramentas de escrita (gated: requer `confirm=true` **e**
`NERV_MCP_ENABLE_WRITE_ACTIONS=1`; `dry_run=true` só planeja e não toca o hub):
- `pipeline.cancel` (`run_id`).
- `pipeline_events.subscribe` (campos da inscrição; segredo só no corpo, redigido no plano).
- `pipeline_events.unsubscribe` (`id`).

## Notas operacionais

- Nenhum segredo/token em argv, URL, log ou artefato versionado.
- O worker de fila usa transações SQLite (`BEGIN IMMEDIATE`) para claim/locks e
  não segura lock de banco durante execução de stage/health probe.
- A ativação real (config de produção + deploy do hub) é passo separado e
  depende de ok explícito do operador.
