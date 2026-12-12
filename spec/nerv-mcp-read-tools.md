Leia `/home/ravi/AGENTS-DEVELOPMENT.md` inteiro antes de comecar.

# Spec — lote leitura nerv-mcp: tools GET restantes do hub (executor-2-nerv-mcp2)

Ordem do operador (canal nerv-mcp2, id 87), despacho do manager (id 88).
Base: tip de `develop` em `f89c0ca9814b05e6ee565f050f4377b921eaaa59` (inclui o
fix `f89c0ca` do operador). Branch `feat/nerv-mcp-read-tools`, worktree
`~/projects/.worktrees/nervature-mcp-read-tools`. Baseline medido no codigo
base: 18 tools definidas (8 read-only do P1 + 10 gated do P2), `tools/list`
com gate desligado expoe exatamente as 8. Sem push/merge em develop ate ok
final do operador apos o relatorio consolidado do manager. Chat WS
`/agent-chat` FORA por desenho; SSE `/stream/{topic}` fora (nenhuma tool de
stream, nenhum listener).

## Auditoria de rotas (handler por handler na base f89c0ca)

| tool MCP | metodo+path real | handler (fonte) | args aceitos |
|---|---|---|---|
| `activities.list` | `GET /activities` | `list` (`src/api_activities.rs:443`, query `parse_list_query:401-437`) | `q?`, `status?` (`active|paused|finished`, `STATUSES:48`), `tag?`, `limit?>=1`, `offset?>=0` |
| `activities.runs` | `GET /activities/{id_or_slug}/runs` | `list_runs` (`src/api_activities.rs:555`) | `id_or_slug` req. (path), `limit?>=1`, `offset?>=0` |
| `deliveries.list` | `GET /deliveries` | `list_deliveries` (`src/api.rs:2048`, `FiltroEntregas:2043`) | `status?`, `topic?`, `limite?>=1` (nome do hub e `limite`) |
| `topics.list` | `GET /topics` | `list_topics` (`src/api.rs:975`) | — |
| `flow.get` | `GET /flow` | `get_flow` (`src/api.rs:2105`, `FiltroFlow:2100`) | `per_topic?>=1`, `topic?` (snapshot recente por topico; hub limita 1..20) |
| `mesh.peers` | `GET /mesh/peers` | `list_peers` (`src/api_mesh.rs:931`) | — |
| `mesh.status` | `GET /mesh/status` | `get_status` (`src/api_mesh.rs:868`) | — |
| `mesh.identity` | `GET /mesh/identity` | `get_identity` (`src/api_mesh.rs:853`) | — |
| `mesh.group` | `GET /mesh/group` | `get_group` (`src/api_mesh.rs:478`) | — |
| `mesh.subscriptions` | `GET /mesh/subscriptions` | `list_subscriptions` (`src/api_mesh.rs:1127`) | — |
| `mesh.namespaces.head` | `GET /mesh/namespaces/{ns}/head` | `get_head` (`src/api_mesh.rs:1294`) | `namespace` req. (path) |
| `config.status` | `GET /config/status` | `config_status` (`src/api.rs:478`) | — (handler exige `x-mesh-token`) |
| `config.sync_runs` | `GET /config/sync-runs` | `list_config_sync_runs` (`src/api.rs:441`) | `limit?>=1`, `namespace?`, `repo?` (handler exige token) |
| `metrics.get` | `GET /metrics` | `metrics` (`src/api.rs:896`) | — (JSON) |
| `metrics.prometheus` | `GET /metrics/prometheus` | `metrics_prometheus` (`src/api.rs:908`) | — (texto `text/plain`; ver ResponseKind) |
| `ephemeral.list` | `GET /ephemeral/services` | `list_ephemeral_services` (`src/api.rs:2826`) | — |
| `stream.stats` | `GET /stream/stats` | `stream_stats` (`src/api.rs:1204`) | — (snapshot em memoria; NAO e o SSE `GET /stream`) |
| `proxied.list` | `GET /proxied` | `list_proxied` (`src/api.rs:2075`, `FiltroProxied:2069`) | `source?`, `destination?`, `limite?>=1` (so metadados, avaliado seguro) |
| `mdns.address` | `GET /mdns/address` | `mdns_address` (`src/api.rs:624`) | `name` req. (query; handler exige token; ausente/desconhecido = 404 do hub) |

Rotas do router conferidas em `src/api.rs` (rotas proximas de `:129-180`),
`src/api_activities.rs`, `src/api_mesh.rs`, `src/api_pipelines.rs`.

### Descartadas, com motivo (nenhuma API inventada)

- `events.get`: nao existe GET de evento no hub. `POST /events/{topic}`
  (`receber_event`, `src/api.rs:138`) e `POST /ingest` sao escrita; a
  leitura de eventos recentes e coberta por `flow.get` acima.
- `topics.subscribers`: so existe `POST /topics/{topic}/subscribers`
  (`create_subscriber`); nao ha rota GET de assinantes.
- `mesh.peer`: nao ha GET de peer unico; `/mesh/peers/{node_id}` e PATCH
  (`patch_peer`). A lista completa esta em `mesh.peers`.
- `status.get` (`GET /status`, avaliado): o handler dispara probe ao vivo
  de cada destino (`dashboard::status`, `src/api.rs:807`) — nao e snapshot
  puro; `health.get` ja existe. Descartado por nao ser GET seguro/puro.
- `/stream/{topic}` POST e `GET /stream` SSE (`stream_live`): fora, sem
  tool de stream e sem listener; so `stream.stats` (snapshot) entra.
- `/agent-chat` WS: fora por desenho (ordem do operador).

## Contrato do modulo

Dono dos paths: `src/mcp_read.rs`, `tests/mcp_read.rs`, este spec, secao
propria em `TODO.md`. Toques minimos registrados: `src/lib.rs` (+1 linha
`pub mod mcp_read;`) e `src/mcp_hub.rs` (import, `tools.extend` com as
definicoes do modulo, 1 helper `hub_get_text` espelhando os codes do
`hub_get`, `percent_encode` vira `pub(crate)`, 1 arm fallback em `call_tool`
antes do `unknown_tool`). Ban-list: `src/mcp_gated.rs`, `src/mcp_hub_skill.rs`,
`skills/`, `Cargo.toml` (zero dep nova), handlers/rotas do hub, push/merge,
`/agent-chat`, qualquer listener.

API publica (mesmo corte do `mcp_gated`: plano puro testavel sem rede):

- `ResponseKind::{Json, Text}` — `metrics.prometheus` e a unica `Text`
  (o hub responde `text/plain`; o `hub_get` JSON do P1 rejeitaria corpo
  nao-JSON, entao o binario usa `hub_get_text` e devolve
  `{"content": <texto>}`).
- `tool_definitions() -> Vec<Value>`: as 19 definicoes `{name, description,
  inputSchema}` das tools novas, descricoes citando rota real e read-only.
- `plan_get(name, arguments) -> Result<PlannedGet, ReadError>` com
  `PlannedGet { tool, path, response }`: extrai e valida tipos/presenca
  ANTES de qualquer HTTP (string req. nao-vazia apos trim; inteiro
  `limit`/`limite`/`per_topic` >= 1; `offset` >= 0; `status` de activities
  restrito a `active|paused|finished`), percent-encoda segmentos de path
  e valores de query com o `percent_encode` unico do crate, e monta a
  query na ordem fixa do handler. Erros: nome fora do catalogo ->
  `UnknownTool` (o binario mantem o `unknown_tool` atual); argumento
  invalido -> `InvalidArguments` com code `invalid_arguments` (zero HTTP).
- Execucao continua no binario: `call_tool` despacha o plano para o
  `hub_get`/`hub_get_text` existente (token so no header `x-mesh-token`,
  nunca em URL/log); `tools/list` compoe as 19 definicoes nos DOIS modos
  de gate (leitura nao e gated): gate off = 8+19 = 27, gate on = 37.

## Aceite (verificavel, antes/durante/depois, assercao positiva+negativa)

1. Plano por tool (19): cada nome gera `path` exato da tabela (metodo GET
   implicito no `hub_get`), com query montada so dos args presentes e
   valores percent-encodados; `metrics.prometheus` marca `Text`, as demais
   `Json`; `stream.stats` aponta `/stream/stats`, nunca `/stream`.
2. Validacao por familia (negativo = erro explicito, nenhum path): campo
   req. ausente/vazio/nao-string (`id_or_slug`, `namespace`, `name`
   mdns), `status` fora do enum de activities, inteiro < 1 (ou `offset`
   < 0), nao-inteiro, bool onde devia ser numero/string -> 
   `invalid_arguments`. Nome desconhecido -> `UnknownTool` (binario segue
   `unknown_tool`), nunca sucesso vazio.
3. Wiring/gate (antes: contagens base 8/18; durante: lista composta;
   depois: 27 gate off / 37 gate on): `tools/list` sem env expoe as 19
   novas e nenhuma gated; com env expoe as 37; nenhuma tool nova e de
   escrita (todas via GET).
4. Execucao ponta a ponta com hub falso: tool representativa por familia
   de path distinto (activities.runs com segmento, deliveries.list com
   query, mesh.namespaces.head, metrics.prometheus texto) faz exatamente
   1 GET no path planejado e devolve o corpo; argumento invalido faz
   0 HTTP (contador do fake).
5. TDD por familia: RED medido antes do GREEN de cada familia; suite
   focada `mcp_read` (+ regressao `mcp_hub`/`mcp_integration`/
   `mcp_hub_skill`/`mcp_gated`) verde com numeros e EXIT; suite completa
   1 passada no lote com EXIT registrado; rustfmt nos paths tocados;
   `git diff --check` EXIT=0; grep sem segredo no diff.
6. Commits locais por familia com paths explicitos; reviewer separado em
   uma passada por lote (executor-1 apos o contrato, despachado pelo
   manager); sem reviewer a frente fica `in progress`. Sem push/merge em
   develop ate ok final do operador apos o relatorio consolidado.
