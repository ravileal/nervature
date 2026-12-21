Leia `/home/ravi/AGENTS-DEVELOPMENT.md` inteiro antes de comecar.

# Spec — lote escrita gated do nerv-mcp (executor-1-nerv-mcp2, run nerv-mcp2, ordem do operador id 87/89)

Base: develop tip `f89c0ca9814b05e6ee565f050f4377b921eaaa59` (inclui a
integracao P1+P2+hub-skill `1f33f72` e o fix `skills.list` do operador).
Branch `feat/nerv-mcp-write-tools`, worktree
`~/projects/.worktrees/nervature-mcp-write-tools`. Baseline medido: 18 tools
com gate ligado (8 leitura + 10 gated do P2), 8 com gate desligado.
Sem push e sem merge em develop ate ok final do operador apos o relatorio
consolidado do manager. Reviewer separado em uma passada apos o contrato
(manager despacha; executor-1 revisa o lote leitura do executor-2 depois).

## Auditoria de rotas (handler por handler, base `f89c0ca`)

| Tool MCP nova | Rota real | Handler (fonte) | Auth no hub | Body |
|---|---|---|---|---|
| `activities.run` | `POST /activities/{id_or_slug}/run` | `run_now` `src/api_activities.rs:593` | span layer (sem token) | nenhum (`{}`) |
| `activities.pause` | `POST /activities/{id_or_slug}/pause` | `pause` `src/api_activities.rs:791` | idem | nenhum (`{}`) |
| `activities.resume` | `POST /activities/{id_or_slug}/resume` | `resume` `src/api_activities.rs:810` (finished -> 400) | idem | nenhum (`{}`) |
| `deliveries.retry` | `POST /deliveries/{id}/retry` | `retry_delivery` `src/api.rs:167,2653` (Path<i64>) | router principal | nenhum (`{}`) |
| `deliveries.retry_failed` | `POST /deliveries/retry-falhas` | `post_retry_falhas` `src/api.rs:168,2604` | router principal | query: `confirmar=1` obrigatorio no handler + `limite` (clamp 1..1000, default 100) + `subscriber`/`topic` opcionais; body `{}` |
| `events.publish` | `POST /ingest` | `ingest` `src/api.rs:139,1936` | idem | payload JSON do evento (qualquer JSON nao-nulo; routing e do hub); `?origem=` opcional |
| `mesh.sync` | `POST /mesh/sync` | `trigger_sync` `src/api_mesh.rs:163` | `require_mesh_token` | nenhum (`{}`) |
| `mesh.group_promote` | `POST /mesh/group/promote/{node_id}` | `post_group_promote` `src/api_mesh.rs:178` | token mesh | nenhum (`{}`) |
| `mesh.group.wake` | `POST /mesh/group/wake` | `post_group_wake` `src/api_mesh.rs:168` (`WakeRequest` `src/mesh_group.rs:196`: `epoch` u64 obrigatorio; `reason`/`responsibility`/`request_id` default) | token mesh | `{epoch, reason?, responsibility?, request_id?}` |
| `mesh.group.sleep` | `POST /mesh/group/sleep` | `post_group_sleep` `src/api_mesh.rs:169` (`SleepRequest{epoch}` `:626`) | token mesh | `{epoch}` |
| `mesh.group.heartbeat` | `POST /mesh/group/heartbeat` | `post_group_heartbeat` `src/api_mesh.rs:167` (`Heartbeat` `src/mesh_group.rs:123`) | token mesh | objeto heartbeat validado nos campos obrigatorios do serde + strings nao-vazias que o handler exige (`node_id,name,namespace,group_id`) |
| `mesh.namespaces_propose` | `POST /mesh/namespaces/{ns}/propose` | `propose` `src/api_mesh.rs:156` (`ProposeRequest{manifest?}` `:100`; sem manifest o hub deriva da config de rotas) | token mesh | `{}` ou `{manifest}` |
| `mesh.namespaces_resolve` | `POST /mesh/namespaces/{ns}/resolve` | `resolve_conflict` `src/api_mesh.rs:162` (`ResolveRequest{revision_id,action}` `:293`; action `accept|reject`) | token mesh | `{revision_id, action}` |
| `mesh.release` | `PUT /mesh/release` | `put_release` `src/api_mesh.rs:164,2699` (`PutReleaseBody{version*, image,sha256,notes,url}`) | token mesh | `{version,image,sha256,notes,url}` — **PUT**, nao POST |
| `group.events.publish` | `POST /group/events/{topic}` | `post_group_event` `src/api_mesh.rs:179` (body Bytes repassado cru ao ingest dos donos) | token mesh | payload JSON nao-nulo |
| `group.pipeline.trigger` | `POST /group/pipelines/{slug}/run` | `post_group_pipeline_run` `src/api_mesh.rs:180` (body repassado cru a `/pipelines/{slug}/run`) | token mesh | input objeto ou `{}` (mesma regra do `pipeline.trigger`) |
| `mesh.rollout` | **BLOQUEADO: sem rota de escrita** | `get_rollout` `src/api_mesh.rs:165` e a unica rota `/mesh/rollout` (GET) | — | documentado, nao inventado; leitura e do lote leitura |

Fora de escopo por desenho: chat WS `/agent-chat`; nenhuma tool de stream
com listener (o lote leitura trata `stream.stats` como snapshot).
Nao pedidos e nao incluidos: `activities` create/update/delete,
`mesh.group.wake-node/sleep-node`, `mesh.peers` POST/PATCH, subscriptions PUT,
`mesh.registry` POST, `/run` generico alem do `executor.run` existente.

## Contrato

Dono dos paths: `src/mcp_gated.rs` (actions + `plan()` + honrar
`PlannedRequest.method` no `HttpGateTransport` — hoje o transporte ignora o
campo e sempre posta; necessario para o `PUT /mesh/release`), arms e
`tools/list` em `src/mcp_hub.rs` (blocos localizados), testes em
`tests/mcp_gated.rs` e `tests/mcp_integration.rs`, este spec, secao no
`TODO.md`. Ban-list: `Cargo.toml`, specs P1/P2/integracao, modulos do lote
leitura, push/merge em develop, hub de chat 8097.

Regras herdadas do P2 (sem excecao): toda action passa por
`gated_call`/`mcp_gated::execute`; `GatePolicy::from_env()` lido a cada
chamada; validacao no `plan()` antes de qualquer rede (slug continua dono
`routes::slug_valido`; segmentos novos — activity, node, topic, namespace —
validados sem `/`, espacos ou controle, charset `[A-Za-z0-9._-]`); payloads
opacos (`events.publish`, `group.events.publish`, heartbeat) so exigem
presenca/tipo minimo, a validacao de dominio continua no hub; token so de
`cfg.hub_token` no header `x-mesh-token` dentro do transporte.

Args por tool (alem de `confirm`/`dry_run` default false): activities.* =
`{activity}`; deliveries.retry = `{delivery_id}`; deliveries.retry_failed =
`{limite?, subscriber?, topic?}`; events.publish = `{payload, origem?}`;
mesh.sync = `{}`; mesh.group_promote = `{node_id}`; mesh.group.wake =
`{epoch, reason?, responsibility?, request_id?}` (reason em
ingress|schedule|config|manual); mesh.group.sleep = `{epoch}`;
mesh.group.heartbeat = `{heartbeat}`; mesh.namespaces_propose =
`{namespace, manifest?}`; mesh.namespaces_resolve =
`{namespace, revision_id, action}`; mesh.release =
`{version, image?, sha256?, notes?, url?}`; group.events.publish =
`{topic, payload}`; group.pipeline.trigger = `{slug, input?}`.

Contagens esperadas: gate off segue 8 tools (nenhuma gated — assercao
negativa); gate on passa de 18 para **34** (8 leitura + 26 gated:
10 atuais + 16 novas).

## Aceite (matriz do id 87, antes/durante/depois, positiva+negativa)

Por familia e no binario: (a) gate off lista so leitura e `execute` recusa
`write_actions_disabled` com zero HTTP; (b) sem confirm:
`confirm_required` zero HTTP; (c) env+confirm: exatamente 1 envio com
metodo/path/body do plano (inclui `PUT /mesh/release`); (d) dry_run:
plano sem envio; (e) invalido (segmento vazio/com barra, id 0, epoch
ausente, action de resolve fora de accept|reject, reason de wake fora do
enum, payload nulo, heartbeat sem campo obrigatorio): `invalid_argument`
zero HTTP. TDD por familia (activities+deliveries, eventos, mesh, group
pipeline, wiring), suite completa 1x no lote, rustfmt nos paths tocados,
`git diff --check` EXIT=0, sem segredo no diff. Reviewer separado em uma
passada apos o contrato; sem reviewer a frente fica `in progress`.
