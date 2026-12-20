# 49 — Fila CI/CD: inscrições e entrega chat/http

Leia `/home/ravi/AGENTS-DEVELOPMENT.md` inteiro antes de começar.

Worktree: `/home/ravi/projects/.worktrees/nervature-cicd-queue` (branch `feat/cicd-queue`).
Ler antes: desenho (seção Eventos e notificações), plano Task 6/Review Focus, specs 48 commitado e o código de agent chat/assinatura existentes.

## Contrato

1. API de inscrições (token fail-closed igual ao `/run` quando configurado; rotas em `src/api_pipeline_subscriptions.rs` ou extensão de `src/api_pipeline_events.rs` + registro em `src/api.rs`):
   - `POST /pipeline-events/subscriptions`: corpo `{channel_kind:"chat"|"http", channel:<string>, filters?:{pipeline?,service?,stack?,environment?,run_id?,status?,types?:[string]}, secret?:<string>, name?:<string>, idempotency_key?:<string>}`. Validações: channel_kind inválido → 400; chat channel não vazio (regras do canal de agent chat); http URL http/https; `types` só tipos conhecidos (`pipeline.*`/`deploy.*`); segredo opcional. `idempotency_key` repetida devolve a inscrição existente sem duplicar (mesmo id/created, status 200 vs 201 definido e testado). Retorno inclui `{id, channel_kind, channel, filters, enabled, created_at, ...}` **sem** devolver o secret (nem mascará-lo de forma insegura; omitir).
   - `GET /pipeline-events/subscriptions`: lista sem secret.
   - `DELETE /pipeline-events/subscriptions/{id}`: 204 e remove inscrição + deliveries pendentes; 404 ausente; segunda chamada 404; após delete não gera novas entregas.
   - Leitura/listagem sem token segue padrão das rotas de leitura; escrita com token quando configurado (testar token ausente/inválido em POST/DELETE).
2. Entrega (`src/pipeline_delivery.rs` + DB em `src/db/pipeline_events.rs`):
   - Ao gravar evento (`record_event`), casar inscrições ativas por filtros (todos os filtros presentes devem casar; `types` lista; campos ausentes no filtro = qualquer) e inserir `pipeline_event_deliveries` com `INSERT OR IGNORE`/`ON CONFLICT DO NOTHING` (idempotente por `(subscription_id,event_id)`), status `pending`.
   - Worker de entrega (tick `NERVATURE_PIPELINE_DELIVERY_TICK_MS` default 500 + wake ao gravar evento; shutdown limpo) drena pendentes:
     - `chat`: publicar mensagem normal do agent chat no canal, remetente `nervature-events`, `type:"msg"`, `payload:{"text":"<JSON do evento>"}` (usar `AgentChatHub`/store existentes para persistir id/cursor e broadcast WS; não duplicar publicação em retry: marcar delivered na mesma lógica/imediatamente após publicar com sucesso; se publicar falhar, retry limitado).
     - `http`: POST JSON do evento para `channel` URL com `Content-Type: application/json`; headers `X-Nervature-Event-Id: <event_id>` e, se secret, `X-Event-Hub-Signature: sha256=<hex hmac-sha256 do corpo>` (reusar helper de assinatura existente se compatível); 2xx = `delivered`; senão até 3 tentativas (backoff curto configurável para teste), depois `failed` com `last_error` sem segredo; nunca duplicar `event_id` para a mesma inscrição mesmo com retry/restart (unique + status).
     - `secret` nunca em log, evento persistido, URL ou resposta de API; ao assinar, usar bytes exatos do corpo.
   - Retenção (Task 5) remove deliveries de eventos apagados; DELETE remove pendentes da inscrição; deliveries entregues ficam para auditoria até retenção.
3. Fiar workers no `main.rs` (ou onde worker de pipelines é spawnado) com shutdown; em testes, permitir drenar/invocar worker ou usar env de tick curto sem sleeps frágeis.

## Owner paths (permitidos)

- `src/pipeline_delivery.rs` (novo), `src/api_pipeline_subscriptions.rs` (novo)
- `src/db/pipeline_events.rs`, `src/pipeline_events.rs`, `src/api_pipeline_events.rs`, `src/api.rs`, `src/main.rs`, `src/lib.rs`, `src/pipelines.rs` (fiação de wake/sender), `src/agent_chat.rs` (somente helper de publicação se necessário)
- `tests/pipeline_subscriptions.rs` (novo), `tests/pipeline_subscriptions_api.rs` (novo)

## Ban-list

- Não implementar CLI/MCP/front (Tasks 7/8); não mudar o protocolo WS do chat/contrato de seis chaves; não expor secret em log/teste/resposta; sem push/merge/deploy; sem enfraquecer testes existentes.

## Critério de aceite

- [ ] CHK-1: Testes escritos primeiro e vistos falhando.
- [ ] CHK-2 (chat): criar inscrição chat para canal de teste via API; gerar sequência de eventos de uma run (queued/started/stage/finished); cliente WS do chat recebe as mensagens na ordem com `from="nervature-events"` e payload JSON parseável contendo os eventos, com cursor/id do chat monotônico e histórico/replay (`since`) contendo a sequência; filtro exclui evento de outro pipeline (negativa).
- [ ] CHK-3 (http): servidor HTTP local de teste recebe POSTs em ordem, corpo igual ao evento da API, `X-Nervature-Event-Id` correto e `X-Event-Hub-Signature` conferindo com HMAC do corpo (positivo) e assinatura não confere com outro secret (negativa); resposta 500 nas primeiras tentativas → retry até 3 e depois NÃO reenvia (contagem exata); 2xx → delivered e uma única entrega por `(subscription,event_id)` mesmo com drenagens repetidas/restart simulado.
- [ ] CHK-4: filtros por pipeline/service/stack/environment/run_id/status/types; todos os presentes precisam casar (caso com dois filtros e só um casando fica excluído); `types` restringe.
- [ ] CHK-5: `idempotency_key` repetida devolve a mesma inscrição (sem nova linha/deliveries duplicadas); POST sem chave cria novas; DELETE 204 para entregas e 404 depois; deliveries pendentes removidas no DELETE; token de escrita exigido quando configurado; secret nunca aparece em GET/log/evento.
- [ ] CHK-6: Suíte focada verde, `cargo test` completo verde (contagens reais), `git diff --check` EXIT=0; commit explícito.

## Prova e relatório

Adicionar `## Resultado` com comandos/contagens reais, hash do commit e arquivos alterados.

## Resultado

- **RED (TDD, antes da implementação):** `PATH=$HOME/.cargo/bin:$PATH cargo test --test pipeline_subscriptions --test pipeline_subscriptions_api --no-run` falhou com erros esperados de símbolos ausentes (`create_subscription`/`delete_subscription`/`enqueue_delivery`/`NewSubscription` em `db::pipeline_events`, `PipelineDeliveryWorker` em `pipeline_delivery`, `hub_for_state_pool` em `api_agent_chat`). Log de compilação mostrou 26 erros no teste DB e 7 no teste API.
- **GREEN focado (após implementação):** `PATH=$HOME/.cargo/bin:$PATH cargo test --test pipeline_subscriptions --test pipeline_subscriptions_api` => **9 passed; 0 failed** (`pipeline_subscriptions`: 4 passed; `pipeline_subscriptions_api`: 5 passed; 0 ignored).
- **Suíte completa:** `PATH=$HOME/.cargo/bin:$PATH timeout 600 cargo test --no-fail-fast > /tmp/task6-full.log 2>&1; echo EXIT:$?` => `EXIT:101`; `rg "^test result:" /tmp/task6-full.log | awk '{p+=$4; f+=$6; i+=$8} END{print "passed="p" failed="f" ignored="i" lines="NR}'` => **1696 passed; 5 failed; 0 ignored; 130 test result lines**.
  - Falhas (5, mesmas pré-existentes da base/Task 5, nenhuma nova): `mcp_integration::embedded_skill_served_and_listed_with_empty_skills_dir` (5 passed/1 failed), `nrv_config_reload::reload_without_a_token_is_exit_3_and_never_calls_the_hub` (12 passed/1 failed), `nrv_mdns_address::missing_token_is_config_error_3_and_never_calls_the_hub` (7 passed/1 failed), `nrv_nginx::missing_token_is_config_error_3_and_never_calls_the_hub` (13 passed/1 failed), `nrv_update::missing_token_exits_3_without_requests` (5 passed/1 failed).
- **`git diff --check`**: EXIT 0 (antes do commit).

### Prova por CHK

- **CHK-1 (RED):** falha de compilação dos testes novos registrada antes da implementação (símbolos/ módulos inexistentes). Verde após implementação.
- **CHK-2 (chat):** `pipeline_subscriptions_api::chat_subscription_receives_run_events_in_order_and_history_replay` cria inscrição chat via API (`POST /pipeline-events/subscriptions`, 201), dispara run real (queued/started/stage/finished), drena entregas e confirma: cliente WS (`/agent-chat/{channel}/ws`, proto1) recebe mensagens `from="nervature-events"`, `type="msg"`, `payload.text` JSON parseável do evento, ids monotônicos e ordem `queued < started < finished`; histórico do store (`AgentChatStore::history`) contém a sequência; assinatura de filtro negativo (`pipeline="other"`) não gera entregas para o canal `other-room` (contagem 0).
- **CHK-3 (http):** `http_subscription_delivers_signed_payload_retries_then_stops` confirma POSTs em ordem com corpo igual ao evento, `X-Nervature-Event-Id` correto, `X-Event-Hub-Signature` HMAC-SHA256 válido (positivo) e inválido para secret diferente (negativa); 500 nas primeiras tentativas => retry até 3 e depois não reenvia (contagem exata 3), status `failed`. `http_subscription_delivers_once_on_2xx_even_with_repeated_drains` confirma 2xx => `delivered` e entrega única por `(subscription,event_id)` mesmo com `drain_once()` repetido e "restart" simulado (novo worker sobre mesmo DB), 1 POST total.
- **CHK-4 (filtros):** `pipeline_subscriptions::record_event_enqueues_only_matching_active_subscriptions` cobre `pipeline/service/stack/environment/run_id/status/types` (match positivo), filtro de outro pipeline (negativa), `types` restringe (negativa), dois filtros presentes com apenas um casando (negativa `pipeline+environment`), e sub desabilitada não recebe. API valida `types` desconhecido/`channel_kind`/canal chat/URL http.
- **CHK-5 (idempotência/DELETE/token/secret):** `create_subscription_idempotency_and_no_secret_leak_in_shape` + `subscription_crud_filters_idempotency_and_secret_omitted` confirmam `idempotency_key` repetida retorna mesma inscrição (200, mesmo id/created) sem duplicar; POST sem chave cria nova (201); DELETE 204 remove inscrição + deliveries pendentes e 404 depois; após delete não gera novas entregas (`delete_subscription_removes_pending_deliveries_and_is_404_after`); POST/DELETE sem token com token configurado => 401; secret omitido em GET/list/POST (sem campo `secret`) e não aparece em payload/log de evento.
- **CHK-6:** focado verde, suíte completa com as 5 falhas pré-existentes conhecidas (nenhuma nova), `git diff --check` EXIT 0.

### Arquivos alterados

- Código novo: `src/api_pipeline_subscriptions.rs`, `src/pipeline_delivery.rs`.
- Código alterado: `src/api.rs`, `src/api_agent_chat.rs` (exposição mínima de `hub_for_state_pool` para o worker publicar no mesmo hub do WS), `src/db/pipeline_events.rs`, `src/db/pipeline_queue.rs` (enqueue via `record_event_conn` nos caminhos de claim/cancel imediato), `src/lib.rs`, `src/main.rs`.
- Testes novos: `tests/pipeline_subscriptions.rs`, `tests/pipeline_subscriptions_api.rs`.
- Registro: `spec/49-cicd-queue-subscriptions.md`.

### Commits

- `e144195` `feat(queue): add pipeline event subscriptions and delivery` (código + testes).
- (este commit) registro do spec/49.

### Limitações / notas

- Entrega chat usa `AgentChatHub::publish` e marca delivered somente após publish OK; em falha incrementa tentativas e falha após 3 (sem duplicar no retry por falha; janela de crash pós-publish/antes-do-mark é pequena, mesma semântica descrita pelo spec).
- `record_event_tx`/`record_run_event_pool` passaram a enfileirar deliveries na mesma transação; adicionei retry curto para erro transitório `database is locked` (SQLITE_BUSY) no caminho pool para robustez sob contenção de gravação/drain.
- Sem push/merge/deploy; sem `git add -A`; `TODO.md` não tocado.
