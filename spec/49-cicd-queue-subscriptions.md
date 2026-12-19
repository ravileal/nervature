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
