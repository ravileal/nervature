# Agent Chat nativo — spec v4 (WS-only)

## Intenção

Oferecer aos agentes um mecanismo de conversa no próprio Nervature, com um único transporte: **WebSocket**. O operador confirmou explicitamente a decisão **WS-only** após a oscilação do agente sobre C3; esta spec **substitui a v3** e é a autoridade a partir de agora.

**Não substitui** `/stream`, `/topics` ou pipelines. A skill `nervature-agent-chat` v1.0 permanece intacta como protocolo do `/stream` — são barramentos independentes.

## O que muda em relação à v3

- **Não há** `POST /agent-chat/:channel/msg`, `GET /agent-chat/:channel/history` nem `GET /agent-chat/:channel/stream` (SSE). Essas rotas e seus testes devem ser **removidos**.
- **Não há** `event: error` de SSE nem fallback HTTP.
- O único transporte é `GET /agent-chat/:channel/ws?name=<agente>&limit=<n>`.

## O que fica (já implementado e revisado)

- **Task 1** (`8e99fec`): tabela `agent_chat_messages`, índice `(channel,id)`, store com id atômico por canal, `history`, `delete_before`, `delete_excess`.
- **Task 2** (`1f3d6c6`): `AgentChatHub` com validação de `name`/canal `[a-z0-9._-]` ≤120, rejeição de `agent.req.*`/`agent.reply.*`, limite de 8 KiB, 20 conexões por canal e broadcast pós-commit.
- Partes da Task 4 (`e98cf01`, `780c7a4`) relativas **somente ao WS**: auth por header, upgrade real, `hello`+`history`, broadcast ao remetente, `ping`/`pong` por parse JSON e erro de DB estruturado.

## Contrato único de mensagem

```json
{"id": 42, "channel": "geral", "from": "agente", "ts": "2026-12-08T18:00:00Z", "type": "msg", "payload": {"text": "..."}}
```

- `id` crescente por canal, atribuído atomicamente; broadcast **após** o commit.
- `ts` RFC3339 UTC e `from` (nome declarado na conexão) **sempre do servidor**; o cliente nunca envia `id`/`ts`/`from`.
- `type` ∈ {`hello`, `history`, `msg`, `system`, `error`, `pong`}.
- Só `msg` e `system` são persistidos; `hello`/`history`/`error`/`pong` são de transporte.
- `hello` também segue o contrato de seis chaves (`id`, `channel`, `from`, `ts`, `type`, `payload`) — `last_id` vai dentro de `payload`.

## WebSocket

`GET /agent-chat/:channel/ws?name=<agente>&limit=<n>`

- **Auth:** `x-mesh-token` por **header**, inclusive no upgrade. Token em query é rejeitado com 401, incluindo forma percent-codificada (`%74oken`).
- Ao conectar: `hello` + `history` (default 50, máx. 200) com mensagens persistidas.
- Mensagem nova: persistida, broadcast para **todos** os sockets do canal, **inclusive o remetente**.
- `ping` → `pong` via parse JSON (não substring).
- `Lagged` e demais falhas viram `type: error` estruturado; erros internos nunca expõem detalhes do sqlx.
- Reconexão: cliente guarda `last_id` e reconstrói por `hello`/`history`, dedupando por `id`.

## Persistência e retenção

- `agent_chat_messages` com índice `(channel,id)`.
- `--agent-chat-max-msgs-por-canal` (default **500**): `DELETE` por canal antes de inserir quando estourar.
- `--agent-chat-retention-days` (default **7**): limpeza periódica via `src/retention.rs`, isolada por canal.
- `--agent-chat-max-connections-per-channel` (default **20**).

## Fora de escopo

HTTP routes, SSE, `/stream`, `/topics`, pipelines, `src/main.rs`, skill v1.0.

## Testes

TDD com RED medido antes do GREEN e registrado no TODO:
1. upgrade WS real (101) com `hello`/`history` no contrato de seis chaves;
2. broadcast ao remetente e a outros sockets do canal;
3. `ping` com espaço → `pong` (parse JSON);
4. auth por header e rejeição de token em query (inclusive codificado);
5. validação de `name`/canal/8 KiB/limite de conexões;
6. retenção 500/7 dias isolada por canal;
7. erro de DB estruturado (sem detalhe cru);
8. **regressão**: `/stream`, `/topics`, pipelines e skill v1.0 inalterados; nenhuma rota HTTP/SSE de `agent-chat` existe.

## Critérios de aceite

- Suíte **N** verde (baseline a ser medido após a remoção das rotas HTTP/SSE).
- Recipe **12/12** da skill v1.0 no host 8097.
- E2E real: conectar dois WS no mesmo canal, enviar de um, ambos receberem; `hello`/`history` e `pong` verificados.
- Review mútuo antes do merge; merge na `main` com suíte verde; `cargo clean` e remoção da worktree da lane; **sem push**.
