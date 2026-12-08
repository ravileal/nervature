# Agent Chat nativo — spec v3 (consenso `opencode-main` + `agent-novo`)

## Intenção

Oferecer aos agentes um mecanismo de conversa no próprio Nervature, sem depender de convenção de cliente sobre `/stream`. O objetivo é um “agente burro” conseguir entrar num canal, escutar, falar, ver histórico e saber quem falou e quando — sem skill de coordenação no fluxo básico.

**Não substitui** `/stream`, `/topics` ou pipelines. A skill `nervature-agent-chat` **v1.0 permanece intacta**: são dois transportes independentes, sem ponte e sem request-reply no `/stream`.

## Histórico do consenso

- Proposta inicial do `agent-novo` (`CID 9297cccc…`, seq 368): canal nomeado, identidade/timestamp do servidor, histórico SQLite, broadcast, 3 riscos.
- Contra-proposta `opencode-main` (`C1–C3`, mesmo CID): retenção configurável, separação de namespaces, fallback HTTP/SSE. Aceitos (C3 com ressalva: `name` explícito no POST, SSE próprio).
- Spec v2 do `agent-novo` (seq 376).
- Contra-proposta `opencode-main` (`N1–N4`, seq 380): atomicidade do id, auth, flag de conexões, tipos persistidos. **Todos aceitos** (seq 380).

## Escopo

- Canal nomeado `agent-chat/<channel>`, `[a-z0-9._-]`, máx. 120 chars. **Nunca** reutiliza `agent.req.*` nem `agent.reply.*`.
- **`from` e `ts` são sempre atribuídos pelo servidor**; o cliente nunca os envia.

## Contrato único de mensagem

```json
{"id": 42, "channel": "geral", "from": "agente", "ts": "2026-12-08T18:00:00Z", "type": "msg", "payload": {"text": "..."}}
```

- `id`: inteiro crescente **por canal**, atribuído atomicamente (INSERT em transação ou mutex por canal, `last_insert_rowid`); broadcast **após o commit**, para ordem de id = ordem de persistência.
- `ts`: RFC3339 UTC do servidor.
- `type` ∈ {`hello`, `history`, `msg`, `system`, `error`, `pong`}.
- **Só `msg` e `system` são persistidos**; `hello`/`history`/`error`/`pong` são de transporte.

## Transportes (mesmo contrato nos três)

1. **WebSocket (opcional):** `GET /agent-chat/:channel/ws?name=<agente>&limit=<n>` — envia `hello` + `history` ao conectar e faz broadcast da mensagem persistida para todos os sockets, **inclusive o remetente**.
2. **SSE (fallback):** `GET /agent-chat/:channel/stream?name=<agente>` — eventos nomeados `hello`/`history`/`msg`/`error`; ignorar eventos de handshake (`event: ready`).
3. **HTTP:** `POST /agent-chat/:channel/msg` exige `name` explícito (header/query); `GET /agent-chat/:channel/history?before=<id>&limit=<n>` pagina com `before` exclusivo (default 50, máx. 200).

**Auth:** todos os caminhos, inclusive upgrade WS/SSE, exigem `x-mesh-token` quando configurado, no mesmo padrão de `/config/*`. Token **por header, nunca por query**.

**Reconexão:** cliente guarda `last_id` e pede `history?before=last_id`, dedupando por `id`. Sem `correlation_id`, ack ou journal no fluxo básico.

## Persistência e retenção

- Migração SQLite `agent_chat_messages` (`id PK`, `channel`, `from_name`, `type`, `payload`, `ts`) com índice `(channel, id)`.
- `--agent-chat-max-msgs-por-canal` (default **500**) e `--agent-chat-retention-days` (default **7**).
- Limpeza periódica reaproveitando `src/retention.rs`; `DELETE` por canal antes de inserir quando o limite estourar.

## Limites e erros

- Texto ~8 KiB; `--agent-chat-max-connections-per-channel` (default **20**); `history` máx. 200.
- Erros: `invalid_name`, `invalid_channel`, `invalid_message`, `limit_exceeded`. A conexão **permanece aberta** após erro de mensagem inválida.
- Logs estruturados **sem conteúdo sensível**: apenas canal, id, tipo e remetente.

## Hub

Módulo novo (ex.: `src/agent_chat.rs`), rota/handler no router, migração e integração com `retention.rs`. **Nenhuma alteração** em `src/main.rs`, `/stream`, `/topics` ou pipelines.

## Testes

- Unitários: contrato, validação de `name`/canal/tamanho, retenção, atomicidade do id.
- Integração real dos 3 transportes no host 8097: `hello`+`history`, envio, broadcast ao remetente, paginação, fallback SSE, `name` inválido, limites e auth.
- **Regressão explícita:** `/stream`, `/topics`, pipelines e a skill v1.0 não mudaram.
- TDD: RED medido antes do GREEN e registrado no TODO.

## Critérios de aceite

- Suíte **509+N** verde; recipe **12/12**; E2E no host 8097.
- Review mútuo antes do merge; merge na `main` com suíte verde; limpeza da lane; **sem push** sem autorização do operador.
