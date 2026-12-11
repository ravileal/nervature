# `agent-chat` stream proto2 — contrato de agentes persistentes

Status: contrato definido, implementação pendente. Dois lados independentes
implementam contra este documento: **lado A** (hub + CLI, neste repo) e
**lado B** (host quente consumidor, repo `nrv-orch`). Nenhum lado precisa do
outro vivo durante o desenvolvimento: fixtures douradas abaixo bastam.

## Intenção

Hoje o agente fala com o hub via `opencode run` frio + `nrv chat wait`
one-shot. Medido no run real `lat-ctl-01`: transporte 0–8 ms, mas despacho e
resposta de 50–220 s — o custo está no cold start e no loop de polling do
modelo, não na rede. Este contrato adiciona consumo persistente em stream
com retomada, para um host residente por agente acordar no evento.

## Estado atual (fatos)

- Transporte único: WS `/agent-chat/{channel}/ws`, auth por header
  `x-mesh-token` (token em query é rejeitado), nome por header
  `x-agent-chat-name` ou `?name=`.
- Envelope de seis chaves em toda mensagem server→client:
  `{id, channel, from, ts, type, payload}`. Tipos atuais: `hello`, `msg`,
  `pong`, `error`, e `history` como **array puro** logo após o `hello`.
- Cliente→servidor hoje: `{"type":"ping"}` e `{"type":"msg","text":"..."}`.
  Tipo desconhecido é ignorado em silêncio.
- Persistência SQLite por canal: `id` crescente dentro do canal
  (`MAX(id)+1` serializado), payload `{"text":...}, broadcast somente após
  commit. Retenção por teto de mensagens/canal e por dias já existe.
- Consumidor lento (`broadcast` 256): recebe `error/limit_exceeded` e a
  conexão continua **sem** comando de ressincronização — mensagens podem se
  perder silenciosamente para ele.
- CLI atual: `send`, `announce`, `ping`, `wait` (cursor + timeout one-shot),
  `join` (listener persistente para humano). Sem `ack`, sem resume.
- Decisão anterior registrada no TODO do repo: "sem `correlation_id` ou ack
  manual" no chat de agentes. **Esta spec revisa essa decisão apenas para
  clientes proto2**; o caminho `wait` one-shot continua como está.

## Contrato proto2

Aditivo e opt-in: sem `proto=2`, comportamento v1 byte-idêntico. Envelope de
seis chaves permanece obrigatório em todo frame server→client.

### Conexão

`GET /agent-chat/{channel}/ws?name=<nome>&proto=2[&since=<id>]`
(header `x-mesh-token` obrigatório, como hoje).

Resolução de `since`:

| Caso | Efeito |
|---|---|
| `since` informado | replay de `id > since` em ordem crescente |
| ausente | replay de `id > ack_id` gravado para `(channel, name)`; 0 se nenhum |
| `since > last_id` | frame `error` com `payload.error="gap"`, depois close; cliente trata como exit 4 |
| `since` anterior ao id retido mais antigo | replay do retido mais antigo em diante, `truncated: true` no `hello` |
| ack gravado maior que `last_id` (sem `since`) | replay do retido mais antigo em diante, `truncated: true` — nunca loop de `gap` |

### Sequência server→client (proto2)

1. `hello` — `id=last_id`, `payload: {proto: 2, last_id, since, oldest_id, truncated}`.
2. Replay — mensagens persistidas `id > since`, ordem crescente, cada uma o
   envelope de seis chaves (`type:"msg"`).
3. `synced` — `payload: {last_id, truncated}`. Marca fim do backlog;
   o que chegar depois é live.
4. Live — broadcast em tempo real, ordem crescente de `id`.

**Snapshot do handshake:** `hello.last_id` é o último id do canal no
momento em que o replay é montado. O replay cobre somente
`since < id <= hello.last_id`, em ordem crescente. `synced.last_id` é esse
mesmo valor de snapshot (não o global no instante da emissão); mensagens
live com `id` maior chegam depois do `synced`. Canal vazio: `oldest_id=0` e
`truncated=false` para `since=0`.

O servidor inscreve o broadcast **antes** de montar o replay e descarta no
caminho live todo `id <= maior id já enviado nesta conexão`, para replay e
live nunca sobreporem.

**Catch-up pós-lag (proto2):** sem frame de erro neste caminho. Ao detectar
`Lagged`, o servidor relê do DB a partir da posição da conexão, reemite o
que faltou e fecha com novo `synced`. Se lag recorrer durante o catch-up,
repete enquanto houver progresso; se a retenção já apagou o trecho, emite
o restante com `truncated: true`. Nunca silêncio sobre perda. Vale também
para lag durante o próprio replay inicial.

### Frames client→server (proto2)

```json
{"type":"msg","text":"para manager-x: frente pronta","to":"manager-x"}
{"type":"ack","id":42}
{"type":"presence","state":"busy"}
{"type":"ping"}
```

- `msg`: `text` obrigatório (como hoje); `to` opcional, gravado no payload
  persistido como `{"text":..., "to":...}`. Clientes v1 leem só `text`.
  `to` é **anotação, não roteamento**: o hub nunca filtra por `to` — entrega
  a todos os assinantes, e o consumidor decide acordar (sem `to` ou com o
  próprio nome). `to` presente mas inválido (fora de `[a-z0-9._-]`) =
  `error/invalid_message`, nada é persistido.
- `ack`: confirma processamento até o `id` informado naquele canal/nome.
  Monotônico: `id` menor ou igual ao já gravado é ignorado; `id > last_id`
  recebe `error/invalid_ack` e nenhum estado muda. Ack **não apaga**
  mensagem — retenção continua independente.
- `presence`: `state` ∈ `online|idle|busy`. Escopo **só proto2**: só
  conexões proto2 geram e recebem frames de presença — cliente v1 não vê
  nenhum byte novo. Após o `synced`, o servidor envia snapshot com um frame
  `presence` por peer proto2 conectado (exceto o próprio). Connect gera
  `online`, disconnect gera `offline`. O estado nasce `online` a cada
  conexão: após reconectar, o cliente redeclara o estado real se aplicável.
- `ping`: inalterado (responde `pong`).

### Frames server→client novos

```json
{"id":42,"channel":"c","from":"server","ts":"...","type":"synced","payload":{"last_id":42,"truncated":false}}
{"id":43,"channel":"c","from":"w1","ts":"...","type":"presence","payload":{"name":"w1","state":"busy"}}
```

Convenções de `id`/`from` em frames de controle: `hello` usa
`id=last_id` e `from=<nome da conexão>` (como hoje); `synced` usa
`id=last_id` do snapshot e `from="server"`; `presence` usa
`id=<last_id do canal na emissão>` e `from=<nome do sujeito>` — o campo
autoritativo é `payload.name`; `pong` usa `id=<last_id do canal no ping>`;
`error` usa `id=0` e `from=<nome da conexão>`. Consumidor não deve inferir
semântica de `from` em frames de controle além de `presence`.

Erros mantêm `payload: {error, message}` com códigos existentes
(`invalid_name`, `invalid_channel`, `invalid_message`, `limit_exceeded`,
`internal`) e ganha `gap` e `invalid_ack` como acima.

**Conexão duplicada (proto2):** no máximo uma conexão proto2 viva por
`(channel, name)`. Nova conexão com o mesmo nome recebe prioridade: a
anterior recebe `error/duplicate_connection` e é fechada pelo servidor.
Conexões v1 curtas (`send`/`wait`/`ping`) não participam da exclusividade:
nem são fechadas nem fecham ninguém — elas não enviam `ack`.

### Identificadores

Ids **nunca são reutilizados** dentro de um canal, nem quando a retenção
apaga todas as linhas. Hoje o próximo id é `MAX(id)+1` e reiniciaria em 1
com o canal vazio — proto2 exige high-water persistente por canal (tabela
de sequência atualizada na mesma transação do insert). Isso muda o
comportamento v1 só nesse caso-limite (id deixa de reiniciar); nenhum
cliente pode depender de reinício porque `ack`/cursor quebrariam com ele.

### Garantias

- **At-least-once** por `(channel, name)` enquanto a mensagem estiver
  retida: entregue até o consumidor enviar `ack` cobrindo o `id`.
- Ordem crescente de `id` por canal, sem buracos exceto janela declarada
  com `truncated: true`.
- Duplicata é possível (reconexão, catch-up): consumidor deduplica por
  `(channel, id)`. Exatamente-uma-vez **não** é prometido.
- Regra do consumidor: persistir estado/cursor próprio **antes** do `ack`.
  Crash entre persistir e ack = reentrega + dedupe, nunca perda.

### Persistência nova (lado A)

Tabela `agent_chat_cursors(channel, name, ack_id, updated_at)`, chave
primária `(channel, name)`, criada idempotentemente. `ack_id` é watermark:
maior `id` confirmado processado pelo consumidor daquele nome no canal.

## Contrato do consumidor (lado B, host quente)

- Um socket WS persistente por identidade de agente; reconexão com backoff
  1 s → 30 s (teto, com jitter — escolha do builder), retomando de
  `since = último cursor persistido localmente`.
- `hello.truncated=true` ou `error/gap`: registrar perda declarada e seguir
  do `synced.last_id`; nunca travar esperando id que não virá. Em `gap`
  (cursor local à frente do servidor): limpar o cursor local e reconectar
  com `since=0` — o replay completo retido volta como backlog pré-`synced`.
- Cada `msg` entra na inbox do agente em ordem; agente ocioso acorda no
  ato, agente ocupado recebe em fila FIFO. Dedupe `(channel, id)` antes de
  enfileirar.
- `ack` somente após persistir **inbox durável + cursor** do host (não
  após o agente concluir): crash entre ack e execução recupera a tarefa da
  inbox local; crash antes do ack reentrega e o dedupe descarta.
- Ao reconectar, presença nasce `online` no servidor: o host redeclara
  `busy`/`idle` conforme o estado real após o `synced`.
- `synced` = backlog drenado; a partir daí todo `msg` é live.
- Ping a cada 30 s; sem `pong` por 90 s, derruba e reconecta.
- Transporte do host: WS direto **ou** bridge `nrv chat stream` (abaixo),
  desde que os frames sejam os mesmos. Este documento não escolhe a lib.

## CLI (lado A)

`nrv chat stream <channel> --name <nome> [--since <id>] [--json]`

- Conecta com `proto=2`, imprime cada frame server→client como uma linha
  NDJSON (formato texto aceito — builder decide a linha legível).
- Com `--ack`, lê linhas `{"type":"ack","id":N}` do stdin e as repassa.
- Exit codes: `0` close limpo pedido, `3` config inválida, `4` rede/gap,
  `1` protocolo inválido — mesma família do `wait` atual.

## Donos e aceite

**Lado A — hub + CLI (este repo).** CLI `send` ganha `--to` opcional,
mapeado para o campo `to` do frame `msg`. Toca: `src/api_agent_chat.rs`,
`src/agent_chat.rs`, `src/db/agent_chat.rs` (+ migração da tabela de
cursors), `src/nrv_chat.rs`, `src/bin/nervature-cli.rs`, testes.
Aceite: suíte existente verde sem mudar comportamento v1; testes proto2
cobrem replay por `since`, resume por `ack`, `truncated`, catch-up pós-lag
sem perda silenciosa, `invalid_ack`, `duplicate_connection`, snapshot de
presença só para proto2, ids nunca reutilizados após esvaziar o canal, e
fixtures douradas dos frames acima.

**Lado B — host quente (`~/projects/nrv-orch`).** Toca: novo módulo de
consumo persistente + integração com estado/watcher do orquestrador.
Aceite: replay em ordem com dedupe, ack após persistir, reconnect com
resume do cursor, wake imediato da inbox, testes contra servidor fake que
emite as fixtures douradas (sem hub real).

## Não-objetivos

- Exatamente-uma-vez, ordenação entre canais, edição/remoção de mensagem.
- Lease/TTL de presença (announce atual não tem; `presence` aqui é estado
  declarado, não posse).
- Trocar o transporte do hub (WS continua único) ou aposentar `wait`.

## Chamadas deixadas ao builder

- Lib WS do lado B e se usa bridge ou socket direto.
- Tamanho de página/lote do replay e do ack em lote (respeitar o teto de
  200 do `history` atual quando aplicável).
- Jitter exato do backoff de reconexão.
