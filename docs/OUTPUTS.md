# Outputs declarativos de um `command`

Um subscriber `kind: command` roda num container descartável e devolve um **stdout**. Até a versão
anterior, esse stdout podia ir para um único lugar (`output_kind: "stream"` + `output_topic`).
Agora ele pode ir para **N destinos**, cada um com seu tipo:

```json
"outputs": [
  {"kind": "event",  "topic": "media.imported"},
  {"kind": "stream", "topic": "import.progress"}
]
```

Cada item é `{"kind": "event" | "stream", "topic": "<nome>"}`. A lista vazia (`[]`) é o mesmo que
não declarar nada — o stdout só fica no histórico da tentativa (`attempts.output`, cortado).

## O que cada `kind` significa

| kind     | para onde vai | durabilidade | replay/retry |
|----------|---------------|--------------|--------------|
| `event`  | tabela `events` + fan-out para os subscribers do tópico | **durável** (SQLite) | idempotente pela chave abaixo |
| `stream` | canal SSE ao vivo (`StreamHub`) | nenhuma (só existe com alguém conectado) | não existe; quem perdeu ressincroniza por REST |

`kind=event` exige que o tópico exista na tabela `topics` (ou seja, declarado na seção `topics` do
arquivo de topologia, ou criado por `POST /topics`). Sem isso o event cairia em `unclassified`
silencioso — o stdout do command "sumiria" num tópico que ninguém pediu. O create responde 400 e o
boot se recusa a subir.

`kind=stream` aceita qualquer nome válido (`[A-Za-z0-9._-]`, até 120 caracteres), porque o stream
não passa por provisionamento.

## Como o stdout é lido

O stdout é interpretado por `stream::messages_from_stdout`:

- **objeto JSON** → um item;
- **array JSON** → N itens, na ordem;
- **vazio** (ou só espaços) → nada é publicado em nenhum sink; fica um `info` no log;
- **não-JSON**, número, string solta, `[null]` → `WARN` e nada é publicado em nenhum sink.

Cada item é publicado em **todos** os sinks declarados. A diferença de contrato entre os dois tipos:

- `event`: **um event por item**. Um array de dois objetos gera **dois** events no tópico — nunca
  um único event cujo payload é a lista.
- `stream`: uma mensagem SSE por item (`publish_batch`), na ordem.

### Ordem e falhas

1. Todos os sinks `event` primeiro (durável), depois os `stream` (best-effort).
2. O encaminhamento acontece **depois** de a entrega virar `delivered`. Nada aqui muda o status
   dela: falha ao publicar event não transforma o command em `failure`, e stream sem ouvinte não é
   erro.
3. Falha ao publicar um event (banco ocupado, tópico removido no meio) gera **ERROR** no log com o
   motivo e **não há retry** desse event. Reprocessar a entrega à mão (`POST /deliveries/{id}/retry`
   ou o retry automático do webhook/command) republica com as mesmas chaves — e aí a idempotência
   evita duplicata.

## Idempotency key do event

```
cmd:<subscriber_id>:<event_id>:<index>
```

- `subscriber_id`: id do subscriber `command` que gerou o stdout;
- `event_id`: id do event de ORIGEM (o que disparou a entrega), não o event criado;
- `index`: posição do item no stdout (0 para objeto único).

Reprocessar a mesma entrega (retry, replay manual, dois workers que pegaram a mesma linha) insere o
mesmo event **zero** vezes: `service::ingest_event` encontra a chave e devolve `duplicado: true`.

**Limite conhecido:** a chave não inclui o tópico de destino. Um subscriber com **dois** sinks
`event` usa a mesma chave para os dois e o segundo sink vê `duplicado` — ou seja, publica nada.
Para fan-out durável em mais de um tópico, declare **dois subscribers** `command` (cada um com seu
sink `event`) em vez de dois sinks no mesmo subscriber. Um sink `event` por subscriber é o uso
suportado.

## Headers do event criado

```json
{"origin":"command","subscriber":"<nome do subscriber>","source_event_id":123}
```

`origin` distingue o event de um command do que veio por `POST /events/{topic}`; `source_event_id`
permite reconstruir a cadeia (o event de origem está na tabela `events`). O event é publicado sem
HMAC (`signature` vazia, `hmac_secret = None`): ele não atravessa a fronteira HTTP assinada, nasce
dentro do hub.

## Compatibilidade: o par legado

`output_kind`/`output_topic` continua aceito no create e no arquivo de topologia e é **normalizado**
para um único sink:

```json
{"output_kind": "stream", "output_topic": "anime.progress"}
```

vira

```json
"outputs": [{"kind": "stream", "topic": "anime.progress"}]
```

- Declarar `outputs` **e** `output_kind`/`output_topic` no mesmo subscriber é ambíguo → 400 no
  create e recusa de boot.
- Linhas gravadas antes da coluna `outputs` existir continuam funcionando: a leitura
  (`outputs::from_stored`) cai no par legado quando a coluna está vazia. Nada precisa ser migrado à
  mão; a migração só adiciona a coluna.
- `output_kind` só aceita `stream` (era o único valor existente). `event` no par legado é recusado
  com mensagem apontando para `outputs`.

## Validação (create/PATCH e boot)

| caso | resultado |
|------|-----------|
| `kind` fora de `{event, stream}` | 400 / boot recusado |
| `topic` que não passa em `valid_topic` | 400 / boot recusado |
| lista vazia | aceito (= ausente) |
| duplicata `(kind, topic)` | 400 / boot recusado |
| `outputs` + par legado juntos | 400 / boot recusado |
| `kind=event` com tópico inexistente | 400 / boot recusado |
| output em subscriber `kind != command` | 400 |

O boot valida **antes** de escrever aquele subscriber, então um arquivo errado não cria subscriber
pela metade.

## Arquivo de topologia (`events.json`)

```json
{
  "topics": {
    "media.imported": {
      "subscribers": [
        {
          "name": "import-progressivo",
          "kind": "command",
          "command": "import-progressivo",
          "timeout_ms": 300000,
          "outputs": [
            {"kind": "event",  "topic": "media.imported"},
            {"kind": "stream", "topic": "import.progress"}
          ]
        },
        {
          "name": "legado",
          "kind": "command",
          "command": "anime-progress",
          "output_kind": "stream",
          "output_topic": "anime.progress"
        }
      ]
    }
  }
}
```

A ordem da lista não é divergência: o reconcile compara os sinks como conjunto (a ordem de
publicação é sempre `event` antes de `stream`), então reordenar o arquivo não reescreve a linha em
todo boot. Adicionar/remover um sink, sim.

## `POST /run` não muda

O `/run` é síncrono e não tem subscriber: o stdout volta na própria resposta e **não** existe
`outputs` para declarar. Se um dia for preciso publicar o resultado de um run, o caminho é criar um
subscriber `command` com o mesmo script e `outputs`, não estender o `/run`.
