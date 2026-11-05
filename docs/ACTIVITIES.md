# Atividades agendadas

Uma **atividade** publica um evento num tópico nos horários que ela mesma define. É o
agendador nativo do hub: nada de cron externo, nada de cliente chamando `/events` na mão.

O ponto importante é o que a atividade **não** faz. Ela só responde *quando* publicar e
*onde*. A entrega continua sendo a de sempre — o evento gerado pelo agendador entra na
mesma função que o `POST /events/{topic}` usa, cria as deliveries `pending`, e o
dispatcher/webhook/`command`/retry faz o resto. Não existe caminho paralelo de entrega, e
por isso assinatura, `X-Event-Hub-Event`, retry e backoff funcionam igual para evento
agendado e evento recebido por HTTP.

- Estado no SQLite: reiniciar o hub não perde agendamento nem histórico.
- Todo horário é **UTC**. Não há timezone por atividade; converta na hora de declarar.
- A atividade é dona do dia/hora; o tópico é dono do destino.

## Como funciona

O agendador roda um tick a cada **1 segundo**:

1. busca as atividades `active` com `next_run_at <= agora` (máximo **20 por tick**, os
   slots mais antigos primeiro);
2. **reivindica** o slot com um `UPDATE` condicional que só vence quem ainda vê o mesmo
   `next_run_at` — dois ticks (ou dois processos) nunca publicam o mesmo slot;
3. grava uma linha em `activity_runs` com `status = running` e `scheduled_for` = o slot
   reivindicado. `UNIQUE (activity_id, scheduled_for)` é a idempotência do slot;
4. publica o evento sem HTTP, com a idempotência `activity:<slug>:<scheduled_for>`;
5. fecha o run como `published` (com o `event_id`) ou `error` (com o motivo em `detail`),
   incrementa `runs_count` e `last_run_at` no sucesso, e recalcula `next_run_at`.

Um erro de execução **não trava a atividade**: o `next_run_at` avança do mesmo jeito e o
próximo slot acontece normalmente. Tópico inexistente no momento do disparo vira run com
`status = error` e `detail = "topic_not_found"`, e o slot seguinte continua agendado.

Quando o próximo slot não existe mais — teto de `max_runs` atingido ou janela `ends_at`
ultrapassada — a atividade vira `status = finished` e `next_run_at` fica `NULL`.

## Custo de um tick (medido)

O tick é o **piso** da cadência, e o piso é o próprio tick: `TICK` é **1 s**
(`src/scheduler.rs`) e `MIN_INTERVAL_SECONDS` é lido dele (`src/schedule.rs`), então os dois
não podem divergir. `interval_minutes` continua sendo a forma grossa (>= 1 minuto) e
`interval_seconds` a fina (`1..=31536000`), mutuamente exclusivas no mesmo `schedule`.
**Medido** no hub local com `interval_seconds: 1`: 25 slots em **1,003 s de média** (mínimo
1,001 s, máximo 1,020 s), todos `published`. Com `interval_seconds: 15` a cadência é 15,0 s
(desvio <= 8 ms), porque 15 s é múltiplo do tick. Um passo que não seja múltiplo do tick cai no
primeiro tick seguinte, então a cadência efetiva é o passo mais até um tick de folga. Não há
sobreposição: o slot é reivindicado antes de executar. Abaixo de 1 s o intervalo é recusado no
`validate` (`invalid_interval_seconds`), em vez de prometer uma cadência que a varredura não
cumpre.

O tick em si custa pouco: com `TICK` = 1 s o hub do sandbox, ocioso, gastou **187 ms de CPU em
60 s** (0,31% de um núcleo) — o que pesa é o que cada slot dispara, na tabela abaixo.

Custo medido num hub descartável (imagem do hub + imagem do executor, na rede do sandbox,
rodando um `command` real — o sampler de progresso do anime):

| Passo | Tempo |
| --- | --- |
| spawn de container no-op, primeiro (frio) | 974 ms |
| spawn de container no-op, seguintes (quente) | 330–357 ms |
| script inteiro com o gate fechado (sem consumidor) | 356–375 ms |
| RPC do Transmission (handshake 409 + `torrent-get`) | 8 ms + 6 ms |
| script inteiro com o gate aberto | 394–453 ms |
| um `POST /events/{topic}` (inclui o `curl` do cliente) | 586–677 ms |
| 50 publicações em sequência | 798 ms de parede, 15 ms por evento |

O custo dominante de um tick é o **spawn do container**, não a publicação: 50 eventos
custaram 1,5 ms de CPU do hub cada. Por isso baixar a cadência multiplica spawns — a 1 min
é um spawn por minuto; a 1 s seriam sessenta (≈20 s de container por minuto, a 330–357 ms
cada — derivação destes números, não medido a 1 s).

## O JSON de uma atividade

Resposta de `GET /activities/{id_or_slug}`:

```json
{
  "id": 7,
  "slug": "anime-episode-scan",
  "name": "Anime episode scan",
  "description": "publica a busca de episódios novos",
  "action": "publish_event",
  "topic": "anime.scan",
  "payload": {"scope": "all"},
  "headers": {"x-source": "scheduler"},
  "schedule": {"kind": "interval", "interval_minutes": 30},
  "tags": ["anime", "scan"],
  "pauses": [
    {"starts_at": "2026-11-02T02:00:00Z", "ends_at": "2026-11-02T06:00:00Z", "reason": "manutenção"}
  ],
  "starts_at": "2026-10-31T00:00:00Z",
  "ends_at": null,
  "max_runs": 100,
  "runs_count": 3,
  "status": "active",
  "next_run_at": "2026-10-31T12:30:00.000000Z",
  "last_run_at": "2026-10-31T12:00:00.000000Z",
  "created_at": "2026-10-30T18:00:00.000000Z",
  "updated_at": "2026-10-31T12:00:00.000000Z"
}
```

| Campo | Tipo | Semântica |
| --- | --- | --- |
| `id` | inteiro | identidade no banco; `{id_or_slug}` aceita id ou slug |
| `slug` | string | `^[a-z0-9][a-z0-9-]{0,63}$`, único |
| `name` | string | nome legível; base do slug quando ele não é enviado |
| `description` | string \| null | texto livre (entra na busca `q`) |
| `action` | string | hoje só `publish_event`; o campo existe para ações futuras |
| `topic` | string | tópico de destino do evento publicado |
| `payload` | JSON | corpo do evento (objeto, array ou valor) |
| `headers` | objeto \| null | objeto de strings; mesmo campo de headers de um evento |
| `schedule` | objeto | `kind` + os campos daquele tipo (abaixo) |
| `tags` | lista de strings | normalizadas: trim, lowercase, sem vazios, sem duplicatas |
| `pauses` | lista | períodos `[starts_at, ends_at)` em que não dispara |
| `starts_at` | string \| null | início da janela de validade |
| `ends_at` | string \| null | fim da janela; passou dele, não dispara mais |
| `max_runs` | inteiro \| null | teto de execuções |
| `runs_count` | inteiro | disparos bem-sucedidos até agora (só leitura) |
| `status` | string | `active`, `paused` ou `finished` |
| `next_run_at` | string \| null | próximo slot calculado (só leitura) |
| `last_run_at` | string \| null | último disparo bem-sucedido (só leitura) |
| `created_at` | string | criação |
| `updated_at` | string | última alteração |

Datas são RFC3339 em UTC; as gravadas pelo hub levam microssegundos
(`2026-10-31T12:30:00.000000Z`). O que você envia (`once_at`, `starts_at`, `ends_at`,
`pauses`) é aceito em RFC3339 com `Z` ou offset.

### O objeto `schedule`

| Campo | Tipo | Usado por |
| --- | --- | --- |
| `kind` | string | todos: `interval`, `once`, `daily`, `weekly`, `monthly` |
| `interval_minutes` | inteiro >= 1 | `interval` (passo em minutos) |
| `interval_seconds` | inteiro >= 1 | `interval` (passo em segundos; exclusivo com `interval_minutes`) |
| `at_time` | string `HH:MM` | `daily`, `weekly`, `monthly` |
| `weekday` | inteiro 0..6 | `weekly` (0 = segunda … 6 = domingo) |
| `day_of_month` | inteiro 1..31 | `monthly` |
| `once_at` | string RFC3339 | `once` |

Campo que não pertence ao `kind` **não é ignorado**: a requisição volta `400` com
`unsupported_schedule_field`. Isso evita a atividade que parece semanal e dispara diário
porque o campo certo estava com o nome errado.

## Requisição (create e PATCH)

O corpo de `POST /activities` e de `PATCH /activities/{id_or_slug}` usa o mesmo formato,
**menos** os campos derivados: `id`, `runs_count`, `next_run_at`, `last_run_at`,
`created_at`, `updated_at` não são aceitos.

```bash
curl -s -X POST localhost:8095/activities \
  -H 'content-type: application/json' \
  -d '{
    "name": "Anime episode scan",
    "description": "dispara a busca de episódios novos",
    "topic": "anime.scan",
    "payload": {"scope": "all"},
    "headers": {"x-source": "scheduler"},
    "schedule": {"kind": "interval", "interval_minutes": 30},
    "tags": ["anime", "scan"],
    "starts_at": "2026-11-01T00:00:00Z",
    "max_runs": 100
  }'
```

`PATCH` é **parcial**: campo ausente não é tocado, `null` limpa um campo anulável
(`description`, `headers`, `starts_at`, `ends_at`, `max_runs`), e `tags`/`pauses` quando
presentes **substituem o conjunto inteiro** — para esvaziar, mande `[]`.

```bash
# só muda a cadência; nome, payload, tags e janela ficam como estão
curl -s -X PATCH localhost:8095/activities/anime-episode-scan \
  -H 'content-type: application/json' \
  -d '{"schedule": {"kind": "interval", "interval_minutes": 15}}'

# limpa o teto de execuções
curl -s -X PATCH localhost:8095/activities/7 \
  -H 'content-type: application/json' \
  -d '{"max_runs": null}'
```

`slug`: se você manda, vale o que mandou (e `409 slug_taken` se já existir). Se não manda,
ele é derivado de `name` — lowercase, cada trecho não-alfanumérico vira `-`, hífens
colapsados, pontas aparadas — e em colisão ganha `-2`, `-3`, … até caber em 64
caracteres. `"Anime episode scan"` vira `anime-episode-scan`; o segundo com o mesmo nome
vira `anime-episode-scan-2`.

## Rotas

| Método | Rota | O que faz |
| --- | --- | --- |
| `POST` | `/activities` | cria; `201` com a atividade, `400` validação, `404 topic_not_found`, `409 slug_taken` |
| `GET` | `/activities` | lista com filtros `tag` (repetível, AND), `q` (busca em `name` + `description`), `status`, `limit` (padrão 50, máx 200) e `offset`; resposta `{"activities":[…],"total":N}` |
| `GET` | `/activities/{id_or_slug}` | uma atividade; `404 activity_not_found` |
| `PATCH` | `/activities/{id_or_slug}` | atualização parcial; `200` com a atividade e `next_run_at` recalculado |
| `DELETE` | `/activities/{id_or_slug}` | `204`; apaga tags, pausas e runs em cascata |
| `GET` | `/activities/{id_or_slug}/runs` | histórico paginado (`limit` padrão 50, máx 200; `offset`), `started_at` DESC; `{"runs":[…],"total":N}` |
| `POST` | `/activities/{id_or_slug}/run` | publica agora; `202` com `{"run":{…},"event_id":N,"deliveries_created":N}` |
| `POST` | `/activities/{id_or_slug}/pause` | `status = paused`, `next_run_at = NULL` |
| `POST` | `/activities/{id_or_slug}/resume` | volta para `active` e recalcula `next_run_at`; `400 activity_finished` se já terminou |

Filtros na lista, exemplo:

```bash
curl -s 'localhost:8095/activities?tag=anime&tag=scan&status=active&q=episódio&limit=20'
```

`tag` repetido é **AND**: só volta a atividade que tem todas as tags pedidas. `q` é um
`LIKE` sobre nome e descrição. `total` é a contagem com os mesmos filtros, não o tamanho da
página.

## Tipos de horário

Todos os tipos devolvem o próximo disparo **estritamente maior que agora**. Uma atividade
`paused` ou `finished` não tem próximo disparo, e `max_runs` já atingido também devolve
nada.

### `interval` — de N em N minutos (ou em N segundos)

`interval_minutes` entre `1` e `525600` (um ano), ou `interval_seconds` entre `15` e
`31536000` (também um ano) — um dos dois, nunca os dois (`conflicting_interval`). A base da
progressão é `last_run_at`;
sem ele, `starts_at`; sem os dois, `created_at`. O próximo slot é o primeiro múltiplo da
base que ainda está no futuro — não há recuperação dos slots perdidos durante um downtime,
apenas o próximo.

```json
{"kind": "interval", "interval_minutes": 30}
{"kind": "interval", "interval_seconds": 15}
```

| Situação | `next_run_at` |
| --- | --- |
| criada 12:00, `interval_minutes: 30`, sem `last_run_at` | `12:30` |
| última execução 12:10, `interval_minutes: 30`, tick às 12:20 | `12:40` |
| última execução 12:00:00, `interval_seconds: 15`, tick às 12:00:16 | `12:00:30` |

### `once` — uma vez

`once_at` é RFC3339 em UTC. A atividade executa **uma vez**. Se o horário já passou e
`runs_count` ainda é 0, ela dispara no próximo tick — não fica esperando o passado. Com
`runs_count > 0`, não há mais nada a fazer.

```json
{"kind": "once", "once_at": "2026-11-15T03:00:00Z"}
```

| Situação | `next_run_at` |
| --- | --- |
| `once_at` 2026-11-15T03:00Z, agora 2026-10-31T10:00Z | `2026-11-15T03:00Z` |
| `once_at` 2026-10-01T03:00Z, agora 2026-10-31T10:00Z, `runs_count: 0` | dispara às `10:00` (na hora) |
| a mesma, depois do disparo (`runs_count: 1`) | `null`, `status: finished` |

### `daily` — todo dia no mesmo horário

`at_time` é `HH:MM` em UTC (`00:00`–`23:59`). Se o horário de hoje já passou, o próximo é
amanhã; a virada de dia, mês e ano é automática.

```json
{"kind": "daily", "at_time": "03:00"}
```

| Situação | `next_run_at` |
| --- | --- |
| agora 2026-10-31T01:00Z | `2026-10-31T03:00Z` |
| agora 2026-10-31T04:00Z | `2026-11-01T03:00Z` |

### `weekly` — um dia da semana

`weekday` é `0` = segunda … `6` = domingo, com `at_time` no horário UTC. Se hoje é o dia
pedido e o horário ainda não chegou, o disparo é hoje; senão é a próxima ocorrência.

```json
{"kind": "weekly", "weekday": 0, "at_time": "09:00"}
```

| Situação | `next_run_at` |
| --- | --- |
| `weekday: 0` (segunda), agora sábado 2026-10-31T12:00Z | `2026-11-02T09:00Z` |
| `weekday: 5` (sábado), agora sábado 2026-10-31T08:00Z | `2026-10-31T09:00Z` (hoje) |
| `weekday: 5`, agora sábado 2026-10-31T09:00Z | `2026-11-07T09:00Z` (semana seguinte) |

### `monthly` — um dia do mês

`day_of_month` vai de `1` a `31` e é **clampado ao último dia do mês**: dia 31 em fevereiro
cai em 28 (ou 29 em ano bissexto), em abril cai em 30. O clamp não é permanente — no mês
seguinte o dia 31 volta a valer.

```json
{"kind": "monthly", "day_of_month": 31, "at_time": "03:00"}
```

| Situação | `next_run_at` |
| --- | --- |
| dia 15, agora 2026-10-31T10:00Z | `2026-11-15T03:00Z` |
| dia 31, agora 2026-02-10T10:00Z | `2026-02-28T03:00Z` (fevereiro de 2026 não é bissexto) |
| dia 31, agora 2026-04-20T10:00Z | `2026-04-30T03:00Z` (abril tem 30) |

## Janela, teto de execuções e pausas

Três filtros independentes se aplicam ao slot calculado, nesta ordem: janela, pausas,
teto.

**Janela** (`starts_at` / `ends_at`): um candidato antes de `starts_at` é empurrado para o
início da janela; um candidato depois de `ends_at` simplesmente não existe mais. Serve
para ligar a atividade numa data e desligá-la sozinha depois. `starts_at` precisa ser
menor que `ends_at` quando os dois estão presentes.

**Teto** (`max_runs`): número máximo de execuções bem-sucedidas. Ao atingir o teto a
atividade vira `finished` — estado terminal, `resume` não a reabre. Para voltar a rodar,
crie outra atividade (ou ajuste o teto antes de atingi-lo).

**Pausas** (`pauses`): lista de períodos `[starts_at, ends_at)` com `reason` opcional. É a
pausa *programada* — "não dispare entre 2h e 6h da manhã". Um candidato que cai dentro de
uma pausa é empurrado para o fim dela. Se a pausa cobrir o fim da janela, não há disparo.

Cada item de `pauses` é:

```json
{"starts_at": "2026-11-02T02:00:00Z", "ends_at": "2026-11-02T06:00:00Z", "reason": "manutenção"}
```

Não confunda pausa programada com `POST /activities/{id}/pause`: a pausa é um intervalo
recorrente previsto no calendário; o `pause` é o interruptor manual, que muda o `status` e
zera o `next_run_at` até um `resume`.

## Tags

`tags` servem para organizar e filtrar (`GET /activities?tag=anime`). São normalizadas na
escrita — `" Anime "` e `"anime"` viram a mesma tag `anime`, vazias e duplicatas caem — e
não têm efeito nenhum sobre o disparo. São o jeito de separar "as atividades de mídia" das
"de relatório" sem inventar convenção no nome.

## Histórico e disparo manual

`GET /activities/{id_or_slug}/runs` devolve os runs, mais recentes primeiro:

```json
{
  "runs": [
    {
      "id": 41,
      "activity_id": 7,
      "scheduled_for": "2026-10-31T12:30:00.000000Z",
      "started_at": "2026-10-31T12:30:01.120000Z",
      "finished_at": "2026-10-31T12:30:01.180000Z",
      "event_id": 903,
      "status": "published",
      "detail": null
    }
  ],
  "total": 1
}
```

`status` do run é `running`, `published` ou `error`. Em erro, `detail` traz a causa (por
exemplo `topic_not_found`) e `event_id` fica `null`. `scheduled_for` é o slot — não o
instante em que o tick rodou —, e é ele que entra na chave de idempotência do evento.

Disparar na mão, sem mexer no agendamento:

```bash
curl -s -X POST localhost:8095/activities/anime-episode-scan/run
# {"run":{…},"event_id":904,"deliveries_created":1}
```

`deliveries_created` é quantas entregas o evento gerou — zero significa que o tópico não
tem subscriber ativo, não que a publicação falhou.

## Declarando no `events.json`

O arquivo passado em `--config` ganhou a chave opcional `activities`, uma lista em que cada
item tem o formato de criação e **`slug` obrigatório** (é a identidade usada na
reconciliação). Sem a chave, nenhum agendamento é criado.

```json
{
  "topics": {
    "anime.scan": {
      "description": "dispara a busca de episódios novos",
      "subscribers": [
        {"name": "lancamentos", "kind": "webhook", "url": "http://releases-bot:8080/hook"}
      ]
    }
  },
  "activities": [
    {
      "slug": "anime-episode-scan",
      "name": "Anime episode scan",
      "description": "publica a busca de episódios novos",
      "topic": "anime.scan",
      "payload": {"scope": "all"},
      "headers": {"x-source": "scheduler"},
      "schedule": {"kind": "interval", "interval_minutes": 30},
      "tags": ["anime", "scan"]
    }
  ]
}
```

No boot o hub reconcilia:

- atividade que está no arquivo e não no banco é **criada**;
- atividade que existe nos dois e diverge é **atualizada** em `name`, `description`,
  `topic`, `payload`, `headers`, `schedule`, janela (`starts_at`/`ends_at`), `max_runs` e
  `tags`;
- `runs_count`, `next_run_at`, `last_run_at` e `status` **nunca** são tocados pela
  reconciliação — histórico e pausa manual são do banco, não do arquivo;
- com `--config-prune`, a atividade que saiu do arquivo é **aposentada**
  (`status = paused`), não apagada. Sem o prune, ela continua como está;
- `--config-dry-run` relata o que mudaria e não escreve nada.

O log de boot soma `activities_created`, `activities_updated` e `activities_pruned` ao
resumo de tópicos/subscribers.

Um exemplo completo, pronto para colar, está em
[`examples/activities.json`](../examples/activities.json).

## Caso de uso: scan de episódios a cada 30 min até o webhook

O fluxo inteiro, do agendamento à entrega:

1. **Declaração.** O `events.json` define o tópico `anime.scan` com o subscriber
   `lancamentos` (webhook em `http://releases-bot:8080/hook`) e a atividade
   `anime-episode-scan`, `interval` de 30 minutos, `payload {"scope": "all"}`.
2. **Boot.** A reconciliação cria tópico, subscriber e atividade. A atividade nasce
   `active`, `runs_count: 0`, `next_run_at` = próximo múltiplo de 30 min a partir de
   `created_at`.
3. **Disparo.** No tick seguinte ao slot, a atividade é reivindicada e o hub publica o
   evento no tópico `anime.scan`, sem HTTP, com idempotência
   `activity:anime-episode-scan:2026-10-31T12:30:00.000000Z`. O run fica `running` e
   depois `published` com o `event_id`.
4. **Fan-out.** O evento gera uma delivery `pending` por subscriber ativo de `anime.scan` —
   no caso, uma para `lancamentos`. O dispatcher faz o `POST` no webhook com o payload da
   atividade e os headers `X-Event-Hub-Event`, `X-Event-Hub-Attempt` e
   `X-Event-Hub-Signature`.
5. **Entrega.** O bot de lançamentos recebe o evento, busca os episódios novos e responde
   `200`; a delivery vira `delivered`. Se ele estiver fora do ar, o retry/backoff normal do
   hub assume — e a atividade **não** fica presa esperando: o próximo slot de 30 min já
   está agendado e dispara do mesmo jeito.

Acompanhar:

```bash
# o que já rodou e o que vem
curl -s localhost:8095/activities/anime-episode-scan | jq '{status, runs_count, next_run_at, last_run_at}'

# histórico de slots
curl -s 'localhost:8095/activities/anime-episode-scan/runs?limit=5'

# as entregas que esses eventos geraram
curl -s 'localhost:8095/deliveries?topic=anime.scan&limite=10'
```

Para parar sem apagar nada, `POST /activities/anime-episode-scan/pause`; para voltar,
`/resume`. Se a cadência mudar, um `PATCH` com o `schedule` novo basta — `next_run_at` é
recalculado na hora e o histórico fica.

## Erros

Todo erro de API volta como `{"error": "<código>"}`, com código estável em snake_case:

| Código | HTTP | Quando |
| --- | --- | --- |
| `invalid_kind` | 400 | `schedule.kind` fora de `interval`/`once`/`daily`/`weekly`/`monthly` |
| `invalid_at_time` | 400 | `at_time` fora de `HH:MM` |
| `unsupported_schedule_field` | 400 | campo que não pertence ao `kind` escolhido |
| `slug_taken` | 409 | `slug` explícito já usado por outra atividade |
| `topic_not_found` | 404 | `topic` inexistente no create/update |
| `activity_not_found` | 404 | nenhuma atividade com esse id ou slug |
| `activity_finished` | 400 | `resume` numa atividade terminal |

Erro interno responde `500` com a mensagem do servidor. Erro de execução do agendador não
aparece como erro de API: ele fica registrado no run (`status = error` + `detail`).
