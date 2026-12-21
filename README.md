# Nervature
O sistema nervoso da sua infraestrutura.

[![npm version](https://img.shields.io/npm/v/@ravileal/nervature)](https://www.npmjs.com/package/@ravileal/nervature)
[![PyPI version](https://img.shields.io/pypi/v/nervature)](https://pypi.org/project/nervature/)
[![Python versions](https://img.shields.io/pypi/pyversions/nervature)](https://pypi.org/project/nervature/)
[![CI](https://github.com/ravileal/nervature/actions/workflows/ci.local.yml/badge.svg)](https://github.com/ravileal/nervature/actions/workflows/ci.local.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue)](https://github.com/ravileal/nervature)
![ghcr.io/nervature](https://img.shields.io/badge/ghcr.io-nervature-blue?logo=docker)

Nervature é um plano de controle distribuído em Rust + SQLite. Recebe sinais
(eventos) por webhook, faz fan-out para subscribers, entrega por HTTP com
retry/backoff configurável por subscriber, registra tentativas, agenda
atividades, executa pipelines de deploy e sincroniza config declarativa entre
nós.

## Stack

Rust 2021, tokio, axum 0.8, sqlx (SQLite WAL), reqwest (rustls), clap,
tracing, hmac/sha2/hex, chrono.

## Rodando

```bash
cargo run --release --bin nervature -- --port 8095 --db ./event-hub.db
```

Flags:

| Flag              | Padrão    | Descrição                                             |
| ----------------- | --------- | ----------------------------------------------------- |
| `--port`         | `8095`    | Port HTTP                                            |
| `--db`            | `./event-hub.db`| Path do SQLite                                     |
| `--hmac-secret`  | —         | Exige `X-Signature: sha256=<hex>` no `POST /events` |
| `--retention-days` | `30`      | Days de retenção (`0` desliga)                        |
| `--backup-dir`    | —         | Diretório dos backups do SQLite (empty desliga)       |
| `--backup-keep` | `7`       | Quantas cópias de backup keep na routeção            |
| `--routes`         | —         | Table JSON de routes do `POST /ingest` (empty desliga) |
| `--stream-journal-path` | —   | Arquivo JSONL do journal do `/stream` (empty desliga) |

### Stream journal

`--stream-journal-path <path>` grava uma linha JSONL por publicação bem-sucedida no canal
ao vivo (`POST /stream/{topic}`), na ordem do `seq`:

```json
{"payload":{"i":1},"received_em":"2026-12-08T12:00:00.000Z","seq":1,"topic":"agent.chat"}
```

- `seq` é monotônico e define a ordem; não há replay nem endpoint de leitura.
- Gravação é **best-effort**: o writer roda em task separada e, sob backpressure
  (canal cheio), a linha é descartada e contabilizada em `journal_dropped` (retorno de
  `publish`; o `/stream/stats` não expõe esse contador). Não é fila durável.
- Path vazio (padrão) desliga o journal e nenhum arquivo é criado.

Docker:

```bash
docker build -t nervature .
docker run --rm -p 8095:8095 -v "$PWD/data:/data" nervature
```

## Endpoints

Documentação da fila CI/CD: [docs/CICD-QUEUE.md](docs/CICD-QUEUE.md).

- `POST /events/{topic}` — publica um event (JSON livre)
- `POST /ingest?origem=<name>` — receives o payload cru do producer e roteia pelos tópicos (precisa de `--routes`; sem auth)
- `POST /run` — executa um command no container descartável e devolve `{exit_code,stdout}` na mesma request (sem auth)
- `POST /topics` — creates tópico
- `GET  /topics` — lista tópicos com subscribers
- `POST /topics/{topic}/subscribers` — creates subscriber
- `GET  /deliveries?status=&topic=&limite=` — lista deliveries
- `POST /deliveries/{id}/retry` — reagenda uma delivery
- `GET  /health` — health check (`{"ok":true,"version":"...","uptime_s":N}`)
- `POST /logs` — ingestão de logs estruturados (objeto, array ou NDJSON; até 500/lote e 1 MiB de corpo)
- `GET  /logs` — consulta filtrada (`service/module/level/since/until/q/trace_id/container`) com `cursor`, `order`, `total` e `modules`
- `GET  /logs/stream` — tail SSE dos logs (filtros da consulta; `after` ou `Last-Event-ID`, sem replay sem cursor)
- `GET  /logs/export` — export `.log` em texto puro (`[ts] [MODULE] LEVEL message`), sem efeito colateral
- `GET  /metrics` — contadores
- `GET  /` — dashboard (página única; mede na hora se cada destino está de pé)
- `GET  /status` — JSON que alimenta o dashboard
- `GET  /trace?tvdb=|torrent=|tmdb=|imdb=|path=` — linha do tempo de um título (proxy + hub + entregas)
- `GET  /flow?per_topic=&topic=` — os events recentes com o fan-out de cada um (visão de sequência)
- `POST /stream/{topic}` — publica no canal ao vivo (sem banco, sem retry); corpo = um objeto ou um lote
- `GET  /stream?topic=a,b` — assina o canal ao vivo (SSE)
- `GET  /stream/stats` — presença: conexões abertas, publicadas e descartadas

### Logs centralizados

O hub é o dono único dos logs: tabela `logs` no SQLite (id de sequência do hub como cursor,
`ts` RFC3339 normalizado UTC, `received_at` do hub, `attrs_json`), redaction no ponto único
de ingestão e de leitura (segredos em `message`/`attrs` viram `[REDACTED]`), retenção pelo
mesmo `--retention-days` do hub e streaming/export sem apagar dados.

- `POST /logs` aceita `x-mesh-token` (admin, `service` obrigatório) ou `x-log-token` (serviço
  do token; `service` ausente é forçado, divergente responde 403). Nível canônico
  `debug|info|warn|error`, com aliases maiúsculos e `SUCCESS`/`success` gravados como `info`.
- Leitura (`GET /logs`, `/logs/stream`, `/logs/export`): token admin lê todos os serviços
  (ou filtra por `service`); `x-log-token` só lê o próprio serviço e nega outro com 403.
  Sem token válido a resposta é 401 fail-closed.
- Tokens de serviço vêm de `NERVATURE_LOG_TOKENS` (JSON `{"anideck":"<token>"}`), lidos no
  boot; o valor nunca é logado. Token de serviço é comparado em tempo constante.
- `GET /logs` devolve `logs`, `next_cursor`, `total`, `order` e `modules`; `limit` padrão 100
  (clamp 1..500). `/logs/export` usa os mesmos filtros, `limit` padrão 1000 (clamp
  1..10000), `text/plain; charset=utf-8` e `Content-Disposition: attachment; filename="logs.log"`.
- `GET /logs/stream` emite `event: ready` com `{"cursor":N}`, depois `event: log` para novos
  registros filtrados; erro de banco vira `event: error` sem derrubar o hub.

### Dashboard

`GET /` serve uma página única (sem build de front) com cada topic e cada
subscriber — os pontos de conexão do hub. O estado de cada destino é **medido
no request**, não inferido do histórico:

- `webhook`: GET na raiz do `url` com timeout de 3s, em paralelo. Qualquer
  resposta HTTP conta como online (404/405 também provam que tem alguém
  escutando); erro de conexão/timeout = offline, com o motivo na linha.
- `command`: não há destino de rede; mostra a última delivery e não sonda o
  executor.
- subscriber aposentado (`active = 0`) não é sondado.

O probe roda de dentro da rede do Docker (os names `translator`, `sonarr` só
resolvem ali), e a página busca `/status` com `cache: no-store`.

A página tem três visões, no mesmo HTML (sem build de front, sem CDN):

- **Graph** (padrão): `hub` no centro, um nó por topic e um nó por subscriber
  (o mesmo subscriber aparece uma vez só, ligado a todos os topics que o
  listam). Cor do nó e da aresta = estado medido; aresta tracejada = entrada
  viva nos últimos 5 min. Cada pulso que anda na aresta é **um event real**
  recebido: a página compara o campo `events` de cada topic entre dois
  `/status` e emite uma partícula por event novo. Dá para arrastar os nós, dar
  pinch/scroll para o zoom e tocar num nó para ver a ficha (destino, probe em
  ms, última delivery, contagem de events).
- **List**: a mesma informação em cartões, para leitura rápida no celular.
- **Sequence**: o fluxo dos events no tempo, um cartão por event — quem publicou
  (atividade do agendador, `command` de um sink `outputs`, ou HTTP), o topic em
  que entrou e cada entrega que ele criou, na ordem em que aconteceram. A
  entrega mostra o estado e a duração **medida** da última tentativa
  (`attempts.ms`); event encadeado (publicado pelo stdout de um command) entra
  recuado com o `#id` do event de origem, e topic sem subscriber aparece com
  `no subscriber on this topic` em vez de desaparecer.

A janela da sequência é **por topic** (`per_topic`, padrão 3, teto 20), não um
`LIMIT` global: num hub com sampler de 15s os últimos 40 events seriam 40 ticks
do mesmo topic e nenhum fluxo real entraria na tela. A fonte é `/flow`, que
responde por event; `/deliveries` responde por entrega e desenharia o mesmo
event três vezes, sem horário e sem os events sem destino.

`/status` publica, por topic, `events` (total recebido) e `last_event_at`; o
total é o que permite a contagem por diferença — sem ele a animação teria que
inventar taxa.

### Rastro (waterfall)

`GET /trace?tvdb=371310` (ou `?torrent=`, `?tmdb=`, `?imdb=`, `?path=`) junta numa linha do tempo
o tráfego do proxy, os eventos do hub e as tentativas de entrega de um mesmo título. A seção
**Rastro** da página desenha essa linha como waterfall.

- A âncora é sempre **tipada**: a página nunca adivinha se `371310` é tvdb ou id interno. O
  seletor lista as âncoras que o proxy realmente extraiu nos últimos dois dias
  (`/status.anchors`), e as chaves do mesmo título aparecem como chips (hash do torrent ↔ tvdb).
- **Barra só onde alguém mediu duração**: transação do proxy (`proxied_requests.ms`) e tentativa
  de entrega (`attempts.ms`). Evento do hub tem carimbo de tempo, não duração — vira marcador.
- A busca alcança a transação que apenas *cita* a chave em `extracted` (o hash do torrent costuma
  ser id extra, não âncora): é o que faz o rastro atravessar download → comando → import.
- Falha antiga não vira alarme: entrega concluída depois de falhar aparece como `ok após N
  falhas`; só `FALHA` ativa pede ação.

## Stream (SSE) — canal ao vivo, separado das deliveries

O stream **não é entrega**: nada é gravado, não há retry, não há replay e não há garantia de ordem
entre reconexões. A mensagem existe só enquanto houver alguém conectado; quem perdeu algo
ressincroniza por REST (`/trace`, `/deliveries`). Quem publica é fire-and-forget — a resposta diz
apenas quantas conexões casaram com o tópico.

```bash
# assina (mantém aberto; -N desliga o buffer do curl)
curl -N 'localhost:8095/stream?topic=anime.progress'

# publica uma mensagem
curl -s -X POST localhost:8095/stream/anime.progress -H 'content-type: application/json' \
     -d '{"ep":7,"stage":"download"}'

# publica um lote (um event SSE por item, na ordem)
curl -s -X POST localhost:8095/stream/anime.progress -H 'content-type: application/json' \
     -d '[{"ep":7,"stage":"download"},{"ep":7,"stage":"import"}]'
```

Formato dos eventos SSE: `ready` (abertura, com a assinatura e a contagem de conexões),
`message` (`{"topic","seq","received_em","payload"}`), `lag` (`{"skipped"}` quando o cliente
ficou para trás — o canal tem teto de 1024 por assinante e descarta em vez de travar o produtor) e
`ping` a cada 15s (keep-alive). A resposta leva `X-Accel-Buffering: no`, senão o nginx bufferiza e
nada chega ao navegador.

Tópico do stream é independente da tabela `topics`: não passa por provisionamento, aceita
`[A-Za-z0-9._-]` e até 120 caracteres. Sem `?topic=` a conexão assina todos.

### Output declarado de um `command`

O stdout de um subscriber `kind: command` pode ir para **N destinos**:

```json
{
  "name": "progress-publisher",
  "kind": "command",
  "command": "anime-progress",
  "outputs": [
    {"kind": "event",  "topic": "media.imported"},
    {"kind": "stream", "topic": "anime.progress"}
  ]
}
```

- `kind: event` publica **um event durável por item** do stdout (objeto = 1, array = N) pelo caminho
  normal de ingestão: o tópico precisa existir, os subscribers dele recebem, e a idempotency key
  `cmd:<subscriber_id>:<event_id>:<topic>:<index>` impede duplicata em retry/replay.
- `kind: stream` publica uma mensagem SSE por item, ao vivo e sem garantia nenhuma.
- stdout vazio não publica nada; stdout que não é JSON gera WARN e nada é publicado em sink algum.
- Os events vão primeiro (duráveis), o stream depois. Tudo acontece **depois** da entrega ficar
  `delivered` e nunca muda o status dela: falha ao publicar não é falha do command.
- Declarar output exige `kind=command` (webhook não tem stdout), `topic` válido e, para `event`,
  tópico existente na tabela `topics`; a validação responde 400 no create e o boot recusa o arquivo.
- O par antigo `output_kind`/`output_topic` continua aceito e é normalizado para
  `[{"kind":"stream","topic":<output_topic>}]`. Não declare as duas formas juntas.
- `GET /stream/stats` e a chave `stream` do `/status` mostram conexões por tópico e quantas
  mensagens foram publicadas/descartadas desde o boot.

Contrato completo, limites (incluindo o caso de dois sinks `event` no mesmo subscriber) e exemplos
de `events.json`: [`docs/OUTPUTS.md`](docs/OUTPUTS.md).

## `POST /run` — command síncrono

O caminho de entrega por `command` **sem a entrega**: o chamador manda o nome do script, o hub sobe
o mesmo container descartável (`--executor-image`, `--executor-network`, mount de
`--executor-scripts` em `/scripts`, `--executor-env`), espera terminar e devolve o stdout na mesma
request. Não há tópico, subscriber, attempt, retry nem linha em `deliveries`/`attempts`; a única
marca é um `tracing::info!` por execução (`command`, `exit_code`, `ms`, `timed_out`).

```bash
curl -s -X POST localhost:8095/run -H 'content-type: application/json' \
  -d '{"command":"torrent-health","event":{"info_hash":"..."},"timeout_ms":20000}'
```

```json
{
  "ok": true,
  "command": "torrent-health",
  "exit_code": 0,
  "timed_out": false,
  "ms": 812,
  "stdout": "<stdout completo, sem corte>",
  "stderr": "<fim do stderr, até 2000 chars>",
  "result": { "verdict": "no_peers" }
}
```

- `command` é obrigatório, 1..64 chars, `^[a-z0-9][a-z0-9._-]*$`, e viaja como `argv[1]` do runner —
  nunca por shell.
- `event` é obrigatório e precisa ser um objeto JSON; vira `EVENT_HUB_EVENT`. O env é o da entrega,
  sem identidade de delivery: `EVENT_HUB_EVENT_ID` é o id (UUID v4) **daquela execução**,
  `EVENT_HUB_ATTEMPT` é `"1"`, mais os `--executor-env`.
- `timeout_ms` é opcional, inteiro positivo. Sem ele o timeout é
  `min(--executor-timeout-ms, --run-timeout-max-ms)`; um valor acima do teto é **limitado**, não
  recusado. O teto padrão é 60000 ms.
- `200` = a execução aconteceu, qualquer que seja o exit code. `ok` é `exit_code == 0`.
  `result` é o stdout parseado quando é objeto ou array; caso contrário `null`.
- `timed_out: true` e `exit_code: null` quando o container precisou ser morto; `ok` é `false`.
- `400 {"error":"..."}` para corpo inválido (validado antes de criar qualquer container).
- `503 {"error":"docker unavailable: ..."}` quando o executor não está disponível.
- **Sem autenticação**, como o resto do hub: é um endpoint da rede da stack, não da internet.

## Exemplos with curl

Create tópico:

```bash
curl -s -X POST localhost:8095/topics \
  -H 'content-type: application/json' \
  -d '{"name":"pedidos","description":"Events de pedido"}'
```

Create subscriber:

```bash
curl -s -X POST localhost:8095/topics/pedidos/subscribers \
  -H 'content-type: application/json' \
  -d '{"name":"crm","url":"http://localhost:9000/hook","secret":"s3cr3t","max_attempts":5,"backoff_ms":30000}'
```

Publicar event:

```bash
curl -s -X POST localhost:8095/events/pedidos \
  -H 'content-type: application/json' \
  -H 'X-Idempotency: pedido-123' \
  -d '{"pedido_id":123,"status":"created"}'
```

O header de idempotência é `X-Idempotency`. O antigo `X-Idempotencia` (sem o
`y`) continua aceito como alias legado: se `X-Idempotency` estiver ausente ou
vazio, o hub usa `X-Idempotencia`. Requisições repetidas com a mesma chave
retornam `200` com `duplicado: true`.

List deliveries:

```bash
curl -s 'localhost:8095/deliveries?status=pending&limite=10'
curl -s 'localhost:8095/deliveries?topic=pedidos'
```

Retry uma delivery:

```bash
curl -s -X POST localhost:8095/deliveries/1/retry
```

Métricas e saúde:

```bash
curl -s localhost:8095/metrics
curl -s localhost:8095/health
```

Com secret global (`--hmac-secret`), assine o body cru:

```bash
CORPO='{"pedido_id":123}'
ASSINATURA="sha256=$(printf '%s' "$CORPO" | openssl dgst -sha256 -hmac 'meu-secret' -r | cut -d' ' -f1)"
curl -s -X POST localhost:8095/events/pedidos \
  -H "X-Signature: $ASSINATURA" \
  -H 'content-type: application/json' \
  -d "$CORPO"
```

## Ingest with routing (`POST /ingest`)

Com `--routes <file.json>`, o hub receives o **payload cru** de um producer (ex.:
o webhook nativo do Sonarr) num endpoint único, decide os tópicos pela table
declarativa e publica **um event por tópico** (mesmo conteúdo). Sem a flag, o
`/ingest` responde `404` — o routing fica disabled.

Não há autenticação no `/ingest` (uso internal, igual ao `POST /events/{topic}`
de hoje).

Table de routes:

```json
{
  "producers": {
    "sonarr": {
      "selector": "/eventType",
      "routes": {
        "Download":          ["media.imported"],
        "Grab":              ["episode.grabbed"],
        "SeriesAdd":         ["media.added"],
        "SeriesDelete":      ["series.removed"],
        "EpisodeFileDelete": ["file.removed"],
        "Rename":            ["file.renamed"]
      },
      "fields": {
        "event":      "/eventType",
        "title":      "/series/title",
        "series_id":   "/series/id",
        "tvdb_id":     "/series/tvdbId",
        "path":     "/episodeFile/path",
        "season":   "/episodes/0/seasonNumber",
        "episodes":   "/episodes/0/episodeNumber",
        "download_id": "/downloadId"
      }
    }
  },
  "default_topic": "nao.classified"
}
```

- `selector` e cada value de `fields` são **JSON Pointers** no body de input.
- Uma route pode apontar para **N tópicos** (`"SeriesDelete": ["series.removed", "cleanup"]`).
- **Campo missing não é error**: vira string vazia no payload de saída.
- Nada casou → publica em `default_topic` (empty na config → `400`).
- O payload de saída leva `source` (a origem), os fields mapeados e `raw` (o
  body original inteiro) — é o que permite dry_run os paths em produção.
- `?origem=<name>` escolhe o producer quando a table tem mais de um; com um só,
  é optional.
- Resposta: `202` com `{"event_ids":[...],"topics":[...]}`.

Paths conferidos contra o **webhook real do Sonarr v4**: `episodeFile` não tem
`seasonNumber` (a season vem de `episodes[0].seasonNumber`) e não exists
`release.episodeNumbers` (o número do episódio vem de
`episodes[0].episodeNumber`). O `eventType` chega em PascalCase (`Download`,
`Grab`, `SeriesAdd`, …) — um upgrade é `Download` com `isUpgrade: true`, não um
`eventType` separado.

```bash
curl -s -X POST 'localhost:8095/ingest?origem=sonarr' \
  -H 'content-type: application/json' \
  -d '{"eventType":"Download","series":{"id":42,"title":"Test"},"episodes":[{"seasonNumber":1,"episodeNumber":3}],"episodeFile":{"path":"/tv/Test/S01E03.mkv"},"downloadId":"ABC123"}'
```

## Scheduled activities

O hub agenda sozinho a publicação de um evento: uma **atividade** diz *quando* disparar e
*para qual tópico*, e o caminho de entrega é o de sempre — o evento gerado entra na mesma
função do `POST /events/{topic}`, com idempotência por slot, e vira delivery para os
subscribers do tópico. O agendador roda a cada 1 s e grava cada execução em
`activity_runs`.

```bash
curl -s -X POST localhost:8095/activities \
  -H 'content-type: application/json' \
  -d '{"name":"Anime episode scan","topic":"anime.scan","schedule":{"kind":"interval","interval_minutes":30},"payload":{"scope":"all"}}'

curl -s localhost:8095/activities/anime-episode-scan/runs
```

Cinco tipos de horário (`interval`, `once`, `daily`, `weekly`, `monthly`), janela
`starts_at`/`ends_at`, teto `max_runs`, pausas programadas e tags para filtro. Tudo pode
ser declarado na chave `activities` do `--config`, ao lado dos tópicos e subscribers.

JSON completo, tabela de rotas, semântica de cada tipo de horário e o caso de uso ponta a
ponta (scan → evento → webhook) em [`docs/ACTIVITIES.md`](docs/ACTIVITIES.md); exemplo
pronto para colar em [`examples/activities.json`](examples/activities.json).

## Comportamento

- Cada event creates uma delivery `pending` por subscriber active.
- O dispatcher roda a cada 500 ms, pega até 20 deliveries devidas em uma
  transação `BEGIN IMMEDIATE` e faz POST com timeout de 10 s.
- Failure: incrementa attempts, agenda `backoff_ms * 2^(n-1)` com teto de 1 h
  (`temporary_failure`) até `max_attempts`; depois vira `permanent_failure`.
- Signature de delivery: `X-Event-Hub-Signature: sha256=<hmac do payload>`.
- Retenção remove deliveries antigas, attempts órfãs e events sem deliveries,
  a cada 6 h e no boot, seguida de `PRAGMA wal_checkpoint(TRUNCATE)`.

## Operaçãthe

### Create tópico and subscriber

```bash
curl -s -X POST localhost:8095/topics \
  -H 'content-type: application/json' \
  -d '{"name":"pedidos","description":"Events de pedido"}'

curl -s -X POST localhost:8095/topics/pedidos/subscribers \
  -H 'content-type: application/json' \
  -d '{"name":"crm","url":"http://localhost:9000/hook","secret":"s3cr3t","max_attempts":5,"backoff_ms":30000}'
```

### List deliveries that falharam

```bash
curl -s 'localhost:8095/deliveries?status=permanent_failure&limite=50'
```

Outros status úteis: `pending`, `delivering`, `temporary_failure`, `delivered`.
Filtre também por tópico com `&topic=pedidos`.

### Retry the delivery

```bash
curl -s -X POST localhost:8095/deliveries/1/retry
```

Isso zera as attempts e recoloca a delivery como `pending`.

### Backup and restauraçãthe

O próprio hub faz backup consistente (usa `VACUUM INTO`, seguro com WAL active) a
cada 6 h, no mesmo tick da retenção. Ligue com `--backup-dir` (disabled por
padrão) e ajuste quantas cópias keep com `--backup-keep` (padrão 7):

```bash
cargo run --release --bin nervature -- --db ./event-hub.db --backup-dir ./backups --backup-keep 7
# backup: ./backups/event-hub-20260915-101530.db (128K)
```

O hub mantém as N cópias mais recentes e remove as antigas. Failure no backup
apenas loga o error, sem derrubar o serviço.

`scripts/backup.sh` continua no repositório para uso manual/emergência
(fora do path normal), com a mesma semântica:

```bash
scripts/backup.sh ./event-hub.db ./backups 7
# backup: ./backups/event-hub-20260915-101530.db (128K)
```

Para restaurar:

1. pare o serviço (`docker compose stop event-hub` ou `Ctrl+C`/`SIGTERM`);
2. substitua o file do banco pelo backup escolhido;
3. remova os files WAL/SHM remanescentes (`rm -f event-hub.db-wal event-hub.db-shm`);
4. suba o serviço novamente (`docker compose up -d event-hub`).

```bash
cp ./backups/event-hub-20260915-101530.db ./event-hub.db
rm -f ./event-hub.db-wal ./event-hub.db-shm
```

### Contrato of_the consumidor

Cada POST delivered leva estes headers:

| Header                     | Descrição                                              |
| -------------------------- | ------------------------------------------------------ |
| `X-Event-Hub-Event`     | ID estável do event (`events.id`). Use para deduplicar. |
| `X-Event-Hub-Attempt`  | Número da attempt atual (1, 2, 3...).                |
| `X-Event-Hub-Signature` | `sha256=<hex>` do HMAC-SHA256 do body cru com o `secret` do subscriber. |

Validar a signature (comparação em tempo constante):

```bash
CORPO=$(cat body.json)   # body cru, byte the byte
ESPERADO="sha256=$(printf '%s' "$CORPO" | openssl dgst -sha256 -hmac 's3cr3t' -r | cut -d' ' -f1)"
test "$ESPERADO" = "$(cat header-signature.txt)" && echo "signature ok"
```

A delivery é **at-least-once**: um mesmo event pode chegar mais de uma vez
(retry, reenvio manual ou recuperação após restart). Deduplique pela key
`X-Event-Hub-Event`, **nunca** pelo número da attempt.

## Instalação (binários do hub)

Pacotes de distro (`.deb`, `.rpm`, `.apk`, `.pkg.tar.zst`) são publicados
pela pipeline de release do hub no
[site de pacotes](https://ravileal.github.io/nervature/), junto dos
repositórios assinados apt/rpm/apk/pacman. Release estável promove os índices
assinados só depois do smoke; pré-release publica apenas arquivos da versão
exata, sem mover canal mutável; a poda remove versões antigas depois do verde
e preserva as chaves públicas. O pacote instala `nervature`, `nrv` e
`nerv_mcp` em `/usr/bin` e um serviço systemd de usuário
(`nervature.service`, porta 8097, estado em `~/.local/state/nervature`).

Chaves públicas publicadas em `https://ravileal.github.io/nervature/keys/`:

- GPG (APT/RPM/pacman):
  `https://ravileal.github.io/nervature/keys/nervature-5779c88e23e83a59.asc`
  — fingerprint `C15736F4DDC4BA2B38D8E3265779C88E23E83A59` (key ID
  `5779c88e23e83a59`).
- RSA do APK:
  `https://ravileal.github.io/nervature/keys/nervature-apk-e9744779da154175.rsa.pub`
  — ID `e9744779da154175` (primeiros 16 hex do SHA256 do SPKI DER
  `e9744779da15417570e07779c7dc4836a5ad87f1950317f9c22556cbb867fd67`);
  SHA256 do arquivo público
  `7fee7d6b15ff0a5084a6e6bb70e1be0c15d02dea4fbb07203b6619a2521b2a7d`.

Conferência fora-de-banda:

```sh
curl -fsSL https://ravileal.github.io/nervature/keys/nervature-5779c88e23e83a59.asc \
  | gpg --show-keys --with-fingerprint
curl -fsSL https://ravileal.github.io/nervature/keys/nervature-apk-e9744779da154175.rsa.pub \
  | sha256sum
```

Instalação assinada nos quatro formatos (sem opções que desligam a
verificação):

```sh
# Arch/CachyOS (pacman): importa e assina localmente a chave GPG
curl -fsSL https://ravileal.github.io/nervature/keys/nervature-5779c88e23e83a59.asc -o /tmp/nervature.asc
sudo pacman-key --add /tmp/nervature.asc
sudo pacman-key --lsign-key C15736F4DDC4BA2B38D8E3265779C88E23E83A59
rm /tmp/nervature.asc
sudo tee -a /etc/pacman.conf >/dev/null <<'EOF'
[nervature]
SigLevel = Required DatabaseOptional
Server = https://ravileal.github.io/nervature/pacman
EOF
sudo pacman -Sy nervature

# Debian/Ubuntu (APT): chave em /etc/apt/keyrings e signed-by
sudo install -d -m 0755 /etc/apt/keyrings
curl -fsSL https://ravileal.github.io/nervature/keys/nervature-5779c88e23e83a59.asc \
  | sudo tee /etc/apt/keyrings/nervature.asc >/dev/null
echo "deb [signed-by=/etc/apt/keyrings/nervature.asc] https://ravileal.github.io/nervature/apt stable main" \
  | sudo tee /etc/apt/sources.list.d/nervature.list
sudo apt-get update && sudo apt-get install nervature

# Fedora/RHEL/openSUSE (RPM): /etc/yum.repos.d/nervature.repo
sudo tee /etc/yum.repos.d/nervature.repo >/dev/null <<'EOF'
[nervature]
name=Nervature
baseurl=https://ravileal.github.io/nervature/rpm
enabled=1
gpgcheck=1
repo_gpgcheck=1
gpgkey=https://ravileal.github.io/nervature/keys/nervature-5779c88e23e83a59.asc
EOF
sudo dnf install nervature

# Alpine (APK): chave RSA em /etc/apk/keys; cliente anexa /x86_64 à URL
curl -fsSL https://ravileal.github.io/nervature/keys/nervature-apk-e9744779da154175.rsa.pub \
  | sudo tee /etc/apk/keys/nervature-apk-e9744779da154175.rsa.pub >/dev/null
echo "https://ravileal.github.io/nervature/apk" | sudo tee -a /etc/apk/repositories
sudo apk update && sudo apk add nervature

systemctl --user enable --now nervature   # sobe o hub local
nrv --help                                # CLI no PATH
```

**Rotação de chaves:** as chaves não expiram e a rotação é manual com
sobreposição: gere as chaves novas na custódia do operador, copie as públicas
novas para `packaging/keys/` mantendo as antigas, atualize o `key_name`
literal da chave APK em `packaging/nfpm.yaml` e os fingerprints/SHA256 nos
docs, publique um release estável (as chaves novas vão para `keys/` ao lado
das antigas) e atualize os clientes para a chave nova antes de retirar a
antiga; a pública antiga só sai quando não houver mais pacote ou índice
publicado assinado por ela. Runbook completo em
[`packaging/README.md`](packaging/README.md).

Sem gerenciador de pacotes, baixe o tarball
`nerv-linux-x86_64-<commit>.tar.gz` do release mais recente em
<https://github.com/ravileal/nervature/releases/latest> e extraia para
`~/.local/bin` (com o diretório no `PATH`, `nrv` e `nervature` ficam
disponíveis). Detalhes de montagem e instalação por família em
[`packaging/README.md`](packaging/README.md).

## Pacotes cliente

Dois clientes finos para a API da Nervature (publicar um event, chamadas de
admin) e para verificar a assinatura de delivery que os consumidores recebem
(`X-Event-Hub-Signature` = HMAC-SHA256 do body cru, comparação em tempo
constante). Ambos são publicados nos registries públicos pelo pipeline de
release:

```bash
npm install @ravileal/nervature   # TypeScript, packages/npm
pip install nervature             # Python, packages/python
```

Os nomes antigos dos dois pacotes são mantidos como aliases descontinuados por
pelo menos uma release; a API exportada é a mesma.

A idempotência é enviada no header `X-Idempotency` (a Nervature ainda aceita a
grafia legada `X-Idempotencia` para produtores antigos).

Os pacotes são releaseados com a **mesma versão** do binário/imagem:
`nervature==X.Y.Z` e `@ravileal/nervature@X.Y.Z` significam a versão `X.Y.Z`.

## Tests

```bash
cargo test
```
