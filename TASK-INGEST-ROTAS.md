# TASK: ingest with roteamento (`POST /ingest`) — aposentar the hook of_the Sonarr

Base: `ESTUDO-ROTEADOR.md` neste mesmo repo. Objetivo: o hub recebe o payload **cru** do produtor
(ex.: o webhook nativo do Sonarr) num endpoint único, decide os tópicos pela **table de routes** e
publica o event com os campos no **mesmo formato de hoje** — os consumidores não devem notar nada.

## A) Hub — `/home/ravi/projects/webhook-bus`

### A1. Table of routes (file declarativo)

- Flag nova `--routes <file.json>` (default vazio = roteamento disabled; o `/ingest` responde 404
  com mensagem clara).
- Formato:

```json
{
  "produtores": {
    "sonarr": {
      "seletor": "/eventType",
      "routes": {
        "Download":          ["media.imported"],
        "Upgrade":           ["media.imported"],
        "Grab":              ["episode.priority"],
        "SeriesAdd":         ["media.added"],
        "SeriesDelete":      ["series.removed"],
        "EpisodeFileDelete": ["file.removed"],
        "Rename":            ["file.renamed"]
      },
      "campos": {
        "event":      "/eventType",
        "title":      "/series/title",
        "series_id":   "/series/id",
        "tvdb_id":     "/series/tvdbId",
        "path":     "/episodeFile/path",
        "season":   "/episodeFile/seasonNumber",
        "episodes":   "/release/episodeNumbers",
        "download_id": "/downloadId"
      }
    }
  },
  "default_topic": "nao.classified"
}
```

- **Dry_run o schema real do webhook do Sonarr v4** (`eventType`, `series`, `episodeFile`,
  `release`, `downloadId`) e ajustar os paths. O file é lido no boot (mudou → reinicia o serviço).

### A2. Endpoint `POST /ingest`

- Query opcional `?origem=<name>` (default: o único produtor da table).
- O body é o payload do produtor, **como veio**.
- Passos: escolher o produtor → extrair o valor do `seletor` (JSON Pointer) → achar a lista de
  tópicos em `routes` → montar o payload de saída aplicando `campos` (JSON Pointer; **campo ausente =
  string vazia, não é erro**) → create **um event por tópico** (mesmo conteúdo) → responder `202`
  com `{"event_ids":[...], "topics":[...]}`.
- **Nada casou**: publicar em `default_topic` (se vazio na config → 400 com mensagem clara).
- O payload de saída leva `source` (a origem), os campos mapeados e `raw` (o body original
  inteiro — é o que permite dry_run os paths em produção sem caçar log).
- `POST /events/{topic}` continua **intacto** (retrocompatível).
- **Sem auth** (uso internal, igual ao `/events/{topic}` de hoje) — deixar isso escrito no README.

### A3. Tests

- Unit: JSON Pointer no seletor e nos campos, route para **N tópicos**, campo ausente, nada casou,
  `/ingest` sem `--routes`.
- Integração: um payload do Sonarr → 1 event por tópico, com os campos mapeados.
- `cargo test` e `cargo build --release` passando.

## B) Stack — `/home/ravi/projects/media-stack`

- `scripts/routes.json` (**NOVO**): a table acima (source da verdade do roteamento).
- `scripts/bus-provision.py`: create também os tópicos `file.renamed` e `nao.classified`
  (hoje o Rename cai em 404 e o event se perde).
- `scripts/sonarr-customize.py`: com `BUS=1`, trocar a notification `Bus: todos os events`
  (CustomScript) por uma **Webhook nativa** (`implementation: "Webhook"`,
  `configContract: "WebhookSettings"`, `url: "http://bus:8095/ingest"`, `method: "POST"`, all the
  events ligados) e **remover o `sonarr-bus-notify.sh`** do container (incluir na cleanup que já
  exists). O `Test` da notification é uma boa prova de transporte (vai cair em `nao.classified`).
- `scripts/sonarr-bus-notify.sh`: **apagar** (o hook morre) — e ajustar o que citar ele
  (`setup.sh`, `README.md`).
- `docker-compose.bus.yml`: `--routes /dados/routes.json` e montar `scripts/routes.json` em
  `/dados/routes.json` (read-only).
- `scripts/e2e-events.sh`: trocar o disparo — em vez de executar o hook dentro do Sonarr, **POSTAR
  o payload do webhook nativo do Sonarr** em `http://bus:8095/ingest`, mantendo the checagens
  (tópico por event, delivery pelo hub, ausência de path direto) e **acrescentando** um caso
  "event desconhecido" → `nao.classified`.

## Verificaçãthe

- `bash -n`, `python3 -m py_compile`, `cargo test`, `cargo build --release`.
- NÃO mexer fora de `/home/ravi/projects/webhook-bus` e `/home/ravi/projects/media-stack`.
