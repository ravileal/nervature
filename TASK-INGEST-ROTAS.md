# TASK: ingest com roteamento (`POST /ingest`) — aposentar o hook do Sonarr

Base: `ESTUDO-ROTEADOR.md` neste mesmo repo. Objetivo: o hub recebe o payload **cru** do produtor
(ex.: o webhook nativo do Sonarr) num endpoint único, decide os tópicos pela **tabela de rotas** e
publica o evento com os campos no **mesmo formato de hoje** — os consumidores não devem notar nada.

## A) Hub — `/home/ravi/projects/webhook-bus`

### A1. Tabela de rotas (arquivo declarativo)

- Flag nova `--rotas <arquivo.json>` (default vazio = roteamento desligado; o `/ingest` responde 404
  com mensagem clara).
- Formato:

```json
{
  "produtores": {
    "sonarr": {
      "seletor": "/eventType",
      "rotas": {
        "Download":          ["midia.importada"],
        "Upgrade":           ["midia.importada"],
        "Grab":              ["episodio.prioridade"],
        "SeriesAdd":         ["midia.adicionada"],
        "SeriesDelete":      ["serie.removida"],
        "EpisodeFileDelete": ["arquivo.removido"],
        "Rename":            ["arquivo.renomeado"]
      },
      "campos": {
        "evento":      "/eventType",
        "titulo":      "/series/title",
        "series_id":   "/series/id",
        "tvdb_id":     "/series/tvdbId",
        "caminho":     "/episodeFile/path",
        "temporada":   "/episodeFile/seasonNumber",
        "episodios":   "/release/episodeNumbers",
        "download_id": "/downloadId"
      }
    }
  },
  "topico_padrao": "nao.classificado"
}
```

- **Conferir o schema real do webhook do Sonarr v4** (`eventType`, `series`, `episodeFile`,
  `release`, `downloadId`) e ajustar os paths. O arquivo é lido no boot (mudou → reinicia o serviço).

### A2. Endpoint `POST /ingest`

- Query opcional `?origem=<nome>` (default: o único produtor da tabela).
- O corpo é o payload do produtor, **como veio**.
- Passos: escolher o produtor → extrair o valor do `seletor` (JSON Pointer) → achar a lista de
  tópicos em `rotas` → montar o payload de saída aplicando `campos` (JSON Pointer; **campo ausente =
  string vazia, não é erro**) → criar **um evento por tópico** (mesmo conteúdo) → responder `202`
  com `{"evento_ids":[...], "topicos":[...]}`.
- **Nada casou**: publicar em `topico_padrao` (se vazio na config → 400 com mensagem clara).
- O payload de saída leva `fonte` (a origem), os campos mapeados e `bruto` (o corpo original
  inteiro — é o que permite conferir os paths em produção sem caçar log).
- `POST /eventos/{topico}` continua **intacto** (retrocompatível).
- **Sem auth** (uso interno, igual ao `/eventos/{topico}` de hoje) — deixar isso escrito no README.

### A3. Testes

- Unit: JSON Pointer no seletor e nos campos, rota para **N tópicos**, campo ausente, nada casou,
  `/ingest` sem `--rotas`.
- Integração: um payload do Sonarr → 1 evento por tópico, com os campos mapeados.
- `cargo test` e `cargo build --release` passando.

## B) Stack — `/home/ravi/projects/media-stack`

- `scripts/rotas.json` (**NOVO**): a tabela acima (fonte da verdade do roteamento).
- `scripts/bus-provisionar.py`: criar também os tópicos `arquivo.renomeado` e `nao.classificado`
  (hoje o Rename cai em 404 e o evento se perde).
- `scripts/sonarr-customize.py`: com `BUS=1`, trocar a notification `Bus: todos os eventos`
  (CustomScript) por uma **Webhook nativa** (`implementation: "Webhook"`,
  `configContract: "WebhookSettings"`, `url: "http://bus:8095/ingest"`, `method: "POST"`, todos os
  eventos ligados) e **remover o `sonarr-bus-notify.sh`** do container (incluir na limpeza que já
  existe). O `Test` da notification é uma boa prova de transporte (vai cair em `nao.classificado`).
- `scripts/sonarr-bus-notify.sh`: **apagar** (o hook morre) — e ajustar o que citar ele
  (`setup.sh`, `README.md`).
- `docker-compose.bus.yml`: `--rotas /dados/rotas.json` e montar `scripts/rotas.json` em
  `/dados/rotas.json` (read-only).
- `scripts/e2e-eventos.sh`: trocar o disparo — em vez de executar o hook dentro do Sonarr, **POSTAR
  o payload do webhook nativo do Sonarr** em `http://bus:8095/ingest`, mantendo as checagens
  (tópico por evento, entrega pelo hub, ausência de caminho direto) e **acrescentando** um caso
  "evento desconhecido" → `nao.classificado`.

## Verificação

- `bash -n`, `python3 -m py_compile`, `cargo test`, `cargo build --release`.
- NÃO mexer fora de `/home/ravi/projects/webhook-bus` e `/home/ravi/projects/media-stack`.
