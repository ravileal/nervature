# Estudo: ingest with roteamento — sair of_the 1:1 and aposentar the hook of_the Sonarr

## O that está 1:1 hoje

O hub já faz fan-out (1 event → N subscribers). O gargalo é **antes** dele:

- A notification do Sonarr é um **CustomScript** que roda um script; o script faz **duas coisas que
  são do hub**: (a) **roteia** — decide o tópico a partir do event; (b) **molda o payload** — extrai
  5 campos do ambiente do Sonarr.
- A notification **Webhook nativa** do Sonarr manda tudo pra **uma URL só** e com o **payload do
  Sonarr** (grande, aninhado). Daí o script: sem ele, cada event cairia no mesmo tópico e os
  consumidores teriam que garimpar o JSON do Sonarr.

Ou seja: hoje é **1 produtor → 1 endpoint → 1 script → 1 event/1 tópico**. O que falta é o hub
**receber o payload cru e rotear sozinho**.

## A proposta

Um endpoint de ingest **com roteamento** no hub — `POST /ingest` — governado por uma **table de
routes declarativa**:

```yaml
origem: sonarr                      # vem of_the header X-Webhook-Bus-Source or of_the próprio body
seletor: /eventType                 # JSON Pointer in_the body (the Sonarr manda "eventType")
routes:
  Download:          [media.imported]
  Upgrade:           [media.imported]
  Grab:              [episode.priority]
  SeriesAdd:         [media.added]
  SeriesDelete:      [series.removed]
  EpisodeFileDelete: [file.removed]
  Rename:            [file.renamed]
campos:                             # mapa of campos: preserva the contrato of_the consumidores
  title:    /series/title
  series_id: /series/id
  tvdb_id:   /series/tvdbId
  path:   /episodeFile/path
  season: /episodeFile/seasonNumber
  event:    /eventType
```

- **1 para N de verdade**: uma route pode apontar para **mais de um tópico** (`SeriesDelete:
  [series.removed, cleanup]`), que era exatamente o que o script fazia na mão.
- **O payload sai no mesmo formato de hoje** (os 5 campos) por causa do mapa `campos` — os
  consumidores não sabem que o script morreu.
- Sem route que case: cai num tópico `nao.classified` (observável, não se perde).
- `POST /events/{topic}` **continua existindo** (retrocompatível: o ptbr-subs e o que mais já
  publica direto seguem funcionando).

## O that muda after that isso existir

1. O Sonarr troca o **CustomScript por uma notification Webhook nativa**: todos os events, uma URL
   (`POST http://bus:8095/ingest`). **O `sonarr-bus-notify.sh` some** — and with it the último script
   dentro do container do Sonarr.
2. O roteamento deixa de ser código e passa a ser **config do hub** (versionada, num lugar só, junto
   da topologia em `scripts/bus-provision.py`).
3. A mesma estrutura serve qualquer produtor (Jellyseerr, Jellyfin): cada um ganha só uma table de
   routes — **zero script por integração**.
4. O `e2e-events.sh` que já exists vira a prova da migração: mesmos events → mesmos tópicos →
   mesmo payload.

## Pontos the decidir

- **Autenticação do ingest**: o webhook nativo do Sonarr **manda header custom** (o campo
  `headers`, do kind keyValueList, está no schema) — então dá pra autenticar por header quando/se
  quiser. Hoje o `/ingest` segue **sem auth**, igual ao `/events/{topic}` (postura de LAN interna).
- **Onde mora a table**: no `bus-provision.py` (junto da topologia, como hoje) ou num file
  próprio lido pelo hub na subida. A primeira é mais simples; a segunda deixa o hub reutilizável.
- **Um `/ingest` por origem ou um genérico**: um genérico (com `origem` no header/body) é menos
  endpoint e mais config; um por origem é mais explícito.
- **O `Test` da notification**: o script respondia; com o webhook nativo, o test passa a ser um
  `POST /ingest` de exemplo documentado.

## Ordem sugerida (each fase entregável sozinha)

1. Ingest com roteamento + mapa de campos + tests (o `/events/{topic}` intacto).
2. A table no `bus-provision.py` e o Sonarr ainda com o script (route e script publicando os
   mesmos tópicos — comparação lado a lado, sem quebrar nada).
3. Trocar a notification do Sonarr pela Webhook nativa e **desligar o script** (aqui ele morre).
4. Remover `sonarr-bus-notify.sh` do repo e do container; o `e2e-events.sh` passa a ser a regressão.
