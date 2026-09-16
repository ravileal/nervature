# Estudo: ingest com roteamento — sair do 1:1 e aposentar o hook do Sonarr

## O que está 1:1 hoje

O hub já faz fan-out (1 evento → N assinantes). O gargalo é **antes** dele:

- A notification do Sonarr é um **CustomScript** que roda um script; o script faz **duas coisas que
  são do hub**: (a) **roteia** — decide o tópico a partir do evento; (b) **molda o payload** — extrai
  5 campos do ambiente do Sonarr.
- A notification **Webhook nativa** do Sonarr manda tudo pra **uma URL só** e com o **payload do
  Sonarr** (grande, aninhado). Daí o script: sem ele, cada evento cairia no mesmo tópico e os
  consumidores teriam que garimpar o JSON do Sonarr.

Ou seja: hoje é **1 produtor → 1 endpoint → 1 script → 1 evento/1 tópico**. O que falta é o hub
**receber o payload cru e rotear sozinho**.

## A proposta

Um endpoint de ingest **com roteamento** no hub — `POST /ingest` — governado por uma **tabela de
rotas declarativa**:

```yaml
origem: sonarr                      # vem do header X-Webhook-Bus-Fonte ou do próprio corpo
seletor: /eventType                 # JSON Pointer no corpo (o Sonarr manda "eventType")
rotas:
  Download:          [midia.importada]
  Upgrade:           [midia.importada]
  Grab:              [episodio.prioridade]
  SeriesAdd:         [midia.adicionada]
  SeriesDelete:      [serie.removida]
  EpisodeFileDelete: [arquivo.removido]
  Rename:            [arquivo.renomeado]
campos:                             # mapa de campos: preserva o contrato dos consumidores
  titulo:    /series/title
  series_id: /series/id
  tvdb_id:   /series/tvdbId
  caminho:   /episodeFile/path
  temporada: /episodeFile/seasonNumber
  evento:    /eventType
```

- **1 para N de verdade**: uma rota pode apontar para **mais de um tópico** (`SeriesDelete:
  [serie.removida, limpeza]`), que era exatamente o que o script fazia na mão.
- **O payload sai no mesmo formato de hoje** (os 5 campos) por causa do mapa `campos` — os
  consumidores não sabem que o script morreu.
- Sem rota que case: cai num tópico `nao.classificado` (observável, não se perde).
- `POST /eventos/{topico}` **continua existindo** (retrocompatível: o ptbr-subs e o que mais já
  publica direto seguem funcionando).

## O que muda depois que isso existir

1. O Sonarr troca o **CustomScript por uma notification Webhook nativa**: todos os eventos, uma URL
   (`POST http://bus:8095/ingest`). **O `sonarr-bus-notify.sh` some** — e com ele o último script
   dentro do container do Sonarr.
2. O roteamento deixa de ser código e passa a ser **config do hub** (versionada, num lugar só, junto
   da topologia em `scripts/bus-provisionar.py`).
3. A mesma estrutura serve qualquer produtor (Jellyseerr, Jellyfin): cada um ganha só uma tabela de
   rotas — **zero script por integração**.
4. O `e2e-eventos.sh` que já existe vira a prova da migração: mesmos eventos → mesmos tópicos →
   mesmo payload.

## Pontos a decidir

- **Autenticação do ingest**: o webhook nativo do Sonarr **manda header custom** (o campo
  `headers`, do tipo keyValueList, está no schema) — então dá pra autenticar por header quando/se
  quiser. Hoje o `/ingest` segue **sem auth**, igual ao `/eventos/{topico}` (postura de LAN interna).
- **Onde mora a tabela**: no `bus-provisionar.py` (junto da topologia, como hoje) ou num arquivo
  próprio lido pelo hub na subida. A primeira é mais simples; a segunda deixa o hub reutilizável.
- **Um `/ingest` por origem ou um genérico**: um genérico (com `origem` no header/corpo) é menos
  endpoint e mais config; um por origem é mais explícito.
- **O `Test` da notification**: o script respondia; com o webhook nativo, o teste passa a ser um
  `POST /ingest` de exemplo documentado.

## Ordem sugerida (cada fase entregável sozinha)

1. Ingest com roteamento + mapa de campos + testes (o `/eventos/{topico}` intacto).
2. A tabela no `bus-provisionar.py` e o Sonarr ainda com o script (rota e script publicando os
   mesmos tópicos — comparação lado a lado, sem quebrar nada).
3. Trocar a notification do Sonarr pela Webhook nativa e **desligar o script** (aqui ele morre).
4. Remover `sonarr-bus-notify.sh` do repo e do container; o `e2e-eventos.sh` passa a ser a regressão.
