# webhook-bus

POC de um hub de eventos por webhook em Rust + SQLite. Recebe eventos, faz
fan-out para N assinantes, entrega por HTTP com retry/backoff configurável por
assinante, registra tentativas, e aplica retenção com limpeza periódica.

## Stack

Rust 2021, tokio, axum 0.8, sqlx (SQLite WAL), reqwest (rustls), clap,
tracing, hmac/sha2/hex, chrono.

## Rodando

```bash
cargo run --release -- --porta 8095 --db ./bus.db
```

Flags:

| Flag              | Padrão    | Descrição                                             |
| ----------------- | --------- | ----------------------------------------------------- |
| `--porta`         | `8095`    | Porta HTTP                                            |
| `--db`            | `./bus.db`| Caminho do SQLite                                     |
| `--hmac-segredo`  | —         | Exige `X-Assinatura: sha256=<hex>` no `POST /eventos` |
| `--retencao-dias` | `30`      | Dias de retenção (`0` desliga)                        |
| `--backup-dir`    | —         | Diretório dos backups do SQLite (vazio desliga)       |
| `--backup-manter` | `7`       | Quantas cópias de backup manter na rotação            |
| `--rotas`         | —         | Tabela JSON de rotas do `POST /ingest` (vazio desliga) |

Docker:

```bash
docker build -t webhook-bus .
docker run --rm -p 8095:8095 -v "$PWD/data:/data" webhook-bus
```

## Endpoints

- `POST /eventos/{topico}` — publica um evento (JSON livre)
- `POST /ingest?origem=<nome>` — recebe o payload cru do produtor e roteia pelos tópicos (precisa de `--rotas`; sem auth)
- `POST /topicos` — cria tópico
- `GET  /topicos` — lista tópicos com assinantes
- `POST /topicos/{topico}/assinantes` — cria assinante
- `GET  /entregas?status=&topico=&limite=` — lista entregas
- `POST /entregas/{id}/reenviar` — reagenda uma entrega
- `GET  /saude` — health check
- `GET  /metricas` — contadores

## Exemplos com curl

Criar tópico:

```bash
curl -s -X POST localhost:8095/topicos \
  -H 'content-type: application/json' \
  -d '{"nome":"pedidos","descricao":"Eventos de pedido"}'
```

Criar assinante:

```bash
curl -s -X POST localhost:8095/topicos/pedidos/assinantes \
  -H 'content-type: application/json' \
  -d '{"nome":"crm","url":"http://localhost:9000/hook","segredo":"s3cr3t","max_tentativas":5,"backoff_ms":30000}'
```

Publicar evento:

```bash
curl -s -X POST localhost:8095/eventos/pedidos \
  -H 'content-type: application/json' \
  -H 'X-Idempotencia: pedido-123' \
  -d '{"pedido_id":123,"status":"criado"}'
```

Listar entregas:

```bash
curl -s 'localhost:8095/entregas?status=pendente&limite=10'
curl -s 'localhost:8095/entregas?topico=pedidos'
```

Reenviar uma entrega:

```bash
curl -s -X POST localhost:8095/entregas/1/reenviar
```

Métricas e saúde:

```bash
curl -s localhost:8095/metricas
curl -s localhost:8095/saude
```

Com segredo global (`--hmac-segredo`), assine o corpo cru:

```bash
CORPO='{"pedido_id":123}'
ASSINATURA="sha256=$(printf '%s' "$CORPO" | openssl dgst -sha256 -hmac 'meu-segredo' -r | cut -d' ' -f1)"
curl -s -X POST localhost:8095/eventos/pedidos \
  -H "X-Assinatura: $ASSINATURA" \
  -H 'content-type: application/json' \
  -d "$CORPO"
```

## Ingest com roteamento (`POST /ingest`)

Com `--rotas <arquivo.json>`, o hub recebe o **payload cru** de um produtor (ex.:
o webhook nativo do Sonarr) num endpoint único, decide os tópicos pela tabela
declarativa e publica **um evento por tópico** (mesmo conteúdo). Sem a flag, o
`/ingest` responde `404` — o roteamento fica desligado.

Não há autenticação no `/ingest` (uso interno, igual ao `POST /eventos/{topico}`
de hoje).

Tabela de rotas:

```json
{
  "produtores": {
    "sonarr": {
      "seletor": "/eventType",
      "rotas": {
        "Download":          ["midia.importada"],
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
        "temporada":   "/episodes/0/seasonNumber",
        "episodios":   "/episodes/0/episodeNumber",
        "download_id": "/downloadId"
      }
    }
  },
  "topico_padrao": "nao.classificado"
}
```

- `seletor` e cada valor de `campos` são **JSON Pointers** no corpo de entrada.
- Uma rota pode apontar para **N tópicos** (`"SeriesDelete": ["serie.removida", "limpeza"]`).
- **Campo ausente não é erro**: vira string vazia no payload de saída.
- Nada casou → publica em `topico_padrao` (vazio na config → `400`).
- O payload de saída leva `fonte` (a origem), os campos mapeados e `bruto` (o
  corpo original inteiro) — é o que permite conferir os paths em produção.
- `?origem=<nome>` escolhe o produtor quando a tabela tem mais de um; com um só,
  é opcional.
- Resposta: `202` com `{"evento_ids":[...],"topicos":[...]}`.

Paths conferidos contra o **webhook real do Sonarr v4**: `episodeFile` não tem
`seasonNumber` (a temporada vem de `episodes[0].seasonNumber`) e não existe
`release.episodeNumbers` (o número do episódio vem de
`episodes[0].episodeNumber`). O `eventType` chega em PascalCase (`Download`,
`Grab`, `SeriesAdd`, …) — um upgrade é `Download` com `isUpgrade: true`, não um
`eventType` separado.

```bash
curl -s -X POST 'localhost:8095/ingest?origem=sonarr' \
  -H 'content-type: application/json' \
  -d '{"eventType":"Download","series":{"id":42,"title":"Teste"},"episodes":[{"seasonNumber":1,"episodeNumber":3}],"episodeFile":{"path":"/tv/Teste/S01E03.mkv"},"downloadId":"ABC123"}'
```

## Comportamento

- Cada evento cria uma entrega `pendente` por assinante ativo.
- O dispatcher roda a cada 500 ms, pega até 20 entregas devidas em uma
  transação `BEGIN IMMEDIATE` e faz POST com timeout de 10 s.
- Falha: incrementa tentativas, agenda `backoff_ms * 2^(n-1)` com teto de 1 h
  (`falha_temporaria`) até `max_tentativas`; depois vira `falha_permanente`.
- Assinatura de entrega: `X-Webhook-Bus-Assinatura: sha256=<hmac do payload>`.
- Retenção remove entregas antigas, tentativas órfãs e eventos sem entregas,
  a cada 6 h e no boot, seguida de `PRAGMA wal_checkpoint(TRUNCATE)`.

## Operação

### Criar tópico e assinante

```bash
curl -s -X POST localhost:8095/topicos \
  -H 'content-type: application/json' \
  -d '{"nome":"pedidos","descricao":"Eventos de pedido"}'

curl -s -X POST localhost:8095/topicos/pedidos/assinantes \
  -H 'content-type: application/json' \
  -d '{"nome":"crm","url":"http://localhost:9000/hook","segredo":"s3cr3t","max_tentativas":5,"backoff_ms":30000}'
```

### Listar entregas que falharam

```bash
curl -s 'localhost:8095/entregas?status=falha_permanente&limite=50'
```

Outros status úteis: `pendente`, `em_entrega`, `falha_temporaria`, `entregue`.
Filtre também por tópico com `&topico=pedidos`.

### Reenviar uma entrega

```bash
curl -s -X POST localhost:8095/entregas/1/reenviar
```

Isso zera as tentativas e recoloca a entrega como `pendente`.

### Backup e restauração

O próprio hub faz backup consistente (usa `VACUUM INTO`, seguro com WAL ativo) a
cada 6 h, no mesmo tick da retenção. Ligue com `--backup-dir` (desligado por
padrão) e ajuste quantas cópias manter com `--backup-manter` (padrão 7):

```bash
cargo run --release -- --db ./bus.db --backup-dir ./backups --backup-manter 7
# backup: ./backups/bus-20260915-101530.db (128K)
```

O hub mantém as N cópias mais recentes e remove as antigas. Falha no backup
apenas loga o erro, sem derrubar o serviço.

`scripts/backup.sh` continua no repositório para uso manual/emergência
(fora do caminho normal), com a mesma semântica:

```bash
scripts/backup.sh ./bus.db ./backups 7
# backup: ./backups/bus-20260915-101530.db (128K)
```

Para restaurar:

1. pare o serviço (`docker compose stop webhook-bus` ou `Ctrl+C`/`SIGTERM`);
2. substitua o arquivo do banco pelo backup escolhido;
3. remova os arquivos WAL/SHM remanescentes (`rm -f bus.db-wal bus.db-shm`);
4. suba o serviço novamente (`docker compose up -d webhook-bus`).

```bash
cp ./backups/bus-20260915-101530.db ./bus.db
rm -f ./bus.db-wal ./bus.db-shm
```

### Contrato do consumidor

Cada POST entregue leva estes headers:

| Header                     | Descrição                                              |
| -------------------------- | ------------------------------------------------------ |
| `X-Webhook-Bus-Evento`     | ID estável do evento (`eventos.id`). Use para deduplicar. |
| `X-Webhook-Bus-Tentativa`  | Número da tentativa atual (1, 2, 3...).                |
| `X-Webhook-Bus-Assinatura` | `sha256=<hex>` do HMAC-SHA256 do corpo cru com o `segredo` do assinante. |

Validar a assinatura (comparação em tempo constante):

```bash
CORPO=$(cat corpo.json)   # corpo cru, byte a byte
ESPERADO="sha256=$(printf '%s' "$CORPO" | openssl dgst -sha256 -hmac 's3cr3t' -r | cut -d' ' -f1)"
test "$ESPERADO" = "$(cat header-assinatura.txt)" && echo "assinatura ok"
```

A entrega é **at-least-once**: um mesmo evento pode chegar mais de uma vez
(retry, reenvio manual ou recuperação após restart). Deduplique pela chave
`X-Webhook-Bus-Evento`, **nunca** pelo número da tentativa.

## Testes

```bash
cargo test
```
