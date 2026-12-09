# OTel no hub do anime2 — contrato operacional

Documento de referência. O artefato `docker/anime2-hub-otel-override.yml` **não foi aplicado**:
nenhum stack foi recriado, nenhuma imagem foi construída ou publicada.

## Como o flag afeta o hub

O hub do anime2 é o binário `nervature` (imagem `nervature:local`). O rastreamento é **opt-in**:

- `--otel-enabled` — liga o OTel no processo do hub. Default `false`. Sem ele não há
  exporter, nenhum header `traceparent` é injetado e nenhum span novo é criado.
- `--otel-endpoint <url>` — endpoint OTLP/**gRPC** do coletor. Flag vence
  `OTEL_EXPORTER_OTLP_ENDPOINT` e `NERVATURE_OTEL_ENDPOINT`. Endpoint vazio desliga
  o exporter sem pânico. O exporter usa `with_tonic()` (`src/otel.rs`): a porta
  padrão é **4317** (OTLP/gRPC). A **4318** é OTLP/HTTP e **não** é o destino deste
  exporter.
- `--otel-sample <f64>` — razão de amostragem. Default **`0.01`**. Flag vence
  `NERVATURE_OTEL_SAMPLE`; valor inválido cai para `0.01`.

O override preserva 3 flags (`--db`, `--port`, `--executor-image`) e adiciona 3
(`--otel-enabled`, `--otel-endpoint`, `--otel-sample`): **6 flags / 11 tokens**.

Com opt-in ativo, o hub usa `service.name = nervature` e emite os spans
`nervature.proxy.client`, `nervature.executor.run`, `nervature.get_trace` e
`nervature.ingest_event`. O span `nervature.executor.run` envolve a chamada Docker
de execução do executor e registra `status`/`error.message` quando há falha. O mesmo
contexto ativo fornece o `TRACEPARENT` (W3C) injetado no container do executor.

## Endpoint configurável

No override de referência o valor é:

```
--otel-endpoint ${OTEL_EXPORTER_OTLP_ENDPOINT:-http://otel-collector:4317}
```

O default `http://otel-collector:4317` presume um coletor OTLP/gRPC no serviço
`otel-collector` da mesma rede do compose. Dentro do container, `127.0.0.1`
(ou `localhost`) é o próprio container e não alcança coletor algum, por isso não
serve como default. Em produção defina `OTEL_EXPORTER_OTLP_ENDPOINT` no
`environment` do serviço `hub` no compose real, apontando para um coletor
OTLP/gRPC **alcançável pelo container** (por exemplo, o nome do serviço na rede do
compose) na porta **4317**. O override repete a variável em `environment` para que
o mesmo valor fique disponível ao `--executor-env`, que a command real da stack
deve acrescentar (este fragmento não o inclui). O sampler segue fixado em `0.01`
no override (`--otel-sample 0.01`).

## Divisão com o executor

O hub **não** repassa o endpoint OTLP ao executor: ele injeta somente `TRACEPARENT`
no `Env` do container. Por isso o SDK dentro do executor tentaria `127.0.0.1:4317`
dentro do próprio container e falharia.

`--executor-env` aceita somente o **nome** da variável (`value_name = "NAME"` em
`src/main.rs`). O hub lê o valor no próprio ambiente do processo com
`std::env::var(name)` (`src/destinations/command.rs`) e repassa `NOME=valor` ao
container do executor. Portanto `--executor-env OTEL_EXPORTER_OTLP_ENDPOINT=...`
não é interpretado: a forma correta é só o nome, com o valor presente no ambiente
do serviço `hub`:

```
--executor-env OTEL_EXPORTER_OTLP_ENDPOINT
```

O compose real deve declarar `OTEL_EXPORTER_OTLP_ENDPOINT` no `environment` do
service `hub` com o endereço gRPC do coletor. Escrever `NOME=valor` no
`--executor-env` não funciona: o hub procuraria uma variável com esse nome literal
e apenas avisaria que está ausente. Isso **não** é a equivalência genérica do
Docker, em que `docker run -e NOME` e `-e NOME=valor` são duas formas válidas.
Neste hub o contrato é name-only: não há repasse de `NOME=valor` na própria flag, e
o valor vem do ambiente do processo do hub.

Essa troca pertence à frente do executor (`docker/anime2-executor-otel-override.yml`,
imagem `hub-executor:local-otel`). Este arquivo mantém `--executor-image hub-executor:local`
e não altera a imagem do executor nem a imagem `nervature:local`.

## O que NÃO foi feito

- **Backend B:** nenhum Jaeger/Tempo central, nenhum coletor persistente e nenhum
  terceiro hub exportando. Backend central ficou fora de escopo por decisão do operador.
- **Deploy:** nenhuma mudança em `/opt/stacks`, nenhum `docker compose up`, nenhum
  container recriado e nenhum serviço reiniciado.
- **Push:** nenhum `docker build`/`tag`/`push` de imagem nesta frente; a
  convergência da branch é tratada fora deste documento.
- Nenhuma alteração em `src/`, chat, `/stream`, pipelines, mesh, config declarativa,
  protocolo, ou nas imagens `nervature:local` / `hub-executor:local`.

## Validação deste artefato

O YAML de referência foi validado com `yaml.safe_load` (PyYAML). O arquivo é um
fragmento de referência do repositório e não é carregado automaticamente por
nenhum stack: só entra em uso quando referenciado explicitamente no
`docker compose`.
