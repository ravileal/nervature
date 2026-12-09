# OTel no hub do anime2 — contrato operacional

Documento de referência. O artefato `docker/anime2-hub-otel-override.yml` **não foi aplicado**:
nenhum stack foi recriado, nenhuma imagem foi construída ou publicada.

## Como o flag afeta o hub

O hub do anime2 é o binário `nervature` (imagem `nervature:local`). O rastreamento é **opt-in**:

- `--otel-enabled` — liga o OTel no processo do hub. Default `false`. Sem ele não há
  exporter, nenhum header `traceparent` é injetado e nenhum span novo é criado.
- `--otel-endpoint <url>` — endpoint OTLP/**gRPC** do coletor (`with_tonic()` em
  `src/otel.rs`); a porta padrão é `4317`. A porta `4318` é OTLP/HTTP e **não** é
  usada por este exporter. Flag vence `OTEL_EXPORTER_OTLP_ENDPOINT` e
  `NERVATURE_OTEL_ENDPOINT`. Endpoint vazio desliga o exporter sem pânico.
- `--otel-sample <f64>` — razão de amostragem. Default **`0.01`**. Flag vence
  `NERVATURE_OTEL_SAMPLE`; valor inválido cai para `0.01`.

Com opt-in ativo, o hub usa `service.name = nervature` e emite os spans
`nervature.proxy.client`, `nervature.executor.run`, `nervature.get_trace` e
`nervature.ingest_event`. O span `nervature.executor.run` envolve a chamada Docker
de execução do executor e registra `status`/`error.message` quando há falha. O mesmo
contexto ativo fornece o `TRACEPARENT` (W3C) injetado no container do executor.

## Endpoint configurável

No override de referência o valor é:

```
--otel-endpoint ${OTEL_EXPORTER_OTLP_ENDPOINT:-http://127.0.0.1:4317}
```

O default `http://127.0.0.1:4317` serve apenas para POC local. Em produção o valor
deve apontar para um coletor OTLP alcançável pelo container do hub, definido na
variável `OTEL_EXPORTER_OTLP_ENDPOINT` do ambiente do compose. O sampler segue
fixado em `0.01` no override (`--otel-sample 0.01`).

## Divisão com o executor

O hub **não** repassa o endpoint OTLP ao executor: ele injeta somente `TRACEPARENT`
no `Env` do container. Por isso o SDK dentro do executor tentaria `127.0.0.1:4317`
dentro do próprio container e falharia. A stack real precisa acrescentar, na command
do hub, a opção de ambiente do executor:

```
--executor-env OTEL_EXPORTER_OTLP_ENDPOINT
```

O argumento é apenas o **nome** da variável: o hub lê o valor do próprio ambiente
(`std::env::var(name)` em `src/destinations/command.rs`). Por isso o compose real
deve declarar `OTEL_EXPORTER_OTLP_ENDPOINT` no `environment` do service `hub` com o
endereço gRPC do coletor. Escrever `NOME=valor` no `--executor-env` não funciona: o
hub procuraria uma variável com esse nome literal e apenas avisaria que está ausente.

Essa troca pertence à frente do executor (`docker/anime2-executor-otel-override.yml`,
imagem `hub-executor:local-otel`). Este arquivo mantém `--executor-image hub-executor:local`
e não altera a imagem do executor nem a imagem `nervature:local`.

## O que NÃO foi feito

- **Backend B:** nenhum Jaeger/Tempo central, nenhum coletor persistente e nenhum
  terceiro hub exportando. Backend central ficou fora de escopo por decisão do operador.
- **Deploy:** nenhuma mudança em `/opt/stacks`, nenhum `docker compose up`, nenhum
  container recriado e nenhum serviço reiniciado.
- **Push:** nenhum `docker build`/`tag`/`push` de imagem. O merge destes documentos
  na `main` ocorreu depois, apenas como integração — sem deploy nem aplicação em stack.
- Nenhuma alteração em `src/`, chat, `/stream`, pipelines, mesh, config declarativa,
  protocolo, ou nas imagens `nervature:local` / `hub-executor:local`.

## Validação deste artefato

O YAML de referência foi validado com `yaml.safe_load` (PyYAML). O arquivo foi
preparado na frente `feat/anime2-otel-hub`, integrado em `feat/anime2-otel` e depois
mesclado na `main`; não é carregado por nenhum stack em produção.
