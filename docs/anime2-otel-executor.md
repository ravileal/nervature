# Contrato operacional — `hub-executor:local-otel` (anime2)

**Natureza: preparação.** Este documento descreve a imagem de referência do executor
instrumentado com OTel. Nesta task a imagem **não foi construída, não foi publicada
(push) e não foi deployada**. Os stacks reais (`/opt/stacks/anime2`, `/opt/stacks/plex`)
continuam com `hub-executor:local`. Nenhuma alteração foi aplicada em produção.

## Artefatos

- `docker/Dockerfile.hub-executor-otel` — derivado de `hub-executor:local`; instala
  `opentelemetry-api`, `opentelemetry-sdk` e `opentelemetry-exporter-otlp` (todos `1.36.0`)
  e troca o entrypoint por `/otel-entrypoint.py`.
- `docker/anime2-executor-otel-override.yml` — compose de referência: troca
  `hub-executor:local` por `hub-executor:local-otel` no service `hub` do anime2 e
  repassa o endpoint ao executor via `--executor-env`.

## Contrato da imagem

| Item | Valor |
| --- | --- |
| Imagem base | `hub-executor:local` (mesmo runner, mesmas dependências) |
| SDK | OpenTelemetry Python `1.36.0` + exporter OTLP/gRPC |
| `service.name` | `nervature` |
| Span filho | `nervature.executor.task` |
| Contexto pai | `TRACEPARENT` W3C (`00-<trace_id>-<span_id>-<flags>`) do ambiente |
| Entrypoint | `/otel-entrypoint.py` → cria o span e chama `python3 /runner.py` |
| Runner original | preservado; o span apenas envolve a execução |

### Leitura do `TRACEPARENT`

O hub, quando habilitado (`--otel-enabled`), injeta no container do executor o header
W3C `TRACEPARENT` com flags reais. O entrypoint faz o parse das 4 partes, valida a versão
`00` e monta um `SpanContext` remoto (`is_remote=True`), usado como contexto pai do span
`nervature.executor.task`. `trace_id` e `span_id` inválidos são descartados sem derrubar o
runner (o span é criado sem pai). Isso é o que liga o span do executor ao span
`nervature.executor.run` do hub na mesma trace.

### Endpoint do exporter — obrigatório via `--executor-env`

O hub **injeta somente `TRACEPARENT`**; ele não repassa `OTEL_EXPORTER_OTLP_ENDPOINT` ao
container. Dentro do executor, o default do SDK (`http://127.0.0.1:4317`, OTLP/gRPC)
aponta para o próprio container e não alcança o coletor. A stack real precisa repassar
**o nome** da variável — o hub lê o valor do próprio ambiente (`std::env::var(name)` em
`src/destinations/command.rs`), então `NOME=valor` no `--executor-env` não funciona:

```yaml
environment:
  OTEL_EXPORTER_OTLP_ENDPOINT: http://<coletor>:4317
command:
  - --executor-image
  - hub-executor:local-otel
  - --executor-env
  - OTEL_EXPORTER_OTLP_ENDPOINT
```

O valor deve ser o mesmo endpoint gRPC usado pelo hub. Sem esse repasse, os spans
`nervature.executor.task` são exportados para um destino inalcançável e perdidos.

## Dependência da frente hub

O `TRACEPARENT` só existe se o hub estiver com OTel habilitado. Este override executor
pressupõe a aplicação da frente hub (`docker/anime2-hub-otel-override.yml`,
`docs/anime2-otel-hub.md`: `--otel-enabled`, `--otel-endpoint`, `--otel-sample`). As duas
frentes são complementares e nenhuma foi aplicada a `/opt/stacks`.

## O que NÃO foi feito

- Nenhum `docker build` da imagem `hub-executor:local-otel`.
- Nenhum `docker push` / publicação em registry.
- Nenhum `docker compose up` / recreate de stack / deploy.
- Nenhuma alteração em `/opt/stacks`, em `src/`, em chat/stream/pipelines/
  mesh/config/protocolo ou na imagem `nervature:local`. O merge destes documentos na
  `main` ocorreu depois, apenas como integração — sem build, push ou deploy.
- Nenhum backend OTLP (Tempo/Jaeger) criado: sem ele não há destino durável para os spans.

## Validação permitida (read-only)

- YAML do override parseado com PyYAML.
- Conferência de que o diff toca apenas os dois paths desta frente.
- Nenhum container OTel/Jaeger/Tempo foi iniciado.
