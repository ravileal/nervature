Leia /home/ravi/AGENTS-DEVELOPMENT.md inteiro antes de começar.

# Expansão da POC OTel — `traceparent` e custo computacional

## Intenção

Provar propagação **de verdade** de contexto de trace do hub, pelo proxy, até um serviço downstream — e medir o custo computacional dessa propagação. Expansão da POC já existente, na mesma worktree/branch.

## Approaches

- **A — proxy apenas:** propagator no hub + `traceparent` injetado no request outbound + client span no proxy. Mostra a borda, mas não prova recebimento pelo outro lado.
- **B — proxy + executor:** A mais env no container do executor. Executor é Docker API e a imagem não tem SDK: só prova injeção, sem span interno. Descartada para esta medição.
- **C — A + downstream falso (aprovada):** A mais um mock HTTP que **extrai** o `traceparent`, cria um span filho real com esse contexto e devolve `trace_id`/`span_id`/`parent_id`. Prova `parent_id == span_id do client` — não basta ecoar o header.

## Constraints

- Mesma worktree `~/projects/.worktrees/nervature-otel-poc`, branch `feat/otel-poc`. **Sem merge na `main`, sem deploy, sem push, sem produção.**
- Opt-in anterior preservado: sem `NERVATURE_OTEL_POC=1`, nenhum span/propagator/injeção.
- Sem mudança em Sonarr/Plex/Transmission, chat, `/stream`, pipelines, mesh, config ou imagem dos hubs.
- E2E com `NERVATURE_OTEL_SAMPLE=1.0`; o sampler de produção (1%) continua fora de escopo.
- Mock roda só na lane, em porta livre, exporta para o mesmo Jaeger local da POC.

## Medição exigida

Comparar **off / A / C** com o mesmo número de requests:
- p50 e p99 da latência do request pelo proxy.
- RSS e **tempo de CPU** do processo do hub ANTES / DURANTE / DEPOIS.
- Duração do client span (`on_new_span` → `on_close`).
- Tempo de `inject` e `extract` em microssegundos.

## Critérios de aceite

- `POC=off`: nenhum span `nervature.*` e nenhum header `traceparent` no mock.
- `POC=A`: client span no proxy e `traceparent` presente no downstream; mock **não** cria span filho.
- `POC=C`: span filho no mock com `trace_id` igual ao do client e `parent_id` igual ao `span_id` do client — asserção positiva e negativa.
- Relatório com números medidos e lista explícita do que ficou sem prova (internais de terceiros e do executor).
- Suíte verde (baseline 581/0) e `cargo fmt --check` nos arquivos da frente.
