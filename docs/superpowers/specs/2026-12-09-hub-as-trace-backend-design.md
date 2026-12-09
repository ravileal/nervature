Leia /home/ravi/AGENTS-DEVELOPMENT.md inteiro antes de começar.

# Hub como backend de traces — design curto (aprovado pela opção A)

## Intenção

Fazer o próprio hub Nervature armazenar os spans do executor, sem backend externo. O hub já tem `spans`, `POST /trace/spans/ingest`, `/trace/<id>/spans` e `/trace/<id>/wide`; falta o executor escrever nesse endpoint em vez de exportar OTLP para `otel-collector:4317`.

**Dono único (ruling do controller):** o entrypoint do executor cria e posta `nervature.executor.task`. O hub apenas gera e propaga o `TRACEPARENT` no `docker run`; **não** cria nem insere esse span. Se hub e entrypoint escreverem, o trace fica com spans duplicados e `/wide` soma `phases_ms.executor` duas vezes.

## Approaches

- **A — ingest JSON (escolhida):** entrypoint do executor lê `TRACEPARENT`, mede o runner e posta um lote em `POST /trace/spans/ingest` com `x-mesh-token`. Reaproveita o contrato existente, não abre porta nova e permite remover o SDK OTLP da imagem.
- **B — receiver OTLP/gRPC no hub:** exige servidor gRPC, protobuf e tradução para `SpanRow`; mais código e uma porta nova para evitar um container. Descartada.
- **C — manter só o span da borda:** já é o estado atual; não responde ao pedido.

## Escopo

- `docker/Dockerfile.hub-executor-otel`: remover `pip install opentelemetry-*`; entrypoint Python com `urllib.request` (stdlib) lendo `TRACEPARENT`, `NERVATURE_TOKEN` e `NERVATURE_HUB_URL` do ambiente; monta span `nervature.executor.task` com `trace_id` igual, `parent_id` = span id recebido, `span_id` novo, `start_ns`/`duration_ns`, `status` e `error.message`; faz `POST` com `x-mesh-token` em header, nunca em URL/query/log; `flags=00` não envia span; timeout e retries curtos, descarto contado no stderr; shutdown drena antes de `sys.exit(code)`.
- Token: o compose do anime2 já tem `MESH_TOKEN` no `.env`; passar ao executor via `NERVATURE_TOKEN` no `environment` do hub e `--executor-env NERVATURE_TOKEN` na command. O hub já repassa variáveis de ambiente nomeadas aos executores (`env_do_executor`).
- Endpoint: `NERVATURE_HUB_URL` default `http://hub:8095` na rede do stack; variável passada por `--executor-env` ou default no entrypoint.
- Compose: adicionar `NERVATURE_TOKEN=${MESH_TOKEN:-}` e `NERVATURE_HUB_URL=${NERVATURE_HUB_URL:-http://hub:8095}` ao `environment` do service `hub`; adicionar `--executor-env NERVATURE_TOKEN` e `--executor-env NERVATURE_HUB_URL` à command. Não mexer no `plex`, no host 8097 nem em `/opt/stacks/anime2/.env`.
- Não criar backend, coletor, container novo ou porta nova. Não alterar o schema do hub, as rotas de leitura, o `/trace` de domínio, `/metrics`, chat, `/stream`, pipelines, mesh ou config declarativa.

## Fora de escopo

Tempo/Jaeger/Collector, push de imagem, deploy no host 8097, edição no plex, UI/dashboard, instrumentação de terceiros, retry sofisticado e propagação para fora do anime2.

## Critérios de aceite

- Imagem `hub-executor:local-otel` reconstruída sem dependências OTel, menor que a atual (~641 MiB).
- Executor com `TRACEPARENT flags=01` gera linha em `spans` com mesmo `trace_id` e `parent_id` correto; `flags=00` não gera linha.
- `POST /run` real gera **exatamente um** `nervature.executor.task` por run em `/spans`, no DB e em `/wide`; nenhum span é escrito pelo hub no ato do `docker run`.
- Token nunca em query/stdout/stderr; `401` sem token é tratado como drop com aviso sem valor.
- `TRACEPARENT` vazio é no-op silencioso; URL sem scheme e header inválido viram drop contado sem alterar o exit code do runner.
- `GET /trace/<trace_id>/spans` e `/wide` no hub retornam o span do executor com duração e status reais.
- Suíte verde, `bash -n`, validação de YAML e E2E local.
