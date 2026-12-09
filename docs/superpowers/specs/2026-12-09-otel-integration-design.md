Leia /home/ravi/AGENTS-DEVELOPMENT.md inteiro antes de começar.

# Integração OTel nos componentes do Nervature — design

## Intenção

Transformar o POC mergeado em feature preparada em dois componentes: **hub** (config, spans, propagação, span do executor no lado do cliente) e **executor de container** (SDK e span filho lido de `TRACEPARENT`). Backend e deploy ficam **fora de escopo** por decisão do operador (A+C sem B).

## Approaches consideradas

- **A — feature no hub:** renomear módulo, flags/config, remover mock do build padrão, span do executor no lado do hub. Sem container.
- **B — A + backend central:** Tempo/Jaeger persistente e três hubs exportando. **Não escolhida agora** — nenhum backend será criado.
- **C — B + executor instrumentado:** imagem própria com SDK e `TRACEPARENT` por env. Escolhida **em conjunto com A**, mas apenas como preparação de artefatos, sem alterar `/opt/stacks` nem imagens em produção.

## Escopo

### Hub
- Renomear `src/otel_poc.rs` → `src/otel.rs`; módulo exporta `enabled()`, `configure()`, `inject_current()`, `PocGuard` renomeado `OtelGuard`.
- Opt-in passa a ser flag `--otel-enabled` (default `false`), com `--otel-endpoint` (default vazio = exporter desligado) e `--otel-sample` (default `0.01`). Env `NERVATURE_OTEL_POC`/`NERVATURE_OTEL_SAMPLE`/`OTEL_EXPORTER_OTLP_ENDPOINT` continua como fallback, mas a flag vence.
- Nomes de span: `nervature.proxy.client`, `nervature.executor.run`, `nervature.get_trace`, `nervature.ingest_event`. Service name `nervature`.
- `nervature.executor.run` envolve a chamada Docker em `src/api.rs:1137`, com atributos `executor.image`, `executor.command`, `status` e `error.message` quando houver falha.
- `TRACEPARENT` é injetado no `Env` do container do executor a partir do contexto ativo — o mesmo header W3C que o proxy já usa.
- Binário `otel-poc-mock` passa a exigir a feature Cargo `otel-mock` (`required-features`), ficando fora do build padrão; testes que o usam rodam com a feature.

### Executor
- Artefato de build preparado no repo: `docker/Dockerfile.hub-executor-otel` derivado da imagem atual, com SDK OTel + `tracing-opentelemetry`, lendo `TRACEPARENT` do ambiente e criando span filho `nervature.executor.task`.
- Compose de exemplo `docker/docker-compose.hub-otel.yml` mostrando a substituição da tag `hub-executor:local` por `hub-executor:local-otel` — **arquivo de referência, não aplicado**.
- Nenhuma alteração em `/opt/stacks/anime2/setup.sh`, nos composes dos stacks ou em imagens publicadas.

## Fora de escopo

Backend OTLP, container novo, deploy, push, alteração em `/opt/stacks`, chat, `/stream`, pipelines, mesh, config declarativa, protocolo e imagem `nervature:local`.

## Critérios de aceite

- Suíte verde (baseline 586/0) com os novos testes; `cargo fmt --check` nos arquivos da frente.
- Sem `--otel-enabled`, nenhum exporter, nenhum `traceparent` e nenhum span novo — asserção negativa.
- Com opt-in, `nervature.executor.run` cobre a chamada Docker e o `TRACEPARENT` enviado ao container é válido.
- Dockerfile e compose de exemplo existem e são validados por `bash -n`/lint de YAML, sem serem aplicados.
- Review mútuo com `agent-novo` antes do merge; **sem push**.
