# Próximos passos — integração OpenTelemetry (A+C)

## Estado entregue nesta lane (`feat/otel-integration`)

- **A — hub:** módulo `otel`, opt-in por `--otel-enabled`/env, `--otel-endpoint`, `--otel-sample`, spans `nervature.proxy.client` e `nervature.executor.run`, `TRACEPARENT` W3C com flags reais no env do executor, mock feature-gated (`otel-mock`). Suíte: **591/0** sem feature e **592/0** com feature.
- **C — executor (preparação de artefatos):** `docker/Dockerfile.hub-executor-otel` deriva de `hub-executor:local`, instala o SDK, lê `TRACEPARENT` e cria `nervature.executor.task` com `service.name=nervature`; `docker/docker-compose.hub-otel.yml` mostra a troca para `hub-executor:local-otel`. São **referência**: não construídos, não aplicados e não executados.
- Verificação read-only: `scripts/otel-integration-check.sh` valida YAML, Dockerfile, ausência de alterações OTel em `/opt/stacks`, ausência de containers otel/jaeger/tempo e as duas suítes.
- Nenhuma alteração em chat, `/stream`, pipelines, mesh, config declarativa, protocolo ou imagem `nervature:local`. `/opt/stacks` intacto por esta frente.

## Pendência explícita — item B não escolhido

- **Backend central (B) não foi criado:** não há Tempo/Jaeger/OTLP collector persistente, nenhum container novo e nenhum compose de produção alterado. Sem esse backend, os spans exportados pelo hub e pelo executor de referência não têm destino durável — as medições de custo permanecem no spike anterior.
- Antes de qualquer rollout: decidir o backend, definir retenção/cardinalidade e validar o custo com `--otel-sample` em produção (o spike usou `1.0`; o padrão é `0.01`).
- O merge na `main` é do controller, após o review; esta lane não faz merge, deploy nem push.
