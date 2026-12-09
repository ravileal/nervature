Leia /home/ravi/AGENTS-DEVELOPMENT.md inteiro antes de começar.

# Métricas Prometheus — spec

## Intenção

Expor contadores do hub em formato Prometheus sem quebrar o `/metrics` JSON atual (usado por README e clientes existentes) e sem OTel SDK no hot path.

## Escopo

- Nova rota `GET /metrics/prometheus` com `Content-Type: text/plain; version=0.0.4; charset=utf-8`.
- Reaproveitar `coletar_metrics(&pool)` de `src/api.rs` — **nenhuma nova query SQL**.
- Formato: uma métrica por linha, `# TYPE <nome> counter` quando aplicável, nomes com prefixo `nervature_`, labels **só de baixa cardinalidade**:
  - `nervature_events_total`, `nervature_attempts_total`, `nervature_topics`, `nervature_subscribers`, `nervature_proxied_total` (sem labels).
  - `nervature_deliveries_total{status="..."}` (status vindo de `deliveries`, cardenalidade limitada).
  - `nervature_proxied_requests_total{destino="..."}` (destino vindo de `proxied`; se a cardinalidade for arbitrária, limitar a top N ou omitir o label — decisão do implementador, documentada).
- Escape de label conforme Prometheus (`\`, `"`, newline); valores inteiros.
- Falha de DB → `500`, nunca `panic`.

## Fora de escopo

Mudar `/metrics` JSON, adicionar dependências, OTel/OpenTelemetry, histogramas de latência com nova instrumentação, mudança de schema, publicar imagem, push.

## Testes (TDD com RED medido)

1. GET `/metrics/prometheus` devolve 200 e content-type texto.
2. Cada contador do JSON aparece com prefixo `nervature_` e valor idêntico.
3. Labels de `deliveries`/`proxied` escapados e com baixa cardinalidade; asserção negativa de label com valor arbitrário de alta cardinalidade.
4. `# TYPE` presente para contadores; linhas determinísticas (ordem estável).
5. DB falho → 500 sem panic.
6. `/metrics` JSON permanece byte-idêntico ao baseline.

## Critérios de aceite

- Suíte verde: baseline medido 551/0 na base `74d018a` + 12 testes novos (8 no formatter `metrics_prometheus` + 4 no teste de integração `prometheus_metrics`) = 563/0 no merge `f3803b6`. Re-medição independente na `main` (`f3803b6`) com `CARGO_TARGET_DIR=/home/ravi/projects/.nervature-main-target` e `-- --test-threads=1`: 574 passed / 0 failed, RC=0, zero linhas `error:`. Rodada paralela falhou apenas em `nrv_chat_wait` por concorrência; teste isolado 7/0 e rodada serial 574/0. `cargo fmt --check` nos arquivos da frente.
- E2E local: hub sobe, `/metrics` e `/metrics/prometheus` respondem; valores conferidos.
- Commit com paths explíticos `feat(metrics): expose prometheus text endpoint`.
- **Sem push.**
