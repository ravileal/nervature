Leia /home/ravi/AGENTS-DEVELOPMENT.md inteiro antes de começar.

# Métricas Prometheus — Implementation Plan

**Goal:** rota `GET /metrics/prometheus` em texto, reaproveitando `coletar_metrics`, sem quebrar `/metrics` JSON.

**Architecture:** handler em `src/api.rs`, formatter puro em `src/metrics_prometheus.rs` (testável) + rota em `src/api.rs`.

**Tech Stack:** Rust, axum, serde_json; sem novas dependências.

**Spec:** `docs/superpowers/specs/2026-12-09-prometheus-design.md`

## Global Constraints

- Reaproveitar `coletar_metrics`; nenhuma query SQL nova.
- Labels de baixa cardinalidade; escape correto; ordem determinística.
- `/metrics` JSON inalterado; sem OTel, sem novas deps, sem mudança de DB.
- Commits com paths explíticos; sem push.

## Review Focus

- Valores idênticos entre JSON e texto.
- Content-type e `# TYPE` corretos.
- Asserção negativa: nenhum label de alta cardinalidade.
- `/metrics` JSON byte-idêntico ao baseline.

## Tasks

- [x] **Step 1:** formatter puro + testes RED (valores, escape, ordem, TYPE, negativa de cardinalidade).
- [x] **Step 2:** rota em `src/api.rs` + teste de integração (200, content-type, 500 sem panic, JSON inalterado).
- [x] **Step 3:** E2E local, suíte 551 + 12 = 563 no merge, fmt, commit `feat(metrics): expose prometheus text endpoint`.

## Verificação final

Re-medição independente na `main` (`f3803b6`) com `CARGO_TARGET_DIR=/home/ravi/projects/.nervature-main-target` e `-- --test-threads=1`: 574 passed / 0 failed, RC=0, zero linhas `error:`. Rodada paralela falhou apenas em `nrv_chat_wait` por concorrência; teste isolado 7/0 e rodada serial 574/0.
