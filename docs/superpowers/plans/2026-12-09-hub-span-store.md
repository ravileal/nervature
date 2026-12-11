# Hub Span Store Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development. Steps use checkbox (`- [ ]`) syntax.

**Goal:** armazenar spans técnicos no SQLite do hub e expor `/trace/<id>/spans`, `/trace/<id>/wide` e `POST /trace/spans/ingest`, sem backend externo.

**Architecture:** `src/spanstore.rs` é dono único de `SpanRow`, escrita em batch e leitura; `src/otel.rs` troca o exporter OTLP por um exporter que empurra lotes para uma fila tokio; `src/api.rs` registra as rotas com `x-mesh-token`. O child span do executor é criado no lado do hub no ato do `docker run` — **ruling supersedido**: hoje o dono é o entrypoint do executor via `POST /trace/spans/ingest`.

**Tech Stack:** Rust, axum 0.8, sqlx/sqlite, tokio, opentelemetry 0.33, tracing-opentelemetry 0.34.

**Spec:** `docs/superpowers/specs/2026-12-09-hub-span-store-design.md`

## Global Constraints

- Sem Collector, Jaeger, Tempo, container novo, deploy, push ou mudança em `/opt/stacks`.
- Service name `nervature`; `trace_id` W3C de 32 hex minúsculos; `span_id` 16 hex.
- Rotas: `GET /trace/domain?tvdb=` canônico (alias `/trace?tvdb=`), `GET /trace/<trace_id>/spans`, `GET /trace/<trace_id>/wide`, `POST /trace/spans/ingest`.
- Autenticação única: `x-mesh-token` via `require_mesh_token(&state, &headers)`; token nunca em query/URL/body/log/métrica.
- Opt-in `--otel-enabled`; desligado, tudo inerte e ingest responde `200 {"enabled":false,"accepted":0}` sem DB.
- Tabela `spans` com 10 colunas e índice por `trace_id`; **nenhuma** tabela `wide_events`; wide derivado na leitura.
- Retenção 7 dias, teto 512 MiB com checkpoint WAL; escrita nunca no hot path; fila limitada com descarte contado.
- Sem mudança em `/metrics` JSON, `/trace` de domínio, chat, `/stream`, pipelines, mesh, config ou imagem `nervature:local`.
- Commits com paths explíticos; execução subagent-driven com reviewer separado.

## Review Focus

- Token ausente/vazado em qualquer rota → 401 e nenhum vazamento (positiva e negativa).
- `--otel-enabled` desligado → nenhuma tabela/fila/escrita; rotas respondem estado desligado.
- `trace_id` inválido → 400 sem tocar no DB.
- Fila cheia e flush no shutdown → descarte contado, sem duplicata.
- `wide` derivado dos spans → mesmo `trace_id`, um objeto, fases como soma de durações.

---

### Task 1: SpanStore e exporter

**Files:** `src/spanstore.rs` (novo), `src/lib.rs`, `src/otel.rs`, `Cargo.toml`, `tests/spanstore.rs` (novo), `TODO.md`

**Interfaces:**
- Consumes: `configure()`, `enabled()` de `src/otel.rs`.
- Produces: `SpanRow` (10 campos), `SpanStore::insert_batch(Vec<SpanRow>) -> anyhow::Result<()>`, `SpanStore::by_trace_id(&str) -> anyhow::Result<Vec<SpanRow>>`, `WideEvent` e `wide(&str)`.

- [ ] **Step 1:** teste RED: schema/índice, `insert_batch` ordenado, `by_trace_id` com `trace_id` inválido, `enabled=false` não cria tabela.
- [ ] **Step 2:** confirmar RED e registrar no TODO na mesma ação.
- [ ] **Step 3:** implementar `SpanRow`, `SpanStore` e o exporter em `src/otel.rs` com canal tokio limitado; manter W3C/flags; remover export OTLP.
- [ ] **Step 4:** GREEN; suíte (baseline 591/0), fmt; commit `feat(spanstore): add sqlite span store and async exporter`.

### Task 2: Rotas de leitura e wide event

**Files:** `src/api.rs`, `tests/spanstore_routes.rs` (novo), `TODO.md`

**Interfaces:**
- Consumes: `SpanStore::by_trace_id`, `wide`.
- Produces: `GET /trace/<trace_id>/spans`, `GET /trace/<trace_id>/wide`.

- [ ] **Step 1:** teste RED: 200 com spans ordenados, 200 com wide de um objeto, 400 em `trace_id` inválido, 401 sem token, nenhum token em body/URL; desligado responde 200 estado "desligado".
- [ ] **Step 2:** confirmar RED.
- [ ] **Step 3:** registrar rotas em `src/api.rs` com `require_mesh_token`; `phases_ms` = soma de durações por prefixo; `status=error` se qualquer span erro; `attributes` com teto 32 chaves/4 KiB.
- [ ] **Step 4:** GREEN; suíte 591+N; commit `feat(spanstore): add span and wide read routes`.

### Task 3: Ingestão e child span do executor

**Files:** `src/api.rs`, `src/otel.rs`, `tests/spanstore_ingest.rs` (novo), `TODO.md`

**Interfaces:**
- Consumes: `SpanStore::insert_batch`, `require_mesh_token`.
- Produces: `POST /trace/spans/ingest`; helper `executor_child_span(traceparent: &str) -> Option<SpanRow>`.

- [ ] **Step 1:** teste RED: payload válido 202 com `accepted`, lote inválido 400 sem escrita parcial, sem token 401, acima de 256 spans 413, `u64→i64` overflow 400; `flags=01` gera filho com mesmo `trace_id`, `flags=00` não gera.
- [ ] **Step 2:** confirmar RED.
- [ ] **Step 3:** implementar rota e helper no lado do hub no ato do `docker run`; fila/retry/drop com contadores.
- [ ] **Step 4:** GREEN; suíte; commit `feat(spanstore): add ingest route and executor child span`.

### Task 4: Retenção, E2E e fechamento

**Files:** `src/spanstore.rs`, `scripts/spanstore-e2e.sh` (novo), `TODO.md`, `docs/roadmap-next.md`

- [ ] **Step 1:** retenção 7 dias, teto 512 MiB com checkpoint, contadores; teste RED/GREEN.
- [ ] **Step 2:** E2E local:habilitar, gerar requisição, ler `/spans` e `/wide`, desligar e provar inércia; `bash -n`.
- [ ] **Step 3:** review, merge na `main`, `cargo clean`, remoção de worktrees. **Sem push/deploy.**
