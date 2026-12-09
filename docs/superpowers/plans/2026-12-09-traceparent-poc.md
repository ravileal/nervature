# Traceparent POC Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development. Steps use checkbox (`- [ ]`) syntax.

**Goal:** estender a POC OTel para provar propagação `traceparent` hub → proxy → mock com span filho real e medir custo computacional.

**Architecture:** `src/otel_poc.rs` configura `TraceContextPropagator` e expõe `inject_current`; `src/proxy_server.rs` cria o client span e injeta o header antes do `send`; `src/bin/otel-poc-mock.rs` extrai o contexto e cria o span filho; o script E2E compara off/A/C e mede custo.

**Tech Stack:** Rust, axum 0.8, reqwest 0.12, opentelemetry 0.31 SDK, tracing-opentelemetry 0.32, Jaeger local.

**Spec:** `docs/superpowers/specs/2026-12-09-traceparent-poc-design.md`

## Global Constraints

- Sem merge/deploy/push/produção; tudo na worktree `nervature-otel-poc`, branch `feat/otel-poc`.
- Opt-in `NERVATURE_OTEL_POC=1`; sem ele, nenhum propagator, span ou header injetado.
- E2E usa `NERVATURE_OTEL_SAMPLE=1.0` e `OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:4317`.
- Client span `nervature.proxy.client`; mock span `nervature.mock.server`.
- Sem tocar em terceiros, chat, `/stream`, pipelines, mesh, config ou imagem dos hubs.
- Commits com paths explíticos.

## Review Focus

- Sem POC, nenhum `traceparent` vaza para o downstream (asserção negativa).
- `parent_id` do mock é o `span_id` do client, não o `trace_id` (falha comum).
- Client span cobre o `.send().await`, não é instante no entry.
- Mock cria span **real** via contexto extraído, não ecoa texto.
- Custos medidos nos três pontos e em três modos, com p50/p99 e CPU real.

---

### Task 1: Propagator, client span e mock

**Files:** `src/otel_poc.rs`, `src/proxy_server.rs`, `src/bin/otel-poc-mock.rs` (novo), `tests/otel_poc.rs`, `TODO.md`

**Interfaces:**
- Consumes: `otel_poc::init()`, `enabled()`, spans canônicos da POC anterior.
- Produces: `otel_poc::inject_current(&mut dyn opentelemetry::propagation::Injector)`; span `nervature.proxy.client`; binário `otel-poc-mock` com `GET /child` devolvendo `{trace_id, span_id, parent_id}` e `GET /echo` sem criar span.

- [ ] **Step 1:** teste RED: sem `TraceContextPropagator`, o header `traceparent` não contém `trace_id` válido; com ele, `extract` devolve o mesmo `trace_id` e `parent_id == span_id` do client.
- [ ] **Step 2:** confirmar RED e registrar no TODO na mesma ação.
- [ ] **Step 3:** configurar propagator em `init()`; implementar `inject_current`; criar span `nervature.proxy.client` envolvendo o `.send().await` em `src/proxy_server.rs:170-173` e injetar no `RequestBuilder`.
- [ ] **Step 4:** escrever `src/bin/otel-poc-mock.rs`: `/child` extrai o contexto com `TraceContextPropagator`, cria span `nervature.mock.server` filho e devolve os três ids; `/echo` só devolve o header recebido, sem span.
- [ ] **Step 5:** GREEN; suíte (baseline 581/0), `cargo fmt --check` nos arquivos da frente.
- [ ] **Step 6:** commit `feat(otel-poc): propagate traceparent through proxy to mock`.

### Task 2: E2E três modos e custo computacional

**Files:** `scripts/otel-poc-e2e.sh`, `docs/superpowers/reports/2026-12-09-otel-poc.md`, `TODO.md`

**Interfaces:**
- Consumes: binário `otel-poc-mock`, span `nervature.proxy.client`, endpoint `/child`.
- Produces: relatório com tabela off/A/C e números medidos.

- [ ] **Step 1:** adicionar modos `POC=off|A|C` ao script (A usa `/echo`, C usa `/child`), com config de proxy apontando para o mock e `trap` limpando hub, mock, Jaeger e tempdir.
- [ ] **Step 2:** asserir por modo: off sem `traceparent` e sem spans; A com client span e header presente, mock sem span; C com span filho, `trace_id` igual e `parent_id == span_id` do client.
- [ ] **Step 3:** medir p50/p99 da latência do proxy, RSS e tempo de CPU do hub ANTES/DURANTE/DEPOIS, duração do client span e tempo de inject/extract em µs; atualizar o relatório com números medidos e a lista do que ficou sem prova.
- [ ] **Step 4:** commit `feat(otel-poc): measure traceparent cost across three modes`.

### Task 3: Review final e decisão

- [ ] **Step 1:** reviewer separado lê o diff e o relatório, verifica None-produção e números medidos.
- [ ] **Step 2:** apresentar ao operador: manter spike, promover ou descartar. **Sem merge/push automáticos.**
