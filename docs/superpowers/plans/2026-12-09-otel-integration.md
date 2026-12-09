# OTel Integration Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development. Steps use checkbox (`- [ ]`) syntax.

**Goal:** transformar o POC em feature preparada no hub e instrumentar o executor, sem backend, deploy ou mudança nos stacks.

**Architecture:** `src/otel.rs` (renomeado de `otel_poc`) expõe `configure`/`enabled`/`inject_current`/`traceparent_pair`/`OtelGuard`; `src/main.rs` passa flags; `src/proxy_server.rs` e `src/api.rs` consomem o módulo; mock fica atrás da feature `otel-mock`; artefatos em `docker/` preparam a imagem do executor sem aplicá-la.

**Tech Stack:** Rust, clap, opentelemetry 0.31 SDK, tracing-opentelemetry 0.32, Docker, YAML.

**Spec:** `docs/superpowers/specs/2026-12-09-otel-integration-design.md`

## Global Constraints

- Sem backend, container novo, deploy, push ou alteração em `/opt/stacks`.
- Sem `--otel-enabled`: nenhum exporter, nenhum `traceparent`, nenhum span novo.
- Flags vencem env: `--otel-enabled` OU `NERVATURE_OTEL_POC=1`; `--otel-endpoint` > `OTEL_EXPORTER_OTLP_ENDPOINT` > `NERVATURE_OTEL_ENDPOINT`; `--otel-sample` > `NERVATURE_OTEL_SAMPLE` > `0.01`.
- Service name `nervature`; spans `nervature.proxy.client`, `nervature.executor.run`, `nervature.get_trace`, `nervature.ingest_event`; span do executor filho `nervature.executor.task` lê `TRACEPARENT`.
- Mock `otel-poc-mock` exige `required-features = ["otel-mock"]`.
- Sem mudança em chat, `/stream`, pipelines, mesh, config declarativa, protocolo ou imagem `nervature:local`.
- Commits com paths explíticos.

## Review Focus

- Opt-in desligado é inert (asserção negativa em proxy e executor).
- Flags precedem env; endpoint vazio desliga exporter sem panico.
- `TRACEPARENT` no `Env` do container é o único e é válido.
- Span `nervature.executor.run` cobre o `.await` de `command::execute`, com erro quando falha.
- Dockerfiles/compose de exemplo não são aplicados e não criam container.

---

### Task 1: Módulo `otel`, flags e mock feature-gated

**Files:** `src/otel_poc.rs` → `src/otel.rs`, `src/lib.rs`, `src/main.rs`, `Cargo.toml`, `tests/otel_poc.rs` → `tests/otel.rs`, `TODO.md`

**Interfaces:**
- Consumes: `otel_poc::init()` e `enabled()` atuais.
- Produces: `otel::configure(enabled: bool, endpoint: Option<String>, sample: f64) -> anyhow::Result<Option<OtelGuard>>`; `otel::enabled() -> bool`; `otel::inject_current(&mut dyn Injector)`; `otel::traceparent_pair() -> Option<(String, String)>`; `OtelGuard` com `Drop`.

- [ ] **Step 1:** testes RED: flags vencem env; `enabled` falso sem flag/env; `configure(false, …)` não instala propagator nem exporter; `configure(true, None, …)` não chama `with_endpoint`; sample inválido cai para 0.01.
- [ ] **Step 2:** confirmar RED e registrar no TODO na mesma ação.
- [ ] **Step 3:** `git mv` do módulo e do teste; trocar `init()` por `configure(...)` com `AtomicBool` de estado; adicionar flags `--otel-enabled`, `--otel-endpoint`, `--otel-sample` em `src/main.rs` e resolver a precedência flag > env.
- [ ] **Step 4:** feature `otel-mock` no `Cargo.toml` com `[[bin]] required-features`; ajustar testes que usam o mock para exigir a feature.
- [ ] **Step 5:** GREEN; suíte (baseline 586/0), `cargo fmt --check` nos arquivos da frente, `cargo build --release` sem a feature não inclui o mock.
- [ ] **Step 6:** commit `feat(otel): promote poc module to opt-in feature`.

### Task 2: Span do executor e `TRACEPARENT`

**Files:** `src/api.rs`, `src/otel.rs`, `tests/otel.rs`, `TODO.md`

**Interfaces:**
- Consumes: `otel::enabled()`, `otel::traceparent_pair()`, `otel::executor_span(command: &str) -> Option<Span>`.
- Produces: env `TRACEPARENT` no container do executor; span `nervature.executor.run`.

- [ ] **Step 1:** teste RED: com opt-in desligado, `traceparent_pair()` retorna `None` e nenhum env `TRACEPARENT` é acrescentado; com opt-in, par válido `00-<32hex>-<16hex>-01`; executor span tem duração observável e `status=error` quando `command::execute` falha.
- [ ] **Step 2:** confirmar RED.
- [ ] **Step 3:** em `src/api.rs:1126-1148`, criar span `nervature.executor.run` mantido durante o `command::execute().await`, com atributos `executor.image`, `executor.command`, `status`, `error.message`; estender o `Vec<(String,String)>` de env com `TRACEPARENT`.
- [ ] **Step 4:** GREEN; suíte 586+N, fmt.
- [ ] **Step 5:** commit `feat(otel): trace executor runs and propagate traceparent`.

### Task 3: Artefatos do executor, verificação e merge

**Files:** `docker/Dockerfile.hub-executor-otel` (novo), `docker/docker-compose.hub-otel.yml` (novo), `scripts/otel-integration-check.sh` (novo), `TODO.md`, `docs/roadmap-next.md`

- [ ] **Step 1:** escrever Dockerfile derivado da imagem atual com SDK OTel e leitura de `TRACEPARENT`; compose de exemplo trocando a tag para `hub-executor:local-otel`.
- [ ] **Step 2:** script de verificação: YAML parseia, Dockerfile contém SDK e `TRACEPARENT`, nenhum container novo existe, `/opt/stacks` intacto; `bash -n`.
- [ ] **Step 3:** review mútuo com `agent-novo`; suíte verde; merge na `main`; `cargo clean`; **sem push**.
