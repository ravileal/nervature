# `nrv pipeline run` com prompt interativo — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** permitir que `nrv pipeline run` pergunte interativamente os campos declarados em `nerv.json` via `dialoguer`, com segredos em memória volátil no hub e fallback não interativo por `--input`/`--values`/env.

**Architecture:** `PipelineConfig.inputs` declara campos; CLI usa `Prompter` trait (real com `dialoguer`, fake em teste) e envia valores dentro de `input` de `NervRunRequest`; hub revalida contra o config do corpo, mascara segredo no DB e mantém valores reais em mapa temporário por `run_id` para injeção no stage.

**Tech Stack:** Rust, clap, dialoguer/console, serde, tokio, axum.

**Spec:** `docs/superpowers/specs/2026-12-11-nrv-interactive-input-design.md`

## Global Constraints

- Campos declarados no manifesto versionado; nenhum shell arbitrário; regex de comando inalterada.
- `dialoguer` como dependência normal; `Prompter` trait com fake determinístico nos testes.
- Token `x-mesh-token` obrigatório em `/nerv/*`; nunca em query/stdout/log.
- Segredo: memória volátil por `run_id`, `"***"` no `pipeline_runs.input`, `EVENT_HUB_INPUT_<NAME>` no stage; restart antes do stage = `secret_unavailable`.
- Sem TTY: `--input nome=valor`, `--values arquivo.json`, `NERVATURE_INPUT_<NAME>`; `--input` para secret rejeitado.
- Sem migration/new DB column; revalidação no hub contra config do corpo do `/nerv/run`.
- Sem push/merge/deploy/build de imagem sem autorização.

## Review Focus

- Segredo nunca em stdout/stderr/log/query/DB (Task 4).
- Restart antes do stage não deixa segredo persistido (Task 4).
- Sem TTY e sem fonte, erro 3 antes de POST (Task 3).
- Campo desconhecido rejeitado antes de `apply_text`/run (Task 2/Task 3).
- Pipeline sem `inputs` continua byte-idêntica (Task 1/Task 5).

---

### Task 1: schema de `inputs`

**Files:**
- Modify: `src/routes.rs` (`InputField`, `InputKind`, `PipelineConfig.inputs`)
- Test: `tests/pipeline_inputs_config.rs` (novo)

**Interfaces:**
- Produces: `InputField { name, label, kind, required, default, options, help }`; `InputKind` = `text|select|confirm|secret`; `PipelineConfig.inputs: Vec<InputField>`.

- [ ] **Step 1: escrever teste RED** — config sem `inputs` válida; campos positivos; `name` inválido, `label` vazio, `select` sem options, `default` fora de options, `secret` com default, duplicatas falham.
- [ ] **Step 2: rodar e confirmar RED** — `cargo test --test pipeline_inputs_config -v` → FAIL.
- [ ] **Step 3: implementar** — structs, validação em `PipelineConfig::validate`, serde defaults.
- [ ] **Step 4: rodar e confirmar GREEN** — `cargo test --test pipeline_inputs_config --test nginx_config -v` → PASS.
- [ ] **Step 5: commit** — `git add src/routes.rs tests/pipeline_inputs_config.rs && git commit -m "feat(config): declare pipeline input fields"`.

### Task 2: hub revalida e mascara segredos

**Files:**
- Modify: `src/nerv_api.rs`, `src/pipelines.rs`
- Test: `tests/nerv_api.rs` (estender)

**Interfaces:**
- Consumes: Task 1 `PipelineConfig.inputs`, `NervRunRequest.input`.
- Produces: validação de `inputs` no corpo; máscara `"***"` em `pipeline_runs.input`; mapa `run_id -> segredos`.

- [ ] **Step 1: escrever teste RED** — campo desconhecido → 400 antes de apply/run; tipo inválido → 400; `secret` no input → DB com `***`, valor real no mapa; pipeline sem `inputs` com input arbitrário continua 202.
- [ ] **Step 2: rodar e confirmar RED** — `cargo test --test nerv_api -v` → FAIL.
- [ ] **Step 3: implementar** — validação, máscara, `SecretStore` no worker.
- [ ] **Step 4: rodar e confirmar GREEN** — `cargo test --test nerv_api --test pipelines_trigger -v` → PASS.
- [ ] **Step 5: commit** — `git add src/nerv_api.rs src/pipelines.rs tests/nerv_api.rs && git commit -m "feat(hub): validate pipeline inputs and mask secrets"`.

### Task 3: injeção `EVENT_HUB_INPUT_*` no stage

**Files:**
- Modify: `src/pipelines.rs`
- Test: unitário em `src/pipelines.rs` + `tests/pipeline_inputs.rs` (novo)

**Interfaces:**
- Consumes: Task 2 `SecretStore`.
- Produces: `stage_env` inclui `EVENT_HUB_INPUT_<NOME>`; segredo injetado e removido após uso; restart sem segredo → `secret_unavailable`.

- [ ] **Step 1: escrever teste RED** — env com valor normal, env com segredo, segredo consumido uma vez, ausência após restart.
- [ ] **Step 2: rodar e confirmar RED** — `cargo test --lib pipelines::tests -v` → FAIL.
- [ ] **Step 3: implementar** — `stage_env` com extras, `SecretStore::take`, erro claro.
- [ ] **Step 4: rodar e confirmar GREEN** — `cargo test --lib pipelines::tests --test pipeline_inputs -v` → PASS.
- [ ] **Step 5: commit** — `git add src/pipelines.rs tests/pipeline_inputs.rs && git commit -m "feat(pipelines): inject declared inputs into stages"`.

### Task 4: CLI `dialoguer` e `Prompter`

**Files:**
- Modify: `Cargo.toml`, `src/bin/nervature-cli.rs`
- Test: `tests/nrv_pipeline_inputs.rs` (novo)

**Interfaces:**
- Produces: `trait Prompter`; impl real `DialoguerPrompter`; fake `FakePrompter`; flags `--input`, `--values`, `NERVATURE_INPUT_*`.

- [ ] **Step 1: escrever teste RED** — fake com text/select/confirm/secret; sem TTY sem valores → 3; `--input` secret → 3; `--values` JSON plano; precedência CLI > values > env > prompt > default.
- [ ] **Step 2: rodar e confirmar RED** — `cargo test --test nrv_pipeline_inputs -v` → FAIL.
- [ ] **Step 3: implementar** — dependência, trait, prompt, validação, normalização do corpo `input`.
- [ ] **Step 4: rodar e confirmar GREEN** — `cargo test --test nrv_pipeline_inputs --test nrv_pipeline_run -v` → PASS.
- [ ] **Step 5: commit** — `git add Cargo.toml Cargo.lock src/bin/nervature-cli.rs tests/nrv_pipeline_inputs.rs && git commit -m "feat(cli): prompt declared pipeline inputs"`.

### Task 5: vazamento e gate final

**Files:**
- Modify: `TODO.md`
- Test: suíte completa

- [ ] **Step 1: medir suíte** — `cargo test --no-fail-fast` com `CARGO_TARGET_DIR` em `/home` → 0 falhas; `git diff --check`.
- [ ] **Step 2: teste de vazamento** — stdout/stderr/URL/DB sem valor secreto; `--json` sem segredo.
- [ ] **Step 3: TODO com prova** — tasks `done` com comando/contagem.
- [ ] **Step 4: revisão final** — reviewer separado; sem merge/push/deploy.

## Self-review (contra a spec)

- Cobertura: schema (T1), hub (T2), stage (T3), CLI (T4), vazamento/gate (T5).
- Decisões: memória volátil, `--values` plano, `dialoguer` normal, revalidação no corpo, `input` existente.
- Review Focus pinado em T2–T5.
- Compatibilidade: sem `inputs`, pipeline inalterada.
