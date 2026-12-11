# `nrv pipeline run/update` Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** permitir que `nrv pipeline run` leia `./nerv.json` ou uma fonte HTTPS/GitHub pinada, aplique o manifesto no hub e dispare a pipeline, com `nrv update <nome>` para re-buscar a fonte salva.

**Architecture:** CLI faz o fetch e envia o conteúdo validado ao hub; hub persiste a fonte em `nerv_sources`, aplica via `repo_config::apply_text` e dispara a pipeline existente. Rotas `/nerv/*` e `/pipelines/*/run` passam a exigir token configurado (fail closed).

**Tech Stack:** Rust (axum, clap, serde, reqwest, sqlx), SQLite, GitHub raw URL.

**Spec:** `docs/superpowers/specs/2026-12-11-nrv-pipeline-manifest-design.md`

**Status:** implementado na branch `feat/nrv-pipeline-manifest` (18 commits a partir de `ff3776e`); gate final no HEAD `1f57a38`: 915 passed / 0 failed / 0 ignored em 84 alvos. `setup-apply` validado só por parse; sem deploy/push/merge.

## Global Constraints

- Manifesto é `RepoConfigFile` JSON; nenhum comando shell arbitrário; regex de comando inalterada.
- Token `x-mesh-token` obrigatório em `/nerv/*` e `/pipelines/*/run`; sem token configurado = 401; nunca em query/log/stdout.
- Fonte externa só HTTPS; allowlist de domínio/repos no hub; ref pinado; hash SHA256 registrado.
- `nerv.json` default no diretório atual; `--from` substitui; `--name` nome lógico da fonte.
- `nrv update <nome>` re-busca, valida hash e reaplica; divergência de hash exige `--force`.
- Reutilizar `apply_text` e o motor de pipelines; sem `setup.sh` direto; sem push/merge/deploy sem autorização.

## Review Focus

- Sem token: rotas `/nerv/*` e `/pipelines/*/run` devem 401, não abrir (Task 3).
- URL fora da allowlist: não pode sair token nem aplicar config (Task 2/Task 3).
- Hash diverge no `update`: sem `--force`, deve abortar sem reaplicar (Task 5).
- Manifesto inválido: erro antes de tocar SQLite ou disparar run (Task 1/Task 3).
- Pipeline disparada com nome inexistente: 404 claro, sem criar run órfão (Task 4).

---

### Task 1: schema de fontes e allowlist

**Files:**
- Modify: `src/routes.rs` (`NervSourcesConfig`, `NervSourceRule`)
- Modify: `src/repo_config.rs` (campo `nerv_sources`, validação, `to_events_config`)
- Test: `tests/nerv_sources_config.rs` (novo)

**Interfaces:**
- Produces: `NervSourcesConfig { allowed: Vec<NervSourceRule> }`; `NervSourceRule { domain: String, repos: Vec<String> }`; `RepoConfigFile.nerv_sources: NervSourcesConfig`; `EventsConfig.nerv_sources`.

- [ ] **Step 1: escrever teste RED** — config antiga sem bloco válida; bloco com `domain=https://github.com` e `repos=[ravileal/nervature]` parseia; domínio sem https, repo vazio, duplicatas falham; `deny_unknown_fields` preservado.
- [ ] **Step 2: rodar e confirmar RED** — `cargo test --test nerv_sources_config -v` → FAIL.
- [ ] **Step 3: implementar** — structs, defaults, validação, propagação; `scan_for_secrets` cobre serialização.
- [ ] **Step 4: rodar e confirmar GREEN** — `cargo test --test nerv_sources_config --test nginx_config -v` → PASS.
- [ ] **Step 5: commit** — `git add src/routes.rs src/repo_config.rs tests/nerv_sources_config.rs && git commit -m "feat(config): add nerv sources allowlist"`.

### Task 2: persistência `nerv_sources`

**Files:**
- Modify: `src/db/migration.rs`
- Modify: `src/db/nerv_sources.rs` (novo)
- Modify: `src/db/mod.rs`
- Test: `tests/nerv_sources_db.rs` (novo)

**Interfaces:**
- Produces: `NervSource { name, kind, source, git_ref, manifest_path, hash, updated_at }`; `AgentNervSourcesStore::upsert`, `get`, `list`.

- [ ] **Step 1: escrever teste RED** — round-trip por nome; upsert atualiza hash/ref; nomes distintos independentes; tabela criada em `init` repetido.
- [ ] **Step 2: rodar e confirmar RED** — `cargo test --test nerv_sources_db -v` → FAIL.
- [ ] **Step 3: implementar** — DDL idempotente no `SCHEMA`, store com pool, validação de nome.
- [ ] **Step 4: rodar e confirmar GREEN** — `cargo test --test nerv_sources_db --test agent_chat_stream_db -v` → PASS.
- [ ] **Step 5: commit** — paths explíticos, mensagem `feat(db): persist nerv source manifests`.

### Task 3: rotas `/nerv/*` com auth fail closed

**Files:**
- Modify: `src/api.rs`, `src/main.rs`, `src/api_pipelines.rs`
- Test: `tests/nerv_api.rs` (novo)

**Interfaces:**
- Consumes: Task 1 allowlist, Task 2 store.
- Produces: `POST /nerv/run`, `GET /nerv/source?name=`, `POST /nerv/update`; guard `require_configured_token` em `/nerv/*` e `/pipelines/*/run`.

- [ ] **Step 1: escrever teste RED** — sem token configurado → 401 em `/nerv/run` e `/pipelines/{slug}/run`; com token errado → 401; `?token=` não autentica; fonte fora da allowlist → 400; manifesto inválido → 400 sem gravar.
- [ ] **Step 2: rodar e confirmar RED** — `cargo test --test nerv_api -v` → FAIL.
- [ ] **Step 3: implementar** — rotas, guard fail closed, validação de allowlist/hash, `apply_text`, disparo da pipeline via `worker.request`, persistência da fonte.
- [ ] **Step 4: rodar e confirmar GREEN** — `cargo test --test nerv_api --test nginx_api -v` → PASS.
- [ ] **Step 5: commit** — `git add src/api.rs src/main.rs src/api_pipelines.rs tests/nerv_api.rs && git commit -m "feat(hub): expose nrv manifest run with fail-closed token"`.

### Task 4: CLI `nrv pipeline run`

**Files:**
- Modify: `src/bin/nervature-cli.rs`
- Test: `tests/nrv_pipeline_run.rs` (novo)

**Interfaces:**
- Consumes: Task 3 `/nerv/run`.
- Produces: `Command::Pipeline { command: PipelineCommand::Run { slug, from, name } }`; fetch local (`./nerv.json`) ou HTTPS/GitHub raw; envia `{namespace, config, name, source}`.

- [ ] **Step 1: escrever teste RED** — sem `nerv.json` → 3; `--from` fora da allowlist → 4; fake 202 com `run_id` → imprime JSON; token nunca em URL/stdout; `--name` persistido.
- [ ] **Step 2: rodar e confirmar RED** — `cargo test --test nrv_pipeline_run -v` → FAIL.
- [ ] **Step 3: implementar** — fetch com reqwest no CLI, validação de HTTPS/allowlist local espelhada, `request_json`, `print_json`.
- [ ] **Step 4: rodar e confirmar GREEN** — `cargo test --test nrv_pipeline_run --test nrv_nginx -v` → PASS.
- [ ] **Step 5: commit** — `git add src/bin/nervature-cli.rs tests/nrv_pipeline_run.rs && git commit -m "feat(cli): add nrv pipeline run"`.

### Task 5: CLI `nrv update <nome>` e confiança de hash

**Files:**
- Modify: `src/bin/nervature-cli.rs`, `src/api.rs`
- Test: `tests/nrv_update.rs` (novo)

**Interfaces:**
- Consumes: Task 2 store, Task 3 `/nerv/update`.
- Produces: `Command::Update { name, force }`; hub re-busca fonte salva e compara hash.

- [ ] **Step 1: escrever teste RED** — mesmo hash → 200 sem reaplicar; hash divergente sem `--force` → 409 `{error:"hash_mismatch"}`; com `--force` → 202; fonte removida do allowlist → 400.
- [ ] **Step 2: rodar e confirmar RED** — `cargo test --test nrv_update -v` → FAIL.
- [ ] **Step 3: implementar** — re-fetch no hub (reqwest), comparação de hash, `--force`, atualização do registro.
- [ ] **Step 4: rodar e confirmar GREEN** — `cargo test --test nrv_update --test nrv_pipeline_run -v` → PASS.
- [ ] **Step 5: commit** — `git add src/bin/nervature-cli.rs src/api.rs tests/nrv_update.rs && git commit -m "feat(cli): add nrv update with hash pin"`.

### Task 6: manifesto de setup versionado e gate final

**Files:**
- Create: `media-stack/nerv.setup.json` (paths explíticos, fora do run? ver decisão do operador)
- Modify: `TODO.md`
- Test: suíte completa

**Interfaces:**
- Consumes: Tasks 1–5.
- Produces: pipeline `setup-apply` no manifesto com stages `pipeline-sync-stack`-like + restart via helper; sem `setup.sh` direto.

- [ ] **Step 1: escrever manifesto de exemplo** — uma pipeline `setup-apply`, stages declarados com comandos da allowlist, ambiente e outputs; validação por `nrv config validate`/manifest parse.
- [ ] **Step 2: medir suíte completa** — `cargo test --no-fail-fast` com target em `/home` → 0 falhas; `git diff --check`.
- [ ] **Step 3: TODO com status medido** — tasks `done` só com prova.
- [ ] **Step 4: commit e revisão final** — paths explíticos; reviewer separado; sem merge/push/deploy.

## Self-review (contra a spec)

- Cobertura: allowlist/schema (T1), persistência (T2), rotas/auth (T3), CLI run (T4), update/hash (T5), manifesto/gate (T6).
- Riscos do Review Focus pinados em T1–T5.
- Tipos consistentes: `NervSource`, `NervSourcesConfig`, `NervSourceRule`.
- Auth fail closed antes da CLI — conforme aprovado.
- Deploy/merge/push não incluídos.
