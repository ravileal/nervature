# Nginx plugin Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** adicionar ao nerv um plugin Nginx com três modos — `host-docker` (prioridade), `container` (atual) e `remote-nerv` (qualquer peer da mesh), com config versionada, `plan/apply/status`, CLI e plugin Docker separado.

**Architecture:** `RepoConfigFile`/`EventsConfig` ganham bloco `nginx`; `src/nginx_plugin.rs` faz render e comparação de hash; `src/docker_plugin.rs` faz lifecycle via Docker API; rotas `/nginx/*` e `nrv nginx ...` expõem plan/apply/status, com token obrigatório e fail closed. `setup.sh` mantém bootstrap no modo `container` e passa a validar no modo `host-docker`.

**Tech Stack:** Rust (axum, clap, serde, bollard), scripts Python do media-stack, Docker API.

**Spec:** `docs/superpowers/specs/2026-12-11-nginx-plugin-design.md`

## Global Constraints

- Três modos: `host-docker` (prioridade), `container`, `remote-nerv`; config versionada em `.event-hub.json`/`.yml`.
- Envelope/rotas existentes não mudam; token `x-mesh-token` obrigatório em `/nginx/*`, falha fechada (`401`) quando `--mesh-token` ausente; nunca em query/log/stdout.
- Plugin Docker ativo **somente** com flag explícita `--nginx-host-mode` **e** `--docker-socket` no nerv do host; `--nginx-host-mode` ausente no `anime2-hub`.
- Inputs de render vêm do schema `nginx.render`; nenhum `.env` implícito do stack.
- Health após recreate: `nginx -t` via `docker exec` **e** sonda HTTP em `instances[].health_url`; não depender de `State.Health`.
- Bootstrap: `setup.sh` gera o primeiro conf; só valida via `nrv nginx status` quando o plugin estiver ativo.
- `remote-nerv`: qualquer peer da mesh, mas só se `/nginx/status` responder `mode=host-docker` e `host_mode=true`; senão falha fechado.
- Rollback: backup do conf + hash antes de `apply`; restaurar e recriar se health falhar.
- Sem push/merge/deploy/build de imagem sem autorização; um escritor por worktree.

## Review Focus

- Token ausente: `/nginx/apply` e `/nginx/plan` devem fechar com 401, não abrir (Task 3).
- Flag `--nginx-host-mode` no container: plugin nunca escreve/recria dentro do `anime2-hub` (Task 2).
- Render sem `.env`: mudança no `.env` do stack não altera o conf gerado pelo nerv (Task 1).
- Peer remoto inválido: `mode=container`/`remote-nerv` ou sem plugin deve ser recusado sem escrita (Task 4).
- Bootstrap: primeira instalação sem nerv configurado não pode travar o `setup.sh` (Task 5).

---

### Task 1: bloco `nginx` na config versionada

**Files:**
- Modify: `src/routes.rs` (struct `NginxConfig`, `NginxInstanceConfig`, `NginxRenderConfig`, `NginxRemoteConfig`)
- Modify: `src/repo_config.rs` (campo, `to_events_config`, validação)
- Test: `tests/nginx_config.rs` (novo)

**Interfaces:**
- Produces: `NginxConfig { mode: NginxMode, instances: Vec<NginxInstanceConfig>, render: NginxRenderConfig, remote: Option<NginxRemoteConfig> }`; `NginxMode` = `host-docker|container|remote-nerv`; `EventsConfig.nginx: NginxConfig`.
- `NginxInstanceConfig { name, compose_project, service, config_path, health_url }`; `NginxRenderConfig { stack, player, lan_domain, vpn_domain, netns, name_prefix, headless }`; `NginxRemoteConfig { peer_name: Option<String>, base_url: Option<String> }`.

- [ ] **Step 1: escrever teste RED** — JSON antigo sem bloco `nginx` continua válido; bloco com `mode=host-docker` + 1 instance + render parseia e chega em `to_events_config`; modos inválidos, `config_path` relativo, nome inválido, `health_url` vazio e `remote` sem peer/base falham em `validate`.
- [ ] **Step 2: rodar e confirmar RED** — `cargo test --test nginx_config -v` → FAIL por tipo/campo ausente.
- [ ] **Step 3: implementar** — structs com `#[serde(default)]`, `deny_unknown_fields`, validação e propagação; `scan_for_secrets` já cobre serialização.
- [ ] **Step 4: rodar e confirmar GREEN** — `cargo test --test nginx_config --test repo_config_mdns -v` → PASS.
- [ ] **Step 5: commit** — `git add src/routes.rs src/repo_config.rs tests/nginx_config.rs && git commit -m "feat(config): add versioned nginx plugin block"`.

### Task 2: plugin Docker e gate host-only

**Files:**
- Create: `src/docker_plugin.rs`
- Modify: `src/lib.rs` (reexport)
- Test: `tests/docker_plugin.rs` (novo; fake Docker por trait)

**Interfaces:**
- Produces: `trait DockerControl { fn inspect(&self, project:&str, service:&str) -> Result<ContainerInfo, DockerError>; fn write_bind_file(&self, path:&Path, content:&str) -> Result<(), DockerError>; fn recreate(&self, project:&str, service:&str) -> Result<(), DockerError>; fn exec_ok(&self, project:&str, service:&str, cmd:&[&str]) -> Result<bool, DockerError>; }`
- `pub struct HostDockerPlugin` (feature/gate) e `pub struct NoOpDockerPlugin` (default, retorna erro `disabled`).

- [ ] **Step 1: escrever teste RED** — `NoOpDockerPlugin` recusa `write_bind_file`/`recreate`; `HostDockerPlugin` com fake registra chamadas na ordem `inspect → write → exec_ok(nginx -t) → recreate → exec_ok`; health HTTP falso impede rollback? (rollback na Task 5).
- [ ] **Step 2: rodar e confirmar RED** — `cargo test --test docker_plugin -v` → FAIL por módulo ausente.
- [ ] **Step 3: implementar** — trait + NoOp + HostDocker com `bollard`; sem subprocess `docker compose`; paths restritos a `config_path` validado na Task 1.
- [ ] **Step 4: rodar e confirmar GREEN** — `cargo test --test docker_plugin --lib -v` → PASS.
- [ ] **Step 5: commit** — `git add src/docker_plugin.rs src/lib.rs tests/docker_plugin.rs && git commit -m "feat(docker): add host-only container plugin"`.

### Task 3: rotas `/nginx/*` com token fail closed

**Files:**
- Modify: `src/api.rs`, `src/main.rs`
- Test: `tests/nginx_api.rs` (novo)

**Interfaces:**
- Consumes: Task 1 `NginxConfig`, Task 2 `DockerControl`.
- Produces: `GET /nginx/status`, `POST /nginx/plan`, `POST /nginx/apply`; handler `nginx_guard` que exige `mesh.token` configurado **e** header válido, senão 401.

- [ ] **Step 1: escrever teste RED** — sem token configurado → 401; com token errado → 401; com token válido → 200; `plan` não escreve arquivo; `apply` com fake Docker escreve/recria; `?token=` na query não autentica.
- [ ] **Step 2: rodar e confirmar RED** — `cargo test --test nginx_api -v` → FAIL (rotas ausentes).
- [ ] **Step 3: implementar** — rotas, guard fail closed, wiring do plugin no `AppState`, flag `--nginx-host-mode` em `main.rs` (default desligado). NoOp plugin em modo `container`/`remote-nerv`.
- [ ] **Step 4: rodar e confirmar GREEN** — `cargo test --test nginx_api --test api_mesh -v` → PASS, v1 intacto.
- [ ] **Step 5: commit** — `git add src/api.rs src/main.rs tests/nginx_api.rs && git commit -m "feat(nginx): expose plan, apply and status with fail-closed token"`.

### Task 4: modo `remote-nerv` via mesh

**Files:**
- Modify: `src/api.rs`, `src/nginx_plugin.rs` (criar se separado do Task 3)
- Test: `tests/nginx_remote.rs` (novo)

**Interfaces:**
- Consumes: Task 3 rotas; `GET /mesh/peers` (`api_mesh.rs:144`).
- Produces: `POST /nginx/plan|apply` com corpo `{peer, config}`; resolvedor `resolve_peer(name|base_url) -> Result<Url>`; checagem `/nginx/status` remoto exige `mode=host-docker` e `host_mode=true`.

- [ ] **Step 1: escrever teste RED** — peer com `mode=container` → 400 sem escrita; peer sem plugin → 400; peer válido com fake → 200 e repassa chamada; token local nunca vai em query/stdout.
- [ ] **Step 2: rodar e confirmar RED** — `cargo test --test nginx_remote -v` → FAIL.
- [ ] **Step 3: implementar** — resolvedor por `peer_name` em `GET /mesh/peers` ou `base_url` explícito; chamada com `x-mesh-token`; falha fechado.
- [ ] **Step 4: rodar e confirmar GREEN** — `cargo test --test nginx_remote --test nginx_api -v` → PASS.
- [ ] **Step 5: commit** — `git add src/api.rs src/nginx_plugin.rs tests/nginx_remote.rs && git commit -m "feat(nginx): proxy plan and apply to mesh peers"`.

### Task 5: CLI `nrv nginx` e bootstrap do setup

**Files:**
- Modify: `src/bin/nervature-cli.rs`
- Modify: `media-stack/setup.sh` (repo separado, só no modo host)
- Test: `tests/nrv_nginx.rs` (novo)

**Interfaces:**
- Consumes: Task 3/4 rotas.
- Produces: `Command::Nginx { command: NginxCommand::{Plan,Apply,Status} }`, `--peer <nome|url>`, `--json`; exit codes 0/3/4/1.

- [ ] **Step 1: escrever teste RED** — CLI sem token → 3; servidor 401 → 4; fake 200 com status → texto/JSON; `--peer` repassa; setup sem nerv configurado gera conf e sai 0.
- [ ] **Step 2: rodar e confirmar RED** — `cargo test --test nrv_nginx -v` → FAIL (subcomando ausente).
- [ ] **Step 3: implementar** — CLI e ajuste conservador do `setup.sh` (primeiro conf normal; validação só se `nrv nginx status` disponível). Sem dexar de gerar conf no fallback.
- [ ] **Step 4: rodar e confirmar GREEN** — `cargo test --test nrv_nginx --test nrv_chat_contract -v`; `bash -n setup.sh` no media-stack → PASS.
- [ ] **Step 5: commit** — paths explíticos nos dois repos, mensagens `feat(cli): add nrv nginx` e `chore(setup): defer to nginx plugin when available`. Sem push.

### Task 6: render, health/rollback e gate final

**Files:**
- Modify: `src/nginx_plugin.rs`, `src/docker_plugin.rs`
- Modify: `TODO.md`
- Test: `tests/nginx_render.rs` (novo)

**Interfaces:**
- Consumes: Tasks 1–5.
- Produces: `render(config:&NginxConfig) -> Result<String>` usando os scripts do repo com valores de `render`; `apply` com backup/hash, `nginx -t`, sonda HTTP e rollback.

- [ ] **Step 1: escrever teste RED** — mudança no `.env` do stack não muda o render; `nginx -t` falso dispara rollback; sonda HTTP falha dispara rollback; `status` mostra hash/último apply.
- [ ] **Step 2: rodar e confirmar RED** — `cargo test --test nginx_render -v` → FAIL.
- [ ] **Step 3: implementar** — render determinístico, backup, health duplo, rollback; `status` com hash/health.
- [ ] **Step 4: medir suíte completa** — `cargo test --no-fail-fast` com `CARGO_TARGET_DIR` em `/home` → 0 falhas; `rustfmt`/`git diff --check` nos paths tocados.
- [ ] **Step 5: commit e revisão final** — commit com paths explíticos; reviewer separado; sem merge/push/deploy.

## Self-review (contra a spec)

- Cobertura: schema (T1), Docker/gate (T2), rotas/token (T3), mesh remoto (T4), CLI/bootstrap (T5), render/health/rollback (T6).
- Decisões: fail closed, `--nginx-host-mode`, render pelo schema, health sem compose healthcheck, bootstrap com fallback, peer capability.
- Review Focus pinado em T1/T2/T3/T4/T5.
- Tipos consistentes: `NginxConfig`, `NginxMode`, `NginxInstanceConfig`, `DockerControl`, `resolve_peer`.
- Deploy não incluído; depende de autorização explícita.
