# Config reload online — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** `nrv config reload` faz o hub reler o `--config` e aplicar em runtime DB, mDNS, nginx e allowlist, reportando o que exige restart.

**Architecture:** `AppState` passa aguardar estado mutável (`RwLock`) para `routes`, `mdns_config` e `mdns`; um módulo `config_reload` valida com dry-run e aplica por seção sob um `Mutex`; a CLI chama `POST /config/reload` fail-closed.

**Tech Stack:** Rust, axum, tokio, std `RwLock`/`Mutex`, clap.

**Spec:** `docs/superpowers/specs/2026-12-12-config-reload-design.md`

## Global Constraints

- Token mesh fail-closed: 401 com token vazio/inválido; nunca em query, log ou stdout.
- Config inválida = 400 e nenhuma mutação (`validate()` + `provision::aplicar(dry_run=true)`).
- `prune=false` no reload; `recarga.send()` após aplicar DB.
- mDNS: `enabled` mudando cria/retira manager; flags legadas (`--mdns-backend`/`--mdns-name`) só são donas quando o bloco está desligado.
- nginx: reaplicar só se o bloco mudou; `mode`/`render.stack`/`host_mode`/bloco ausente → `requires_restart`.
- Falha parcial: continuar, responder 200 com `failed`; CLI exit 5 quando `failed` não vazio, exit 4 para erro HTTP/rede.
- Sem migration de DB; sem push/merge/deploy sem autorização.

## Review Focus

- Token vazio em `/config/reload` → 401, nenhuma escrita (Task 2).
- Config inválida que passa `validate()` mas falha no DB → nada mutado (Task 2).
- Troca de nome/IP mDNS sem restart e sem duplicar publishers (Task 3).
- Habilitar/desabilitar mDNS em runtime com flags legadas presentes (Task 3).
- Reload repetido não recria nginx; mudança de `mode` vira `requires_restart` (Task 4).
- Allowlist `nerv_sources` trocada sem restart (Task 5).

---

### Task 1: estado mutável no `AppState`

**Files:** Modify `src/api.rs`, `src/main.rs`, `src/api_mesh.rs`, `src/nerv_api.rs`. Test: `tests/config_reload_state.rs` (novo).

**Interfaces:**
- Produces: `AppState.routes: Arc<RwLock<Option<Arc<EventsConfig>>>>`, `AppState.config_path: PathBuf`, `AppState.reload_lock: Arc<Mutex<()>>`, `AppState.mdns_config: Arc<RwLock<MdnsConfig>>`, `AppState.mdns: Arc<RwLock<Option<Arc<MdnsManager>>>>`.

- [ ] **Step 1: escrever teste RED** que lê e troca `routes`/`mdns_config` via `RwLock` e confirma que o novo valor é visível sem reconstruir o estado.
- [ ] **Step 2: rodar e medir RED** — `cargo test --test config_reload_state -v` (falha por campos ausentes).
- [ ] **Step 3: mudar os campos e adaptar os 5 call sites** (`api.rs:1959`, `api_mesh.rs:1183,1801,2321`, `nerv_api.rs:186-190`) e o boot em `main.rs:280-340`, onde `config_path` é guardado.
- [ ] **Step 4: medir GREEN** — teste focal + `cargo test --test repo_config_api --test nginx_api --test mdns_address_api -v`.
- [ ] **Step 5: commit** com paths explíticos.

### Task 2: rota `POST /config/reload` com validação e relatório

**Files:** Create `src/config_reload.rs`; Modify `src/api.rs`, `src/lib.rs`. Test: `tests/config_reload.rs` (novo).

**Interfaces:**
- Consumes: Task 1 (`routes`, `config_path`, `reload_lock`).
- Produces: `ReloadReport { applied, unchanged, failed, requires_restart }`; `reload(state: &AppState) -> ReloadReport`; handler `config_reload::route`.

- [ ] **Step 1: teste RED** — 401 sem token; 400 com manifesto inválido e DB intacto; 200 com `applied:["db"]`, `recarga` sinalizado e conteúdo novo no DB.
- [ ] **Step 2: medir RED** — `cargo test --test config_reload -v`.
- [ ] **Step 3: implementar** `EventsConfig::load(config_path)` → `validate()` → `provision::aplicar(dry_run=true)` → `aplicar` real (`prune=false`) → `recarga.send()`, sob `reload_lock`. Guard fail-closed igual `/nginx/*`.
- [ ] **Step 4: medir GREEN** — teste focal + `cargo test --test repo_config_api --test nerv_api -v`.
- [ ] **Step 5: commit**.

### Task 3: mDNS reconcile e ligar/desligar em runtime

**Files:** Modify `src/mdns.rs`, `src/config_reload.rs`. Test: `tests/config_reload_mdns.rs` (novo).

**Interfaces:**
- Consumes: Task 1 (`mdns`, `mdns_config`), Task 2 (`reload`).
- Produces: `MdnsManager::reconcile_addresses(&self, cfg: &MdnsConfig) -> Result<()>`.

- [ ] **Step 1: teste RED** — trocar um nome sem restart (`spawn_count` estável, endereço novo); remover nome; `enabled` false→true com flags legadas ativas (gerenciado assume) e true→false (legado reassume).
- [ ] **Step 2: medir RED** — `cargo test --test config_reload_mdns -v`.
- [ ] **Step 3: implementar** `reconcile_addresses` comparando nome+domínio+endereço e `reload` criando/retirando manager conforme `enabled`; arbitragem com `args.mdns_backend`/`mdns_name` guardados no boot.
- [ ] **Step 4: medir GREEN** — teste focal + `cargo test --test mdns_lifecycle --test mdns_address_api -v`.
- [ ] **Step 5: commit**.

### Task 4: nginx incremental e config mutável

**Files:** Modify `src/nginx_plugin.rs`, `src/config_reload.rs`. Test: `tests/config_reload_nginx.rs` (novo).

**Interfaces:**
- Consumes: Task 2.
- Produces: `NginxRuntime::config(&self) -> NginxConfig` (clone), `NginxRuntime::apply_if_changed(&self, cfg: &NginxConfig) -> Result<bool>`.

- [ ] **Step 1: teste RED** — reload idêntico não chama apply; bloco alterado chama apply uma vez; `mode`/`render.stack` divergentes aparecem em `requires_restart`; bloco ausente também.
- [ ] **Step 2: medir RED** — `cargo test --test config_reload_nginx -v`.
- [ ] **Step 3: implementar** `config` como `RwLock<NginxConfig>` e `apply_if_changed` com backup/recreate existentes; `/nginx/status` e `/nginx/plan` leem a cópia nova.
- [ ] **Step 4: medir GREEN** — teste focal + `cargo test --test nginx_api --test nginx_config -v`.
- [ ] **Step 5: commit**.

### Task 5: allowlist, ephemeral e CLI

**Files:** Modify `src/config_reload.rs`, `src/bin/nervature-cli.rs`. Test: `tests/nrv_config_reload.rs` (novo).

**Interfaces:**
- Consumes: Tasks 2–4.
- Produces: `nrv config reload`; exit 0 sem `failed`, exit 5 com `failed`, exit 4 em erro HTTP.

- [ ] **Step 1: teste RED** — allowlist `nerv_sources` nova é usada por `/nerv/run` sem restart; `ephemeral.reconcile` chamado; CLI imprime relatório e exit codes.
- [ ] **Step 2: medir RED** — `cargo test --test nrv_config_reload -v`.
- [ ] **Step 3: implementar** troca final de `routes`/`mdns_config` + `ephemeral.reconcile`, e o subcomando CLI com `NERVATURE_TOKEN`.
- [ ] **Step 4: medir GREEN** — teste focal + `cargo test --test nerv_api --test nrv_update -v`.
- [ ] **Step 5: commit**.

### Task 6: gate final

- [ ] **Step 1: suíte completa** uma vez (`cargo test --no-fail-fast`, CARGO_TARGET_DIR em `/home`) e `git diff --check`.
- [ ] **Step 2: E2E** com hub fake: `nrv config reload` troca nome mDNS e allowlist sem restart; token e干净 `requires_restart`.
- [ ] **Step 3: revisão final** separada; sem merge/push/deploy.

## Self-review

- Spec coverage: estado (T1), auth/validação (T2), mDNS (T3), nginx (T4), allowlist/ephemeral/CLI (T5), gate (T6).
- Review Focus pinado em T2–T5.
- Tipos consistentes entre Tasks 1–5.
- Sem migration; contrato de falha parcial preservado.
