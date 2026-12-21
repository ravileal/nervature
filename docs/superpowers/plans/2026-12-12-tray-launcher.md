# Launcher de scripts na bandeja — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** item de bandeja Rust multiplataforma com menu de scripts lido do nerv, disparando `POST /run` ao clicar.

**Architecture:** `EventsConfig.tray` declara rótulos e comandos; `GET /tray/menu` expõe a lista autenticada; o binário `nrv-tray` (`tray-icon`+`winit`, repo separado) lê a lista na abertura do menu e chama `POST /run` com o token do ambiente/config.

**Tech Stack:** Rust, axum, tray-icon, winit, reqwest, serde, tokio.

**Spec:** `docs/superpowers/specs/2026-12-12-tray-launcher-design.md`

## Global Constraints

- Token mesh nunca em argv/URL/log; `NERVATURE_TOKEN` preferencial, config por plataforma com modo restrito.
- `command` segue `^[a-z0-9][a-z0-9._-]*$`, 1..64; `label` 1..120; nomes duplicados recusados.
- `/tray/menu` usa guard fail-closed de `/nginx/*` (401 com token vazio/inválido), somente leitura.
- Filtro de existência do script no hub apenas quando `--executor-scripts` existe no filesystem do processo; sem montagem inventada.
- Menu dinâmico: nada hardcoded no cliente; nenhum segredo no repo.
- Aceitação Linux real; Windows/macOS por portabilidade de código. Sem push/merge/deploy sem autorização.

## Review Focus

- Token vazio/inválido em `/tray/menu` → 401, sem lista (T2).
- Config `tray` inválida (comando/regex, label, duplicata) recusada antes de qualquer leitura (T1).
- Item declarado mas script inexistente não aparece quando o diretório é legível (T2).
- Cliente não expõe token em argv/stdout e o clique gera exatamente um `POST /run` (T4).
- `nrv config reload` troca o menu sem restart do hub (T5).

---

### Task 1: schema `tray` no hub

**Files:** Modify `src/routes.rs`. Test: `tests/tray_config.rs` (novo).

**Interfaces:** Produces `TrayConfig { enabled: bool, items: Vec<TrayItem> }`, `TrayItem { command, label, timeout_ms }`, `EventsConfig.tray: TrayConfig` com `#[serde(default)]`.

- [ ] **Step 1: teste RED** — config sem `tray` válida; itens positivos; comando inválido, label vazio/>120, duplicata recusados.
- [ ] **Step 2: medir RED** — `cargo test --test tray_config -v` (falha por campo ausente).
- [ ] **Step 3: implementar** structs, validação em `EventsConfig::validate`, serde defaults.
- [ ] **Step 4: medir GREEN** — teste focal + `cargo test --test repo_config_api -v`.
- [ ] **Step 5: commit** com paths explíticos.

### Task 2: rota `GET /tray/menu`

**Files:** Create `src/tray_api.rs`; Modify `src/api.rs`, `src/lib.rs`. Test: `tests/tray_api.rs` (novo).

**Interfaces:** Consumes T1. Produces `TrayMenuItem { command, label, timeout_ms }`, handler `tray_api::menu`.

- [ ] **Step 1: teste RED** — 401 sem token; 200 com itens quando diretório legível; item inexistente omitido; diretório ausente devolve itens declarados; leitura de `AppState.routes` trocada por reload aparece sem restart.
- [ ] **Step 2: medir RED** — `cargo test --test tray_api -v`.
- [ ] **Step 3: implementar** rota com guard fail-closed, `RwLock` read, filtro por `Path::new(executor_scripts)` quando existir, log sem segredo.
- [ ] **Step 4: medir GREEN** — teste focal + `cargo test --test config_reload --test nginx_api -v`.
- [ ] **Step 5: commit**.

### Task 3: scaffold do cliente Rust

**Files:** Create repo `~/projects/nervature-tray` (`Cargo.toml`, `src/main.rs`, `src/config.rs`, `README.md`, `.gitignore`). Test: `src/config.rs` unit.

**Interfaces:** Produces `Config { base_url, token_source }`, `Config::load()`, flags `--base-url`, `--token`, `--install-autostart`, `--uninstall-autostart`, `--once`.

- [ ] **Step 1: teste RED** — config por plataforma, env `NERVATURE_TOKEN` sobre arquivo, token ausente = erro claro, sem token em argv no help.
- [ ] **Step 2: medir RED** — `cargo test -p nrv-tray -v` (novo repo, `cargo init`).
- [ ] **Step 3: implementar** `config.rs`, CLI (clap) e `Cargo.toml` com `tray-icon`, `winit`, `reqwest`, `serde`, `tokio`.
- [ ] **Step 4: medir GREEN** — `cargo test` e `cargo build --release`.
- [ ] **Step 5: commit** no repo novo.

### Task 4: bandeja, menu e disparo

**Files:** Modify `~/projects/nervature-tray/src/main.rs`; Create `src/tray.rs`, `src/hub.rs`. Test: `tests/tray_menu.rs` (novo).

**Interfaces:** Consumes T2/T3. Produces `hub::menu(&Config)`, `hub::run(&Config, command, timeout_ms)`, `tray::build(menu)`.

- [ ] **Step 1: teste RED** — com hub fake: menu na abertura, um clique = um POST `/run` com header e corpo certos, notificação com `exit_code`, falha HTTP não derruba o app.
- [ ] **Step 2: medir RED** — `cargo test --test tray_menu -v`.
- [ ] **Step 3: implementar** `tray-icon`+`winit`, `reqwest` com token do header, autostart por flags (`.desktop`/Run/LaunchAgent).
- [ ] **Step 4: medir GREEN** — teste focal + `cargo build --release`.
- [ ] **Step 5: commit** no repo do cliente.

### Task 5: integração Linux e gate final

- [ ] **Step 1: item temporário** — adicionar `tray.items` no `events.json` do host com script `hello.sh` no diretório `--executor-scripts`, aplicar via `nrv config reload`.
- [ ] **Step 2: E2E real** — iniciar `nrv-tray` no KDE/Wayland, abrir menu, clicar, provar POST `/run` no hub e notificação; remover item/script temporários.
- [ ] **Step 3: gate** — suíte completa nos dois repos, `git diff --check`, `cargo fmt`, revisão final separada; sem merge/push/deploy.

## Self-review

- Spec coverage: schema (T1), rota (T2), cliente (T3/T4), integração (T5).
- Review Focus pinado em T1–T5.
- Contrato de token e filtro preservado.
- Sem migration; binário Rust multiplataforma por código, verificado no Linux.
