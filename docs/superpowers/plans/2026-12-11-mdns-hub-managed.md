# mDNS gerenciado pelo hub — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** fazer o hub nervature publicar os registros A `.local` do stack a partir de config versionada, substituindo os containers `mdns`/`dt-ab-mdns`, com CLI para resolver o endereço completo.

**Architecture:** `RepoConfigFile` ganha bloco `mdns` e o propaga via `EventsConfig` até o boot; um `AddressBackend` em `src/mdns.rs` roda `avahi-publish -a -R` via D-Bus do host com watchdog; API e CLI expõem a resolução. Deploy no anime2 fica como último task e **não é executado sem autorização explícita**.

**Tech Stack:** Rust (axum, clap, tokio, sqlx), avahi-tools/D-Bus no container, Compose.

**Spec:** `docs/superpowers/specs/2026-12-11-mdns-hub-managed-design.md`

## Global Constraints

- Com `mdns.enabled: true`, o bloco é dono único; flags legadas `--mdns-backend`/`--mdns-name` só valem sem bloco ativo, com `warn!` se ambas vierem juntas (ruling do controller).
- Envelope de chat e API existente não muda; rota nova `GET /mdns/address?name=<nome>` com `x-mesh-token`, nunca token em query/log.
- Nomes: `[a-z0-9._-]`, 1..63 bytes; domínio `ravipc-cachy.local` no anime2; IP `192.168.1.12` medido no host.
- `refresh_secs` padrão 15, intervalo 1..3600; watchdog republica se publisher morrer.
- Registros A: `avahi-publish -a -R <nome>.<domínio> <ip>`; avahi-daemon do host continua dono da 5353; sem segundo daemon.
- Não mexer no host, no stack `plex` nem no chat/wait; sem push/merge/deploy sem autorização.
- Deploy no anime2: desligar `mdns`/`dt-ab-mdns`, montar D-Bus no `anime2-hub`, imagem com `avahi-tools`.

## Review Focus

- Flags legadas + bloco ativo juntos: deve prevalecer o bloco, com warn, nunca dois backends (Task 3).
- IP errado: `hostname -i` no hub devolve `172.23.0.2`; o IP publicado deve vir do bloco (`192.168.1.12`), não do container (Task 2).
- Publisher morto ou IP mudou: watchdog deve republicar semperder nome (Task 2).
- Config antiga sem bloco `mdns`: continua válida por `deny_unknown_fields` + `#[serde(default)]` (Task 1).
- CLI sem token/404: erro claro e exit codes 0/3/4/1, sem vazar token (Task 4).

---

### Task 1: bloco `mdns` na config versionada

**Files:**
- Modify: `src/routes.rs` (struct `MdnsConfig`)
- Modify: `src/repo_config.rs` (campo, `to_events_config`, `validate`)
- Test: unitário em `src/repo_config.rs` ou `tests/repo_config_mdns.rs`

**Interfaces:**
- Produces: `routes::MdnsConfig { enabled: bool, names: Vec<String>, domain: String, address: String, refresh_secs: u64 }` (todos `#[serde(default)]` onde aplicável); `EventsConfig.mdns: MdnsConfig`.

- [ ] **Step 1: escrever teste RED** — JSON antigo sem `mdns` continua válido; bloco `enabled:true` com `names`, `domain`, `address`, `refresh_secs` parseia e chega em `to_events_config`; bloco com `names` vazio, domínio vazio, IP inválido ou `refresh_secs=0` falha em `validate`.
- [ ] **Step 2: rodar e confirmar RED** — `cargo test --test repo_config_mdns -v` → FAIL por campo ausente.
- [ ] **Step 3: implementar** — struct em `routes.rs`, campo em `RepoConfigFile` e `EventsConfig`, validação, propagação. `scan_for_secrets` já cobre o bloco por serialização.
- [ ] **Step 4: rodar e confirmar GREEN** — `cargo test --test repo_config_mdns --test repo_config --lib -v` → PASS.
- [ ] **Step 5: commit** — `git add src/routes.rs src/repo_config.rs tests/repo_config_mdns.rs && git commit -m "feat(config): add versioned mdns block"`.

### Task 2: backend de registros A e watchdog

**Files:**
- Modify: `src/mdns.rs`
- Test: `tests/mdns_address.rs` (novo)

**Interfaces:**
- Consumes: `routes::MdnsConfig`.
- Produces: `Backend::announce_address(&self, name, domain, address) -> Result<(), MdnsError>` (default `Err(InvalidState)`); `AddressBackend` implementa com `avahi-publish -a -R`; `MdnsManager::announce_addresses(&self, cfg: &MdnsConfig) -> Result<(), MdnsError>`; `MdnsManager::address_of(&self, name) -> Option<String>`.

- [ ] **Step 1: escrever teste RED** — com backend fake, `announce_addresses` registra um `announce_address` por nome; publisher morto dispara republicação; `withdraw` encerra todos; `address_of("plex")` devolve o IP do bloco.
- [ ] **Step 2: rodar e confirmar RED** — `cargo test --test mdns_address -v` → FAIL por método ausente.
- [ ] **Step 3: implementar** — estender trait com default, `AddressBackend` com `Vec<Child>`, watchdog `tokio::spawn` com `tokio::time::interval(refresh_secs)` e `try_wait`; fallback de `avahi-publish` ausente vira `warn!`/Failed, sem abortar hub.
- [ ] **Step 4: rodar e confirmar GREEN** — `cargo test --test mdns_address --test agent_chat_hub -v` → PASS, v1 intacto.
- [ ] **Step 5: commit** — `git add src/mdns.rs tests/mdns_address.rs && git commit -m "feat(mdns): publish A records with watchdog"`.

### Task 3: boot, API e imagem

**Files:**
- Modify: `src/main.rs`, `src/api.rs`, `Dockerfile`
- Modify: `media-stack/scripts/events.json` (bloco `mdns` com 16 nomes, domínio, IP)
- Test: `tests/mdns_address_api.rs` (novo)

**Interfaces:**
- Consumes: Task 1 `EventsConfig.mdns`, Task 2 `announce_addresses`/`address_of`.
- Produces: `AppState.mdns: Option<Arc<MdnsManager>>`; `GET /mdns/address?name=<nome>` → `{name,fqdn,address,domain}` ou 404 `not_found`.

- [ ] **Step 1: escrever teste RED** — com `mdns` ativo no config, boot cria manager e publica; GET com token válido devolve JSON; sem token → 401; nome ausente → 404; `?name=<n>&token=...` → 401.
- [ ] **Step 2: rodar e confirmar RED** — `cargo test --test mdns_address_api -v` → FAIL (rota/estado ausentes).
- [ ] **Step 3: implementar** — `AppState` ganha campo, `main` constrói manager do config com ruling de precedência, rota em `api.rs`, Dockerfile instala `avahi-tools`+`iproute2`, `media-stack/scripts/events.json` ganha bloco e `events-render.py` preserva chave (já preserva top-level).
- [ ] **Step 4: rodar e confirmar GREEN** — `cargo test --test mdns_address_api --test agent_chat_transports -v` → PASS; `python3 scripts/events-render.py` no flavor headless mantém `mdns` no output.
- [ ] **Step 5: commit** — paths explícitos, mensagem `feat(hub): serve managed mdns addresses`.

### Task 4: CLI `nrv mdns address`

**Files:**
- Modify: `src/bin/nervature-cli.rs`
- Test: `tests/nrv_mdns_address.rs` (novo)

**Interfaces:**
- Consumes: Task 3 endpoint.
- Produces: `Command::Mdns { command: MdnsCommand::Address { name } }`; saída texto `<fqdn> <address>` ou `--json` com o JSON do hub.

- [ ] **Step 1: escrever teste RED** — CLI com token do env e hub falso devolve fqdn/ip; `--json` imprime JSON; sem token → 3; 404 → 4; JSON inválido → 1.
- [ ] **Step 2: rodar e confirmar RED** — `cargo test --test nrv_mdns_address -v` → FAIL (comando ausente).
- [ ] **Step 3: implementar** — variante no enum, handler via `request_json`, `print_json` compacto, mapeamento de exit codes.
- [ ] **Step 4: rodar e confirmar GREEN** — `cargo test --test nrv_mdns_address --test nrv_chat_contract -v` → PASS.
- [ ] **Step 5: commit** — `git add src/bin/nervature-cli.rs tests/nrv_mdns_address.rs && git commit -m "feat(cli): add nrv mdns address"`.

### Task 5: gate final e runbook de deploy (sem executar)

**Files:**
- Modify: `TODO.md`
- Create: `docs/superpowers/specs/mdns-hub-managed-rollout.md`

- [ ] **Step 1: medir suíte completa** — `cargo test --no-fail-fast` com `CARGO_TARGET_DIR` em `/home` → 0 falhas; `git diff --check` limpo.
- [ ] **Step 2: escrever runbook** — imagem `nervature:local`, mount D-Bus no compose do anime2, parar `mdns`/`dt-ab-mdns`, validar `avahi-resolve -4 -n` e `nrv mdns address`, rollback para `sha256:216933d1…`.
- [ ] **Step 3: marcar TODO** — cada task `done` com comando/contagem; deploy fica `pending` até autorização.
- [ ] **Step 4: commit** — docs/TODO com mensagem `docs(mdns): record rollout runbook`.

## Self-review (contra a spec)

- Cobertura: config (T1), publicação/watchdog (T2), boot/API/imagem (T3), CLI (T4), rollout (T5).
- Rulings: precedência bloco > flags (T1/T3); IP do config, não `hostname -i` (T2/T3).
- Review Focus pinado em T1 (config antiga), T2 (IP/watchdog), T3 (flags+token), T4 (exit codes).
- Tipos consistentes: `MdnsConfig`, `EventsConfig.mdns`, `announce_address`, `address_of`.
- Deploy não executado: T5 só prepara runbook; autorização necessária.
