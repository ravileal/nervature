# Replicação de mDNS pela mesh — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development. Steps use `- [ ]`.

**Goal:** `ConfigManifest` transporta o bloco `mdns`; o dono aplica e publica, os demais hubs apenas transportam a revisão sem publicar.

**Architecture:** `mdns: Option<MdnsConfig>` com `skip_serializing_if`, preenchido no `propose`; validação antes de mutar; apply remoto com gate `author_node_id == node_id`; head promovido depois do apply apenas quando o bloco existe.

**Tech Stack:** Rust, serde, axum, tokio, mesh revisions.

**Spec:** `docs/superpowers/specs/2026-12-13-mesh-mdns-replication-design.md`

## Global Constraints

- Rollout lockstep: host, anime2 e Plex na versão nova antes do primeiro `propose` com `mdns`.
- `skip_serializing_if` preserva hash das revisões sem bloco; `MESH_SCHEMA_VERSION` não muda.
- Consumer não guarda nem publica o bloco; `AppState.mdns_config` local permanece intocável.
- Gate por autor (`author_node_id == node_id`), não por namespace.
- O gate por autor é **convenção operacional, não fronteira de segurança**: o token mesh é compartilhado, então um peer com o token pode alegar autor (sem privilégio novo). Assinatura por nó fora desta frente.
- Pull (`mesh_sync`) provisiona e promove head, mas **não** aplica mDNS: dono aplica em `propose`/ingest; pull não é via de recuperação.
- `enabled:false` no manifesto replicado é ausência: nunca retira o publisher do dono.
- Falha no apply do dono: erro, head anterior preservado.
- `propose` manual; sem job automático.
- Reordenação do head só para revisões com `mdns`.
- Nenhum segredo/token em log; sem merge/push/deploy sem autorização.

## Review Focus

- Revisão antiga sem `mdns` mantém hash idêntico (T1).
- Revisão com `mdns` inválido não muta DB nem publishers (T1/T2).
- Peer de terceiro no namespace local não altera mDNS (T2).
- Consumer recebe revisão sem subir `spawn_count` (T3).
- Dono aplica e publica sem restart; falha não promove head (T3).
- Peer com o token pode alegar autor e aplicar (limitação medida, não fronteira) (T4).
- Pull provisiona sem publicar; `enabled:false` replicado não retira publisher (T4).

---

### Task 1: schema e validação

**Files:** Modify `src/mesh.rs`; Test: `tests/mesh_mdns_manifest.rs` (novo).

**Interfaces:** Produces `ConfigManifest.mdns: Option<MdnsConfig>`.

- [ ] **Step 1: teste RED** — serialização com/sem bloco; hash da revisão sem bloco idêntico ao anterior; bloco inválido rejeitado por `validate_manifest`.
- [ ] **Step 2: medir RED.**
- [ ] **Step 3: implementar** campo com `#[serde(default, skip_serializing_if = "Option::is_none")]`, validação condicional.
- [ ] **Step 4: medir GREEN** + `cargo test --test api_mesh -v`.
- [ ] **Step 5: commit.**

### Task 2: propose e consumer

**Files:** Modify `src/api_mesh.rs`, `src/mesh_sync.rs`; Test: `tests/mesh_mdns_apply.rs` (novo).

**Interfaces:** Consumes T1. Produces caminho de apply com gate de autor.

- [ ] **Step 1: teste RED** — `manifest_from_routes` preenche quando `enabled`; revisão com bloco de terceiro não aplica; consumer não publica; revisão inválida não muta.
- [ ] **Step 2: medir RED.**
- [ ] **Step 3: implementar** preenchimento, `manifest_to_events_config` preserva, apply remoto com `author_node_id` e ordem de head só quando bloco existe.
- [ ] **Step 4: medir GREEN** + testes de mesh existentes.
- [ ] **Step 5: commit.**

### Task 3: apply no dono e E2E

**Files:** Modify `src/config_reload.rs`, `src/api_mesh.rs`; Test: `tests/mesh_mdns_owner.rs` (novo).

**Interfaces:** Consumes T2. Produces `apply_mdns` `pub(crate)` e falha travando head.

- [ ] **Step 1: teste RED** — dono aplica/publica sem restart; falha do apply mantém head anterior; consumer `spawn_count` estável.
- [ ] **Step 2: medir RED.**
- [ ] **Step 3: implementar** chamada no dono, tratamento de erro sem promover head.
- [ ] **Step 4: medir GREEN** + suíte completa serial.
- [ ] **Step 5: commit.**

### Task 4: gate final

- [ ] **Step 1: E2E** com três hubs fake: propose no host, revisão chega no Plex e anime2 sem publicar; `nrv mdns address` no host segue correto.
- [ ] **Step 2: suíte completa serial + `git diff --check` + fmt.**
- [ ] **Step 3: revisão final separada; sem merge/push/deploy.**

## Self-review

- Spec coverage: schema (T1), propose/consumer (T2), dono (T3), gate (T4).
- Review Focus pinado em T1–T3.
- Rollout lockstep registrado como pré-requisito de deploy, não de código.
