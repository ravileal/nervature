Leia /home/ravi/AGENTS-DEVELOPMENT.md inteiro antes de começar.

# Rename de CI — Implementation Plan

**Goal:** renomear workflows para `ci.local.yml`/`release.local.yml` sem mudar comportamento.

**Architecture:** `git mv` + varredura de referências + script de verificação.

**Spec:** `docs/superpowers/specs/2026-12-09-ci-local-rename-design.md`

## Global Constraints

- `name:`, `on:` e `jobs:` inalterados; só o caminho muda.
- Nenhuma mudança em `src/`; suíte Rust 565/0 permanece.
- Commits com paths explíticos; sem push.

## Tasks

- [ ] **Step 1:** escrever `scripts/ci-rename-check.sh` e medir RED com os arquivos antigos.
- [ ] **Step 2:** `git mv` dos dois workflows; atualizar referências em README/docs/scripts.
- [ ] **Step 3:** GREEN no script; validar YAML; `git status` limpo.
- [ ] **Step 4:** commit `chore(ci): rename workflow files to *.local.yml`.
