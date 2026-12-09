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

- [x] **Step 1:** escrever `scripts/ci-rename-check.sh` e medir RED com os arquivos antigos. RED medido: EXIT=1 (2 antigos presentes, 2 novos ausentes, 3 arquivos com refs pendentes).
- [x] **Step 2:** `git mv` dos dois workflows; atualizar referências em README/docs/scripts. Diff pós-rename mostra só 4 linhas de comentário; `name:`/`on:`/`jobs:` intactos.
- [x] **Step 3:** GREEN no script; validar YAML; `git status` limpo. GREEN medido: EXIT=0; PyYAML parseou ambos; zero refs pendentes.
- [x] **Step 4:** commit `chore(ci): rename workflow files to *.local.yml`. Números e evidência em `TODO.ci-rename.md`.
