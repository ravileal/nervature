Leia /home/ravi/AGENTS-DEVELOPMENT.md inteiro antes de começar.

# Rename de CI — Implementation Plan (corrigido: release preservado)

**Goal:** renomear somente `ci.yml` → `ci.local.yml` sem mudar comportamento; manter `release.yml` por exigência da identidade OIDC dos trusted publishers da PyPI.

**Architecture:** `git mv` + varredura de referências + script de verificação.

**Spec:** `docs/superpowers/specs/2026-12-09-ci-local-rename-design.md`

## Global Constraints

- `name:`, `on:` e `jobs:` inalterados; só o caminho do CI muda.
- `release.yml` permanece byte-idêntico; `release.local.yml` não pode existir.
- Nenhuma mudança em `src/`; suíte Rust 565/0 permanece.
- Commits com paths explíticos; sem push, sem merge.

## Tasks

- [x] **Step 1:** reescrever `scripts/ci-rename-check.sh` para o escopo só-CI e corrigir findings do reviewer (exceções documentadas, validador ausente ≠ YAML inválido, `git ls-files` com erro fecha o gate). RED medido: EXIT=1, 4 falhas no estado ainda quebrado.
- [x] **Step 2:** `git mv release.local.yml → release.yml`, restaurar conteúdo original, reverter comentários de `ci.local.yml`, atualizar spec/plano/README. Release byte-idêntico ao original (`cmp` ok); badge só em `ci.local.yml`.
- [x] **Step 3:** GREEN no script; sondas de validador e `git ls-files`; validar YAML; `git status` limpo. GREEN medido: EXIT=0 (RED EXIT=1, 4 falhas); sonda sem PyYAML → EXIT=1 "validador indisponível"; sonda com `git ls-files` falso → EXIT=1.
- [x] **Step 4:** commit `fix(ci): keep release workflow name for PyPI OIDC` com paths explíticos. Números e evidência em `TODO.ci-rename.md`.
