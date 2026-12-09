# TODO — CI rename, fase 2 (lane `nervature-ci-rename`, branch `feat/ci-local-rename`)

Spec: `docs/superpowers/specs/2026-12-09-ci-local-rename-design.md`
Plano: `docs/superpowers/plans/2026-12-09-ci-local-rename.md`
Decisão do operador: `release.yml` NÃO é renomeado — os trusted publishers da PyPI (`nervature` e `full-event-hub`, owner `ravileal`, repo `nervature`) foram cadastrados com `workflow file release.yml`; renomear muda a identidade OIDC e quebra a publicação.

## Histórico — fase 1 (parcialmente supersedida)

- Commit `f223977` `chore(ci): rename workflow files to *.local.yml`: 6 arquivos, RED EXIT=1 → GREEN EXIT=0, PyYAML ok.
- Correção de evidência: o rascunho citava `07f340d`; o hash correto do commit é `f223977`.

## Fase 2 — correção

1. [done] Step 1 — reescrever o guard para o escopo só-CI e corrigir os findings do reviewer.
   - Prova (medida, ANTES): `bash scripts/ci-rename-check.sh` → EXIT=1, 4 falhas; `bash -n` ok. Estado: `ci.local.yml` presente, `ci.yml` ausente, `release.yml` ausente, `release.local.yml` presente, comentários órfãos em ambos os workflows.
2. [done] Step 2 — `git mv release.local.yml → release.yml`, restaurar conteúdo original, reverter comentários de `ci.local.yml`, atualizar spec/plano/README.
   - Prova (medida): `git show HEAD^:.github/workflows/release.yml | cmp - .github/workflows/release.yml` → idêntico; `name:`/`on:`/`jobs:` intactos; `git diff` em `ci.local.yml` mostra só 2 comentários revertidos; badge do README (`README.md:7`) aponta só para `ci.local.yml`; `git grep` → nenhuma ref viva a `ci.yml` ou `release.local.yml`.
3. [done] Step 3 — GREEN, sondas de validador e `git ls-files`, YAML, `git status`.
   - Prova (medida, DEPOIS): guard → EXIT=0 (RED foi EXIT=1, 4 falhas). PyYAML 6.0.3 parseou `ci.local.yml` e `release.yml` como `dict`. Sonda 1 (PATH sem PyYAML) → EXIT=1 com `YAML validator unavailable: PyYAML not importable` e nenhum `invalid YAML`. Sonda 2 (`git ls-files` com erro simulado) → EXIT=1 com `git ls-files failed`, sem GREEN. Exceções do guard documentadas na spec.
4. [done] Step 4 — commit `fix(ci): keep release workflow name for PyPI OIDC` com paths explíticos; sem push, sem merge.
   - Prova: `git log -1 --format=%s` confere; `git status --short` vazio após o commit.

Regras: `name:`/`on:`/`jobs:` inalterados; zero mudança em `src/`; suíte Rust 565/0; um escritor por worktree; sem push.
