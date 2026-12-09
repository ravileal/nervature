# TODO — CI rename (lane `nervature-ci-rename`, branch `feat/ci-local-rename`)

Spec: `docs/superpowers/specs/2026-12-09-ci-local-rename-design.md`
Plano: `docs/superpowers/plans/2026-12-09-ci-local-rename.md`

1. [done] Step 1 — escrever `scripts/ci-rename-check.sh` e medir RED com os nomes antigos presentes.
   - Prova (medida, ANTES): `bash scripts/ci-rename-check.sh` → EXIT=1; `bash -n` ok. 2 arquivos antigos presentes, 2 novos ausentes, 3 arquivos com refs pendentes (`README.md:7`, `.github/workflows/ci.yml:43,67`, `.github/workflows/release.yml:285,356`), 2 YAML novos ausentes.
2. [done] Step 2 — `git mv` dos dois workflows; atualizar referências em README/docs/scripts.
   - Prova (medida): 2 renames no índice; `git diff` nos workflows mostra SÓ 4 linhas de comentário alteradas — `name:`, `on:`, `jobs:` intactos; badge do README aponta para `ci.local.yml`; zero refs antigas fora de docs/TODO/guard (`git grep` → none).
3. [done] Step 3 — GREEN no script; validar YAML; `git status` sem órfãos.
   - Prova (medida): `bash scripts/ci-rename-check.sh` → EXIT=0 (RED foi EXIT=1); `python3`/PyYAML 6.0.3 parseou os dois arquivos como `dict`; `git status --short` limpo após o commit.
4. [done] Step 4 — commit `chore(ci): rename workflow files to *.local.yml`.
   - Prova (medida): `git log -1 --format=%s` confere; commit 07f340d, 6 arquivos, paths explícitos; `git status --short` vazio; sem push, sem merge.

Regras: `name:`/`on:`/`jobs:` inalterados; zero mudança em `src/`; suíte Rust 565/0; um escritor por worktree; sem push.
