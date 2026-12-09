Leia /home/ravi/AGENTS-DEVELOPMENT.md inteiro antes de começar.

# Rename de workflows para `ci.local.*` — spec

## Intenção

Padronizar os nomes dos arquivos de CI do repo para `*.local.yml`, mantendo os workflows do GitHub **funcionais** (o diretório `.github/workflows/` continua com arquivos `.yml`, que são os únicos que o GitHub executa).

## Escopo

- Renomear `.github/workflows/ci.yml` → `.github/workflows/ci.local.yml`.
- Renomear `.github/workflows/release.yml` → `.github/workflows/release.local.yml`.
- Atualizar **todas** as referências internas: badge do README (`actions/workflows/ci.yml/badge.svg` e link), links de release, docs e scripts que citam os nomes antigos.
- Manter `name:`, `on:` e `jobs:` dos workflows **inalterados** — o rename é só de caminho, não de comportamento.
- Adicionar script `scripts/ci-rename-check.sh` que falha se: arquivos antigos existirem, novos faltarem, algum arquivo rastreado (exceto `node_modules`, `target`, `.git`) ainda referenciar `ci.yml`/`release.yml` como caminho de workflow, ou o YAML novo não parsear.

## Fora de escopo

Mudar triggers, jobs, comandos, dependências, badge de URL externa que não seja do repo, publicar/release, push, e qualquer mudança em `src/`. Não renomear artefatos de build nem imagens.

## Testes (TDD com RED medido)

1. RED: script falha com os nomes antigos presentes e referências pendentes.
2. GREEN: arquivos novos presentes, antigos ausentes, zero referências pendentes, YAML válido.
3. Asserção negativa: nenhum arquivo antigo sobrevive; asserção positiva: ambos os novos são detectados.

## Critérios de aceite

- `scripts/ci-rename-check.sh` verde; `git status` sem arquivos órfãos.
- Suíte Rust inalterada (baseline 565/0 — nenhuma mudança em `src/`).
- Commit com paths explíticos `chore(ci): rename workflow files to *.local.yml`.
- **Sem push.**
