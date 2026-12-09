Leia /home/ravi/AGENTS-DEVELOPMENT.md inteiro antes de começar.

# Rename de CI para `ci.local.yml` — spec (release preservado)

## Intenção

Padronizar o nome do arquivo de CI do repo para `ci.local.yml`, mantendo o workflow do GitHub funcional (o diretório `.github/workflows/` continua com arquivos `.yml`, que são os únicos que o GitHub executa). O workflow de release **não** é renomeado.

## Escopo

- Renomear `.github/workflows/ci.yml` → `.github/workflows/ci.local.yml`.
- Preservar `.github/workflows/release.yml` com o nome original e conteúdo byte-idêntico. Motivo: os trusted publishers da PyPI (`nervature` e `full-event-hub`, owner `ravileal`, repo `nervature`) foram cadastrados com `workflow file release.yml` (registrado no próprio arquivo, linhas 284-285); renomear mudaria a identidade OIDC e quebraria a publicação.
- Atualizar as referências internas ao caminho do CI: badge e link do README (`actions/workflows/ci.yml/badge.svg`), além de comentários que citam o nome antigo do CI.
- Nenhuma referência a `release.local.yml` pode permanecer; o arquivo não deve existir.
- Manter `name:`, `on:` e `jobs:` dos workflows **inalterados** — o rename é só de caminho, não de comportamento.
- Adicionar script `scripts/ci-rename-check.sh` que falha se: `ci.yml` existir, `ci.local.yml` faltar, `release.yml` faltar ou `release.local.yml` existir, algum arquivo rastreado ainda referenciar `ci.yml`/`release.local.yml` como caminho de workflow, `git ls-files` falhar, o validador YAML estiver indisponível, ou o YAML não parsear.

## Exceções do guard (decisão documentada)

O guard varre apenas arquivos rastreados via `git ls-files`, exceto `node_modules`, `target` e `.git`, mais os registros desta frente que citam os nomes antigos **por definição**: o próprio guard, esta spec, o plano, planos históricos e TODOs. São registros do rename, não referências vivas; a lista canonical está no script e reproduzida aqui. A ausência de `python3`/PyYAML é reportada como "validador indisponível" (FAIL), nunca como "YAML inválido". Falha de `git ls-files` também fecha o gate com FAIL — nunca é interpretada como "zero referências".

## Fora de escopo

Renomear `release.yml`; mudar triggers, jobs, comandos ou dependências; badge de URL externa que não seja do repo; publicar/release; push; qualquer mudança em `src/`. Não renomear artefatos de build nem imagens.

## Testes (TDD com RED medido)

1. RED: script falha no estado ainda quebrado (`release.yml` ausente, `release.local.yml` presente, comentários órfãos).
2. GREEN: `ci.local.yml` presente, `ci.yml` ausente, `release.yml` presente e byte-idêntico, zero referências pendentes, YAML válido.
3. Asserção negativa: nem `ci.yml` nem `release.local.yml` sobrevivem; asserção positiva: ambos os nomes corretos são detectados.
4. Sondas de FAIL: validador PyYAML indisponível e `git ls-files` com erro devem produzir mensagens próprias, não GREEN.

## Critérios de aceite

- `scripts/ci-rename-check.sh` verde; `git status` sem arquivos órfãos.
- Suíte Rust inalterada (baseline 565/0 — nenhuma mudança em `src/`).
- Commit com paths explíticos `fix(ci): keep release workflow name for PyPI OIDC`.
- **Sem push, sem merge.**
