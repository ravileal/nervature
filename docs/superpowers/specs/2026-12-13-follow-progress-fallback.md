# Spec 1/1 — progresso com % e detalhes ao vivo no follow da nrv

Leia `/home/ravi/AGENTS-DEVELOPMENT.md` inteiro antes de começar.

Base: `8f83153` (branch `feat/follow-progress-fallback`, worktree `/home/ravi/projects/.worktrees/nervature-follow-progress`).

## Contrato

Implementar o plano `docs/superpowers/plans/2026-12-13-nrv-follow-progress.md`, que segue o design `docs/superpowers/specs/2026-12-13-nrv-follow-progress-design.md`.

Causa raiz medida: a `nrv` já tem suporte a `PROGRESS n/total label` (`97f3a01`), mas os stages da pipeline `event-hub` não emitem marcadores (output do gates do run 959 tem 0), e o caminho sem TTY imprime `PROGRESS n/total` sem `%`. Detalhes só aparecem ao concluir o stage.

## Owner paths (únicos que pode alterar)

- `src/bin/nervature-cli.rs`
- `tests/cli_follow_progress.rs`
- `TODO.md`
- `.superpowers/sdd/follow-progress-fallback/report.md` e `plan.md`

## Ban-list

- Não tocar API, hub, manifests, `.env`, `/opt/stacks`, imagens `hub-executor:*`, nem qualquer outro repo.
- Não fazer push, merge, deploy, recreate de container.
- Não mudar `--json`: stdout segue um único objeto JSON, sem progresso/detalhes.
- Não emitir ANSI quando stderr não é TTY.
- Não ler nem registrar tokens/secret em log, output ou relatório.
- Não despachar subagents (você é o executor).

## Critério de aceite

1. `stage_progress` e `fresh_output_lines` existem com as assinaturas exatas do plano, com testes unitários RED→GREEN.
2. Sem nenhum marcador `PROGRESS`, um stage `running` produz em stderr (pipe) uma linha com `[i/n]` e `%`, sem ANSI e sem `PROGRESS` — medido ANTES/DURANTE/DEPOIS com asserção positiva e negativa.
3. Linhas novas de output de stage `running` aparecem ao vivo, deduplicadas, redigidas, limitadas a 10 por poll.
4. Marcadores `PROGRESS` existentes continuam com prioridade e o teste anterior continua verde; `--json` continua com stdout limpo.
5. TTY mostra `%` na barra e as linhas de detalhe não corrompem o desenho (smoke pty registrado).
6. `git diff --check` limpo; `cargo clean` da worktree; commit único com paths explícitos; relatório com comandos/contagens medidas.
