# 52 — Fila CI/CD: docs, roadmap e fechamento

Leia `/home/ravi/AGENTS-DEVELOPMENT.md` inteiro antes de começar.

Worktree: `/home/ravi/projects/.worktrees/nervature-cicd-queue` (branch `feat/cicd-queue`).
Ler antes: desenho, plano, specs 44–51 e o código já commitado.

## Contrato

1. Documentação no repo (`docs/CICD-QUEUE.md` novo, link curto em `README.md` se houver seção de docs/API):
   - Campos de config novos (`service`, `stack`, `locks`, `depends_on` com `health_url`/`health_timeout_ms`, `stage.deploy`) com exemplo JSON sem segredos.
   - Env vars e defaults (`NERVATURE_PIPELINE_LOCK_TTL_MS`, `_QUEUE_TICK_MS`, `_EVENTS_RETENTION_DAYS`, `_DELIVERY_TICK_MS`).
   - Estados/transições e códigos de erro/bloqueio; semântica de lease/heartbeat/expiração; cancelamento; commit pinado.
   - Endpoints HTTP (`/pipeline-queue`, `/pipeline-runs/{id}` campos novos, `/pipeline-runs/{id}/cancel`, `/pipeline-events`, `/pipeline-events/stream`, `/pipeline-events/subscriptions`) com métodos/status/filtros e auth.
   - CLI `nrv` e tools MCP novas; exemplo de uso de inscrição chat/http sem expor segredo.
   - Não prometer deploy/ativação em produção; registrar que ativar locks/dependências em `events.json` de produção e deploy do hub exigem ok explícito.
2. Roadmap: incorporar o item 10 do backlog (`docs/ci-cd-queue-backlog` commit `55c5f4d...`) na branch sem perder o conteúdo; idealmente `git cherry-pick` do commit ou cópia fiel do trecho em `docs/roadmap-next.md`, atualizando o status do item 10 para refletir o que foi entregue (sem declarar deploy). Verificar `git diff` do roadmap contra o commit original.
3. `TODO.md`: atualizar a seção "Frente CI/CD queue": itens CQ-0..CQ-9 com status `[done]` e prova medida (comandos, contagens, hashes de commit, prints), ou `[blocked]` com motivo real; incluir ressalva do que ficou fora (ativação/deploy).
4. Fechamento técnico:
   - Rodar `cargo test` completo (contagem real pass/fail), `git diff --check`; se houver scripts/shell alterados, `bash -n`; front `pnpm test`, `pnpm typecheck`, `pnpm build` (ou confirmar resultado medido na Task 51 e re-rodar se docs tocar artefato).
   - Conferir que não há segredo/arquivo temporário/print versionado (`git status --short` limpo após commit, sem `.env`/logs/prints).
   - Commit local com caminhos explícitos; **não** push/merge/deploy (isso só com ok explícito do operador depois do relatório).
5. Entregar relatório final ao gestor: hash do commit, arquivos, contagens reais, evidência de cada prova de aceite (1–8 do desenho), pendências/limitações explícitas.

## Owner paths (permitidos)

- `docs/CICD-QUEUE.md` (novo), `README.md`, `docs/roadmap-next.md`, `TODO.md`, `spec/` (se precisar anexar resultado de fechamento)
- Nenhum código de produção, exceto correção mínima que o fechamento revelar e que deve ser reportada/justificada (preferir abrir task separada se não for trivial).

## Ban-list

- Não fazer push/merge/deploy; não mexer em `/opt/stacks`/containers/imagens; não expor segredos; não reescrever histórico.

## Critério de aceite

- [ ] CHK-1: `docs/CICD-QUEUE.md` cobre todos os itens do Contrato 1 e está linkado no README.
- [ ] CHK-2: Roadmap contém o item 10 (conteúdo preservado/atualizado) e diff confere com `55c5f4d:docs/roadmap-next.md` (mostrar comando/diff).
- [ ] CHK-3: `TODO.md` atualizado com provas reais de CQ-0..CQ-9 (sem item `[done]` sem prova).
- [ ] CHK-4: `cargo test` completo verde com contagem real; demais verificações verdes; `git status` limpo; commit explícito.
- [ ] CHK-5: Relatório final com tabela prova de aceite 1–8 → teste/arquivo/resultado real e limitações nomeadas.

## Prova e relatório

Adicionar `## Resultado` com comandos/contagens reais, hash do commit, arquivos alterados e limitações.
