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

- [x] CHK-1: `docs/CICD-QUEUE.md` cobre todos os itens do Contrato 1 e está linkado no README.
- [x] CHK-2: Roadmap contém o item 10 (conteúdo preservado/atualizado) e diff confere com `55c5f4d:docs/roadmap-next.md` (mostrar comando/diff).
- [x] CHK-3: `TODO.md` atualizado com provas reais de CQ-0..CQ-9 (sem item `[done]` sem prova).
- [x] CHK-4: `cargo test` completo com contagem real (1739 passed / 5 failed / 0 ignored; as 5 falhas são os targets pré-existentes conhecidos da base, nenhuma falha nova); `git diff --check` EXIT=0; front não tocado (medições CQ-8 confirmadas); `git status` limpo após commit; commit explícito.
- [x] CHK-5: Relatório final com tabela prova de aceite 1–8 → teste/arquivo/resultado real e limitações nomeadas.

## Prova e relatório

Adicionar `## Resultado` com comandos/contagens reais, hash do commit, arquivos alterados e limitações.
## Resultado

### Comandos e contagens reais

- `git diff --check` (antes do commit, worktree com apenas os 3 arquivos do owner path) → `DIFFCHECK_OK` (EXIT 0).
- `PATH=/home/ravi/.cargo/bin:$PATH cargo test --all --no-fail-fast > /tmp/cq9-cargo-test.log 2>&1` → EXIT 101. Contagem real: **1739 passed / 5 failed / 0 ignored** (5 linhas `test result: FAILED`, 1 falha cada). Falhas (exatamente as pré-existentes conhecidas da base, nenhuma falha nova):
  - `mcp_integration` — 5 passed; 1 failed
  - `nrv_config_reload` — 12 passed; 1 failed
  - `nrv_mdns_address` — 7 passed; 1 failed
  - `nrv_nginx` — 13 passed; 1 failed
  - `nrv_update` — 5 passed; 1 failed
- Front não tocado nesta task (somente `docs/CICD-QUEUE.md`, `README.md`, `docs/roadmap-next.md`, `TODO.md`, `spec/52-...`). Medições front confirmadas da CQ-8 (spec/51): `cd front && pnpm test` → 12 test files / 183 passed; `pnpm exec tsc --noEmit` EXIT 0; `pnpm build` ok (`dist/dashboard.html` 0.48 kB, inline 320.2 kB). Nenhum artefato front tocado.
- `git diff --no-color 55c5f4d -- docs/roadmap-next.md` (prova CHK-2): mostra apenas atualização de status/nota de entrega do item 10; bullets/conteúdo original preservados (diff de 4 linhas de cabeçalho/fecho + conteúdo mantido).

### Prova de aceite 1–8 do desenho (mapeamento)

| Aceite | Prova (teste/arquivo) | Resultado real |
|---|---|---|
| 1. Dois runs com o mesmo lock: 2º `waiting_lock` com bloqueador nomeado; só roda após o 1º terminar; positivo+negativo (nunca `running` simultâneos) | `tests/pipeline_queue_db.rs` (claim/lock/busy sem lock parcial; `claim_run_with_locks`/`acquire_locks`); `tests/pipeline_queue_worker.rs` (espera `waiting_lock` e completa em ordem após liberação; sem simultaneidade). Specs 44/45. | CQ-1 focados 16 passed/0 failed (10 DB + 6 config); CQ-2 focados 20 passed/0 failed (7+13) + regressão `pipeline_worker` 20/0. Cobertos pela suíte completa desta rodada (1739 passed total, sem falha nova). |
| 2. Dependência: A fica `waiting_dependencies` enquanto B não `succeeded` ou health não-2xx; ao ficar pronto/saudável transita e completa; ausente/ciclo falham nomeando slug/caminho; antes/durante/depois | `tests/pipeline_queue_worker.rs` (dependência/health/bloqueio e liberação; validação de grafo em `tests/pipeline_config_queue.rs` + `src/pipeline_queue.rs`). Specs 44/45. | CQ-2 focados 20 passed/0 failed; config 6 passed/0 failed. Cobertos pela suíte completa (sem falha nova). |
| 3. Crash/lease: TTL curto, lock sem heartbeat vence, holder `failed`/`lock_expired`, locks removidos e run à espera adquire e roda | `tests/pipeline_queue_worker.rs` (expiração TTL/lock_expired + próximo run adquire); `tests/pipeline_queue_db.rs` (`expire_locks`/`renew_locks`/`release_locks`). Spec 45. | CQ-2 focados 20 passed/0 failed; CQ-1 DB 10 passed/0 failed. Cobertos pela suíte completa (sem falha nova). |
| 4. Ref móvel: run com ref `develop` grava commit A; branch avança para B; stages recebem/checam A e run termina com commit A | `tests/pipeline_commit_pin.rs` (pin de commit A, avanço para B, stages/execução veem A; mismatch falha nomeado); `tests/executor_bootstrap.rs` regressão. Spec 47. | CQ-4 focados `pipeline_commit_pin` 6 passed/0 failed + `executor_bootstrap` 19 passed/0 failed; `nrv_pipeline_run` 20/0. Cobertos pela suíte completa (sem falha nova). |
| 5. Cancelamento: run em execução abortado (processo morto) e fechado `cancelled`; run enfileirado vira `cancelled` sem executar; terminal → 409 | `tests/pipeline_cancel.rs` + `tests/pipeline_cancel_api.rs` (kill+rm(force) com mock Docker API, enfileirado cancelado sem executar, terminal 409/404). Spec 46. | CQ-3 focados 5 passed/0 failed (2+3) + `pipeline_queue_db` 10/0. Cobertos pela suíte completa (sem falha nova). |
| 6. Eventos: sequência completa (queued→blocked→started→stage→finished) por cursor `since` e SSE com reconexão `Last-Event-ID` sem duplicar/pular; filtros; retenção remove antigos | `tests/pipeline_events.rs` + `tests/pipeline_events_api.rs` (sequência/cursor/SSE/Last-Event-ID/lag/filtros/retenção; lock_expired/finished coberto). Spec 48. | CQ-5 focados 10 passed/0 failed; regressão fila 30/0. Cobertos pela suíte completa (sem falha nova). |
| 7. Inscrição: chat recebe sequência no canal WS com cursor; http recebe POSTs assinados, idempotentes por `event_id`, e para após DELETE; criação repetida com mesma `idempotency_key` não duplica | `tests/pipeline_subscriptions.rs` + `tests/pipeline_subscriptions_api.rs` (chat WS, webhook HTTP assinado/idempotente/DELETE, idempotency_key). Spec 49. | CQ-6 focados 9 passed/0 failed (4+5). Cobertos pela suíte completa (sem falha nova). |
| 8. Superfícies: CLI/MCP/dashboard leem fila/bloqueadores/locks e cancelam/inscrevem; dashboard com prints dos estados vazio/carregando/erro/fila | `tests/nrv_pipeline_queue.rs` (CLI 21 passed/0 failed) + `tests/mcp_pipeline_queue.rs` (MCP 18 passed/0 failed) + `tests/pipeline_queue_view.rs` (`GET /pipeline-queue` 4 passed/0 failed) + front `front/src/components/QueueView.test.tsx` (38 testes) + `front/src/__tests__/api.queue.test.ts` (5) + prints `/tmp/opencode/cicd-queue-ui/queue-empty.png`, `queue-blocked.png`, `queue-blocked-full.png`, `queue-error.png`. Specs 50/53/51. | CQ-7 focados 39 passed/0 failed (21+18); CQ-7b 4 passed/0 failed; CQ-8 front 12 files/183 passed, `tsc --noEmit` EXIT 0, `pnpm build` ok (320.2 kB). Cobertos pela suíte completa (sem falha nova). |

### Arquivos alterados (nesta task)

- `docs/CICD-QUEUE.md` (novo)
- `README.md` (link curto para a doc)
- `docs/roadmap-next.md` (item 10 reincorporado/atualizado, conteúdo preservado)
- `TODO.md` (CQ-9 marcado done com provas)
- `spec/52-cicd-queue-docs-close.md` (este resultado)

### Limitações / pendências explícitas

- **Sem push/merge/deploy.** Nenhum `/opt/stacks`/container/imagem tocado.
- **Ativação pendente (decisão do operador):** aplicar locks/dependências no `events.json` de produção e fazer deploy do hub exigem ok explícito.
- Falhas pré-existentes da base (não mascaradas, não introduzidas por esta frente): `mcp_integration`, `nrv_config_reload`, `nrv_mdns_address`, `nrv_nginx`, `nrv_update` (5 targets / 5 testes falhos na suíte completa desta rodada).
- Sweep parked (opcionais, não-trivial ou fora do owner path desta task; reportados, não corrigidos): CQ-6 warnings/dead code + pendentes de subscription desabilitada; CQ-7 exit-code pin/secret trim/redação MCP; CQ-7b `unused_must_use` em `tests/pipeline_queue_view.rs:187-196`; CQ-8 `role=alert` no erro inline de eventos, `title` de `blocked_on` literal, estado stale+erro ambíguo.
- "Suíte completa verde" (CHK-4 literal) não é afirmado por causa das 5 falhas pré-existentes conhecidas; a contagem real e a ausência de falha nova estão comprovadas.
