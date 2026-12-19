# 46 — Fila CI/CD: cancelamento ponta a ponta

Leia `/home/ravi/AGENTS-DEVELOPMENT.md` inteiro antes de começar.

Worktree: `/home/ravi/projects/.worktrees/nervature-cicd-queue` (branch `feat/cicd-queue`).
Ler antes: `docs/superpowers/specs/2026-12-19-cicd-queue-design.md` (seção Cancelamento), plano Task 3/Review Focus e `spec/45-cicd-queue-worker.md` (scheduler já commitado).

## Contrato

1. Endpoint `POST /pipeline-runs/{id}/cancel` em `src/api.rs`/`src/api_pipelines.rs` (ou novo `src/api_pipeline_queue.rs`):
   - Mesmo token layer fail-closed de `POST /pipelines/{slug}/run` quando token configurado; sem token configurado, segue padrão atual do `/run` (não inventar auth nova além do helper existente).
   - Respostas: 404 inexistente; 409 em run terminal (corpo com status atual); 202/200 para fila/bloqueado (`cancelled` imediato) e em execução/aguardando aprovação (`cancel_requested=true`); segundo cancel em run já cancelado/terminal conforme regra: run `cancelled` → 200 idempotente com status `cancelled`; demais terminais → 409.
   - Resposta JSON com `{run_id, status, cancel_requested}` (e code/motivo quando aplicável).
2. Worker:
   - Mapa por run de sinal de cancelamento (`tokio::sync::watch`/`CancellationToken`/`Notify` — escolher e documentar) criado no claim e limpo no fim; scheduler/worker de execução observa `cancel_requested` (também no boot/DB para robustez).
   - Run em `queued|waiting_dependencies|waiting_lock`: `request_cancel` já marca `cancelled`; não deve ser reivindicado depois (cabeça de fila pula) e locks não existem.
   - Run em `running`: abortar stage atual de imediato: matar processo local (grupo de processos: matar filhos, não só o shell) e remover container Docker criado para o stage/attempt (via docker stop/rm força, limpar nome/id); cancelar timers/retries; step atual vira `cancelled` com `finished_at`; stages seguintes não são executados (nem `skipped`? definir: permanecem `pending` ou são marcados `cancelled`; escolher e cobrir com teste — recomendado fechar steps abertos/atuais como `cancelled` e não criar novos); run fecha `cancelled` com `finished_at`, `cancelled_at`, sem erro genérico de falha; liberar locks do run.
   - Run em `waiting` (aprovação manual): sinal encerra a espera, step vira `cancelled`, run `cancelled`.
3. Fluxo de execução em `src/pipelines.rs`, `src/command.rs`, `src/destinations/command.rs`, `src/docker_adapter.rs`: aceitar sinal de cancelamento sem alterar comportamento normal; garantir cleanup de container/processo mesmo em erro/timeout. Não deixar task/processo/container órfão.

## Owner paths (permitidos)

- `src/pipelines.rs`, `src/api_pipelines.rs`, `src/api.rs`, `src/api_pipeline_queue.rs` (novo se criar)
- `src/command.rs`, `src/destinations/command.rs`, `src/docker_adapter.rs`, `src/lib.rs`, `src/main.rs` (se necessário à fiação)
- `src/db/pipeline_queue.rs` (ajustes estritos ao cancel)
- `tests/pipeline_cancel.rs` (novo), `tests/pipeline_cancel_api.rs` (novo), testes existentes só se assinatura exigir

## Ban-list

- Não implementar eventos estruturados/SSE/inscrições (Task 5/6), commit pinado (Task 4), CLI/MCP/front (Tasks 7/8).
- Não usar `kill -9` cego no hub; matar apenas processo/container do run.
- Sem enfraquecer testes existentes; sem push/merge/deploy; sem segredo em log.

## Critério de aceite

- [ ] CHK-1: Testes escritos primeiro e vistos falhando.
- [ ] CHK-2 (fila): run em `waiting_lock`/`queued` cancelado via API vira `cancelled`, script nunca roda (negativo: marker/arquivo inexistente; scheduler não o executa depois), `finished_at`/`cancelled_at` preenchidos; `request_cancel` não deixa lock.
- [ ] CHK-3 (execução): script longo dormindo (e um caso com processo filho) em run `running`; cancelar via API → API confirma, processo e filho mortos em tempo curto (verificar `/proc/<pid>`/ps negativo), step atual `cancelled`, run `cancelled`, stage seguinte não executado (marker negativo), locks liberados; antes/durante/depois medidos.
- [ ] CHK-4 (docker): caminho docker do attempt remove container ao cancelar (teste com fake/docker stub ou container real descartável se disponível no harness; documentar o que foi medido; se docker real não puder, provar que `rm`/`kill` é chamado com o container id correto via stub e que caminho local foi testado real).
- [ ] CHK-5 (aprovação manual): run em `waiting` cancelado encerra espera e fica `cancelled`.
- [ ] CHK-6 (bordas): 404 inexistente; 409 terminal; cancelar `cancelled` de novo é idempotente (mesmo estado, sem efeito duplicado); token ausente/inválido rejeita quando configurado (401/403 sem executar cancelamento).
- [ ] CHK-7: `cargo test --test pipeline_cancel --test pipeline_cancel_api` verde, `cargo test` completo verde (contagens reais), `git diff --check` EXIT=0; commit explícito.

## Prova e relatório

Adicionar `## Resultado` com comandos, contagens reais, hash do commit, arquivos e limitações medidas (ex.: se docker real não rodou, dizer explicitamente o que foi simulado).
