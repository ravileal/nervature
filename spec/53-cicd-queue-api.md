# 53 — Fila CI/CD: endpoint de leitura `GET /pipeline-queue`

Leia `/home/ravi/AGENTS-DEVELOPMENT.md` inteiro antes de começar.

Worktree: `/home/ravi/projects/.worktrees/nervature-cicd-queue` (branch `feat/cicd-queue`).
Ler antes: desenho `docs/superpowers/specs/2026-12-19-cicd-queue-design.md` (seção Superfícies, linha ~251), plano Task 8 ("Interfaces: consome GET /pipeline-queue") e as primitivas já commitadas (`src/db/pipelines.rs`, `src/db/pipeline_queue.rs`).

## Contexto (gap de plano)

O desenho define `GET /pipeline-queue` e o plano assume que a Task 2 o entrega, mas nenhum spec o implementou. A Task 7 (CLI/MCP, branch paralela `feat/cicd-queue-cli-mcp`) e a Task 8 (dashboard) o consomem. Esta task fecha o gap criando a rota read-only como agregação fina das primitivas existentes — sem nova lógica de fila/locks/decisão.

## Contrato

1. Rota `GET /pipeline-queue` (leitura; segue o padrão das rotas de leitura existentes, **sem** token — escrita é que é fail-closed). Retorna JSON:
   ```json
   {
     "pipelines": [{"slug": "...", "service": "...|null", "stack": "...|null", "locks": ["..."], "depends_on": [{"pipeline":"...","service":...,"health_url":...,"health_timeout_ms":...}]}],
     "runs": [{"id": 0, "pipeline": "...", "status": "...", "commit": "...|null", "environment": "...|null", "waiting_reason": "...|null", "blocked_on": <json>|null}],
     "locks": [{"resource": "...", "run_id": 0, "pipeline": "...", "expires_at": "...", "renewed_at": "..."}]
   }
   ```
   - `pipelines`: todos os pipelines declarados (`db::pipelines::list_pipelines`), com `service`/`stack`/`locks`/`depends_on` vindos do `queue` config persistido (`Pipeline.queue` / `PipelineQueueConfig`). `locks` normalizados.
   - `runs`: **todos os runs não-terminais** (status `queued|waiting_dependencies|waiting_lock|running|waiting`), ordenados por `id` crescente. Observação: `db::pipelines::queue_heads` devolve só a cabeça por pipeline e exclui `running|waiting`; se necessário, adicionar helper de leitura em `src/db/pipelines.rs` (ex.: `list_active_runs`) que liste esses status — leitura pura, sem mudança de estado. `blocked_on` é o JSON já persistido em `pipeline_runs.blocked_on` (parseado ou string, coerente com o shape que o consumidor espera).
   - `locks`: `db::pipeline_queue::list_locks` (resource, run_id, pipeline, expires_at, renewed_at).
2. **Shape deve casar com o consumidor real**: antes de codar, ler `src/bin/nervature-cli.rs` (função `pipeline_queue`, na branch `feat/cicd-queue-cli-mcp` — ou o shape do desenho) e `src/mcp_read.rs` (tool `pipelines.queue`) e garantir que os nomes de chave/tipo batem; divergência se resolve aqui no endpoint (ele é o dono do shape), não no consumidor.
3. Sem segredo no payload. Sem mutação de estado. Sem reordenar de forma instável (ordem determinística: pipelines por `id`/slug, runs por `id`, locks por `resource`).

## Owner paths (permitidos)

- `src/api_pipelines.rs` (handler) ou novo `src/api_pipeline_queue.rs`
- `src/api.rs` (registro da rota)
- `src/db/pipelines.rs` (helper de leitura `list_active_runs` se necessário)
- `tests/pipeline_queue_view.rs` (novo) ou extensão de `tests/pipeline_queue_api.rs`

## Ban-list

- Não alterar lógica de fila/locks/dependências/cancelamento/eventos/inscrições (só leitura/agregação).
- Não tocar CLI/MCP/front. Não mudar endpoints existentes. Sem segredo em payload/log. Sem push/merge/deploy. Não enfraquecer testes existentes.

## Critério de aceite

- [ ] CHK-1: Testes escritos primeiro e vistos falhando (rota 404 antes; 200 com shape depois).
- [ ] CHK-2 (shape/positivo): hub com 1+ pipeline (com `locks`/`depends_on`), run não-terminal (ex.: `waiting_lock` com `waiting_reason`/`blocked_on`) e lock ativo → `GET /pipeline-queue` 200 com `pipelines`/`runs`/`locks` populate, campos corretos (slug/service/stack/locks/depends_on; run com status/commit/environment/waiting_reason/blocked_on; lock com resource/run_id/pipeline/expires_at/renewed_at).
- [ ] CHK-3 (vazio/negativo): hub sem runs não-terminais e sem locks → `runs:[]` e `locks:[]` (pipelines ainda listados); um run terminal **não** aparece em `runs` (asserção negativa).
- [ ] CHK-4 (determinismo/ordem): múltiplos runs/locks retornam em ordem estável (runs por `id`, locks por `resource`); duas chamadas idênticas produzem payload igual.
- [ ] CHK-5 (consumidor): o shape bate com o que `nrv pipeline queue` / MCP `pipelines.queue` esperam (verificado lendo o consumidor; teste de contrato ou fixture).
- [ ] CHK-6: `cargo test` focado verde + suíte completa sem falha nova (contagens reais; 6 falhas pré-existentes da base conhecidas), `git diff --check` EXIT=0; commit explícito.

## Prova e relatório

Adicionar `## Resultado` com comandos/contagens reais, hash do commit e arquivos alterados.
