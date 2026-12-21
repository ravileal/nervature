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

- [x] CHK-1: Testes escritos primeiro e vistos falhando (rota 404 antes; 200 com shape depois).
- [x] CHK-2 (shape/positivo): hub com 1+ pipeline (com `locks`/`depends_on`), run não-terminal (ex.: `waiting_lock` com `waiting_reason`/`blocked_on`) e lock ativo → `GET /pipeline-queue` 200 com `pipelines`/`runs`/`locks` populate, campos corretos (slug/service/stack/locks/depends_on; run com status/commit/environment/waiting_reason/blocked_on; lock com resource/run_id/pipeline/expires_at/renewed_at).
- [x] CHK-3 (vazio/negativo): hub sem runs não-terminais e sem locks → `runs:[]` e `locks:[]` (pipelines ainda listados); um run terminal **não** aparece em `runs` (asserção negativa).
- [x] CHK-4 (determinismo/ordem): múltiplos runs/locks retornam em ordem estável (runs por `id`, locks por `resource`); duas chamadas idênticas produzem payload igual.
- [x] CHK-5 (consumidor): o shape bate com o que `nrv pipeline queue` / MCP `pipelines.queue` esperam (verificado lendo o consumidor; teste de contrato ou fixture).
- [x] CHK-6: `cargo test` focado verde + suíte completa sem falha nova (contagens reais; 6 falhas pré-existentes da base conhecidas), `git diff --check` EXIT=0; commit explícito.

## Prova e relatório

Adicionar `## Resultado` com comandos/contagens reais, hash do commit e arquivos alterados.

## Resultado

- CHK-1 (RED medido): `cargo test --test pipeline_queue_view` antes da implementação → `test result: FAILED. 0 passed; 4 failed`; os 4 com `left: 404, right: 200` (rota inexistente). Log: `/tmp/opencode/cq7b-red.log`.
- CHK-2/3/4/5 (GREEN medido): após implementação → `test result: ok. 4 passed; 0 failed` em `tests/pipeline_queue_view.rs`; reconfirmado após `rustfmt` do arquivo novo (4/0) e no estado final commitado (4/0). Cobertura por check:
  - CHK-2 (positivo): hub com 2 pipelines — `slug`/`service`/`stack`/`locks` normalizados (trim+dedup preservando a ordem) e `depends_on` com `pipeline`/`service`/`health_url`/`health_timeout_ms`; run `waiting_lock` com `waiting_reason` + `blocked_on` parseado como objeto + `commit` + `environment`; run `running` com os campos nullable nulos; 2 locks com `resource`/`run_id`/`pipeline`/`expires_at`/`renewed_at`. Negativas: run `cancelled` ausente de `runs`; chave `input` ausente de todo run (payload sem segredo); leitura sem token → 200 (rota de leitura não exige token; escrita é que é fail-closed).
  - CHK-3 (vazio/negativo): hub só com runs terminais (`succeeded`/`failed`/`cancelled`) → `runs: []` e `locks: []` com o pipeline ainda listado.
  - CHK-4 (determinismo): runs por `id` com pipelines interleaved; locks por `resource` (inseridos em ordem inversa); duas chamadas idênticas → payload igual.
  - CHK-5 (consumidor): teste de contrato que replica os accessors exatos de `queue_report` do `nrv pipeline queue` (função `pipeline_queue`, branch `feat/cicd-queue-cli-mcp`): arrays `pipelines`/`runs`/`locks` obrigatórios; `json_str` em slug/pipeline/status/resource/pipeline/expires_at/renewed_at; `id`/`run_id` numéricos; `depends_on[].pipeline` não vazio. MCP `pipelines.queue` é proxy direto de `GET /pipeline-queue` (lido em `src/mcp_read.rs` da mesma branch), logo o mesmo shape atende.
- Regressão relacionada: 11 alvos (`pipeline_queue_api` 7, `pipeline_queue_db` 10, `pipeline_queue_worker` 13, `pipelines_api` 6, `pipelines_db` 14, `pipeline_events_api` 7, `pipeline_subscriptions_api` 5, `pipeline_cancel_api` 3, `pipeline_config_queue` 6, `pipeline_worker` 20, `pipeline_cancel` 2) → 93 passed / 0 failed, EXIT=0.
- Suíte completa (CHK-6): `cargo test --all --no-fail-fast` → 130 blocos, **1700 passed / 5 failed / 0 ignored**. As 5 falhas são todas pré-existentes e comprovadas sem este diff: `mcp_integration::embedded_skill_served_and_listed_with_empty_skills_dir` (também falha no baseline pré-implementação) e 4 testes de exit-code de token do CLI — `nrv_config_reload::reload_without_a_token_is_exit_3_and_never_calls_the_hub`, `nrv_mdns_address::missing_token_is_config_error_3_and_never_calls_the_hub`, `nrv_nginx::missing_token_is_config_error_3_and_never_calls_the_hub`, `nrv_update::missing_token_exits_3_without_requests` — reproduzidos idênticos com `git stash` das mudanças desta task (logs `/tmp/opencode/cq7b-base-nrv.log`, `/tmp/opencode/cq7b-base-nrv2.log`). Nenhuma falha nova; nenhuma falha em path tocado. Observação: o briefing citava 6 falhas conhecidas; a medição desta branch é 5 (a sexta não reproduziu nesta rodada).
- Baseline pré-implementação (`cargo test --all`, fail-fast, abortou em 47 blocos por causa da falha `mcp_integration`): 743 passed / 1 failed.
- Shape do consumidor: `depends_on` serializa o `PipelineDependency` canônico da config persistida (chaves `None` omitidas — convenção do próprio struct; `pipeline` sempre presente, a única chave que o CLI lê); `service`/`stack` de pipeline sempre presentes (null quando ausentes), como o contrato do spec. `blocked_on` segue a convenção do run-detail (JSON parseado, string bruta como fallback, null quando ausente).
- Gates: `git diff --check` EXIT=0; `rustfmt --edition 2021 --check tests/pipeline_queue_view.rs` EXIT=0 (drift pré-existente de formatação em `src/api_pipelines.rs`/`src/db/pipelines.rs` intocado, convenção do repo); nenhum warning novo de compilação nos paths tocados.
- Arquivos alterados: `src/api_pipelines.rs` (+71: rota `GET /pipeline-queue` no router de leitura + handler + 3 projeções), `src/db/pipelines.rs` (+17: helper de leitura `list_active_runs`, sem mudança de estado), `tests/pipeline_queue_view.rs` (novo, 4 testes). Nenhum path da ban-list tocado; CLI/MCP/front/endpoints existentes intactos.
- Commit de código: `d4b7374` (`feat(queue): add read-only GET /pipeline-queue view`, 3 files, +660). Este registro é commitado em seguida com path explícito. Sem push/merge/deploy.
