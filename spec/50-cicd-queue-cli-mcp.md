# 50 — Fila CI/CD: CLI `nrv` e MCP

Leia `/home/ravi/AGENTS-DEVELOPMENT.md` inteiro antes de começar.

Worktree: `/home/ravi/projects/.worktrees/nervature-cicd-queue` (branch `feat/cicd-queue`).
Ler antes: desenho (seção Superfícies), plano Task 7, e os endpoints já implementados nas Tasks 2/3/5/6.

## Contrato

1. CLI `nrv` (`src/bin/nervature-cli.rs`) — seguir padrões existentes de parsing/`--json`/exit codes/token por env/flag (token nunca em argv/URL/log):
   - `nrv pipeline queue [--json]`: consulta `GET /pipeline-queue`; imprime pipelines com service/stack/locks/depends_on, runs não terminais com status/bloqueador/commit, locks com holder/expiração; `--json` devolve o payload determinístico (sem reordenar de forma instável).
   - `nrv pipeline cancel <run_id> [--json]`: `POST /pipeline-runs/{id}/cancel`; imprime estado resultante; 404/409 mapeiam para exit code não-zero coerente com os padrões do CLI; `--json` imprime corpo.
   - `nrv pipeline events [--since N] [--limit N] [--pipeline X] [--service X] [--stack X] [--environment X] [--run-id N] [--status X] [--type X] [--stage X] [--json]`: consulta `GET /pipeline-events` e imprime eventos (um por linha legível ou JSON).
   - `nrv pipeline subscriptions [--json]`: `GET /pipeline-events/subscriptions`.
   - `nrv pipeline subscribe --channel-kind chat|http --channel <valor> [--pipeline X] [--service X] [--stack X] [--environment X] [--run-id N] [--status X] [--types a,b] [--secret-file <path>] [--name X] [--idempotency-key X] [--json]`: lê secret só do arquivo (nunca de argv/env impresso), chama POST e imprime id/resultado sem secret.
   - `nrv pipeline unsubscribe <id> [--json]`: DELETE; imprime confirmação.
   - Ajuda/usage atualizado; erros de rede/HTTP claros e sem vazar token/secret.
2. MCP (`src/mcp_hub.rs`, `src/mcp_read.rs`, `src/mcp_gated.rs`):
   - Leitura: `pipelines.queue`, `pipeline_events.list` (com filtros/since/limit), `pipeline_events.subscriptions` (sem secret).
   - Escrita gated (exigem `NERV_MCP_ENABLE_WRITE_ACTIONS=1` e `confirm:true`, como as tools gated existentes): `pipeline.cancel` (`run_id`), `pipeline_events.subscribe` (mesmo contrato do POST, aceitando `secret_file`/secret sem log), `pipeline_events.unsubscribe` (`id`).
   - Schemas de input claros, erros estruturados; nunca retornar secret nem token; listagem de tools inclui as novas.
3. Seguir o mapa de superfícies existente (HTTP API como fonte; CLI/MCP consomem os endpoints, não duplicam lógica de decisão).

## Owner paths (permitidos)

- `src/bin/nervature-cli.rs`
- `src/mcp_hub.rs`, `src/mcp_read.rs`, `src/mcp_gated.rs`
- `tests/nrv_pipeline_queue.rs` (novo), `tests/mcp_pipeline_queue.rs` (novo), extensões em testes CLI/MCP existentes se necessário (justificar)

## Ban-list

- Não implementar front/dashboard (Task 8); não alterar lógica de fila/locks/eventos no hub além de eventuais campos de resposta já existentes; sem segredo/token em argv/URL/log/teste; sem push/merge/deploy.

## Critério de aceite

- [ ] CHK-1: Testes escritos primeiro e vistos falhando (padrões de `tests/nrv_pipeline_run.rs`, `tests/nrv_chat_*`, `tests/mcp_*`).
- [ ] CHK-2: `nrv pipeline queue --json` e legível mostram pipeline/locks/depends_on, run bloqueado com motivo e lock com holder/expiração a partir de servidor fake/in-process; ausência de bloqueio aparece como vazio/limpo (negativa).
- [ ] CHK-3: `nrv pipeline cancel` envia POST, imprime estado; 404/409 retornam exit não-zero com mensagem clara e sem segredo; `--json` imprime corpo.
- [ ] CHK-4: `nrv pipeline events` aplica `--since` e filtros (query correta no servidor fake) e imprime eventos; `--json` determinístico; paginação/`next_since` visível.
- [ ] CHK-5: `subscribe` lê `--secret-file` e envia secret no corpo (não em argv/URL/log); resposta não mostra secret; `unsubscribe` DELETE; `subscriptions` lista sem secret.
- [ ] CHK-6: MCP lista as 3 tools de leitura e 3 gated; chama endpoints corretos e retorna dados sem secret; escrita negada sem env/confirm (positiva com env+confirm); schemas rejeitam parâmetros inválidos.
- [ ] CHK-7: Suíte focada verde, `cargo test` completo verde (contagens reais), `git diff --check` EXIT=0; commit explícito.

## Prova e relatório

Adicionar `## Resultado` com comandos/contagens reais, hash do commit e arquivos alterados.
