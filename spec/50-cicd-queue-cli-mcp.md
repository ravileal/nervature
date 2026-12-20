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

- [x] CHK-1: Testes escritos primeiro e vistos falhando: `tests/nrv_pipeline_queue.rs` (21 testes) rodou RED antes da implementação (19 failed; as 2 que passaram são negativas que coincidem com a rejeição do clap por subcomando inexistente); `tests/mcp_pipeline_queue.rs` falhou ao compilar (13 erros por ausências de código: 12× `E0599` variantes `GatedAction` inexistentes + 1× `E0433` `Secret` inexistente; 2 erros de digitação meus no próprio teste corrigidos antes do GREEN).
- [x] CHK-2: `queue_json_prints_pipelines_runs_and_locks` (slug/service/stack/locks/depends_on, run `waiting_lock` com motivo+commit, lock com holder/expiração), `queue_human_output_names_blocker_lock_holder_and_expiry` (linhas legíveis com `holder=run 6`/`expires_at`/motivo), `queue_empty_is_clean_and_negative` (`pipelines: 0`/`runs: 0`/`locks: 0` e negativa: sem `holder=`/`blocked=`/`#`), `queue_json_is_deterministic_across_runs` (byte-a-byte), `queue_protocol_error_exits_1`.
- [x] CHK-3: `cancel_posts_and_prints_resulting_state` (POST `/pipeline-runs/7/cancel`, token só no header, estado impresso; `--json` imprime corpo), `cancel_404_exits_nonzero_with_clear_message` e `cancel_409_exits_nonzero_named` (exit 4, `HTTP 404: pipeline_run_not_found` / `HTTP 409: run_not_cancellable`, sem segredo), `cancel_without_token_sends_nothing` (exit 3, zero requests).
- [x] CHK-4: `events_sends_since_and_filters_and_prints_events` (query com os 10 parâmetros no servidor fake; um evento por linha; `next_since=43 has_more=false`), `events_json_is_deterministic_and_shows_pagination` (duas rodadas idênticas; ordem por id preservada; `next_since`/`has_more`), `events_empty_lists_zero_without_error`, `events_invalid_arguments_exit_3_without_requests` (`--limit 0`, `--run-id 0`, `--limit -1`).
- [x] CHK-5: `subscribe_reads_secret_from_file_and_never_prints_it` (segredo só lido do `--secret-file` e só no corpo; filtros/types/name/idempotency_key no corpo; saída sem secret), `subscribe_missing_secret_file_sends_nothing` (exit 3), `subscribe_invalid_channel_kind_is_rejected_without_requests`, `subscribe_without_token_sends_nothing`, `subscribe_http_error_is_clear_and_redacted`, `subscriptions_lists_without_secret` (lista sem secret; redação em profundidade mesmo se o servidor devolver `secret`), `unsubscribe_deletes_and_confirms` (DELETE, 204 → confirmação, `--json` `{"deleted":true,"id":3}`, 404 → exit não-zero), `unsubscribe_without_token_sends_nothing`.
- [x] CHK-6: `tools_list_shows_reads_always_and_gated_only_with_env` (3 leituras sempre; 3 gated só com env), `read_tools_call_the_right_endpoints` + `pipeline_cancel_gated_end_to_end` + `subscribe_gated_sends_secret_in_body_and_never_echoes_it` + `unsubscribe_gated_end_to_end` (endpoints corretos; escrita negada sem env/confirm com zero requests; positivo com env+confirm; `dry_run` redige o secret do plano; `secret`+`secret_file` juntos e arquivo vazio → `invalid_arguments`), `pipeline_events_list_rejects_invalid_arguments_without_a_path` e `read_tool_definitions_have_schemas_without_gate_fields` (schemas).
- [x] CHK-7: Focados verdes (`nrv_pipeline_queue` 21 passed; `mcp_pipeline_queue` 18 passed); `cargo test --no-fail-fast` completo sem falha nova contra a base (1725 passed; 6 failed = 5 pré-existentes conhecidas dos spec/45/48 + 1 flake de timing `agent_chat_binary_flags::env_only_retention_reaches_the_spawned_loop`, 5/5 passado isolado, diff não toca agent-chat); `git diff --check` EXIT=0; commits explícitos.

## Prova e relatório

Adicionar `## Resultado` com comandos/contagens reais, hash do commit e arquivos alterados.

## Resultado

- Worktree/branch: `/home/ravi/projects/.worktrees/nervature-cicd-cli-mcp` (`feat/cicd-queue-cli-mcp`, base `d25a50c` da frente `feat/cicd-queue`; lane paralela de fan-out — o spec citava o worktree `nervature-cicd-queue`).
- Build com `CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0` (disco em 97%; só economia de artefato, mesmo profile dev).

### Comandos / contagens reais

- **RED CLI:** `PATH=$HOME/.cargo/bin:$PATH cargo test --test nrv_pipeline_queue` (antes da implementação) => **2 passed; 19 failed** (21 testes; as 2 que passaram são negativas — exit não-zero + zero requests — que coincidem com a rejeição do clap por subcomando inexistente).
- **RED MCP:** `cargo test --test mcp_pipeline_queue --no-run` (antes da implementação) => falha de compilação com 15 erros: 12× `E0599` (`GatedAction::PipelineCancel`/`PipelineEventSubscribe`/`PipelineEventUnsubscribe` inexistentes), 1× `E0433` (`mcp_gated::Secret` inexistente) e 2 bugs de digitação meus no próprio teste (`BufReader::read_exact` sem `use std::io::Read`; `unwrap_or(String)`) corrigidos antes do GREEN.
- **Focados (verdes):** `cargo test --test nrv_pipeline_queue --test mcp_pipeline_queue` => **21 passed; 0 failed** (`nrv_pipeline_queue`) + **18 passed; 0 failed** (`mcp_pipeline_queue`). Reconfirmado após aperto de uma asserção no teste CLI: 21/21.
- **Regressão CLI/MCP existente:** `cargo test --test mcp_read --test mcp_gated --test mcp_hub --test mcp_integration --test mcp_hub_skill --test nrv_pipeline_run --test cli_integration --test nrv_pipeline_inputs --test nrv_chat_contract --test nrv_chat_wait` + `--bin nervature-cli --bin nrv --lib` => todos verdes: `mcp_gated` 20/20, `mcp_hub` 13/13, `mcp_hub_skill` 4/4, `mcp_integration` 5 passed + 1 falha pré-existente (abaixo), `nrv_pipeline_run` 20/20, `nrv_pipeline_inputs` 22/22, `cli_integration` 4/4, `nrv_chat_contract` 4/4, `nrv_chat_wait` 7/7, lib 234/234, bin `nervature-cli` 88/88, bin `nrv` 88/88.
- **Suíte completa:** `cargo test --no-fail-fast` (log `/tmp/opencode/cicd-cli-mcp-full.log`) => `EXIT:101`; **130 test result lines; 1725 passed; 6 failed; 0 ignored**. Falhas:
  - 5 pré-existentes conhecidas da base (mesmas dos spec/45/spec/48): `mcp_integration::embedded_skill_served_and_listed_with_empty_skills_dir` (âncora `hub-executor:trace-95538a3` ausente no conteúdo da skill embutida), `nrv_config_reload::reload_without_a_token_is_exit_3_and_never_calls_the_hub`, `nrv_mdns_address::missing_token_is_config_error_3_and_never_calls_the_hub`, `nrv_nginx::missing_token_is_config_error_3_and_never_calls_the_hub`, `nrv_update::missing_token_exits_3_without_requests`.
  - 1 flake de timing: `agent_chat_binary_flags::env_only_retention_reaches_the_spawned_loop` (registrado como flake no spec/48); passed **5/5 isolado** (`cargo test --test agent_chat_binary_flags`); o diff não toca agent-chat (`git diff --stat` vazio para `tests/agent_chat_binary_flags.rs`, `src/agent_chat.rs`, `src/agent_chat_config.rs`). Nenhuma falha nova.
- **`git diff --check`** => **EXIT=0**.

### Prova por CHK (resumo)

- **CHK-1:** RED medido acima (19 falhas runtime no CLI; 13 erros de código ausente no MCP). Verde após implementação.
- **CHK-2:** fila com bloqueio (`waiting_lock` + motivo + commit + lock com `holder=run 6`/`expires_at`) e fila limpa (`pipelines: 0`/`runs: 0`/`locks: 0`, negativa sem `holder=`/`blocked=`) a partir do servidor fake; `--json` byte-a-byte determinístico.
- **CHK-3:** POST com token só no header; 404/409 => exit 4 com `HTTP <status>: <código do hub>`; sem token => exit 3 e zero requests.
- **CHK-4:** query com os 10 parâmetros conferida no servidor fake; paginação `next_since`/`has_more` visível no legível e no JSON; ranges inválidos => exit 3 sem tocar o hub.
- **CHK-5:** segredo lido só do `--secret-file`, enviado só no corpo; nunca em argv/URL/log/saída (inclusive em erro HTTP); `subscriptions` lista sem secret (redação de profundidade se o servidor devolver `secret`); `unsubscribe` DELETE com confirmação; token obrigatório nas escritas.
- **CHK-6:** `tools/list` com 3 leituras sempre + 3 gated só com env; gate nega sem env/confirm com zero requests; positivo com env+confirm chama o endpoint correto; `dry_run` devolve plano com `secret: "[redacted]"`; `Secret` com `Debug` mascarado; schemas com enum/minimum e rejeição de argumentos inválidos antes de HTTP.
- **CHK-7:** acima (focados verdes, suíte completa sem falha nova, `git diff --check` EXIT=0, commits explícitos).

### Arquivos alterados

- Código: `src/bin/nervature-cli.rs`, `src/mcp_gated.rs`, `src/mcp_hub.rs`, `src/mcp_read.rs`.
- Testes novos: `tests/nrv_pipeline_queue.rs` (21), `tests/mcp_pipeline_queue.rs` (18).
- Testes existentes estendidos (contagem pinada do catálogo MCP cresceu legitimamente com +3 leituras e +3 gated; intenção preservada): `tests/mcp_hub.rs` (catálogo gate-off 27→30), `tests/mcp_read.rs` (19→22 definições; gate off 27→30, gate on 53→59; renomeados `catalog_now_has_nineteen_new_tools`→`catalog_now_has_twenty_two_read_tools` e `tools_list_gate_off_27_gate_on_53_with_new_reads`→`tools_list_gate_off_30_gate_on_59_with_new_reads` para o nome continuar verdadeiro), `tests/mcp_integration.rs` (`tools_list_gated_only_when_env_enabled`: read_only 27→30, gated 26→29, total 53→59).

### Commits (locais, caminhos explícitos)

- `0bf5d72` `feat(queue): expose pipeline queue in nrv CLI and MCP` — código + testes (9 arquivos).
- Commit de registro (este spec) separado, caminhos explícitos.

### Desvios / limitações medidas

- **`GET /pipeline-queue` não existe no hub desta branch** (verificado: nenhuma rota `pipeline-queue` em `src/`; spec/51 e spec/52 o dão como "já commitado", mas nenhuma task o implementou — o desenho o coloca na seção Superfícies sem dono). O ban-list do spec/50 proíbe alterar lógica do hub fora dos owner paths, então o CLI/MCP consomem o contrato do desenho (`{pipelines,runs,locks}`) e os testes rodam contra servidor fake com esse shape. Contra um hub real desta branch, `nrv pipeline queue` retorna `HTTP 404` (exit 4) até o endpoint ser implementado; quem for dono da rota deve seguir exatamente o shape do desenho (o CLI valida `pipelines`/`runs`/`locks` como arrays e dá erro de protocolo código 1 fora disso).
- **Endpoints de subscriptions (Task 6) ausentes nesta branch** (lane paralela): CLI/MCP seguem o contrato do spec/49 (POST `{channel_kind,channel,filters?,secret?,name?,idempotency_key?}`; GET lista sem secret; DELETE `{id}` 204/404). A lista aceita array puro ou `{"subscriptions":[...]}` (as duas formas plausíveis; o resto é erro de protocolo) para não engessar a Task 6 em paralelo — alinhamento fino fica para o merge das duas lanes.
- `--json` usa o formatador único do CLI (`print_json` → `canonical_json`): chaves ordenadas (determinismo), chaves sensíveis redigidas e chaves voláteis (`timestamp`, `created_at`, `updated_at`) descartadas — comportamento já pinado por `json_output_is_deterministic_and_drops_volatile_keys` e igual ao de `hub status --json`. O legível mantém os timestamps dos eventos.
- `pipeline cancel`/`subscribe`/`unsubscribe` exigem token local (exit 3 sem ele, nada é enviado), espelhando `pipeline run`/`nrv update`; leituras (`queue`/`events`/`subscriptions`) não exigem token e o enviam se resolvido.
- Sem push/merge/deploy; sem `git add -A`; `TODO.md` não tocado.
