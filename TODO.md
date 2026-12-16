# Frente hub-smooth-deploy — Tasks 1–3 + parte nervature da Task 4 (branch `feat/hub-smooth-deploy`, worktree `.worktrees/nervature-hub-smooth-deploy`)

Plano: `docs/superpowers/plans/2026-12-14-hub-smooth-deploy.md`; spec: `docs/superpowers/specs/2026-12-14-hub-smooth-deploy-design.md`. Regra dura do gestor: código e testes escritos, SEM compilar e SEM rodar testes nesta frente — prova de cada item = "pendente gate do gestor". Um commit por task, caminhos explícitos, sem merge/push/deploy.

HSD-1. [done] Task 1: `recover_orphaned_activity_runs` no boot (`src/db/activities.rs`, re-export pelo glob `pub use activities::*` já existente em `src/db/mod.rs`, chamada em `src/main.rs` após o recovery de pipelines, teste `tests/hub_smooth_deploy_activity_recovery.rs`).
   - Escrito: fecha runs `running` como `interrupted`/`hub restart`, devolve slot via `schedule::next_run` sem bump para `active` (`None` → `finished`), não-active só fecha a run; transação única, idempotente, falha de escrita = warn + 0 no padrão `recover_running`; log de boot `boot: N activity run(s) órfãs recuperadas`.
   - Prova declarada: teste de integração cobre slot devolvido com `runs_count` inalterado, schedule esgotado (`once` gasto, `runs_count=1` → `next_run` None → `finished`; com `runs_count=0` o engine dispara `once_at` passado ASAP, nao esgota — `src/schedule.rs:360`), idempotência (2ª chamada = 0) e negativo (`paused` fecha a run, slot segue nulo); execução pendente gate do gestor. `git diff --check` e `rustfmt --check` nos arquivos tocados EXIT=0.
HSD-2. [done] Task 2: `GET /ready` em `src/api.rs` (200 pool são + flag de prontidão; 503 com `reason`), fiação em `src/main.rs`, teste novo (`tests/ready_api.rs`).
   - Escrito: handler `ready` ao lado de `/health` (intocado); flag de prontidão como `AtomicBool` estático do processo (`set_ready`/`is_ready` em `src/api.rs`) — `true` só após o boot completo em `src/main.rs`, `false` no início do shutdown; sonda `SELECT 1` com timeout de 900ms; sem auth. Desvio consciente: campo no `AppState` quebraria as ~36 construções literais de `AppState` em `tests/` (+ `src/main.rs:821`), em ~37 arquivos; o estático preserva a semântica boot/shutdown do contrato.
   - Prova declarada: teste único sequencial cobre flag baixa → 503 com `reason`; flag alta + pool são → 200 `ready:true` (+ `/health` inalterado); pool fechado → 503 com `reason` de banco; execução pendente gate do gestor. `git diff --check` EXIT=0; `rustfmt --check` sem diff novo nos arquivos tocados (os 3 diffs de `src/api.rs` já existem no HEAD).
HSD-3. [done] Task 3: sidecar `.sha256` em `src/backup.rs` (`backup_uma_vez` grava, `rotacionar` apaga junto), teste novo (`tests/backup_sha256.rs`).
   - Escrito: após confirmar o arquivo do `VACUUM INTO`, grava `<arquivo>.sha256` em formato `sha256sum` (`<hex>  <nome>`, hash em streaming via `sha2`); falha de escrita remove o sidecar parcial e retorna `Err`; rotação apaga o `.sha256` junto do `.db` (ausência tolerada, contagem segue só dos `.db`).
   - Prova declarada: teste cobre par gerado com hash recalculado conferindo (hex minúsculo de 64 chars, basename correto) e rotação `keep=1` removendo `.db`+`.sha256` sem deixar órfão; execução pendente gate do gestor. `git diff --check` e `rustfmt --check` EXIT=0.
HSD-4. [done] Task 4 (só nervature): `deploy/nervature.service` criado espelhando a unit viva + `TimeoutStopUSec=90s`; nada instalado, `~/.config/systemd` intocado.
   - Prova declarada: as diretivas do template sao identicas as da unit viva (leitura) + `TimeoutStopUSec=90s` acrescido; o cabecalho do template necessariamente difere (3 linhas explicativas em `deploy/nervature.service:1-3` vs 1 linha na viva); commit so com o arquivo no repo. Parte media-stack da Task 4 (compose `stop_grace_period`) e' da outra lane, nao tocada aqui.
HSD-R1. [done] Rodada de correcao do reviewer (so teste/docs, codigo funcional aprovado sem mudanca): itens 1–5 — slot devolvido asserido `> instante_antes` capturado antes do recovery; readbacks ANTES (status/`next_run_at`/`runs_count`/`last_run_at`) nos tres cenarios de recovery; redacao da prova da Task 4 corrigida (diretivas identicas, cabecalho difere); contagem da flag corrigida (~36 construcoes literais de `AppState` em `tests/` + `src/main.rs:821`, em ~37 arquivos); `set_ready(false)` ao fim do teste de `/ready`. Prova: diff so em `tests/` + `TODO.md`; execucao pendente re-review e gate do gestor.

HSD-5. [done] Task 5: contagens de runs publicadas no `/status` (`src/dashboard.rs`, so leitura/aditivo) para o gate de idle do hub-deploy media-stack: chave `pipelines` e chave `activity_runs` (GROUP BY exato, sem LIMIT) — `activities` segue a lista paginada do dashboard, intacta. Teste novo `tests/status_run_counts.rs`.
   - Escrito: helper `contagem_runs` + constantes de status reais (`pipeline_runs`: running/queued/waiting/succeeded/failed/interrupted, sem cancelamento no schema; `activity_runs`: running/published/error/interrupted), status conhecido ausente entra com 0; payload de `dashboard::status` ganha as duas chaves, nada removido/renomeado. JS do dashboard confere por leitura: acesso por campos nomeados com defaults, sem validacao estrita de chaves.
   - Prova declarada: teste sobe o handler com pool semeado (1 pipeline `running` + 1 `queued`, 1 activity run `running` + 1 `published`) e assera contagens positivas/negativas + chaves antigas intactas (`stats` objeto, `topics` lista, `activities` lista com o slug semeado); antes desta mudanca o teste falha (chaves ausentes). Execucao pendente gate do gestor. `git diff --check` limpo; `rustfmt --check` sem diff novo nos arquivos tocados (10 diffs pre-existentes em `src/dashboard.rs` inalterados).

# Frente pipeline-provision FASE 1 (branch `feat/pipeline-provision`, base `develop` e98e3e2, worktree `.worktrees/nervature-pipeline-provision`)

PP-F1. [done] Manifesto `media-stack/nerv.setup.json`: inputs MEDIA_DIR, DOWNLOAD_DIR, STACK select plex/jellyfin/headless, LAN_DOMAIN, PLEX_CLAIM secret; stages provision antes do sync e verify depois do sync no `setup-apply`; atualizar `tests/nerv_setup_manifest.rs`.
   - [x] Step 1 (done): manager confirmou (canal id 35) command `pipeline-verify-stack`, stage.env do provision so com os 5 `EVENT_HUB_INPUT_*`, defaults STACK=plex/media+download required/LAN_DOMAIN+PLEX_CLAIM optional.
   - [x] Step 2 (done): `media-stack/nerv.setup.json` com os 5 inputs e stages provision (1800000 ms, env so EVENT_HUB_INPUT_*) → sync-stack intacto → verify `pipeline-verify-stack` (300000 ms); PLEX_CLAIM secret sem default.
   - [x] Step 3 (done): `tests/nerv_setup_manifest.rs` com `declared_inputs_cover_the_provision_contract` e `stages_run_provision_sync_verify_in_order` (assertivas positivas e negativas); `cargo test --test nerv_setup_manifest` = 8 passed/0 failed (reexecutado apos rustfmt, verde); `rustfmt --check` no arquivo EXIT=0; `git diff --check` EXIT=0.
   - [x] Step 4 (done): render/events — `manifest_parses_and_validates_for_its_namespace` converte para EventsConfig e `cargo test --test pipeline_inputs_config` = 12 passed/0 failed; `python3 -m json.tool` no manifesto EXIT=0; commit com paths explicitos neste repo, sem push/merge/deploy; `cargo clean` executado apos o commit (target removido, arvore limpa).
   - BAN-LIST: push/merge/deploy, checkout principal, outro repo/agent, token em URL/log/arquivo de estado.

# Frente platform-adapters — NetworkAdapter trait (branch `feat/platform-adapters`, base `f5020ca`)

PA. [done] Tasks 1-3 do plano `docs/superpowers/plans/2026-12-12-platform-adapters.md` + evidence-check da Task 5, só nesta worktree (`/home/ravi/projects/.worktrees/nervature-platform-adapters`), sem push/merge, sem `/opt/stacks`/produção, sem git no checkout principal. Linux inalterado: mesmos logs, spans e contagens (suíte final 1090/1 pré-existente/0 vs baseline 1083/1/0).
   - [done] Baseline (árvore limpa `f5020ca`, `cargo test --no-fail-fast --quiet`): 1083 passed / 1 failed / 0 ignored em 95 targets; a única falha é pré-existente e alheia ao gateway — `tests/mcp_integration.rs:471 embedded_skill_served_and_listed_with_empty_skills_dir` ("conteudo sem ancora"). O flake `nrv_chat_wait` não disparou nesta rodada (target verde). Subconjuntos: `--lib` 199/0, `gateway::` 20/0, `--test gateway_flags` 6/0.
   - [done] Task 1: trait `NetworkAdapter` + `LinuxAdapter` com o corpo movido verbatim de `gateway.rs`; prova: `cargo test --lib gateway::` 20/0, `--test gateway_flags` 6/0, `--lib` 199/0 — idênticos ao baseline. Decisões: `serve` genérico sobre o adapter (quem chama monta `PlatformAdapter::default()`; por isso `src/main.rs` entra neste commit além da lista do plano); `setup_tproxy(&GatewayConfig)` porque o render nft precisa do `listen_port` que a assinatura literal da spec não carrega; `parse_original_dst` fica em `gateway.rs` (helper puro pinado pelo teste existente sem alteração, o `LinuxAdapter` o importa). `rustfmt --check` limpo nos arquivos novos e nas regiões tocadas (`gateway.rs` tem 6 hunks pré-existentes fora das regiões tocadas, intocados); `git diff --check` limpo.
   - [done] Task 2: `FakeAdapter` (registra setup, listener loopback simples, original_dst configurável via setter/`with_original_dst`, estado em `Arc` clonável para inspeção pós-`serve`); testes de gateway sem root/`NET_ADMIN`. RED medido: os 2 testes async novos falharam na primeira rodada (`TcpStream::from_std` sobre socket bloqueante) e passaram após `set_nonblocking` antes da conversão. GREEN: `gateway::` 21/0 (20 do baseline + 1 novo via Fake com asserção negativa), `platform_fake` 3/0, `--lib` 203/0, `gateway_flags` 6/0. Nenhum teste pré-existente usava socket real (só duplex/parse puro), logo nenhuma asserção foi reescrita — só acréscimo. `src/lib.rs` entra no commit para registrar o módulo.
   - [done] Task 3: `MacAdapter` (setup warn-once no-op Ok via `Once`, listener `TcpListener` comum sem opt transparente, `original_dst` sempre `None`, `DEFAULT_DOCKER_SOCKET = "/var/run/docker.sock"`) + alias cfg `macos && !test` e default de `--docker-socket` via `platform::docker_socket_default()` (a constante associada não resolve por alias fora do módulo do trait — erro de compilação medido e corrigido com o helper). Prova: `./target/debug/nervature --help` byte-idêntico ao de antes da task (diff vazio, default `/var/run/docker.sock` mantido); `--lib` 206/0; `gateway_flags` 6/0. Honestidade macOS: módulo declarado `cfg(any(target_os = "macos", test))` em `lib.rs`, logo compilou E testou de verdade no Linux (3 testes em `platform_macos`, incluindo RED de `Once: Default` corrigido com `Default` manual); NÃO houve `cargo check --target aarch64-apple-darwin` (toolchain só tem `x86_64-unknown-linux-gnu` instalada, sem SDK/rede) — a linha de alias `macos && !test` só foi conferida por construção, nunca compilada para darwin.
   - [done] Task 5 evidence-only: nenhum consumidor em código resolve os registros A anunciados (zero `avahi-resolve`/`dns-sd -B`/`getaddrinfo` de nomes `.local` em `src/`; `GET /mdns/address` em `src/api.rs:619` devolve o IP do book via `address_of` `src/mdns.rs:707`, sem consultar a rede) e nenhum navega pelo SRV (publicação pura em `src/mdns.rs:305,309`); clientes DNS-SD externos resolvem o alvo SRV pelo responder do SO. Veredito: SRV-only basta para todos os consumidores em código; FFI Bonjour não implementado. Gap pré-existente documentado na spec: o caminho gerenciado (`src/main.rs:333`) fixa `avahi-publish` e falha warn-not-die num hub Mac nativo.
   - [done] Fechamento: suíte completa final `cargo test --no-fail-fast` = 1090 passed / 1 failed / 0 ignored em 95 targets (baseline 1083/1/0: +7 testes novos — 3 fake, 1 gateway-via-fake, 3 macos — e a mesma falha pré-existente `embedded_skill_served_and_listed_with_empty_skills_dir`, sem regressão); `rustfmt --check` limpo nos arquivos novos/regions tocadas; `git diff --check` limpo; `cargo clean` na worktree ao final.
   - BAN-LIST: push/merge, checkout principal, `/opt/stacks`, containers de produção, `cargo` sem prefixo de PATH (shim quebrado de `~/.local/bin/env`), `git add -A`.
# Frente config reload T5 (branch `feat/config-reload`, base `4352a6e`, worktree `nervature-config-reload`)

CFG-T5. [done] Task 5 do plano `docs/superpowers/plans/2026-12-12-config-reload.md`: swap final de `routes`, reconcile de ephemeral e `nrv config reload`.
   - [x] Step 1: teste RED em `tests/nrv_config_reload.rs` (allowlist usada por `/nerv/run` sem restart; `ephemeral.reconcile` em memória; CLI com exit 0/5/4/3/1).
   - [x] Step 2: RED medido — `cargo test --test nrv_config_reload` → 0 passed, 11 failed, EXIT=101.
   - [x] Step 3: `AppState.routes` trocado no fim do reload (report `applied`/`unchanged`), `EphemeralManager::reconcile` na seção `db` e `nrv config reload` com `NERVATURE_TOKEN`/`--token`.
   - [x] Step 4: GREEN focal 11/0; focados 83/0 (`nerv_api` 40, `nrv_update` 6, `config_reload*` 26); suíte completa serial EXIT=0, 1094/0 em 99 blocos.
   - [x] Step 5: `git diff --check` EXIT=0, fmt check 0 e commit com paths explícitos (sem push/merge/deploy).
   - [x] Fix round 1 (reviewer): `reconcile_replacing` desabilita TODOS os ephemeral quando a lista fica vazia (guarda de boot não se aplica ao reload; ruling do gestor); teste com dois serviços cobre positivo (disabled) e negativo (nenhum idle/running), e o report promove `db` a applied. Exit 4 de erro de rede pinado com porta fechada. RED 12/1 → GREEN 13/0; focados 89/0; suíte serial 1096/0 (primeira execução falhou só no flake pré-existente `agent_chat_binary_flags`, verde isolado e na segunda).
   - BAN-LIST: push/merge/deploy, migration, token em query/log/stdout, subagents.

# Frente trace hub work span (branch `feat/trace-hub-work-span`, base `c9c4277`)

GW-TRACE-HUB-WORK. [done] Opção (a) do operador: span do hub também nos POSTs de trabalho.
   - [done] RED: novo teste HTTP falhando com 0 span no `/run` (`/tmp/opencode/t3-red-http.log`).
   - [done] `hub_span_layer` em `src/api.rs`: POST com `traceparent` vira `hub.ingest` (method, rota e status reais); GETs nunca geram span; fail-open.
   - [done] Aplicado em `POST /run` e no router de `/activities` (create/run/pause/resume); `/health` e listagens de GET ficam fora.
   - [done] Fila 2048 e drop contado mantidos; a fila agora carrega o `SpanStore` junto da linha para isolar bancos em testes paralelos.
   - [done] GREEN: `tests/hub_ingest_span.rs` 2/0 (T2 intacto + T3) e `cargo test --no-fail-fast` 920/0.
   - BAN-LIST: push/merge, produção, Fase B/C do estágio 2.

# Frente trace hub ingest span (branch `feat/trace-hub-ingest-span`, base `323ca21`)

GW-TRACE-HUB. [done] Opção (ii): span próprio do hub na leg app→hub do `POST /ingest` (T2).
   - [done] RED: unit de parse falhando e teste HTTP sem span (`/tmp/opencode/t2-red-lib.log` e `t2-red-http.log`).
   - [done] `src/hub_trace.rs`: `parse_traceparent_header` W3C (versão 00, 32/16 hex minúsculo, flags 2 hex), `record` best-effort com fila 2048 + worker e drop contado via `note_span_dropped`; span `hub.ingest`, service `nervature-hub`, attrs `original_dst=172.23.0.2:8095`, método/path/status.
   - [done] Hook no handler `/ingest` (api.rs) depois da decisão de status, fail-open: resposta e status não mudam.
   - [done] GREEN: lib hub_trace 3/0; teste HTTP `tests/hub_ingest_span.rs` 1/0 (com header grava 1 span; sem header/inválido grava 0; 202 preservado); suíte completa em medição.
   - BAN-LIST: push/merge, produção, Task 5.

# Spec 22 — guarda de pid colhido no teste default (lane `nervature-mdns-minors`, branch `fix/mdns-minors`, base `7128694`)

M22. [done] Cobrir a guarda de pid colhido do caminho `signal_only` na suíte default, sem tocar features.
   - BAN-LIST: `Cargo.toml`, features, `src/main.rs`, API, CLI, chat, config, compose, Dockerfile; sem push/merge/deploy. Um escritor por worktree.
   - [x] Step 1 (done): testes ungated em `minors_tests` — filho colhido com `wait=false` não recebe TERM; filho vivo com `wait=false` recebe exatamente um TERM. RED medido com a guarda de `terminate_child_with` desligada: `cargo test --lib minors_tests -v` → `test result: FAILED. 3 passed; 2 failed; 0 ignored; 0 measured; 149 filtered out`, EXIT=101, falha `pid colhido não pode receber TERM no caminho wait=false: [pid]`.
   - [x] Step 2 (done): `signal_only_with` delega a `terminate_child_with(child, false, send_term)` e a guarda duplicada sai (ponto de decisão único). GREEN medido: mesmo comando → `5 passed; 0 failed`, EXIT=0.
   - [x] Step 3 (done): suíte completa `cargo test --no-fail-fast` com `CARGO_TARGET_DIR` no worktree, sob `/home` → EXIT=0 em duas execuções consecutivas, 700 passed / 0 failed por execução (baseline `7128694`: 698/0). `rustfmt --edition 2021 --check src/mdns.rs` EXIT=0; `git diff --check` EXIT=0.
   - [x] Step 4 (done): relatório em `spec/22-mdns-default-tests-report.md`; commit `test(mdns): pin reaped-child guard in default suite` com paths explícitos; sem push/merge/deploy.
   - Ressalva: as duas primeiras execuções da suíte completa falharam em `tests/nrv_chat_wait.rs::cursor_ahead_of_hub_is_a_gap_error` (hub real, `send` estourou 10 s); passa serial, passa no HEAD e nas 2 execuções finais com a mudança — flake intermitente alheio a mDNS, sem alteração nesse teste.
# Frente gw-b F1 — hub TPROXY no Rust (branch `feat/gw-b-hub-tproxy`, base `1aa575f`)

GW-B-F1. [done] Tasks 1-3 do plano `docs/superpowers/plans/2026-12-11-hub-tproxy-integration.md` (worktree `/home/ravi/projects/.worktrees/nervature-gw-b-impl`).
   - [done] Task 1: `GatewayConfig::parse` + `render_nftables` + unit tests; prova: `cargo test --lib gateway::` falha antes (módulo ausente) e passa depois.
   - [done] Task 2: helpers puros (`parse_original_dst`, `extract_traceparent`, `resolve`) + relay `duplex` + listener IP_TRANSPARENT/SO_ORIGINAL_DST + fila 2048/worker; prova: `cargo test --lib gateway::` verde incluindo teste duplex.
   - [done] Task 3: flags `--gateway-targets`/`--gateway-listen-port` + boot wiring reusando pool; prova: `cargo test --test gateway_flags` verde e `cargo test` completo verde.
   - [done] Cada task: commit próprio com paths explícitos e report do contrato ao manager (arquivos, SHA, comando, número).
   - BAN-LIST: push, merge, Task 6, anime2/produção, `/opt/stacks`, hub 8097, plex, worktree de executor-2, edição em `tests/gateway_tproxy.sh`.

---

# Frente gw-b FIX — ressalvas do review da Task 2 (branch `fix/gw-b-gateway-ressalvas`, base `c6d37b6`)

GW-B-FIX. [done] Fechar as ressalvas (b), (c) e (d) do review de F1 Task 2 sem tocar a branch em review.
   - [done] (b) relay com erro de I/O ainda loga e enfileira o span (paridade com o `finally` do Python); prova: teste duplex com backend que falha na escrita -> `relay_conn` devolve Err e o canal recebe 1 span `status=error`.
   - [done] (c) erro transiente de `accept` loga e o laco continua; prova: `aceitar(Err(ConnectionAborted)) == None` e `aceitar(Ok(v)) == Some(v)`.
   - [done] (d) `hub_identity()` cacheada em `OnceLock`; prova: duas chamadas devolvem o mesmo buffer (ponteiro igual), sem socket UDP por span.
   - Verificação: `cargo test --lib gateway::` = 14 passed / 0 failed; `cargo test --test gateway_flags` = 3 passed / 0 failed; suíte completa `cargo test --no-fail-fast` = 626 passed / 0 failed em 62 targets.
   - BAN-LIST: branch `feat/gw-b-hub-tproxy` e worktree impl, push, merge, Task 6, anime2.

---

# Frente gw-b ROLLFIX — ressalvas do review da Task 5 (branch `fix/gw-b-rollback-ressalvas`, base `92ea477`)

GW-B-ROLLFIX. [done] Corrigir as 3 ressalvas medias e 3 baixas do review da Task 5 antes da Task 6.
   - [done] (1) `--only` remove a ENTRADA (vip+dport/backend), nao o VIP: novo `gateway/compose_targets.py` (decisao unica), irmaos no mesmo VIP preservados, "ficaria vazio" so na ultima entrada; prova: bloco 5b2 mede 10 asserts (7 formas + irmaos + ultima).
   - [done] (2) rewrite aceita env/flag com aspas/`=`/sem aspas/lista YAML/JSON escapado; compose novo montado e validado (`docker compose config -q`) ANTES de remover rota/sidecar, com reversao do original em falha.
   - [done] (3) marker `mode: hub` documentado no README B-mode (JSON completo) e inferencia fail-closed quando marker falta mas o hub do compose tem flag/NET_ADMIN.
   - [done] (4) `REQUIRE_BACKUP` morto removido; (5) `hub_wait_ready` so aceita a linha Rust `gateway TPROXY ouvindo` (lane sintetica declara `ROLLBACK_HUB_READY_PATTERN`); (6) teste cobre a forma flag em lista YAML no H5.
   - [done] Suite medida (commit ccd8cb4): hub-mode 2x PASS=134 FAIL=0; sidecar default PASS=80 FAIL=0; F9 per-target 2x PASS=121 FAIL=0 (primeiro F9 teve 1 flake no bloco sidecar READY grande, nao tocado pelo diff; repeticoes verdes); lane sem residuo e nenhum container anime2-* tocado.
   - [done] Review round 2: falha depois do marker reduzido agora restaura marker E compose (tail unico de falha; `restore_marker`); teste novo H2b do fail-closed de marker ausente em hub-mode (WARN + FAIL nomeado, sem ROLLBACK_OK, hub/compose intocados); env em lista `- GATEWAY_TARGETS='[json]'` reconhecido (regex de aspas sem backtracking); prova: bloco 5b2 com 11 asserts e suites abaixo.
   - [done] Suite final (commit pendente): hub-mode 2x PASS=140 FAIL=0; sidecar default PASS=81 FAIL=0.
   - BAN-LIST: worktree e2e, push, merge, Task 6, anime2/producao.

---

# Frente gw-b FILESET — rollback no fileset real multi-arquivo (branch `fix/gw-b-rollback-fileset`, base `55600d1`)

GW-B-FILESET. [done] Corrigir o rollback B para resolver o compose pelo `COMPOSE_FILE` do `.env` do stack, com regressao da forma real de producao.
   - [done] RED: `tests/rollback_fileset.sh` reproduz fileset base+hub com `.env`/`COMPOSE_FILE`; a forma antiga (single `-f docker-compose.hub.yml`) mede `invalid compose project` e o rollback antigo falha em `hub nao esta rodando` — `RESULT PASS=11 FAIL=8` (log `/tmp/opencode/gw-b-f14-red.log`).
   - [done] Fix `gateway/rollback.sh`: `COMPOSE_ARGS` do `COMPOSE_FILE` do `.env` (ou `ROLLBACK_COMPOSE_FILES`/`ROLLBACK_COMPOSE`), `dcs` roda no stack dir, validacao `config --services` fail-closed antes de qualquer mutacao (linhas 52 e 133-196).
   - [done] README B-mode G2/G4/G5 na forma valida (cd no stack dir + auto-discovery) e nota de `ROLLBACK_COMPOSE_FILES`.
   - [done] GREEN medido: novo teste `tests/rollback_fileset.sh` PASS=19 FAIL=0 (RED era PASS=11 FAIL=8); sidecar PASS=81 FAIL=0; hub-mode PASS=140 FAIL=0 x2; F9 PASS=122 FAIL=0; lane sem residuo.
   - [done] Commit unico com paths explicitos; sem push/merge.
   - BAN-LIST: Rust, worktrees/branches existentes, `/opt/stacks`, anime2, push, merge, Task 6.

---

# Fix wave final — agent-chat stream proto2 (lane `nervature-stream-a`, branch `feat/agent-chat-stream`)

AC-FINAL. [in progress] Seis findings Important da revisão final, um escritor, sem merge/push/deploy/build de imagem.
   - (1) `src/api_agent_chat.rs`: `synced` só ao fim do backlog de catch-up; controles continuam servidos entre lotes; testes que aceitam `synced` por lote atualizados.
   - (2) `src/agent_chat.rs`: presença nunca perdida por `try_send` com fila cheia; coalescer o estado final sem travar o loop do peer.
   - (3) `src/agent_chat.rs`: kick prioritizado em canal próprio, sem timeout ignorado; falha de entrega explicitamente registrada.
   - (4) `src/agent_chat.rs` + `src/db/agent_chat.rs`: ack com upsert atômico `MAX(ack_id, novo)`, mantendo `invalid_ack` para `id > last_id`.
   - (5) `src/agent_chat.rs` + `src/api_agent_chat.rs`: substituição da mesma identidade admitida antes do limite de conexões, de forma atômica; nome distinto segue rejeitado com canal cheio.
   - (6) `src/bin/nervature-cli.rs`: handshake completo obrigatório; close/timeout antes do `synced` = exit 4 (rede), protocolo inválido = 1, config = 3, close limpo pós-handshake = 0.
   - BAN-LIST: fixtures, spec, plano, ledger SDD, merge/push/deploy, testes alheios a estes 6 achados; `CARGO_TARGET_DIR` sempre em `/home`.
   - [~] Step 1 — RED de cada um dos 6 achados medido antes da implementação (teste novo ou existente que falha com o comportamento antigo), registrado neste arquivo na mesma ação da medição.
   - [x] RED (1) medido: `cargo test --test agent_chat_stream_ws proto2_catch_up_emits_one_synced_at_end_and_serves_controls_between_batches -- --exact` → EXIT=101, `test result: FAILED. 0 passed; 1 failed`; `synced` prematuro em `id=69` depois de só 64 ids (`left` 64 ids vs `right` 300). Implementação intacta.
   - [x] RED (6) medido: `cargo test --test nrv_chat_stream_handshake -- --test-threads=1` → EXIT=101, `2 passed; 3 failed`; close antes do hello e depois do hello saiu `Some(0)` (esperado 4), silêncio no handshake saiu `Some(1)` (esperado 4). Primeira execução travou por runtime `current_thread` bloqueado por `Command::output()`; corrigido para `flavor = "multi_thread"` antes de re-medir o RED.
   - [x] RED (2–5) medidos na mesma ação, `cargo test --lib agent_chat::tests` → EXIT=101, `0 passed; 4 failed`: presença final `idle` descartada com fila cheia (só `busy` entregue); registro da duplicada travou `502,75 ms` no kick e não o entregou; `set_ack(7)` depois `set_ack(5)` regrediu para 5; reconexão da mesma identidade com limite 1 devolveu `limit_exceeded`. Implementação intacta.
   - [x] GREEN (6): close/timeout antes do `synced` vira `chat_error(4, ...)`; close depois do handshake completo continua 0; protocolo inválido segue 1. `cargo test --test nrv_chat_stream_handshake` → EXIT=0, `5 passed; 0 failed` em 5,01 s (o harness passou a executar o binário via `spawn_blocking` para não bloquear o servidor falso).
   - [x] GREEN (2–5): presence com slot coalescido + sinal em mpsc(1) (sem perda do estado final e sem `send` bloqueante); kick em canal exclusivo com prioridade máxima no `select!` e falha de entrega logada; `advance_ack` com UPSERT `MAX` no store; `connect_for_proto2` admite a mesma identidade sob os dois locks antes do limite. Provas: `cargo test --lib agent_chat::tests` → `4 passed; 0 failed` EXIT=0; RED E2E do `get_ws` com `max=1` → 429 (EXIT=101), GREEN `cargo test --test agent_chat_capacity_one` → `1 passed; 0 failed` EXIT=0; relacionados `agent_chat_hub` 6/0, `agent_chat_regression` 3/0, `agent_chat_stream_db` 5/0, `agent_chat_transports` 5/0, `nrv_chat_stream` 10/0.
   - [x] GREEN (1): `synced` só no fim do backlog (`api_agent_chat.rs` catch-up), `select!` com `biased` e broadcast pausado durante catch-up para controles não competirem; `read_catch_up` e 4 testes ajustados ao contrato de um único `synced`; novo teste com seam `set_catch_up_batch_delay_for_tests` prova ping servido entre lotes. `cargo test --test agent_chat_stream_ws` → EXIT=0, `22 passed; 0 failed` em 3 execuções (3,06 s / 6,09 s / 4,85 s).
   - [~] Step 2 — GREEN de cada achado com teste focado; suíte completa executada uma vez no fim; `git diff --check` e fmt dos paths tocados.
   - [x] Fmt medido: `rustfmt --edition 2021 --check` nos 7 paths tocados → 31 diffs, TODOS pré-existentes no baseline `HEAD~3` (27 nos 5 paths do baseline + 4 em `db/agent_chat.rs`); os 4 diffs introduzidos durante a edição (`agent_chat.rs`, `nervature-cli.rs`, `nrv_chat_stream_handshake.rs`) foram corrigidos no commit `8bbc3d9`. Nenhum diff novo.
   - [ ] Step 3 — commit(s) com paths explícitos, relatório em `.superpowers/sdd/2026-12-10-agent-chat-stream-hub/final-fix-report.md` e self-review do diff; sem merge/push/deploy.
# Frente F1 — generalizar hub gateway (branch `feat/gw-f1-generalize`, base `405e9d3`)

GW-F1. [done] Eliminar dport/VIP fixos e configurar alvos por `GATEWAY_TARGETS` JSON `{vip,dport,backend_host,backend_port}`, com default de 1 item preservando o comportamento atual.
   - [done] Step 1: `gateway/hub-proxy.py` parse/valida `GATEWAY_TARGETS`, default single item, mapa `(vip,dport)->backend`; prova: `python3 -m py_compile` + import com env vazio e com 2 itens.
   - [done] Step 2: `gateway/nftables.conf` vira template com marcadores; `render_nftables()` gera drop/loop por VIP, tproxy por dport e DNAT por item; prova: nft aplicado no hub de teste e `nft list ruleset` com 2 dports.
   - [done] Step 3: `setup_network()` por VIP (ip rule/route por destino); prova: 2 VIPs (se houver) ou 1 VIP 2 dports roteados.
   - [done] Step 4: relay usa alvo mapeado quando `SO_ORIGINAL_DST` bate no mapa; fallback só sem original_dst e exatamente 1 alvo; span registra original_dst e backend; prova: logs com `via=original_dst backend=<alvo>` e span com `backend`.
   - [done] Step 5: manter fix de pile-up (fila 2048, 1 worker, ingest single-thread) e adicionar regressão de threads: N concorrentes e `Threads` volta ao baseline.
   - [done] Step 6: `gateway/docker-compose.yml` expõe `GATEWAY_TARGETS`; fixture `gateway/docker-compose.multi.yml` com 2 backends (8481/9091) atrás de 1 VIP com 2 dports.
   - [done] Step 7: `tests/hub_gateway_multi.sh` com ANTES/DURANTE/DEPOIS, asserção positiva e negativa (dport não listado não interceptado; sem rota /32 expira; sem NET_ADMIN nft não aplica) e contagem PASS/FAIL.
   - [done] Step 8: regressão pinada `tests/hub_gateway.sh` 21 PASS/0 FAIL e `gateway/run.sh` N=240 EXIT=0 com p50/p99 medidos.
   - [in progress] Step 9: commit único com paths explícitos, report ao manager e status.md.
   - BAN-LIST: push, merge, containers/rede/arquivos anime2, `/opt/stacks`, plex, 8097, `gateway/rollback.sh`, `gateway/route-init.sh`, `gateway/rollout/`.

---

# Final review wave — branch hub-gateway (base `15e23dd`)

GW-FINAL. [done] Fechar os minors do review final sem reabrir findings aprovados.
   - (1) TODO.md e plano: marcar itens concluídos como `[done]`/`[x]` e corrigir typo `explícitos`; não marcar rollout em anime2/merge/push como feitos.
   - (2) `hub-proxy.py`: limitar `head_buf` a 64 KiB com erro controlado.
   - (3) `route-init.sh`: alinhar default de `VIP` para `10.99.0.100`.
   - (4) Tightar asserções: `prod_names` por ID + nome; documentar que direto vs gateway muda rota **e** IP de destino; hygiene de log agregar todos os serviços; negativos exigirem `URLError` em vez de qualquer exceção.
   - BAN-LIST: produção, `/opt/stacks`, anime2, hub 8097, plex, push, deploy, merge; findings já aprovados não reabertos.
   - [x] Step 1 (done): marcadores/typo corrigidos em TODO e plano (rollout/merge/push seguem explicitamente não executados); `head_buf` limitado a 64 KiB com `header-too-large`; default do `route-init` alinhado a `10.99.0.100`; `prod_names` por ID+nome, hygiene agregando logs de todos os serviços, negativos exigindo `URLError` e ressalva direto-vs-gateway documentada nos dois relatórios.
   - [x] Step 2 (done): `bash -n` EXIT=0, `python3 -m py_compile` EXIT=0, `git diff --check` EXIT=0; `tests/hub_gateway.sh` 21 PASS/0 FAIL; `tests/rollback_gateway.sh` 45 PASS/0 FAIL; `gateway/run.sh` 28 PASS/0 FAIL na execução final (uma execução anterior teve 27/1 por restart externo de `anime2-anime-tracker`, detectado pelo novo ID no `prod_names`; nenhum container de teste tocou na produção). O padrão de anomalia de CPU/RSS/p99 reapareceu nas duas últimas execuções e foi registrado como reforço da invalidação já aprovada.
   - [x] Step 3 (done): commit `fix(gateway): close final review minors` com paths explícitos; fix report appendado em `task-3-report.md`; self-review do diff; sem produção/push/deploy/merge.

---

# Fix round 1/5 — Task 3 do hub gateway (base `629cc6d`)

GW3F1. [done] Corrigir finding Important do rollback: falhar fechado e não aceitar lista externa como autoridade.
   - `rollback.sh:34`: `cp` sem `|| fail` sob `set -uo pipefail` — backup ilegível seguia e imprimia `ROLLBACK_OK`.
   - `rollback.sh:87,122`: recreate e verificação de resíduos usavam `ROLLBACK_SERVICES` externo; alvo omitido mantinha rota e o teste passava.
   - `rollback.sh:61`: sanitizer não cobria `cap_add: [NET_ADMIN]` flow-style; gate de `NET_ADMIN` precisa ficar **antes** do recreate.
   - `rollback.sh:16,41,87`: `/health` default não testado, restore de `.env` pode reverter segredos, `--remove-orphans` remove containers ausentes do arquivo, todos os alvos reiniciam juntos — declarar como ressalvas no relatório.
   - BAN-LIST: produção, `/opt/stacks`, anime2, hub 8097, plex, push, deploy, merge; minors deferidos (name-set equality, TODO `[in progress]`) não abordar.
   - [x] Step 1 (done): `gateway/rollback.sh` com `cp || fail`, backup de compose obrigatório por default (`ROLLBACK_REQUIRE_BACKUP=1`), sanitizer block+flow style, gate `NET_ADMIN`/sidecar antes do recreate e serviços derivados de `docker compose config --services` menos `$SIDECARS` (`derived services=alvo cliente hub` medido).
   - [x] Step 2 (done): `tests/rollback_gateway.sh` com backup flow-style (`cap_add: [NET_ADMIN]`), FAIL_CLOSED medido para backup ausente e ilegível (EXIT=1, `ROLLBACK_FAIL`, sem `ROLLBACK_OK`, compose inalterado) e prova de que `ROLLBACK_SERVICES="hub"` é ignorado: alvo derivado e rota `/32` removida. Corrigida asserção de ordem alfabética dos serviços.
   - [x] Step 3 (done): quatro ressalvas declaradas em `docs/superpowers/reports/2026-12-10-hub-gateway-rollback.md`; duas execuções `RESULT PASS=45 FAIL=0` EXIT=0; `bash -n` EXIT=0, `git diff --check` EXIT=0; self-review do diff; commit `fix(gateway): make rollback fail closed` com paths explícitos; fix report appendado em `task-3-report.md`. Sem produção/push/deploy/merge.

---

# Hub Gateway — Task 3 (lane `nervature-hub-gateway`, branch `feat/hub-gateway`, base `f40f4e0`)

GW3. [done] Preparar e validar rollback na topologia de teste — sem rollout em anime2.
   - BAN-LIST: `/opt/stacks`, `anime2_media_net`, containers ativos, hub 8097, plex, imagem `nervature:local`, push, deploy, merge; nenhuma mudança no host; rollback apenas na topologia isolada `gateway-net`.
   - [x] Step 1 (done): `gateway/rollback.sh` restaura o backup timestampado mais recente de `docker-compose.hub.yml` e `.env` quando existe, remove `NET_ADMIN` e sidecares do compose via sanitizador, remove tabela nft, recria hub e todos os alvos com `--force-recreate --remove-orphans`, valida health, conectividade direta e resíduos (sidecar, caps, nft, rota `/32` via `/proc/net/route`).
   - [x] Step 2 (done): `tests/rollback_gateway.sh` com ANTES (rota/nft/NET_ADMIN presentes, tráfego pelo hub e span), DURANTE (restauração e recreate), DEPOIS (caminho direto 200 com SHA idêntico, sem nft/rota/NET_ADMIN/sidecar, sem span novo), asserções positivas e negativas e cleanup por trap. Duas execuções: `RESULT PASS=31 FAIL=0`, EXIT=0 em ambas. Bug corrigido no harness: `docker exec -T` é inválido (é opção de `docker compose exec`); trocado por `docker exec -i` para os scripts inline.
   - [x] Step 3 (done): relatório `docs/superpowers/reports/2026-12-10-hub-gateway-rollback.md` com gatilhos derivados de medição local (health != healthy, conectividade hub→nginx/tracker/translator, erro em `/health`, p99 > 5 ms sustentado) e declaração explícita de que a causa da anomalia A segue sem diagnóstico e que o limiar não é SLO de produção.
   - [x] Step 4 (done): `bash -n` EXIT=0, `git diff --check` EXIT=0; self-review do diff (sem `docker exec -T`, nenhum alvo de produção hardcoded no rollback); commit `test(gateway): verify rollback on test topology` com paths explícitos; relatório em `.superpowers/sdd/2026-12-10-hub-gateway/task-3-report.md`. Sem rollout/push/deploy/merge.

---

# Fix round 2/5 — Task 2 do hub gateway (base `1733001`)

GW2F2. [done] Corrigir breakage nova da tabela e commitar o plano da Task 3 pendente.
   - Finding Important (docs, `report.md:25`): delimiter da tabela principal com 14 células contra 15 no cabeçalho e nas linhas de dados; Markdown não renderiza. Não reabrir findings aprovados do round 1.
   - [x] Step 1 (done): delimiter corrigido com `---:|` na última coluna; validação por script: uma tabela, 8 linhas, `[15, 15, 15, 15, 15, 15, 15, 15]` → `TABLE_CELLS_OK`. Findings aprovados do round 1 não reabertos; suíte não reexecutada.
   - [x] Step 2 (done): `git diff --check` EXIT=0; fix report appendado em `task-2-report.md`; plano da Task 3 commitado na mesma ação com path explícito e mensagem `docs(gateway): add authorized rollout with rollback task`; suíte não reexecutada; sem produção/push/deploy/merge.

---

# Fix round 1/5 — Task 2 do hub gateway (base `fc5b00a`)

GW2F1. [done] Corrigir os dois findings Important do review do relatório de custo.
   - Finding Important 1 (`report.md:21,28`): execução A teve 747 ticks em 1,05 s (~712% CPU) e +43 MB RSS; marcar A como **inválida para CPU/RSS/p99**, nomear a hipótese (thread-leak no proxy ou contaminação de medição) e manter como resultado estável apenas o delta de p50 (+0,56–0,60 ms).
   - Finding Important 2 (`report.md:28,32`): "55 threads no pico" e ausência de token/payload em log foram afirmados sem instrumento/asserção nesta rodada — instrumentar contagem de threads e asserir token/payload em log, ou remover/rotular como não medido.
   - BAN-LIST: produção, push, deploy, merge, `/opt/stacks`, `anime2_media_net`, containers ativos, hub 8097, plex; minors deferidos não abordar (31 vs 32 bytes, `/proc/1` vs PID glob, CLK_TCK não exibido, negativo A aceita qualquer exceção).
   - [x] Step 1 (done): `gateway/run.sh` passou a amostrar `Threads:` de `/proc/1/status` antes/durante/depois (campo `threads` no JSONL), a receber o payload por argv e a asserir ausência de payload e de `x-mesh-token` em log nas duas células.
   - [x] Step 2 (done): `N=240 bash gateway/run.sh` → `RESULT PASS=28 FAIL=0` EXIT=0 (JSONL `/tmp/opencode/gateway-measure/results-runfix.jsonl`): threads do hub 2→3→2, payload/token ausentes em log asseridos nas duas células; `bash tests/hub_gateway.sh` → 21 PASS / 0 FAIL EXIT=0.
   - [x] Step 3 (done): relatório reescrito — seção "Execução A descartada para CPU/RSS/p99" com hipótese nomeada e não diagnosticada; tabela marca A como inválida nessas métricas; único custo estável publicado é o delta de p50 (+0,56–0,60 ms); claim de 55 threads removido/rotulado; token/payload rotulados como medidos só em C.
   - [x] Step 4 (done): `bash -n` EXIT=0, `python3 -m py_compile` EXIT=0, `git diff --check` EXIT=0; self-review do diff; fix report **appendado** em `.superpowers/sdd/2026-12-10-hub-gateway/task-2-report.md`; commit `fix(gateway): invalidate anomalous run and label uninstrumented claims` com paths explícitos. Sem merge/push/deploy.

---

# Hub Gateway — Task 2 (lane `nervature-hub-gateway`, branch `feat/hub-gateway`, base `30552e2`)

GW2. [done] Medir custo do hub gateway e publicar relatorio de riscos.
   - BAN-LIST: producao, `/opt/stacks`, `anime2_media_net`, containers ativos, hub 8097, plex, imagem `nervature:local`, merge em develop, push, deploy; carga sintetica local, sem backend externo; cleanup por trap + `down -v` + remocao da rede de teste.
   - [x] Step 1 (done): `gateway/run.sh` com 240 requests direto vs via gateway, p50/p99, erros, wall, CPU/RSS do hub (`/proc/1/stat` + `VmRSS`) antes/durante/depois, conntrack, contadores nft (tproxy e drops) e spans ingeridos; JSONL em `/tmp/opencode/gateway-measure/results.jsonl`. Duas execuções `RESULT PASS=24 FAIL=0` EXIT=0.
   - [x] Step 1b (done): contagem de spans por `docker logs` subcontava sob concorrencia (medido: 240 relays, 235 linhas `span ingest ok` e 239 `span ingest trace_id=` na mesma execucao, zero erros de POST). Corrigido com arquivo determinístico `/tmp/hub-gateway-spans.jsonl` escrito pelo sink com lock; `run.sh` conta linhas do arquivo via `docker exec`. Log segue apenas para depuracao e para as asserções de uma request da Task 1.
   - [x] Step 1a (done): achado de regressao na topologia Task 1 — com VIP dentro da subnet, o hub responde ARP pelo VIP mesmo sem a rota `/32`, então "sem rota" conectava e o hub registrava `original_dst` (medido: STATUS 200, ARP 172.29.0.100 → MAC do hub). Tentativa de `arp_ignore` falhou (`/proc/sys/net/ipv4/conf/*/arp_ignore` read-only no Docker). Corrigido movendo o VIP para fora da subnet (`10.99.0.100`): sem rota o cliente expira (`URLError timed out`), com rota `/32 via hub` volta 200 e `original_dst` correto. Arquivos tocados: `gateway/hub-proxy.py`, `gateway/nftables.conf`, `gateway/docker-compose.yml`, `tests/hub_gateway.sh`, `gateway/run.sh`. Regressao da Task 1 precisa ser re-executada.
   - [x] Step 2 (done): asserções negativas medidas nas duas execuções — sem rota `/32` cliente expira e hub não registra `original_dst`/span; sem `NET_ADMIN` nft falha e tabela `hub_gateway` ausente; sem regra nft (override com arquivo vazio) cliente expira e nenhum span; conjunto de containers de produção inalterado; rede `gateway-net` removida no cleanup. Task 1 re-executada após as correções: 21 PASS / 0 FAIL.
   - [x] Step 3 (done): relatorio `docs/superpowers/reports/2026-12-10-hub-gateway.md` com tabela das duas execuções (p50/p99, CPU/RSS, conntrack, nft, drops, spans) e separacao explicita entre **medido no teste** e **nao extrapolado para anime2** (loop, hub down = conectividade down, P2P do Transmission, custo real de midia nao medido).
   - [x] Step 4 (done): `bash -n` EXIT=0, `python3 -m py_compile` EXIT=0, `git diff --check` EXIT=0; commit `docs(gateway): measure hub gateway cost` com paths explícitos; self-review do diff (VIP fora da subnet, sink com arquivo determinístico, nenhum token/payload em log); relatorio em `.superpowers/sdd/2026-12-10-hub-gateway/task-2-report.md`. Sem merge/push/deploy.

---

# Hub Gateway — Task 1 (lane `nervature-hub-gateway`, branch `feat/hub-gateway`, base `4313bda`)

GW1. [done] Topologia de teste com hub gateway: rota `/32` desvia cliente para o hub via TPROXY e gera span local.
   - BAN-LIST: produção, `/opt/stacks`, `anime2_media_net`, containers ativos, hub 8097, plex, imagem `nervature:local`, push, deploy, merge, mudança no host; `NET_ADMIN` só no hub e no sidecar de rota; span sintético/local; cleanup por trap.
   - [x] Step 1 (done): `tests/hub_gateway.sh` escrito com ANTES (sem rota: cliente fala direto com o alvo; hub não vê request) e DEPOIS (com rota: hub registra `original_dst`, payload intacto, span com mesmo `trace_id`), asserções positivas e negativas e cleanup por trap.
   - [x] Step 2 (done): RED medido na mesma ação — `bash tests/hub_gateway.sh` → `RESULT PASS=0 FAIL=1` (EXIT=1, compose ausente); `bash -n` EXIT=0. Nenhuma implementação escrita antes do RED.
   - [x] Step 3 (done): `gateway/docker-compose.yml` (`gateway-net`, default `172.28.0.0/16`, hub `172.28.0.2`, cliente e sidecar em `network_mode: service:alvo`, `NET_ADMIN` só no hub e no `route-init`), `gateway/nftables.conf` (TPROXY por `ip daddr`, `ct state invalid counter drop` antes do `accept`, sem fwmark), `gateway/hub-proxy.py` (stdlib, `IP_TRANSPARENT`, `SO_ORIGINAL_DST`, relay e POST de span com `x-mesh-token` local), `gateway/route-init.sh` e `gateway/target.py` (alvo HTTP local). Ruling medido: `ip rule to VIP` sequestrava o OUTPUT do hub e o relay morria com `ENETUNREACH`; corrigido para `ip rule iif eth0 to VIP` — somente entrada, sem fwmark. `172.28.0.0/16` esta ocupada por `anime-sandbox-net` com containers ativos; valores do spec ficaram como default e o teste usa fallback `172.29.0.0/16` sem tocar na rede alheia.
   - [x] Step 4 (done): GREEN medido duas vezes seguidas — `RESULT PASS=21 FAIL=0` (EXIT=0 em ambas). Status 200, SHA do payload idêntico, `original_dst=VIP:8080`, 8 pacotes no contador tproxy, 0 drops, span com mesmo `trace_id` do cliente, nenhum payload/token em log, nenhum container de produção tocado, rede removida no cleanup.
   - [x] Step 5 (done): `bash -n` EXIT=0, `python3 -m py_compile` EXIT=0, `docker compose config -q` EXIT=0 (default e fallback), `git diff --check` EXIT=0; GREEN final `RESULT PASS=21 FAIL=0` EXIT=0; self-review com duas correcoes (cabecalho HTTP em multiplos chunks e probe do fallback); commit `feat(gateway): add test topology for hub gateway` com paths explícitos; relatório em `.superpowers/sdd/2026-12-10-hub-gateway/task-1-report.md`. Sem merge/deploy/push.

---

# Fix round 1/5 — Task 2 do spike TPROXY

TP2F1. [done] Medir drops explicitamente em vez de omitir a métrica do spec.
   - Finding Important (`report:13-18`, `spike/run.sh:92-99`): não havia linha de drop nem declaração da omissão. Decisão: **medir**, não declarar omissão — o custo é baixo (uma regra com `counter drop` escopada ao VIP e uma coluna na tabela).
   - BAN-LIST: produção, push, deploy, merge; rede isolada com cleanup por trap; minors deferidos não abordar (amostra `during` única, ordem fixa das células, regex de produção).
   - [x] Step 1 (done): `counter drop` escopado na cadeia prerouting, leitura do contador em `spike/run.sh` e campo `drops` no JSONL.
   - [x] Step 2 (done): re-medido com `N=240 bash spike/run.sh` → `RESULT PASS=15 FAIL=0`, drops = 0 nas quatro células; teste funcional Task 1 15/0; `bash -n` EXIT=0, `python3 -m py_compile` EXIT=0, `git diff --check` EXIT=0.
   - [x] Step 3 (done): coluna `Drops` na tabela do relatório com números medidos (0 em todas as células), fix report appendado ao `task-2-report.md`; commit `fix(spike): account for dropped packets`. Sem merge/deploy/push.

---

# Task 2 — medição e relatório do spike TPROXY (lane `feat/tproxy-spike`, base `e99de75`)

TP2. [done] Medir custo de TPROXY com 200+ requests por cenário e publicar relatório comparativo.
   - BAN-LIST: produção, push, deploy, merge, hub 8097, `/opt/stacks`, imagem `nervature:local`, containers ativos; span sintético é JSON local, sem envio externo; cleanup por trap + `down -v`.
   - [x] Step 1 (done): `spike/run.sh` — carga de 200+ requests em direto e tproxy, com e sem span sintético local; medir p50/p99, CPU/RSS do proxy, conntrack, contadores nft, erros/drops; asserções negativas (sem regra, sem `NET_ADMIN`, sem container de produção tocado) e cleanup verificado.
   - [x] Step 2 (done): `N=240 bash spike/run.sh` → `RESULT PASS=15 FAIL=0`; quatro células de 240 requests, 0 erros, p50/p99 medidos em `/tmp/opencode/tproxy-measure/results.jsonl`; `bash -n` EXIT=0, `python3 -m py_compile` EXIT=0, `git diff --check` EXIT=0; suíte funcional Task 1 15/0 sem regressão.
   - [x] Step 3 (done): `docs/superpowers/reports/2026-12-09-tproxy-spike.md` com tabela comparativa, números medidos e seção explícita “não é extrapolação para anime2” (regra no datapath, P2P do Transmission, captura de token).
   - [x] Step 4 (done): commit `docs(spike): measure tproxy cost` com paths explícitos, self-review do diff e relatório completo em `.superpowers/sdd/2026-12-09-tproxy-spike/task-2-report.md`. Sem merge/deploy/push.

---

# Fix round 1/5 — Task 1 do spike TPROXY

TP1F1. [done] Usar o `original_dst` descoberto como destino do relay, não o backend fixo.
   - Finding Important (`spike/proxy.py:66`): o relay diala `BACKEND_HOST:BACKEND_PORT`; o destino original só é logado. Fix: `connect((dst_host, dst_port))` com fallback ao backend configurado **somente** se a descoberta falhar.
   - BAN-LIST: produção, push, deploy, merge; rede isolada com cleanup por trap. Minors deferidos não abordar: assertion com VIP fixo, `ip daddr` na regra tproxy, fallback numérico 80, fwmark/table100 mortos.
   - [x] Step 1 (done): teste discriminante — backend fixo deliberadamente errado no Compose; GREEN exige `backend=<destino original>` no log, nenhum uso do host errado e nenhum fallback; RED com código atual.
   - [x] Step 2 (done): RED medido na mesma ação — `RESULT PASS=10 FAIL=5` (EXIT=1); com `BACKEND_HOST=deliberately-wrong-host` e `BACKEND_PORT=9` o cliente ficou sem resposta, o alvo nao recebeu POST e `backend=172.30.7.100:8080` nao apareceu no log. `bash -n` EXIT=0. Registrado junto com a medição.
   - [x] Step 3 (done): `proxy.py` usa `(dst_host, dst_port)` no `socket.connect()` com fallback só na falha de descoberta; DNAT de OUTPUT escopado no proxy para entregar o relay ao alvo real (o VIP é local ao proxy). Log passou a incluir `via=original_dst|fallback`.
   - [x] Step 4 (done): GREEN medido na mesma ação — `RESULT PASS=15 FAIL=0` (EXIT=0); `bash -n` EXIT=0, `python3 -m py_compile` EXIT=0, `git diff --check` EXIT=0; commit `fix(spike): forward to discovered original destination`, self-review do diff e fix report appendado ao `task-1-report.md`. Sem merge/deploy/push.

---

# TPROXY spike — Task 1 (lane `nervature-tproxy-spike`, branch `feat/tproxy-spike`, base `1db8361`)

Spec: `docs/superpowers/specs/2026-12-09-tproxy-spike-design.md`. Plano: `docs/superpowers/plans/2026-12-09-tproxy-spike.md`.

TP1. [done] Compose e proxy TPROXY isolados, com RED/GREEN medidos.
   - BAN-LIST: `anime2_media_net`, `anime-sandbox-net`, containers ativos, hub 8097, `/opt/stacks`, imagem `nervature:local`; sem deploy/push/produção; `NET_ADMIN` só no `spike-proxy`; cleanup obrigatório.
   - [x] Step 1 (done): escrever `tests/tproxy_spike.sh` — ANTES sem regra (cliente não passa pelo proxy, alvo não recebe), DEPOIS com regra (alvo responde, proxy registra `original_dst`, payload intacto), asserções positivas e negativas, trap de cleanup.
   - [x] Step 2 (done): RED medido na mesma ação — `RESULT PASS=7 FAIL=5` (EXIT=1); sem regra nft o cliente recebeu `STATUS=ERR`, o proxy nao registrou `original_dst` e o alvo nao recebeu payload. `bash -n` EXIT=0; `python3 -m py_compile` EXIT=0; `docker compose config` EXIT=0. Registrado junto com a medição.
   - [x] Step 3 (done): Compose (`spike-tproxy-net`, 3 serviços, `NET_ADMIN` só no proxy), `nftables.conf` com `tproxy`, `ip rule`/rota no entrypoint, `proxy.py` com `IP_TRANSPARENT`/`SO_ORIGINAL_DST` e relay TCP, `target.py` HTTP. Decisão medida: sem `meta mark set 1` — mark na resposta era desviado via `lo` e derrubava a conexão.
   - [x] Step 4 (done): GREEN medido na mesma ação — `RESULT PASS=12 FAIL=0` (EXIT=0); `bash -n` EXIT=0, `python3 -m py_compile` EXIT=0, `docker compose config` EXIT=0, `git diff --check` EXIT=0; commit `feat(spike): add isolated tproxy environment`, self-review do diff e relatório em `.superpowers/sdd/2026-12-09-tproxy-spike/task-1-report.md`. Sem merge/deploy/push.

---

# TODO — gate efêmero: streaming SSE (lane `nervature-gate-sse-stream`, branch `feat/gate-sse-stream`)

Spec: `spec/7.1-gate-sse-stream.md`. Diagnóstico: `media-stack` branch `docs/gate-sse-502`, `docs/gate-sse-502.md`.

1. [done] Root cause confirmado por leitura: `src/ephemeral.rs:84` timeout de 30 s no client; `:515` `resp.bytes().await` agrega corpo infinito → 502 em ~30,002 s. Sem nova investigação salvo evidência contrária.
2. [done] RED medido: `tests/ephemeral_gate_stream.rs` (1 teste, ANTES/DURANTE/DEPOIS com asserção positiva e negativa). Comando: `PATH=/home/ravi/.cargo/bin:$PATH CARGO_TARGET_DIR=/home/ravi/projects/.worktrees/nervature-gate-sse-stream/target cargo test --test ephemeral_gate_stream`. Resultado exato: `test result: FAILED. 0 passed; 1 failed; 0 ignored; 0 measured; 0 filtered out; finished in 2.06s` — falha no DURANTE: headers 200 SSE não chegam em <2 s com o stream ainda aberto (`Elapsed(())`). Implementação NÃO tocada (`src/ephemeral.rs` intacto); `rustfmt --check` do arquivo novo passou.
3. [done] GREEN: substituir agregação por streaming de corpo, remover/elevar timeout documentadamente, preservar wake/headers/status. Medir teste, lib, suíte completa e fmt.
   - [x] Código: `src/ephemeral.rs` — client sem timeout total (mantém só `connect_timeout` de 10 s), `wait_ready` com sonda limitada ao tempo restante de `wake_timeout_ms`, `proxy_handler` com `Body::from_stream(resp.bytes_stream())` no lugar de `resp.bytes().await`.
   - [x] GREEN medido: comando `PATH=/home/ravi/.cargo/bin:$PATH CARGO_TARGET_DIR=/home/ravi/projects/.worktrees/nervature-gate-sse-stream/target cargo test --test ephemeral_gate_stream` → `test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.37s` (exit 0). ANTES/DURANTE/DEPOIS e asserções negativas do teste intactos.
   - [x] Lib medida: mesmo `PATH`/`CARGO_TARGET_DIR`, `cargo test --lib -q` → `test result: ok. 142 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.35s` (exit 0).
   - [x] Suíte completa medida: `CARGO_TARGET_DIR=/home/ravi/projects/.worktrees/nervature-gate-sse-stream/target cargo test --no-fail-fast` (sem contenção de cargo/rustc; serial não necessário) → exit 0, soma de todos os `test result:` = **592 passed / 0 failed** (inclui o teste novo e 0 doc-tests), em `/home`, nunca `/tmp`.
   - [x] Fmt medido: `PATH=/home/ravi/.cargo/bin:$PATH rustfmt --edition 2021 --check src/ephemeral.rs tests/ephemeral_gate_stream.rs` → exit 1 **apenas** com os 3 diffs pré-existentes, agora em `:464`, `:471`, `:476` (= `:456`, `:463`, `:468` + 8 linhas de comentários/timeout); conteúdo idêntico ao baseline, nenhum diff novo; `git diff --check` exit 0.
   - [x] Achados baixos do reviewer fechados: histórico de 138 linhas restaurado (2 status ajustados com motivo, ver block abaixo) e comando `rustfmt --edition 2021 --check` registrado na seção Verificação.
4. [done] Reviewer separado, read-only. RED do passo 2 aprovado (reproduzido: `0 passed; 1 failed`, 2,06 s, falha no DURANTE; `src/ephemeral.rs` intacto). Re-review do GREEN aprovado com 3 achados baixos, nenhum bloqueio: streaming em `src/ephemeral.rs:526`, timeout em `:84-87`, wake/`wake_timeout_ms` preservados; lib 142/0, suíte 592/0, teste novo 1/0, fmt só com os 3 diffs pré-existentes, `git diff --check` limpo; escopo/ban list respeitados. Achados registrados como risco de produto: (1) sem timeout de leitura, upstream que trava após headers mantém conexão aberta; (2) erro no meio do stream trunca o corpo sem 502/evento de erro, sem teste dedicado; (3) RED é registro do executor, sem log independente no review.
5. [pending] Controller: decidir commit conjunto (fix + teste), merge/rebuild/recreate do hub — depende de autorização. Sem push.

Regras: não tocar `src/main.rs`, mDNS, chat, `/stream`, pipelines, mesh, config, protocolo ou imagem dos hubs; não mexer no nginx; sem push/merge sem autorização; um escritor por worktree. Atualizar status na mesma ação que produz a mudança; `done` só com prova medida.

## Verificação — comando correto de formatação (achado baixo do reviewer corrigido)

- Gate de fmt: `PATH=/home/ravi/.cargo/bin:$PATH rustfmt --edition 2021 --check src/ephemeral.rs tests/ephemeral_gate_stream.rs`. `cargo fmt --check` global **não** é gate: rustfmt `1.9.0-stable (48a229ceae 2026-09-01)` reports diffs pré-existentes em todo o repo.
- Baseline medido ANTES da mudança nesta frente: `src/ephemeral.rs` tinha exatamente 3 diffs pré-existentes, em `:456`, `:463` e `:468`. Nenhum diff novo pode surgir fora da mudança de streaming.
- Suíte: `CARGO_TARGET_DIR=/home/ravi/projects/.worktrees/nervature-gate-sse-stream/target cargo test --no-fail-fast` (serial com `-- --test-threads=1` se houver contenção). `CARGO_TARGET_DIR` sempre em `/home`, nunca em `/tmp`.

---

# TODO — frente prioritizada (wait → mdns → CI → Prometheus)

## Review whole-branch — hub-backend: dono único do span do executor (lane `feat/hub-backend`, HEAD `c7f7727`)

RB. [in progress] Corrigir os findings do review sem merge, push, deploy, recreate ou produção.
   - Ruling do controller: o **executor é o dono único** de `nervature.executor.task` via `POST /trace/spans/ingest`. O hub não cria nem insere esse span no `docker run`. Risco se errado: spans duplicados no trace e `phases_ms.executor` dobrado em `/wide`.
   - BAN-LIST: `main`, `develop`, push, deploy, plex, host 8097, recreate de container, porta nova, backend externo, `.env`.
   - [x] Step 1 (done): escrever testes focados que falham antes do fix: (a) `/run` não pode gravar span `nervature.executor.task`; (b) entrypoint sobrevive a URL/header inválidos e a `TRACEPARENT` vazio sem aviso de malformado; (c) resposta 2xx `{"enabled":false,"accepted":0}` conta como drop; (d) E2E pelo `/run` real prova exatamente um span de executor por run.
   - [x] Step 2 (done): RED medido na mesma ação — `cargo test --test spanstore_ingest ingest_and_executor_child_cover_all_states` EXIT=101; test result: FAILED. 0 passed; 1 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.04s; primeiro failing: thread 'ingest_and_executor_child_cover_all_states' (892176) panicked at tests/spanstore_ingest.rs:225:5:. Primeira tentativa inválida (tabela `spans` ainda não criada) corrigida no helper do teste antes de re-medir. Registrado no TODO na mesma ação. Entrypoint RED na mesma ação: `bash -n` EXIT=0; `bash tests/hub-backend-entrypoint.sh` EXIT=1 (45 PASS / 8 FAIL). E2E RED na mesma ação: `bash -n scripts/hub-backend-e2e.sh` EXIT=0; `bash scripts/hub-backend-e2e.sh` EXIT=1 (falha no /run real, span duplicado).
   - [x] Step 3 (done): GREEN — remover criação/insert do hub, endurecer `post_batch`, tratar `TRACEPARENT` vazio, atualizar spec/plano/comentários/docs.
   - [x] Step 4 (done): GREEN focado 1/0 (Rust) e 53 PASS/0 FAIL (entrypoint); suíte completa 608/0 e 609/0 com `otel-mock`; E2E real `/run` `run_task_spans=1 run_trace_spans=1`; `git diff --check`, `bash -n` e `py_compile` EXIT=0; self-review do diff; relatório em `docs/superpowers/reports/2026-12-09-hub-backend-fix.md`.

## Hub as Trace Backend — Task 3: integração, build, E2E e fechamento (lane `feat/hub-backend`)

H3. [in progress] Integrar as duas frentes e fechar o backend de traces sem tocar em produção.
   - BAN-LIST: main, push, deploy, plex, host 8097, recriação de `anime2-hub`, compose real além da frente W2, `.env`, `src/`, chat/stream/pipelines/mesh/config/protocolo. Merge apenas na lane de integração; rollout final é decisão do operador.
   - [x] Step 1 (done): merge `--no-ff` de `feat/hub-backend-w1` (525e62e) e `feat/hub-backend-w2` (f460f0a) na lane `feat/hub-backend`, com paths explícitos e conflitos de `TODO.md`/roadmap resolvidos preservando as duas frentes. Prova: merges `062e1cc` e `d2f2db8`, `git status --short` vazio.
   - [x] Step 2 (done): `git diff --check 557b4b3..HEAD` EXIT=0; `bash -n tests/hub-backend-entrypoint.sh` EXIT=0; `python3 -m py_compile docker/hub-executor-ingest.py` EXIT=0; `bash tests/hub-backend-entrypoint.sh` EXIT=0 com `RESULT PASS checks=36`, 36 PASS / 0 FAIL. `git status --short` limpo (pycache ignorado).
   - [x] Step 3 (done): `docker build -t hub-executor:local-otel -f docker/Dockerfile.hub-executor-otel .` EXIT=0; imagem antiga `882bd83e39fb` 672 MB (~641 MiB) → nova `d6e7c1f41af2` 618 MB (617.521.563 bytes, ~589 MiB), -54 MB. `pip list | grep -i opentelemetry` → 0, `find /usr/local/lib -iname '*opentelemetry*'` → 0; `/otel-entrypoint.py` presente, 5102 bytes, idêntico a `docker/hub-executor-ingest.py` (`diff` EXIT=0), imports apenas stdlib.
   - [x] Step 4 (done): `scripts/hub-backend-e2e.sh` executado com `E2E_OK flags01_db_rows=1 flags00_spans=0 flags00_db_rows=0 port=42087 token_leak=no` — hub local `--otel-enabled` em DB/porta temporários, entrypoint real da imagem, `/spans` e `/wide` autenticados com `x-mesh-token`, `flags=00` sem linha. Primeira rodada falhou por asserção errada do teste (`parent_id` vs `parent_span_id`), corrigida em `5f83b68`; nenhum container de produção tocado.
   - [x] Step 5 (done): `git diff --check 557b4b3..HEAD` EXIT=0 nas três lanes, `git status --short` limpo, sem push/deploy/merge na main/recriate. Relatório enviado ao canal `hub-backend-orch` e ao operador; presença encerrada e listener morto. Pendências entregues ao operador: reviewer separado, recreate do `hub`, rollout final e `cargo clean`/remoção das worktrees.

## Hub as Trace Backend — Task 1 (lane `nrv-backend-w1`, branch `feat/hub-backend-w1`)

HB1. [done] Entrypoint stdlib postando spans no hub ingest, sem SDK OTel.
   - BAN-LIST: `/opt/stacks`, compose, `main`, worktree W2, `src/`, chat/stream/pipelines/mesh/config/protocolo; sem merge, deploy, push ou build de imagem.
   - [x] Step 1 (done): escrever `tests/hub-backend-entrypoint.sh` com ANTES/DURANTE/DEPOIS e asserção positiva e negativa para `flags=01`, `flags=00`, malformado, erro do runner, token ausente, retry e 401.
   - [x] Step 2 (done): RED medido na mesma ação — `bash -n tests/hub-backend-entrypoint.sh` EXIT=0; `bash tests/hub-backend-entrypoint.sh` EXIT=1 com 13 PASS / 23 FAIL; primeiro failing: `FAIL modulo docker/hub-executor-ingest.py existe`. Registrado no mesmo comando da medição.
   - [x] Step 3 (done): remover `pip install opentelemetry-*` do Dockerfile; escrever `docker/hub-executor-ingest.py` (stdlib) e embutir como `/otel-entrypoint.py`.
   - [x] Step 4 (done): GREEN focado medido na mesma ação — `bash tests/hub-backend-entrypoint.sh` EXIT=0 (36 PASS / 0 FAIL, `RESULT PASS checks=36`); `python3 -m py_compile` EXIT=0; `bash -n` EXIT=0; `git diff --check` EXIT=0; ban-list paths tocados: nenhum. Commit `feat(hub-backend): post executor spans to hub ingest` emitido nesta mesma ação, com 4 paths explícitos.

## Hub as Trace Backend — Task 2 (lane `feat/hub-backend-w2`)

T2. [done] Compose do anime2 preparado para repassar token e URL do hub ao executor, sem expor o segredo.
   - BAN-LIST: `.env`, host 8097, Dockerfile, `src/`, plex, worktree W1; sem recreate de container, merge, deploy ou push — rollout final é decisão do operador.
   - [x] Step 1 (done): backup com timestamp `/opt/stacks/anime2/docker-compose.hub.yml.bak-20261209T225929Z`, idêntico ao original no momento da cópia (`BACKUP_IDENTICAL=yes`), SHA256 `53bf3c7266fc8e1595415d0ba59f7fadf3536d7fcd78a8acc0f78d5ed7a66e61`.
   - [x] Step 2 (done): `environment` do service `hub` ganhou `NERVATURE_TOKEN=${MESH_TOKEN:-}` e `NERVATURE_HUB_URL=${NERVATURE_HUB_URL:-http://hub:8095}`; `command` ganhou `--executor-env NERVATURE_TOKEN` e `--executor-env NERVATURE_HUB_URL`. Diff vs backup: só 2 blocos adicionados, 0 remoções.
   - [x] Step 3 (done): PyYAML `PY_YAML_OK services=1 env_entries=49 cmd_tokens=102`; `MESH_TOKEN= docker compose -p anime2 -f docker-compose.yml -f docker-compose.hub.yml config` → `COMPOSE_CONFIG_RC=0`, `TOKEN_LEAK=no`, `ENV_TOKEN_EMPTY=yes`, `ENV_HUB_URL_OK=yes`, `CMD_FORWARD_OK=yes`, 4 refs `NERVATURE_` no output. O token de `/home/ravi/.config/event-hub/mesh-token` foi usado só como alvo de `grep -F` redactado, nunca impresso; `MESH_TOKEN=` vazio no shell evitou interpolação do `.env` sem perder `MEDIA_DIR`/`DOWNLOAD_DIR`.
   - [x] Step 4 (done): `TODO.md` e `docs/roadmap-next.md` atualizados com estado real e pendência de rollout; commit `docs: record hub as trace backend` com paths explícitos; `git diff --check` exit 0.
   - Pendência de rollout: build da imagem da Task 1 (frente W1), recreate do `hub`, `--otel-enabled`/sampling e E2E `flags=01`/`00` da Task 3. A validação do compose foi feita com `MESH_TOKEN=` vazio; o valor real entra no recreate, decidido pelo operador.

## Hub Span Store — final review: onda única de minors

FR. [done] Fechar a lista completa do review final do branch.
   - BAN-LIST: merge, deploy, push, produção, subagentes, chat/stream/pipelines/mesh/config/protocolo/metrics JSON, `/opt/stacks`.
   - [x] Step 1 (done): RED escrito para todos os findings: ids zero/no wide vazio, insert com ids zero, desligado com id inválido, `limit=%32`, teto de atributos na leitura, ingest com ids zero, contador global no `flush_batch`, mais checagens estáticas de cache/TODO/tools.
   - [x] Step 2 (done): RED medido na mesma ação — `cargo test --test spanstore` → 11/0 com 2 FAILED (`all_zero_ids...`, `insert_batch_rejects_all_zero_ids...`); `cargo test --test spanstore_routes` → `left: 200 / right: 400` em `tests/spanstore_routes.rs:142`, `EXIT=101`; `cargo test --test spanstore_ingest` → `left: 202 / right: 400`, `EXIT=101`; `cargo test --lib otel::tests::flush_batch_failure` → `left: 0 / right: 1`, `EXIT=101`; `grep -c SCHEMA_READY src/spanstore.rs` → 0; `grep '^T1. [in progress]' TODO.md` → linha 97; `grep -c 'command -v jq'` → 0.
   - [x] Step 3 (done): `src/spanstore.rs` cacheou DDL por arquivo via `PRAGMA database_list` + `SCHEMA_READY`, rejeitou ids "todos zero", dimensionou lotes de evicção até 500 pela soma cumulativa de bytes e removeu epoch do wide vazio; `src/otel.rs` contabilizou falha de DB no `spans_dropped_total()` e redactou logs; `src/api.rs` validou trace antes do desligado, limitou atributos na leitura, decodificou `%XX` em `limit`, redactou logs e documentou rulings.
   - [x] Step 4 (done): `T1` marcado `done`, amostra antiga `34496` substituída por referência ao Fix round 1; E2E acrescentou `for tool in jq sqlite3` com falha clara; `bash -n` exit 0.
   - [x] Step 5 (done): GREEN focado 13/0 (`--test spanstore`), 1/0 (rotas), 1/0 (ingest), 1/0 (unit flush); suíte 608/0 e 609/0 com `--features otel-mock`; E2E `E2E_OK` com RSS 34580→35252→35276 kB no mesmo PID; `rustfmt --check`, `git diff --check` exit 0; commit `fix(spanstore): close final review minors`; self-review; fix report appendado ao `task-4-report.md`. Sem merge/deploy/push.

## Hub Span Store — Task 4, Fix round 1/5 (2 findings Important)

T4F1. [done] Consistência do TODO e amostra "depois" no mesmo PID ligado.
   - BAN-LIST: merge, deploy, push, produção, subagentes. Minors deferidos: checagem de jq/sqlite3 e portas fixas com override.
   - [x] Step 1 (done): RED escrito — (F1) checkbox `Step 2 (in progress)` no T4 com item `T4. [done]`; (F2) E2E deve imprimir `RSS_KB_ENABLED`/`LAT_S_ENABLED` com amostra pós-tráfego do PID ligado.
   - [x] Step 2 (done): RED medido na mesma ação — `grep -n '^   - \[ \] Step 2 (in progress)' TODO.md` → linha 17, `EXIT=0`; `bash scripts/spanstore-e2e.sh` → `E2E_OK`, `EXIT=0`, mas `grep -c RSS_KB_ENABLED` → 0, `EXIT=1`. Registrado junto.
   - [x] Step 3 (done): T4 Step 2 marcado `done`; E2E passou a amostrar `RSS_KB_ENABLED`/`LAT_S_ENABLED` no mesmo PID ligado ANTES/DURANTE/DEPOIS (após ingest/leituras e antes do kill), com JSON rotulado (`enabled_pid_same` vs `disabled_inertia`) e guarda `kill -0`. Prova: `grep -c RSS_KB_ENABLED` no log → 1; `grep '^   - \[ \] Step 2 (in progress)' TODO.md` → `EXIT=1`.
   - [x] Step 4 (done): E2E re-medido `RSS_KB_ENABLED antes=34268 durante=34952 depois=35028 (mesmo PID)`, `LAT_S_ENABLED antes=0,001911s durante=0,000967s depois=0,000949s`; `bash -n` ok; suíte 605/0 e 606/0 com `--features otel-mock`; `rustfmt --check` e `git diff --check` exit 0; commit `fix(spanstore): sample enabled hub and fix todo state`; self-review; fix report appendado ao `task-4-report.md`. Sem merge/deploy/push.

## Hub Span Store — Task 4: retenção medida, E2E e fechamento (lane `feat/spanstore-impl`, base `f0e3977`)

T4. [done] Validar retenção com números medidos, provar o fluxo completo local e documentar estado/pendência de rollout.
   - BAN-LIST: merge, deploy, push, build de imagem, `/opt/stacks`, stacks, produção, subagentes. Merge na `main` é do controller.
   - [x] Step 1 (done): RED — `bash scripts/spanstore-e2e.sh` → `No such file or directory`, `EXIT=127`. Registrado na mesma ação da medição.
   - [x] Step 2 (done): `scripts/spanstore-e2e.sh` escrito e executado com `E2E_OK`: hub local `--otel-enabled`, DB/porta temporários, ingest + leituras `/spans`/`/wide` com `x-mesh-token`, wide como objeto, spans ordenados, inércia desligada em DB nova e `trap` de limpeza.
   - [x] Step 3 (done): `scripts/spanstore-e2e.sh` escrito e executado com `E2E_OK`; a amostra inicial `34496` veio do hub desligado e foi superada pelo Fix round 1 — ver o item T4F1 para os números do mesmo PID ligado. `bash -n` ok; retenção medida com 600 spans: 600→539 linhas, bytes 1.276.090→1.146.414 (alvo 1.148.480), 61 evictados e 10 recentes preservados; suíte 605/0 e 606/0 com `--features otel-mock`; `rustfmt --check` dos paths da frente exit 0.
   - [x] Step 4 (done): `TODO.md` e `docs/roadmap-next.md` atualizados com estado entregue, números medidos e pendência de rollout (backend B não escolhido; autorização para mexer em stacks; merge do controller); commit `test(spanstore): prove local span store end-to-end`; self-review do diff; relatório em `.superpowers/sdd/2026-12-09-hub-span-store/task-4-report.md`; checkpoint `nrv-build-t4` id 16 no canal `spanstore-design`. Sem merge/deploy/push/build de imagem.

## Hub Span Store — Task 3, Fix round 1/5 (5 findings Important)

T3F1. [done] Limite de corpo no buffer, child span completo após `execute`, wiring testado e rulings documentados.
   - Rulings do controller: (F1) manter o único `insert_batch` síncrono por `docker run` como exceção documentada, com medição a fazer no E2E (Task 4); (F5) fila/retry/drop do produtor genérico é **não aplicável** nesta frente (sem SDK/HTTP na imagem), registrar como ruling e não como pendência.
   - [x] Step 1 (done): RED escrito — integração real de `run_command` com `Executor::Local`/OTel ligado, lendo `TRACEPARENT` do stdout e exigindo child com `trace_id`/`parent_id` idênticos, `span_id` novo, `duration_ns>0` e `status=ok`.
   - [x] Step 2 (done): RED medido na mesma ação — `cargo test --test spanstore_ingest` → `EXIT=101`, `child sem duração medida` em `tests/spanstore_ingest.rs:222`; medição indicativa do caminho `run_command + child insert`: 3,34 ms.
   - [x] Step 3 (done): `src/api.rs` aplicou `DefaultBodyLimit::max(512*1024)` na rota e removeu a checagem pós-buffer; o child é completado após `execute` com duração medida por `Instant` (não `run.ms`, que arredonda para 0), status por `executor_run_status` e `error.message` quando falha; exceção síncrona documentada no código. `src/otel.rs` documenta a linha pendente. F5 registrado como **não aplicável** em código e TODO, não como pendência. Prova: `cargo test --test spanstore_ingest` 1/0; relacionadas 9/0, 3/0, 10/0, 1/0, 1/0.
   - [x] Step 4 (done): RED `child sem duração medida`/`EXIT=101`; GREEN focado 1/0 e relacionadas 9/0, 3/0, 10/0, 1/0, 1/0; suíte completa 604/0 e 605/0 com `--features otel-mock`; `rustfmt --check` exceto 2 diffs pré-existentes em `api.rs`, `git diff --check` exit 0; commit `fix(spanstore): complete executor span and pre-buffer limit`; self-review; fix report appendado ao `task-3-report.md`. F5 (fila/retry/drop do produtor) registrado como **não aplicável** por ruling, não pendência. Medição da latência do insert síncrono a fazer no E2E (Task 4); medição indicativa no teste: ~2,7 ms para `run_command + insert`. Sem merge/deploy/push.

## Hub Span Store — Task 3: ingestão e child span do executor (lane `feat/spanstore-impl`, base `94189dc`)

T3. [done] `POST /trace/spans/ingest` e child span criado pelo hub no `docker run`, gravado direto no SQLite.
   - BAN-LIST: merge, deploy, push, produção, subagentes, `/opt/stacks`, imagem `nervature:local`, SDK/HTTP dentro do executor, `static/dashboard.html`, `/metrics` JSON, stacks.
   - Contrato: `x-mesh-token` via `require_mesh_token`; 202 `{"accepted":n}`; 400 `{"error":"invalid_span","index":i,"field":"..."}`; 401 sem/bad token; 413 corpo >512 KiB ou >256 spans; 500 genérico em DB; desligado 200 `{"enabled":false,"accepted":0}` sem DB; `u64→i64` checked; 32 atributos/chave 128 B/valor 4 KiB/nome 256 B/service 128 B; ids hex minúsculo; `TRACEPARENT` flags `01` cria filho com mesmo trace_id e span_id novo, `00` não cria e conta drop; malformado só `warn`.
   - [x] Step 1 (done): RED escrito — `tests/spanstore_ingest.rs`: ANTES desligado inerte, 202/400 sem escrita parcial/401/413/overflow u64→i64, e helper com flags 01/00/malformado + gravação direta do filho.
   - [x] Step 2 (done): RED medido na mesma ação — `cargo test --test spanstore_ingest` → `EXIT=101`, `E0432`: `executor_child_span` e `spans_dropped_unsampled_total` ausentes em `nervature::otel`.
   - [x] Step 3 (done): `src/api.rs` registrou `POST /trace/spans/ingest` com auth antes do parse, limite de corpo/spans, validação completa antes do DB, `u64→i64` checked e `insert_batch` único; no `run_command`, o `TRACEPARENT` gerado alimenta `executor_child_span` e a linha vai direto ao `SpanStore`. `src/otel.rs` acrescentou `executor_child_span` e `spans_dropped_unsampled_total`. Prova: `cargo test --test spanstore_ingest` 1/0; suítes relacionadas 9/0, 10/0, 1/0, 1/0.
   - [x] Step 4 (done): RED `E0432`/`EXIT=101`; GREEN focado 1/0 e suítes relacionadas 9/0, 10/0, 1/0, 1/0; suíte completa 604/0 e 605/0 com `--features otel-mock` (baseline 603/0 e 604/0 + 1); `rustfmt --check` exceto 2 diffs pré-existentes em `api.rs`, `git diff --check` exit 0; commit `feat(spanstore): add ingest route and executor child span`; self-review; relatório em `.superpowers/sdd/2026-12-09-hub-span-store/task-3-report.md`; checkpoint `nrv-build-t3` id 15 no canal `spanstore-design`. Sem merge/deploy/push.

## Hub Span Store — Task 2, Fix round 1/5 (2 findings Important)

T2F1. [done] SQL `LIMIT` e autenticação antes do parse da query.
   - BAN-LIST: merge, deploy, push, produção, subagentes. Minors deferidos: disabled antes da validação com id inválido, wide de trace vazio com epoch 1970, read path sem teto de atributos.
   - [x] Step 1 (done): RED escrito — (F1) `by_trace_id_limited_applies_sql_limit_and_keeps_order` no store (3 linhas totais, 2 limitadas, ordem preservada, limit 0 e id inválido vazios); (F2) rota `?limit=abc` sem token → 401 e com token → 400 `invalid_limit`, com asserção negativa de token no body.
   - [x] Step 2 (done): RED medido na mesma ação — `cargo test --test spanstore` → `EXIT=101`, 3× `E0599` (`by_trace_id_limited` ausente); `cargo test --test spanstore_routes` → `EXIT=101`, `left: 400 / right: 401` em `tests/spanstore_routes.rs:150` (axum rejeitou a query antes da autenticação).
   - [x] Step 3 (done): `src/spanstore.rs` centralizou o SELECT em `fetch_by_trace_id` e acrescentou `by_trace_id_limited` com `LIMIT ?` no SQL (ordenação preservada); `src/api.rs` trocou `Query<SpansQuery>` por `RawQuery`, moveu o parse de `limit` para depois de `require_mesh_token` e consumiu `by_trace_id_limited` sem `.take()` no Rust. Prova: `cargo test --test spanstore --test spanstore_routes` → 10/0 e 1/0.
   - [x] Step 4 (done): GREEN focado 10/0 (`--test spanstore`) e 1/0 (`--test spanstore_routes`); suíte completa 603/0 e 604/0 com `--features otel-mock` (duas falhas transitórias em binários/E2E externos — `agent_chat_binary_flags` e `nrv_chat_wait` — repetidos 5/0 e 7/0, suíte verde na repetição); `rustfmt --check` exceto 3 diffs pré-existentes em `api.rs`, `git diff --check` exit 0; commit `fix(spanstore): enforce sql limit and check auth first`; self-review; fix report appendado ao `task-2-report.md`. Sem merge/deploy/push.

## Hub Span Store — Task 2: rotas de leitura e wide (lane `feat/spanstore-impl`, base `70d45fb`)

T2. [done] Registrar `GET /trace/{trace_id}/spans` e `GET /trace/{trace_id}/wide` com autenticação única, trechos desligados e wide derivado.
   - BAN-LIST: merge, deploy, push, produção, subagentes, `static/dashboard.html`, `/trace` de domínio, `/metrics` JSON, chat/stream/pipelines/mesh/config/protocolo.
   - Contrato: `x-mesh-token` via `require_mesh_token`; ausente → 401; `trace_id` inválido → 400 sem eco; `?limit=` default 1000/clamp 1..=1000; `truncated` quando retorno == limit; desligado → 200 `otel_enabled:false`/`spans:[]`/`truncated:false` (wide com `span_count:0`); sem tabela `wide_events`; token nunca em query/URL/body/log.
   - [x] Step 1 (done): RED escrito — único teste com ANTES (desligado, 200 inerte e nenhuma tabela), 401 sem token e com token na query, DURANTE (`configure(true)` + insert de 3 spans) e DEPOIS (spans ordenados/limit/attributes objeto, wide de um objeto, 400 sem eco).
   - [x] Step 2 (done): RED medido na mesma ação — `cargo test --test spanstore_routes` → `EXIT=101`, `left: 404 / right: 200` em `tests/spanstore_routes.rs:107`: rotas ainda não registradas.
   - [x] Step 3 (done): `src/api.rs` registrou `/trace/{trace_id}/spans` e `/trace/{trace_id}/wide`; `get_trace_spans` usa `require_mesh_token`, estado desligado, validação de `trace_id`, `limit` default 1000/clamp 1..=1000, `truncated` quando retorno == limit, `attributes_json` inválido → `null` + `warn`; `get_trace_wide` devolve `WideEvent` derivado (um objeto) ou projeção vazia desligada. Nenhuma chave nova em `/metrics`, nenhum SQL próprio nas rotas. Prova: `cargo test --test spanstore_routes` 1/0.
   - [x] Step 4 (done): RED 404→200 (`EXIT=101`); GREEN focado 1/0; suíte completa 602/0 e 603/0 com `--features otel-mock` (baseline 601/0 e 602/0 + 1); `rustfmt --check` do novo teste e dos trechos alterados em `api.rs` (3 diffs pré-existentes em `api.rs:27,78,655` preservados), `git diff --check` exit 0; commit `feat(spanstore): add span and wide read routes`; self-review; relatório em `.superpowers/sdd/2026-12-09-hub-span-store/task-2-report.md`; checkpoint `nrv-build-t2` id 14 no canal `spanstore-design`. Sem merge/deploy/push.

## Hub Span Store — Fix round 3/5 (Important não endereçado)

F3. [done] Medir teto/alvo por bytes vivos estimados, não por `page_count`.
   - Ruling do controller: `estimated_live_bytes()` = `SUM(length(...))` com `COALESCE(...,0)` sobre as 10 colunas de `spans`; substitui `page_count*page_size` (que nunca encolhe após DELETE). Spec §3.4 fica superada por este ruling — documentar no código e aqui. Custo aceito: estimativa subestima o tamanho físico, mas é monotonicamente verificável.
   - BAN-LIST: merge, deploy, push, produção, subagentes. Não refazer I2/I3/I4/C1 (ADDRESSED). Minors deferidos: target global, histerese em linhas/bytes, arredondamento com 1 linha, DDL em toda leitura, shutdown na falha, contador de insert failures.
   - [x] Step 1 (done): RED — `retention_deletes_old_rows_and_cap_evicts_oldest` discriminante: oracle independente `live_bytes()` via `SUM(length(...))`, tick que resolve o teto, insert de span compacto, segundo tick, depois volume acima do teto. `cargo test --test spanstore retention_deletes_old_rows_and_cap_evicts_oldest` → `EXIT=101`, `left: 1 / right: 2` em `tests/spanstore.rs:520`: o insert abaixo do teto disparou evicção. Registrado na mesma ação da medição.
   - [x] Step 2 (done): `src/spanstore.rs` — `should_evict` compara `estimated_live_bytes()` (SUM dos `length()` das 10 colunas, `COALESCE`) com `cap_bytes`; `evict_to_target` apaga os mais antigos até `target_bytes = 0.9*cap_bytes`, alvo fixo pelo teto; removeram-se `db_size_bytes`, `checkpoint`, `span_count`, o estado global `CAP_EVICTION_TARGET_ROWS` e todo uso de `page_count` no critério. Ruling documentado no topo do módulo e aqui (Spec §3.4 superada). Prova: `cargo test --test spanstore` 9/0.
   - [x] Step 3 (done): `cargo test --test spanstore` 9/0; `cargo test` 601/0; `cargo test --features otel-mock` 602/0 (1ª execução falhou em `nrv_chat_wait::wait_filters_history_by_since`, E2E contra hub 8097; binário repetido 7/0 e suíte repetida 602/0); `rustfmt --check` e `git diff --check` exit 0; commit `fix(spanstore): use live-byte estimate for cap and eviction`; fix report appendado ao `task-1-report.md`. Sem merge/deploy/push.

## Hub Span Store — Fix round 2/5 (C1 não endereçado + nova breakage)

F2. [done] Fazer a evicção parar no alvo e preservar spans frescos.
   - BAN-LIST: merge, deploy, push, produção, subagentes. Não refazer I2/I3/I4 (ADDRESSED). Minors deferidos: DDL em toda leitura, shutdown na falha, contador de insert failures.
   - [x] Step 1 (done): RED — `retention_deletes_old_rows_and_cap_evicts_oldest` reforçado: teto medido por `db_size_bytes()` antes do loop, `after < before`, `after == 1`, sobrevivente com `created_at=2099-01-01T00:00:00Z`, contador proporcional e segundo tick sem remoção. `cargo test --test spanstore retention_deletes_old_rows_and_cap_evicts_oldest` → `EXIT=101`, `left: 0 right: 1` em `tests/spanstore.rs:452`: o tick esvaziou a tabela. Registrado na mesma ação da medição.
   - [x] Step 2 (done): `src/spanstore.rs` — `page_count*page_size` (`db_size_bytes`) mede só a decisão de entrar na evicção; progresso por `COUNT(*) FROM spans` com alvo 90% do baseline e `CAP_EVICTION_TARGET_ROWS` persistido (segundo tick não reapaga); `LIMIT` do lote limitado a `rows - target` para não passar do alvo. Causa raiz medida: `removed=2` com `LIMIT 500` e apenas 2 linhas. Prova: `cargo test --test spanstore` 9/0.
   - [x] Step 3 (done): `cargo test --test spanstore` 9/0; `cargo test` 601/0; `cargo test --features otel-mock` 602/0 (primeira execução teve falha transitória em `nrv_chat_e2e::announce_publishes_presence_text`, E2E contra hub real 8097; binário repetido 2× 6/0 e suíte repetida 602/0); `rustfmt --check` e `git diff --check` exit 0; commit `fix(spanstore): stop eviction at target and preserve recent spans`; fix report appendado ao `task-1-report.md`. Sem merge/deploy/push.

## Hub Span Store — Fix round 1/5 (4 findings do review)

F1. [done] Fechar 1 Critical + 3 Important com teste de regressão antes do fix.
   - BAN-LIST: merge, deploy, push, produção, subagentes, `/opt/stacks`, `static/dashboard.html`. Sem chave nova no `/metrics` JSON.
   - [x] Step 1 (done): RED escrito — (C1) `retention_deletes_old_rows_and_cap_evicts_oldest`, (I2) `partial_batch_is_drained_by_writer_tick_without_explicit_flush`, (I3) `by_trace_id_on_empty_database_returns_empty_and_creates_schema`, (I4) unit `guard_shutdown_flushes_even_if_writer_flag_is_false`; contadores globais `spans_evicted_total`/`spans_dropped_total` também assertidos. ANTES/DURANTE/DEPOIS com asserção positiva e negativa.
   - [x] Step 2 (done): RED medido na mesma ação — `cargo test --test spanstore` → `EXIT=101`, `E0432` (counters ausentes) + 3× `E0599` (`retention_tick` ausente); `cargo test --lib otel::tests::guard_shutdown_flushes_even_if_writer_flag_is_false` → `EXIT=101`, `no such table: spans` (lote pendente nunca flushado). Nenhum dos quatro comportamentos existia antes do fix.
   - [x] Step 3 (done): `src/spanstore.rs` ganhou `retention_tick` (DELETE por `created_at` com `NERVATURE_SPAN_RETENTION_DAYS`, `<=0` desliga; teto `NERVATURE_SPAN_DB_MAX_BYTES` default 536870912, `wal_checkpoint(TRUNCATE)` + `page_count*page_size`, evicção em lotes 500 por `start_ns` até 90%, contadores `spans_evicted_total`/`spans_dropped_total`); `src/otel.rs` agenda tick no writer com atraso inicial 5 min e intervalo 1 h e contabiliza drops globalmente. Prova: `cargo test --test spanstore` 9/0.
   - [x] Step 4 (done): ramo `Err(_)` do timeout agora flusha lote parcial; `by_trace_id` chama `ensure_schema` após validar o id; `OtelGuard::shutdown` e o failure path sempre chamam `provider.shutdown()`; testes de runtime em `tests/otel.rs`, `tests/otel_configure_failure.rs` e `src/proxy_server.rs` passaram a acionar o runtime com `block_on(yield_now())`. Prova: `--test otel` 9/0, `--test otel_configure_failure` 1/0, `--lib` 143/0 (inclui o regressivo I4).
   - [x] Step 5 (done): GREEN focado 9/0 (`--test spanstore`), 9/0 (`--test otel`), 1/0 (`--test otel_configure_failure`), 143/0 (`--lib`, inclui I4); suíte completa 601/0 e 602/0 com `--features otel-mock` (baseline da Task 1: 597/0 e 598/0 + 4 novos); `rustfmt --check` nos 6 paths alterados e `git diff --check` exit 0; commit `fix(spanstore): add retention cap and reliable flush`; fix report appendado ao relatório da Task 1. Sem merge/deploy/push.

## Hub Span Store — Task 1 (lane `feat/spanstore-impl`, base `c79085b`)

T1. [done] Entregar `SpanRow`, `SpanStore`, `wide` e o exporter SQLite assíncrono, com TDD e suíte verde.
   - BAN-LIST: `/opt/stacks`, `main`, produção, deploy, push, merge, subagentes, `static/dashboard.html`. Fase 1 só JSON.
   - Contrato: `SpanRow` com 10 campos; `insert_batch`, `by_trace_id`, `WideEvent`, `wide`; tabela `spans` + índice `idx_spans_trace_id`; **nenhuma** tabela `wide_events`; OTLP removido; W3C/flags mantidos; canal tokio limitado.
   - [x] Step 0 (done): ler brief, spec, plano e `AGENTS-DEVELOPMENT.md` na íntegra; confirmar baseline 591/0 (592/0 com `otel-mock`) e árvore limpa em `c79085b`.
   - [x] Step 1 (done): RED — `tests/spanstore.rs` com 6 testes cobrindo schema/índice (10 colunas, índice, ausência de `wide_events`), `insert_batch` ordenado e idempotente, `by_trace_id` inválido sem tocar no DB, `enabled=false` sem tabela/fila/arquivo, exporter com flush/drop e `wide` derivado. ANTES/DURANTE/DEPOIS com asserção positiva e negativa em cada teste.
   - [x] Step 2 (done): RED medido com `PATH=/home/ravi/.cargo/bin:$PATH cargo test --test spanstore` → `EXIT=101`, `error[E0432]` em 2 pontos (`nervature::spanstore` inexistente; `spawn_sqlite_writer`, `spans_writer_active`, `SqliteSpanExporter`, `QUEUE_CAPACITY` ausentes em `nervature::otel`). 6/6 testes não compilam antes da implementação. Registrado na mesma ação da medição.
   - [x] Step 3 (done): `src/spanstore.rs` com `SpanRow` (10 campos), validação antes da transação, PK composta com `DO NOTHING`, `by_trace_id` ordenado por `start_ns` e `wide` derivado; `src/lib.rs` exporta o módulo; `src/otel.rs` troca OTLP por `SqliteSpanExporter` com canal tokio de 1024, writer único de lotes 256, ACK de flush/shutdown e contador de descarte; `Cargo.toml`/`Cargo.lock` sem `opentelemetry-otlp`. Prova: `cargo test --test spanstore --test otel --test otel_configure_failure` → 6/0, 9/0, 1/0.
   - [x] Step 4 (done): GREEN focado 6/0; suíte completa 597/0 e 598/0 com `--features otel-mock` (baseline 591/0 e 592/0 + 6 novos); `rustfmt --check` dos paths da task e `git diff --check` com exit 0; commit `343f1fb feat(spanstore): add sqlite span store and async exporter` com 7 paths explícitos; self-review sem path banido/`wide_events`/dependência OTLP; relatório em `.superpowers/sdd/2026-12-09-hub-span-store/task-1-report.md`; checkpoint `nrv-build-t1` id 13 no canal `spanstore-design`. Sem merge/deploy/push.
> Histórico das frentes anteriores restaurado integralmente (138 linhas) após reescrita indevida do `TODO.md` nesta lane — conforme `AGENTS-DEVELOPMENT.md:71-73`. Ajustes de status abaixo, com motivo: item 9 passou de `in progress` para `done` (frente `feat/anime2-otel` fechada com merge `55c51db`, provas registradas em seus sub-steps); Step 6 do item 1 da Integração OTel passou de pendente para `dropped` (commit pertence a frente já encerrada, sem evidência nesta worktree e fora do escopo da spec 7.1). Todos os demais status permanecem como no `HEAD:TODO.md` original.

## Correções pós-review OTel anime2 (lane integração `feat/anime2-otel`)

9. [done] Nova manager `nrv-fin-manager` (sessão anterior cancelada). Reverificar as duas frentes no canal `anime2-otel-final` e integrar na main. BAN-LIST: `/opt/stacks`, `src/`, chat/stream/pipelines/mesh/config/protocolo/imagem `nervature:local`; sem deploy/build/push. **Fechada na lane `feat/anime2-otel`: merge `55c51db`, provas nos sub-steps abaixo. Fora do escopo da spec 7.1; não reabrir nesta worktree.**
   - Provas: 4 findings fechados com `git diff --check` limpo; PyYAML ok nos 2 overrides; `git diff --name-only` sem path banido; re-review separado; merge verificado com `git status`.
   - [x] Step 3c (retomada): manager anterior em `1356034` (`fix(anime2): correct rollout manifest details`); manifesto reverificado — 6 flags/11 tokens, 4 flags/8 tokens, default `HUB_EXECUTOR_IMAGE` em `:21`, equivalência das formas de `--executor-env` e distinção do contrato name-only do hub. Prova: PyYAML 2/2, `git diff --check` exit 0, greps no manifesto.
   - [x] Step 3d (retomada): despacho das frentes FIN-W1/FIN-W2 no canal `anime2-otel-final` com nomes `nrv-fin-w1`/`nrv-fin-w2`; announce ids 2 e 3, frentes enviadas em ids 4 e 5; listeners ativos. Prova: `nrv chat wait` com cursor id 5.
   - [x] Step 1: corrigir protocolo em `docs/anime2-otel-hub.md` — `--otel-endpoint` é OTLP/gRPC (`with_tonic()`, 4317), `4318` é HTTP e não é usado; `--executor-env` name-only. Prova: `DOC_ASSERTIONS_OK`.
   - [x] Step 2: corrigir `docs/anime2-otel-rollout.md` — hub 6 flags/11 tokens, executor 4 flags/8 tokens, default `${HUB_EXECUTOR_IMAGE:-hub-executor:local}` e contrato name-only. Prova: `DOC_ASSERTIONS_OK`.
   - [x] Step 3: alinhar `docker/anime2-executor-otel-override.yml` (8 tokens, sem `=`) e `docs/anime2-otel-executor.md` ao contrato name-only; afirmações pós-merge ajustadas. Prova: `YAML_OK` + `git diff --check` limpo.
   - [x] Step 3b (direção do operador): despatch das duas frentes no canal — w1 em `feat/anime2-otel-hub` (doc do hub, gRPC/4317 vs 4318) e w2 em `feat/anime2-otel-exec` (formas de `--executor-env`, com verificação do código). Prova: mensagens id=12 e id=13; listeners `nrv-w1`/`nrv-w2` ativos.
   - [x] Step 4a: frentes entregues — hub `58a91d7` + fix `7a8b4e8`, executor `0c2d4f2`, 2 paths por commit, `--check` 0, worktrees limpas. Prova: `git show --stat` e PyYAML 6/11 e 4/8.
   - [x] Step 4b: review separado em `/tmp/opencode/anime2-final-review.md` → REPROVADO no item 4 (default `127.0.0.1:4317` no override do hub); w1 corrigiu em `7a8b4e8`; re-review em `/tmp/opencode/anime2-final-rereview.md` → **APROVADO** (default `http://otel-collector:4317`, sem loopback, 6/11 preservado).
   - [x] Step 4c: três commits integrados na lane (`f223529` hub, `eb26b94` executor) com reconciliação de conflitos preservando gRPC/4317, default `otel-collector:4317`, equivalência das formas de `--executor-env` e 6/11 + 4/8. Manifesto mantido em `1356034`. Prova: PyYAML 11/6 e 8/4, `git diff --check` exit 0, 9 asserções de doc/manifesto PASS, `git status` limpo.
   - [x] Step 5: merge `--no-ff` na main em `55c51db` (2 pais: `bf1f462` + `fbfe4a4`). Prova: `git diff --check bf1f462..HEAD` exit 0; 6 paths apenas docs/TODO; `src/` intacto; PyYAML 11/6 e 8/4; `git status` com só `.env` e `AGENTS.md` pré-existentes; `target/` ausente (sem `cargo clean`); `/opt/stacks/anime2/docker-compose.hub.yml` com mtime 2026-12-08, 0 refs OTel e default `hub-executor:local` em `:21`; sem push. Worktrees/branches removidas e listener encerrado ao final.

## Rollout OTel anime2 — frente executor (branch `feat/anime2-otel-exec`)

8. [done] Preparar o lado executor do anime2 para OTel, sem aplicar em produção. BAN-LIST: `/opt/stacks`, `main`, worktree `nervature-anime2-hub`, `src/`, chat/stream/pipelines/mesh/config/protocolo/imagem `nervature:local`; sem merge/deploy/push/subagentes.
   - Provas: PyYAML `YAML_OK parse=ok`, `services=1`, `command_len=8`, `executor_image=hub-executor:local-otel`, `has_executor_env=True`, `ASSERTIONS_OK`; `git status --short` → 3 paths próprios; `NO_BANNED_PATH_TOUCHED`.
   - [x] Step 1: `docker/anime2-executor-otel-override.yml` — override de referência trocando `hub-executor:local` → `hub-executor:local-otel` no service `hub` do anime2 e documentando `--executor-env OTEL_EXPORTER_OTLP_ENDPOINT` (hub injeta só `TRACEPARENT`). Prova: `cmd.index("--executor-image")+1 == hub-executor:local-otel`, `cmd.count("hub-executor:local") == 0` (asserção negativa).
   - [x] Step 2: `docs/anime2-otel-executor.md` — contrato da imagem `hub-executor:local-otel` (SDK, `TRACEPARENT`, span `nervature.executor.task`, `service.name=nervature`), explícito que é preparação: sem build/push/deploy.
   - [x] Step 3: validar YAML com PyYAML; conferir que nenhum path banido foi tocado (`git diff --name-only`). Prova: comando de validação acima + grep de ban-list vazio.
   - [x] Step 4: commit `feat(anime2): prepare executor otel override` com paths explícitos; reportar no canal `anime2-otel-rollout` para `nrv-manager`.

## Integração OTel (branch `feat/otel-integration`)

6. [done] Fix round 1/5 (Task 3) — gate de verificação não vacuo e documentação do endpoint do executor. Sem merge/deploy/push/produção/containers novos.
   - Provas: `bash -n` ok; script completo `YAML_OK`, `DOCKERFILE_OK`, `STACKS_OK`, `CONTAINERS_OK`, `SEM_FEATURE 591/0`, `COM_FEATURE 592/0`, `OK`; sonda com Dockerfile sem corpo → exit 1; sonda com `STACKS_ROOT` inexistente → exit 1.
   - RED medido ANTES do fix: (1) Dockerfile sem corpo Python ainda casava `TRACEPARENT` (`RED_1`); (2) `--executor-env OTEL_EXPORTER_OTLP_ENDPOINT` ausente nos dois artefatos (`RED_2`); (3) `STACKS_OK` com paths de stack inexistentes (`RED_3`).

5. [done] Task 3 — artefatos do executor, script de verificação e fechamento A+C. Sem merge/deploy/push/produção/containers novos.
   - Provas: `bash -n scripts/otel-integration-check.sh` ok; script completo → `YAML_OK`, `DOCKERFILE_OK`, `STACKS_OK`, `CONTAINERS_OK`, `SEM_FEATURE 591/0`, `COM_FEATURE 592/0`, `OK`.
   - RED medido durante a verificação: primeira execução do script reportou `COM_FEATURE 591/0` (esperado 592/0) porque a chamada não passava `--features otel-mock`; corrigida a invocação e re-medida.
   - [x] Step 1: `docker/Dockerfile.hub-executor-otel` (SDK + TRACEPARENT + span filho) e `docker/docker-compose.hub-otel.yml` de referência.
   - [x] Step 2: `scripts/otel-integration-check.sh` — YAML, Dockerfile, `/opt/stacks` intacto, sem containers otel/jaeger/tempo e as duas suítes.
   - [x] Step 3: `TODO.md` e `docs/roadmap-next.md` com estado real e backend pendente.
   - [x] Step 4: commit, self-review, relatório e checkpoint; **sem merge** (controller faz após review).

4. [done] Fix round 1/5 (Task 2) — flags W3C reais no `TRACEPARENT` e teste do span do executor com status/erro. Sem backend/container/deploy/push/produção.
   - Provas: `cargo test --test otel` 9/0; `cargo test --lib otel_tests` 3/0; suíte sem feature 591/0 e com feature 592/0; fmt sem diffs novos em `api.rs` (mantém os 2 pré-existentes).
   - RED medido ANTES do fix: `cargo test --test otel` → `error[E0432]: unresolved import nervature::otel::traceparent_flags`; `cargo test --lib otel_tests` → `error[E0061]: traceparent_env takes 1 argument but 2 were supplied` e `error[E0425]: cannot find function record_executor_run`.

3. [done] Task 2 — span `nervature.executor.run` e env `TRACEPARENT` no container. Sem backend/container/deploy/push/produção.
   - Provas pré-commit: `cargo test --test otel` 9/0, `cargo test --lib otel_tests` 2/0, suíte sem feature 590/0 e com feature 590/0 em três execuções consecutivas; fmt ok sem diffs novos.
   - [x] Step 1: RED — sem opt-in `traceparent_pair()`/`executor_span()` retornam `None`; com opt-in par válido e span com duração/atributos; status de erro vem de `run.code`/`run.timed_out`/`run.error`.
   - [x] Step 2: confirmar RED e registrar.
   - RED medido ANTES do GREEN: `cargo test --test otel` → `error[E0432]: unresolved import nervature::otel::executor_span`; `cargo test --lib executor_status_reflects_run_outcome` → `error[E0425]: cannot find function executor_run_status in this scope`.
   - [x] Step 3: `executor_span(command)`, span envolvendo `command::execute().await`, atributos e `TRACEPARENT` no env.
   - [x] Step 4: suíte sem e com `otel-mock` e fmt.
   - [x] Step 5: commit `feat(otel): trace executor runs and propagate traceparent` com paths explícitos.

2. [done] Fix round 1/5 (Task 1) — `configure(false)` inerte e `try_init` falho retornando Err. Sem backend/container/deploy/push/produção.
   - Provas: `cargo test --test otel` 10/0 (inclui sentinela), `cargo test --test otel_configure_failure` 1/0; suíte sem feature 589/0 e com feature 590/0; fmt ok.
   - RED medido ANTES do fix: `cargo test --test otel configure_false_preserves_caller_propagator` → `0 passed; 1 failed` (`configure(false) não pode substituir o propagator instalado pelo chamador: {}`); `cargo test --test otel_configure_failure` → `0 passed; 1 failed` (`try_init falho não pode virar Ok com provider destacado`).

1. [done] Task 1 — módulo `otel`, flags e mock feature-gated. Sem backend/container/deploy/push/produção.
   - Provas: suíte sem feature `589/0`, com `--features otel-mock` `590/0`; `cargo test --test otel` 11/0; `cargo test --lib` 139/0; `cargo build --release` sem mock e `--bin otel-poc-mock` sem feature falha com `requires the features: otel-mock`; fmt ok nos arquivos novos, sem diffs novos em `api.rs`/`proxy_server.rs`.
   - [x] Step 1: testes RED para precedência flag > env, `configure(false)` sem propagator/exporter, `configure(true, None, …)` sem `with_endpoint`, sample inválido → 0.01 e `traceparent_pair`. Prova: falha medida antes do GREEN.
   - [x] Step 2: confirmar RED e registrar no TODO na mesma ação.
   - RED medido ANTES da implementação: `cargo test --test otel_poc` → `error[E0432]: unresolved import nervature::otel` (módulo e API novos ainda não existem).
   - [x] Step 3: `git mv` de `otel_poc.rs`/`tests/otel_poc.rs`, `configure(...)` com `AtomicBool`, flags em `src/main.rs`, precedência flag > env.
   - [x] Step 4: feature `otel-mock` com `[[bin]] required-features`.
   - [x] Step 5: suíte sem e com feature, `cargo fmt --check`, `cargo build --release` sem feature sem mock.
   - [dropped] Step 6: commit `feat(otel): promote poc module to opt-in feature` com paths explícitos. Motivo: frente já encerrada/mergeada; commit pertence a outra lane e não há evidência dele nesta worktree. Fora do escopo da spec 7.1 — não reabrir.

## POC OpenTelemetry (spike descartável, branch `feat/otel-poc`)

7. [done] Onda única do review final — hash stale no TODO, reset do propagator no drop do guard, teste do caminho composto strip+inject e CPU amostrado depois do warmup. Sem merge/deploy/push/produção.
   - Provas: `cargo test --test otel_poc` 8/0; `cargo test --lib strip_plus_inject` 1/0; `cargo test --bin otel-poc-mock` 1/0; suíte serial `586/0`; `POC=off|A|C` exit 0 e relatório re-medido; `rustfmt --check` sem diffs novos.
   - RED medido ANTES do fix: `cargo test --test otel_poc traceparent_links_proxy_client_to_extracted_context` → `0 passed; 1 failed`: `drop do guard deve restaurar o propagator noop` (ainda injetava `traceparent` após o drop).
   - Teste novo `strip_plus_inject_leaves_exactly_one_traceparent` falhou primeiro por asserção excessiva em `tracestate` vazio; corrigida para aceitar vazio, sem alterar produção.

6. [done] Fix round 1/5 (Task 2 traceparent) — estimador de p99 por nearest-rank nos três modos e re-medição da cauda. Sem merge/deploy/push/produção.
   - Provas: `bash -n` ok; `POC=off|A|C` exit 0 com 9 requests cada; p99 re-medidos off 0,805 ms / A 1,058 ms / C 1,122 ms; suíte serial `585/0`; relatório público atualizado com todas as métricas dos mesmos runs.
   - RED medido ANTES do fix: `python3` com `s=[0.740,0.748,0.755,0.765,0.902]` → `old_index 3 old_p99 0.765 max 0.902 nearest_rank_index 4 new_p99 0.902` — o estimador atual descarta o máximo.

5. [done] Task 2 (expansão traceparent) — E2E `off|A|C`, custo computacional e relatório. Sem merge/deploy/push/produção.
   - Provas: `bash -n` ok; `POC=off|A|C` todos exit 0 com 9 requests por modo; suíte serial `585/0`; tabela off/A/C e lista do que ficou sem prova no relatório público.
   - [x] Step 1: modos `off|A|C` no script, proxy apontando para o mock, `trap` limpando hub/mock/Jaeger/tempdir. Prontidão do proxy por TCP para não criar span extra.
   - [x] Step 2: asserções por modo (off sem header/spans; A com 9 client spans e header válido sem child; C com 9 child spans, `trace_id` igual e `parent_id == span_id do client` via `references` CHILD_OF). Medido: off 0/0 spans, A 9/0, C 9/9.
   - [x] Step 3: p50/p99, RSS/CPU ANTES/DURANTE/DEPOIS e duração do client span medidos; inject/extract em µs declarados como estimativa derivada das diferenças de p50, sem instrumentação direta.
   - [x] Step 4: commit `feat(otel-poc): measure traceparent cost across three modes` com paths explícitos.
   - RED medido ANTES do GREEN: `POC=C bash scripts/otel-poc-e2e.sh` → exit 1: `AssertionError: ('nervature.get_trace', 0, 7)` (o script tratava C como o modo `on` antigo, sem proxy nem mock).

4. [done] Fix round 1/5 (traceparent) — remover `traceparent`/`tracestate` inbound do repasse quando o POC propaga, deixando a injeção como única cópia. Sem merge/deploy/push/produção.
   - Provas: `cargo test --lib inbound_trace_headers` → 2/0; `cargo test --test otel_poc` → 8/0; `cargo test --bin otel-poc-mock` → 1/0; suíte serial 585/0; verificação manual com traceparent inbound mostrou `/echo` devolvendo o trace_id injetado e não o inbound; fmt sem diffs novos em `src/proxy_server.rs`.
   - RED medido ANTES do fix: `cargo test --lib inbound_trace_headers` → `1 passed; 1 failed`: `o traceparent inbound não pode sobreviver ao repasse` (`get_all("traceparent").iter().count() == 1`, esperado 0).

3. [done] Task 1 (expansão traceparent) — propagator, `inject_current`, client span no proxy e mock `/child`/`/echo`. Sem merge/deploy/push/produção.
   - [x] Step 1: escrever teste RED (sem propagator não há `traceparent` válido; com propagator, `extract` devolve o mesmo `trace_id` e `parent_id == span_id` do client). Prova: RED #1 e #2 medidos abaixo.
   - [x] Step 2: confirmar RED e registrar a saída neste arquivo na mesma ação.
   - RED #1 medido ANTES da implementação: `cargo test --test otel_poc` → erro de compilação `unresolved import nervature::otel_poc::inject_current`.
   - RED #2 medido ANTES do propagator: `cargo test --test otel_poc traceparent_links_proxy_client_to_extracted_context` → `0 passed; 1 failed`: `traceparent ausente: {}` (inject_current existe, mas init() ainda não instala o propagator).
   - [x] Step 3: `set_text_map_propagator` dentro de `init()` com opt-in; `otel_poc::inject_current`; span `nervature.proxy.client` e injeção em `src/proxy_server.rs:170-173`. Prova: `cargo test --test otel_poc` → 8/0; verificação manual via proxy→mock devolveu `traceparent` e `/child` com `parent_id` do client.
   - [x] Step 4: bin `otel-poc-mock` com `GET /child` (span filho + ids) e `GET /echo` (sem span). Prova: `cargo test --bin otel-poc-mock` → 1/0 (asserção positiva no `/child` e negativa no `/echo`).
   - [x] Step 5: suíte completa uma vez: `FULL EXIT 0 PASS 583 FAIL 0` (baseline 581 + 2 testes novos); `rustfmt --check` ok em `src/otel_poc.rs`, `src/bin/otel-poc-mock.rs`, `tests/otel_poc.rs`; `src/proxy_server.rs` mantém exatamente os 14 diffs pré-existentes do HEAD (nenhum novo).
   - [x] Step 6: commit `feat(otel-poc): propagate traceparent through proxy to mock` com paths explícitos. Prova: `06758bc` e `git status` limpo.

2. [done] Onda final do review — spans `entered`, guard via `Drop`, endpoints/assay do E2E e testes. Sem merge/deploy/push.
   - Provas: `cargo test --test otel_poc` → `7 passed; 0 failed`; `bash -n scripts/otel-poc-e2e.sh` ok; `POC=off` RED sem spans; `POC=on` GREEN `14 requests → 14 trace_ids → 14 spans → 14 span_ids distintos`, split 7/7 por nome asserido; custo re-medido no relatório público.
   - RED medido ANTES do fix: `cargo test --test otel_poc` → `6 passed; 1 failed`: `span nervature.get_trace nunca foi entered` (nenhum `on_enter`, apenas `New`/`Close`).
   - RED medido ANTES do fix: `cargo test --test otel_poc` → `5 passed; 1 failed`: `span nervature.get_trace durou menos que o trabalho do handler: 34.42µs`.
   - RED medido ANTES do fix: `cargo test --test otel_poc` → erro de compilação (`service_name` ausente e `endpoint()` ainda retorna `String`); os testes comportamentais de span foram escritos.
   - RED medido ANTES da implementação: `cargo test --test otel_poc` → `0 passed; 3 failed` (stubs de opt-in, sampler e endpoint).

Status medido na `main`. Cada frente teve spec, plano, executor por subagente e reviewer separado. **Sem push** em todas.

1. [done] `nrv chat wait` — `nrv chat wait <canal> --name <agente> --since <id> [--timeout <s>] [--json] [--allow-empty]`. Cursor `id > since`, seen-set, `--json` estrutural, códigos 0/3/4/5. Provas: E2E real no hub 8097 com `send`/`wait` no mesmo `id`; suíte **551/0**; gate de nomes 0; `nrv` com `wait` instalado no PATH. Merge `663dbc8`. Spec/plano em `docs/superpowers/specs|plans/2026-12-08-nrv-chat-wait*`.
2. [done] Submódulo `mdns/` — trait `Backend`, estados `Disabled`/`Active`/`Failed`, backends `none`/`fake`, feature flags, `bind → announce → serve` com `listener.local_addr().port()`, `withdraw()` no shutdown, config inválida = `exit 3`, runtime = warn sem abortar. Provas: gate default 5/0 e feature 8/0; suíte **562/0** no merge; E2E `--mdns-backend none` na porta 18095 com `/health` 200, `exit=0`, sem warn. Merge `35c66a1`; `cargo clean` liberou 22,9 GiB.
3. [done] Rename de CI — somente `.github/workflows/ci.yml` → `ci.local.yml`, badge do README atualizado; `release.yml` **preservado** porque os pending publishers da PyPI registraram esse nome de arquivo (OIDC). Provas: `scripts/ci-rename-check.sh` verde (ci.local.yml presente, ci.yml ausente, release.yml intacto, sem refs pendentes, YAML válido); sondas de PyYAML ausente e `git ls-files` falho fecham o gate com EXIT=1. Merge `741b66a`.
4. [done] Métricas Prometheus — `GET /metrics/prometheus` em texto, reaproveitando `coletar_metrics` sem nova SQL; prefixo `nervature_`, `# TYPE`, labels só de baixa cardinalidade (`status` escapado/ordenado; `destino` omitido por cardinalidade arbitrária); escapes válidos `\\`/`\"`/`\n`; `/metrics` JSON byte-idêntico. Provas: formatter RED 1/6 → GREEN 8/0; rota RED 1/3 → GREEN 4/0; E2E local na porta 18096 com 200 e content-type `text/plain; version=0.0.4; charset=utf-8`; suíte **563/0**; `rustfmt --check` nos arquivos da frente ok (`cargo fmt --check` global falha em 478 diffs pré-existentes com rustfmt 1.9). Merge pendente.

## Front OTel hub anime2 (lane nrv-w1, branch feat/anime2-otel-hub)

- [done] Criar `docker/anime2-hub-otel-override.yml`: override de referência do service `hub` com `--otel-enabled`, `--otel-endpoint` (`${OTEL_EXPORTER_OTLP_ENDPOINT:-http://127.0.0.1:4317}`) e `--otel-sample 0.01`, preservando `--db /data/nervature.db`, `--port 8095` e `--executor-image hub-executor:local`. Prova: PyYAML parseia e `command` contém as 6 flags na ordem.
- [done] Criar `docs/anime2-otel-hub.md`: contrato operacional (flags, endpoint configurável, sampler 0.01, `--executor-env OTEL_EXPORTER_OTLP_ENDPOINT` para o executor, o que NÃO foi feito: backend B, deploy, push). Prova: seções presentes e sem tocar em `src/`.
- [done] Validar YAML com PyYAML; `bash -n` se houver script. Prova: `yaml.safe_load` ok em 4 composes; `command` = 6 flags (3 originais + 3 OTel), 11 tokens.
- [done] Commit com paths explícitos `feat(anime2): prepare hub otel override`. Prova: `git show --stat` só com os 3 paths.

## Agent-chat stream proto2 (contrato 2026-12-10)

- [done] Contrato definido em `docs/superpowers/specs/2026-12-10-agent-chat-stream-design.md` e fechamentos do builder-check aprovados (2026-12-10): `to` anotação, ids nunca reutilizados, conexão proto2 exclusiva por nome, ack após inbox durável, presence só proto2, gap→`since=0`, catch-up pós-lag sem erro, snapshot travado. Prova: spec com as 8 decisões; revisa "sem ack manual" só para proto2.
- [done] Plano lado A (hub+CLI) em `docs/superpowers/plans/2026-12-10-agent-chat-stream-hub.md` (6 tasks) e lado B (host) em `~/projects/nrv-orch/docs/superpowers/plans/2026-12-10-agent-chat-stream-host.md` (4 tasks). Prova: self-review contra a spec sem gaps.
- [done] Lado A — hub proto2 + `nrv chat stream` + `--to` + fixtures douradas. Prova: Tasks 1–6 abaixo `done`; suíte completa 646 passed / 0 failed em 64 blocos (`cargo test --no-fail-fast`, EXIT=0); fixtures validadas 57 frames / 0 divergências. Revisão final do branch com triagem dos minors deferidos ainda pendente (lista abaixo).
- [pending] Lado B — host quente em `~/projects/nrv-orch`: consumo persistente, resume/ack/dedupe, wake da inbox. Prova: testes contra fake com fixtures douradas + run real com hub proto2.

### Lado A — Task 1: sequência persistente por canal + tabela de cursores (lane `nervature-stream-a`)

- [done] Step 1 — escrever `tests/agent_chat_stream_db.rs` com cinco casos: (a) insert após `delete_excess` esvaziar canal devolve id > máximo anterior; (b) `init` rodado três vezes com canal vazio não regressa high-water; (c) backfill semeia `high_water` de banco legado; (d) `set_ack`/`get_ack` round-trip por `(channel, name)` independente por nome e ausente = 0; (e) `oldest_id`/`last_id` em canal vazio = 0 (e não vazio = min/max). Prova: arquivo de teste criado, ANTES/DURANTE/DEPOIS com asserção positiva e negativa.
- [done] Step 2 — RED: `cargo test --test agent_chat_stream_db` falhou antes da implementação com 21 erros E0599 (`last_id`, `oldest_id`, `get_ack`, `set_ack` ausentes) e `error: could not compile`. Prova: log em `/tmp/opencode/task1-red.log`, capturado antes de `src/db/agent_chat.rs` ganhar os métodos.
- [done] Step 3 — implementado em `src/db/migration.rs`: `agent_chat_seq(channel PK, high_water)` e `agent_chat_cursors(channel, name, ack_id, updated_at)` (PK `(channel,name)`), backfill `SELECT channel, MAX(id) ... GROUP BY channel ON CONFLICT(channel) DO NOTHING`; em `src/db/agent_chat.rs`, `insert_message` incrementa `high_water` na transação existente e expõe `get_ack`/`set_ack`/`oldest_id`/`last_id`. Prova: diff revisado; `last_id` devolve o high-water (não MAX das linhas retidas), sequência é a única fonte do próximo id e a retenção não toca `agent_chat_seq`.
- [done] Step 4 — GREEN focado: `cargo test --test agent_chat_stream_db --test agent_chat_db --test agent_chat_retention` → 5+3+4 PASS, 0 FAIL, EXIT=0; suíte completa `cargo test` → 614 passed / 0 failed, EXIT=0 na segunda execução (a primeira foi inválida: build concorrente removeu o binário de `pipelines_config` durante a corrida). Prova: `/tmp/opencode/task1-green.log` e `/tmp/opencode/task1-full2.log`.
- [done] Step 5 — `git diff --check` EXIT=0, self-review do diff, commit `2be29c8` com os três paths do brief e a mensagem exata, relatório em `.superpowers/sdd/2026-12-10-agent-chat-stream-hub/task-1-report.md` com Status DONE_WITH_CONCERNS. Prova: `git show --stat`. Concern registrado: outro processo escreveu/commitou os mesmos arquivos nesta worktree em paralelo; sem merge/push/deploy/build de imagem.

### Lado A — Task 2: handshake proto2 — hello estendido, replay, synced (lane `nervature-stream-a`)

- [done] Step 1 — escrever `tests/agent_chat_stream_ws.rs` (connect): proto2 com `since=2` recebe hello com snapshot, replay `id>2` crescente e `synced` com o mesmo `last_id`; canal vazio (`oldest_id=0`, `truncated=false`, `synced` imediato); convenções `id`/`from` (hello `id=last_id,from=<nome>`; synced `id=last_id,from="server"`; pong `id=<last_id do canal>`); `?token=` com header válido → 401; cliente v1 no mesmo canal não recebe frame proto2. Prova: arquivo criado com 5 testes de connect.
- [done] Step 2 — testes de replay longo/truncado: 250 msgs com `since=0` chegam todas (sem teto de 200); `since` abaixo do retido com hub `max_msgs_per_channel: 5` → `hello.truncated=true` e `oldest_id` correto; ack gravado > `last_id` → truncado, sem `gap` em loop; `since > last_id` explícito → `error/gap` + close. Prova: 5 testes de replay/truncamento no mesmo arquivo (10 no total).
- [done] Step 3 — RED: `cargo test --test agent_chat_stream_ws` → FAILED, 1 passed / 9 failed, EXIT=101; hello v1 sem `proto`/`since`/`oldest_id`/`truncated` e ausência de `synced`/replay por frame. Prova: `/tmp/opencode/task2-red.log`.
- [done] Step 4 — implementado em `src/api_agent_chat.rs` (`proto`/`since` em `WsQuery`, `proto2_handshake` com snapshot + gap + truncamento, ramo proto2 no `get_ws`, live filtrado por posição da conexão, pong com `last_id` do canal) e `src/db/agent_chat.rs` (`replay_after` `id > after AND id <= up_to` ASC sem teto de 200). Truncation com sentinela (`oldest_id==0` com `last_id>0` e `since<last_id` → truncado) coberta por teste próprio. Prova: diff revisado; v1 mantém hello+array+pong idênticos.
- [done] Step 5 — GREEN: `cargo test --test agent_chat_stream_ws` → 10 passed / 0 failed, EXIT=0; v1 `agent_chat_transports`+`agent_chat_hub`+`nrv_chat_wait` → 5+5+7 PASS, EXIT=0; suíte completa `cargo test` → 624 passed / 0 failed em 63 blocos, EXIT=0. Prova: `/tmp/opencode/task2-green.log`, `task2-v1.log`, `task2-full.log`.
- [done] Step 6 — commit `feat(agent-chat): handshake proto2 com replay e synced` com os três paths do brief; relatório em `.superpowers/sdd/2026-12-10-agent-chat-stream-hub/task-2-report.md`. Prova: `git show --stat`.

- [done] Rodada 1 de fix (reviewer): truncamento derivado do próprio replay (`requested < last_id && (replay vazio || replay[0].id > requested+1)`) fecha a janela TOCTOU com `delete_excess`; `hello.since` passa a ser a posição efetiva (id anterior ao primeiro frame; `last_id` sem replay). Teste novo `proto2_retention_prune_during_handshake_is_declared_truncated` (atraso injetado só no canal `racesync` + poda no meio da janela) prova `truncated=true`, `since=6`, replay `[7,8]`. Achados 2/4/5 deferidos conforme o controller. Prova: 12/12 no arquivo proto2, v1 17/17, commit `b0a8c6d`.

### Lado A — Task 3: frames `ack`, `msg` com `to`, presence proto2 e conexão exclusiva (lane `nervature-stream-a`)

- [done] Step 1/2 — testes escritos no `tests/agent_chat_stream_ws.rs` (ack válido/regressivo/futuro e resume, `msg` com `to` inválido/não-string/válido, snapshot de presence sem o próprio, isolamento v1, `offline` rejeitado do cliente, ack ignorado em v1, duplicada que expulsa a anterior) e no `tests/agent_chat_hub.rs` (broadcast em ordem crescente de id sob publicação concorrente — follow-up do achado 2 da Task 2). Prova: 5 testes novos no disco.
- [done] Step 3 — RED antes da implementação: `cargo test --test agent_chat_hub --test agent_chat_stream_ws` → `EXIT=101`, E0432/E0061/E0308 (seam, assinatura de `publish` e frames ausentes). Log `/tmp/opencode/task3-red.log`. RED comportamental do follow-up, já com implementação sem serialização: `concurrent_publish_broadcasts_in_ascending_id_order` → ids `[2, 1]`. Log `/tmp/opencode/task3-race-red.log`.
- [done] Step 4 — `AgentChatHub::ack` centraliza a monotonicidade (`id <=` gravado ignorado, `id > last_id` → `invalid_ack` sem gravar); `publish` ganhou `to: Option<&str>` validado por `valid_token` antes da retenção/INSERT e persistido como `{"text","to"}`. Prova: testes de ack e `to` verdes.
- [done] Step 5 — registry proto2 no `HubInner` (`Proto2Peer { state, tx, token }`, `Control::Kick` em mpsc cap. 1), snapshot pós-`synced` sem o próprio, kick da duplicada, remoção por token; `publish` mantém commit→broadcast sob lock por canal. Prova: presence/duplicada/ordem verdes.
- [done] Step 6 — GREEN focado 16/16 (`agent_chat_stream_ws`) e 6/6 (`agent_chat_hub`); regressão v1 33/33 em 7 bins (`agent_chat_transports`, `agent_chat_hub`, `nrv_chat_wait`, `agent_chat_db`, `agent_chat_retention`, `agent_chat_regression`, `agent_chat_stream_db`); suíte completa `cargo test` → 631 passed / 0 failed, EXIT=0 (63 blocos). Logs `/tmp/opencode/task3-green3.log`, `/tmp/opencode/task3-v1.log`, `/tmp/opencode/task3-full.log`.
- [done] Step 7 — commit `0e485e7` com `src/api_agent_chat.rs`, `src/agent_chat.rs`, `tests/agent_chat_stream_ws.rs` e os dois bins de teste tocados pela assinatura (`agent_chat_hub`, `agent_chat_retention`); relatório em `.superpowers/sdd/2026-12-10-agent-chat-stream-hub/task-3-report.md`. Prova: `git show --stat` do commit; `git status` limpo exceto este TODO.

### Lado A — Task 4: catch-up pós-lag proto2 (lane `nervature-stream-a`)

- [done] Step 1/2 — testes no `tests/agent_chat_stream_ws.rs`: lag em live (rajada de 300 no `lagtest` com atraso injetado → catch-up do DB em ordem crescente, `synced` final, nenhum `limit_exceeded`); lag durante o replay inicial (rajada de 300 dentro da janela de 1500 ms do handshake `racesync`, publicada pelo escritor v1 → mesmo catch-up e `synced`); trecho podado pela retenção volta com `truncated=true` no `synced` final (hub de teste com `AgentChatConfig { max_msgs_per_channel: 5, .. }` poda 1..305 para 302..306). Atrasos injetados são estáticos do processo, então os dois testes de atraso de handshake dividem `HANDSHAKE_DELAY_LOCK` e os dois de lag dividem `LAG_DELAY_LOCK`.
- [done] Step 3 — RED medido antes de tocar `src/api_agent_chat.rs`: `cargo test --test agent_chat_stream_ws proto2_lagged` → `EXIT=101`, 0 passed / 3 failed; as três falhas são o frame `error/limit_exceeded` ("assinante atrasado"). Log `/tmp/opencode/task4-red.log`.
- [done] Step 4 — `Lagged` proto2: reler `(posição da conexão, last_id]` com `replay_after`, reemitir em ordem crescente e fechar com novo `synced`; repetir enquanto o high-water avançar; `truncated` derivado de `oldest_id` (`retention_gap`) e do primeiro id do replay (`replay_skips_gap`), regra única compartilhada com o handshake; v1 mantém `error/limit_exceeded`. Falha de DB na rodada vira `error/internal` sem `synced` falso.
- [done] Step 5 — GREEN: `cargo test --test agent_chat_stream_ws` → 19 passed / 0 failed; os 3 testes de lag rodaram 5× isolados (3/3 em todas); `cargo test --test agent_chat_transports` (lagtest v1) → 5 passed / 0 failed; suíte completa `cargo test` → 634 passed / 0 failed em 63 blocos, EXIT=0. Logs `/tmp/opencode/task4-green.log`, `task4-full2.log`, RED em `task4-red.log`.
- [done] Step 6 — commit `eb29f88` (`src/api_agent_chat.rs`, `tests/agent_chat_stream_ws.rs`) e commit `docs(todo)` com esta seção; relatório em `.superpowers/sdd/2026-12-10-agent-chat-stream-hub/task-4-report.md`. Sem merge/push/deploy.
- [done] Rodada 1 de fix (reviewer) — Important 1: catch-up em lotes de `CATCH_UP_BATCH_LIMIT` (64) com `replay_after_batch` (`LIMIT`), um lote por passo do `select!` e `synced` ao fim de cada lote; o live proto2 só entrega id contíguo (`sent+1`) e nunca avança `sent` sobre buraco (o DB cobre). Important 2: falha de releitura no catch-up marca `connection_truncated=true`, então o próximo `synced` declara a perda. Testes: `proto2_catch_up_is_batched_and_absorbs_publication_during_drain` (300 em um write + 100 durante o drenar → ≥5 lotes de ≤64, ids 6..405 em ordem, `synced` coerente) e `proto2_catch_up_db_failure_declares_loss_after_recovery` (`DROP`/`CREATE agent_chat_seq` → `error/internal` e `synced` final `truncated=true`). RED comportamental contra a implementação anterior: `esperava vários lotes de até 64: 2` e timeout sem reconciliação. GREEN: `agent_chat_stream_ws` 21/21 (3×), os 2 testes novos 5×, `agent_chat_transports` 5/5 e `agent_chat_stream_db` 5/5; commit `0739e24`.

### Lado A — Task 5: CLI `chat stream` e `send --to` (lane `nervature-stream-a`)

- [done] Step 1/2 — escritos `tests/nrv_chat_stream.rs` (hub real sob demanda: router da lib + SQLite temporário em porta efêmera; stream hello/replay/synced/msg como NDJSON; `--ack` grava cursor e nova conexão sem `--since` retoma; `send --to w1` persiste `payload.to`; `gap` → exit 4; close limpo → exit 0; `invalid_ack` → exit 4; canal inválido → 3; linha de ack inválida → 1; unit dos frames `msg`/`ack` e do parser). RED: `cargo test --test nrv_chat_stream` → `EXIT=101`, E0432 (`ack_frame`/`message_frame`/`parse_ack_line` ausentes), log `/tmp/opencode/task5-red.log`.
- [done] Step 3 — `src/bin/nervature-cli.rs`: `ChatCommand::Stream { channel, name, since, ack }` e `Send --to`; conexão `proto=2[&since=]` via `connect_chat_proto2`, HTTP 400/401 do hub → exit 3; handshake com teto de 5 s e frame não-objeto → exit 1 (hub v1 não pendura); loop imprime o texto cru de cada frame (envelope de 6 chaves com `ts`, nunca `format_json`); thread stdin→WS só com `--ack`, EOF do stdin vira close limpo (drena até close, teto de 5 s) e `gap`/`invalid_ack` → 4. `src/nrv_chat.rs`: `message_frame(text,to)` (com `message_input` delegando), `ack_frame(id)` e `parse_ack_line(line)`.
- [done] Step 4 — GREEN: `nrv_chat_stream` 10/10 em 3 execuções, `nrv_chat_wait` 4/4, `nrv_chat_contract` 6/6, `nrv_chat_e2e` 7/7; suíte completa `cargo test` → **646 passed / 0 failed** em 64 blocos, EXIT=0. `rustfmt --check` OK nos três arquivos tocados; logs `/tmp/opencode/task5-green-run{1,2,3}.log`, `task5-focused2.log`, `task5-full.log`.
- [done] Step 5 — commit `0ea7577` `feat(cli): add chat stream proto2 and send --to` com `src/bin/nervature-cli.rs`, `src/nrv_chat.rs`, `tests/nrv_chat_stream.rs`; relatório em `.superpowers/sdd/2026-12-10-agent-chat-stream-hub/task-5-report.md`. Sem merge/push/deploy.

### Lado A — Task 6: fixtures douradas e gate final (lane `nervature-stream-a`)

- [done] Step 1 — `docs/superpowers/specs/agent-chat-stream-fixtures.json` com as cinco sequências pedidas (connect limpo + variante de canal vazio, resume por ack, truncated + fronteira, gap, duplicate), o derivado do ack adiantado sem since (`ack_beyond_last_id`) e o cenário `presence`; 57 frames server→client, cada um com o envelope exato de seis chaves (`id, channel, from, ts, type, payload`) e as convenções `id`/`from` da spec. Os dois frames semente da spec (`synced` id 42 e `presence` id 43) aparecem literalmente no cenário `presence`. Conferência por script contra as asserções das Tasks 2–4 terminou `RESULT fixtures=PASS checks_failed=0 server_frames=57`, EXIT=0; nenhuma divergência encontrada e nenhum teste alterado (fixture corrigida, nunca o teste verde). Prova: `/tmp/opencode/task6-verify-fixtures.py`.
- [done] Step 2 — gate medido: `PATH=/home/ravi/.cargo/bin:$PATH CARGO_TARGET_DIR=/home/ravi/projects/.worktrees/nervature-stream-a/target cargo test --no-fail-fast` → EXIT=0, 64 blocos, **646 passed / 0 failed** (log `/tmp/opencode/task6-full.log`). `cargo fmt --check` global → EXIT=1 por diffs pré-existentes fora dos arquivos desta task (7.126 linhas; nenhum path tocado pela Task 6 é Rust, então o gate de fmt dos arquivos tocados é vazio). `git diff --check` → EXIT=0.
- [done] Step 3 — commit `docs(agent-chat): fixtures proto2 e TODO atualizado` com os dois paths explícitos; relatório em `.superpowers/sdd/2026-12-10-agent-chat-stream-hub/task-6-report.md`. Sem merge/push/deploy/build de imagem.

### Pendências da revisão final do branch (minors deferidos no ledger — não corrigidos aqui)

Triagem obrigatória antes de fechar o branch; cada item cita o local registrado no ledger. Achados 2 (ordem de broadcast) e 5 (isolamento de presence vácuo) da Task 2 foram resolvidos na Task 3 e não entram como pendência.

- Task 1: asserção `oldest_id=0` no estado durante-esvaziado ausente no teste; backfill `DO NOTHING` não pinado com `high_water > MAX(id)`; upsert+SELECT onde `INSERT...RETURNING` basta; escritor concorrente na worktree (11:24–11:25) durante a Task 1 — lane do outro agente deveria ser só `nrv-orch-stream-b`, manter um escritor por worktree.
- Task 2: `Query<WsQuery>` antes de `WsAuth` — `?token=&proto=abc` devolve 400 em vez de 401 (`src/api_agent_chat.rs:115,266-267`); teste da janela TOCTOU não pina `hello.oldest_id==1` (`tests/agent_chat_stream_ws.rs:458-461`); seam `set_proto2_handshake_delay_for_tests`/canal `racesync` vivem em produção (`src/api_agent_chat.rs:120-128,174-179`).
- Task 3: `try_send` cap.1 em presence pode dropar frame (`src/agent_chat.rs:491`); timeout de 500 ms do Kick pode falhar em silêncio (`:367-369`); `publish_locks` sem poda (`:147,228-232`); ack get-then-set não atômico (`:450-464`); `"to": null` tratado como tipo errado (`src/api_agent_chat.rs:438-449`); cobertura de `idle`/ack igual watermark/valor de `presence.id`; `to` em cliente v1 é a única mudança observável; `max_connections_per_channel=1` impede expulsão na reconexão (`src/api_agent_chat.rs:280`).
- Task 4: teste de replay inicial depende de 300 round-trips em 1500 ms; `error/internal` pós-lote válido; `sent=message.id` antes do `sink.send` no live (`src/api_agent_chat.rs:551`); reset de atraso estático fora de `panic`; locks de atraso só no binário de teste; convergência sob publicação sustentada acima de 64/passo não medida nem com kick explícito durante o drenar.
- Task 5: `--json` no-op ausente no help; teto de 5 s do handshake classifica silêncio como exit 1; close limpo antes do `hello` devolve 0 sem frame; `println!` em pipe fechado → 101; drain pós-close tem timeout por frame (comentário diz total); testes com sleeps fixos e binário `timeout`; cliente não exige `payload.proto==2` no `hello` (teste cobre, implementação não).

## Regras das frentes

- WS-only no chat de agentes: sem MCP, HTTP/SSE, `correlation_id` ou ack manual no caminho `wait` (proto2 com ack é exceção definida na spec de 2026-12-10). `nrv chat join >> arquivo` é convenção do harness, não da CLI; `wait` é o caminho nativo do agente; `live` fica para humano com TTY.
- mDNS: falha de runtime é aviso, nunca queda do hub; config inválida aborta com 3.
- CI: nenhuma mudança em `src/`; nenhum workflow de release renomeado.
- Prometheus: `/metrics` JSON inalterado; sem novas dependências, OTel ou mudança de DB.
- Worktrees temporárias removidas ao final; `cargo clean` quando a frente termina. **Nenhum push** salvo autorização explícita.

## Verificação final na `main` (`f3803b6`)

- Suíte completa: **574 passed / 0 failed** em três execuções consecutivas. Uma execução intermediária deu 500/74 por contenção de disco com um `cargo test` órfão da lane Prometheus; o processo foi encerrado, a lane limpa e a medição repetida.
- Gate de CI: 0; gate de mDNS: default 5/0 e feature 8/0.
- Worktrees das quatro frentes removidas; `feat/nrv-chat-wait`, `feat/mdns`, `feat/ci-local-rename` e `feat/prometheus-metrics` excluídas. Sem push.

## Deploy Prometheus (autorizado)

- Host 8097: binário novo instalado com os 18 argumentos preservados e backup `nervature-bin.bak`; `/health` 200, `/metrics/prometheus` 200, `nrv chat ping` 0 ms, mesh sync ok.
- Imagem `nervature:local` rebuildada; `hub` e `anime2-hub` recriados um de cada vez com `--no-deps --force-recreate`, ambos `healthy` e com `/metrics/prometheus` 200.
- Verificado nos três: `/health` 200 e `/metrics/prometheus` 200; `nrv chat ping` 0 ms no host; mesh sync `ok=true peers=1 namespaces=2` após o recreate.
- Rollback disponível: `nervature-bin.bak` no host e imagem anterior identificada por digest no log do build. Sem push.

## Ruling final (review do hub-as-backend)

- Ruling — o check de `phases_ms.executor` no E2E deriva `expected` da mesma soma que compara; ele é fraco, mas a prova real é a contagem de exatamente um `nervature.executor.task` no DB e em `/spans` via `/run`. Aceitar o minor: o custo se errado é um check de fase redundante, não um trace duplicado.
- Ruling — teste com nome antigo `..._executor_child_...` e checkbox de plano não atualizado são cosméticos; não bloqueiam o merge local.

## Lane `nervature-mdns-hub` — Task 1: bloco `mdns` na config versionada

Fonte: `.superpowers/sdd/2026-12-11-mdns-hub-managed/task-1-brief.md`. Sem merge/push/deploy/build de imagem.

- [x] Step 1 — RED escrito em `tests/repo_config_mdns.rs` (config antiga válida; bloco enabled propaga; nomes/domínio/IP/refresh inválidos recusados).
- [x] Step 2 — RED medido: `cargo test --test repo_config_mdns` → EXIT=101, 26 erros de compilação (`no field mdns`, import `MdnsConfig` ausente).
- [x] Step 3 — implementado: `MdnsConfig` + `mdns_name_valid` em `src/routes.rs`, `EventsConfig.mdns`, campo/`to_events_config`/`validate` em `src/repo_config.rs`, literais de `EventsConfig` em mesh/api_mesh/mesh_sync/ephemeral.
- [x] Step 4 — GREEN medido: `repo_config_mdns` 15/0, `repo_config` 4/0, `lib` 148/0; `rustfmt --check` limpo nos paths tocados.
- [x] Step 5 — suíte completa `cargo test` → EXIT=0, 672/0 em 67 binários; commit `900c0f3`; report em `.superpowers/sdd/2026-12-11-mdns-hub-managed/task-1-report.md`.

## Lane `nervature-mdns-hub` — Task 2: backend de registros A e watchdog

Fonte: `.superpowers/sdd/2026-12-11-mdns-hub-managed/task-2-brief.md`. Só `src/mdns.rs` e `tests/mdns_address.rs`; sem merge/push/deploy.

- [x] Step 1 — RED escrito em `tests/mdns_address.rs` (um A record por nome; watchdog republica publisher morto; withdraw encerra todos; `address_of` devolve o IP; backend sem suporte falha fechado).
- [x] Step 2 — RED medido: `cargo test --test mdns_address` → EXIT=101, 15 erros de compilação (E0599 métodos ausentes, E0407 métodos fora do trait).
- [x] Step 3 — implementado em `src/mdns.rs`: default fail-closed no trait, `AddressBackend` com `avahi-publish -a -R` e mapa de `Child`, watchdog `tokio::spawn` + `interval(refresh_secs)` + `try_wait`, trim de `domain`/`address` no consumo, withdraw/drop param o watchdog e matam todos.
- [x] Step 4 — GREEN medido: `mdns_address` 5/0, `mdns_lifecycle` 5/0, `agent_chat_hub` 6/0, unit `missing_avahi_publish...` 1/0; suíte completa `cargo test` → 678/0 em 68 binários; rustfmt limpo.
- [x] Step 5 — commit `b226c13` (`feat(mdns): publish A records with watchdog`) e report em `.superpowers/sdd/2026-12-11-mdns-hub-managed/task-2-report.md`.

## Lane `nervature-mdns-hub` — Task 3: boot, API e imagem

Fonte: `.superpowers/sdd/2026-12-11-mdns-hub-managed/task-3-brief.md`. Só `src/main.rs`, `src/api.rs`, `Dockerfile`, `src/routes.rs` (doc + minors 4/5), `src/mdns.rs` (minors 1/2) e `media-stack/scripts/events.json`; sem merge/push/deploy/build de imagem.

- [x] Step 1 — RED em `tests/mdns_address_api.rs`: hub com bloco `mdns` publica cada A record (stub de `avahi-publish` no PATH), `GET /mdns/address?name=plex` com `x-mesh-token` devolve `{name,fqdn,address,domain}`; sem token → 401; nome ausente → 404 `not_found`; token na query → 401; bloco vence flags legadas (com warn) e flags legadas sem bloco continuam exit 3.
- [x] Step 2 — RED medido: `cargo test --test mdns_address_api` → 2 FAIL (registro A nunca publicado; hub com bloco + `--mdns-backend bogus` saía 3 sem servir) e 1 PASS (flag legada sem bloco continua exit 3).
- [x] Step 3 — implementado: `AppState.mdns`/`mdns_config`, boot lê `--config` antes do mDNS, gating em `enabled`, rota em `api.rs`, `avahi-tools`+`iproute2` na imagem, bloco `mdns` nos 16 nomes em `media-stack/scripts/events.json`, minors 1/2/4/5.
- [x] Step 4 — GREEN medido: `mdns_address_api` 3/0, `mdns_address` 5/0, `mdns_lifecycle` 5/0, `mdns_cli` 6/0, `repo_config_mdns` 15/0, `minors_tests` 3/0; render headless mantém `mdns` (16 nomes, domínio, IP, refresh).
- [x] Step 5 — suíte completa `cargo test --no-fail-fast` 684/0 em 69 binários (2×); commit `feat(hub): serve managed mdns addresses`; report e auto-revisão em `.superpowers/sdd/2026-12-11-mdns-hub-managed/task-3-report.md`.

## Lane `nervature-mdns-hub` — Task 4: CLI `nrv mdns address`

Fonte: `.superpowers/sdd/2026-12-11-mdns-hub-managed/task-4-brief.md`. Só `src/bin/nervature-cli.rs` e `tests/nrv_mdns_address.rs`; sem merge/push/deploy; `src/main.rs`, `src/api.rs`, `src/mdns.rs`, config schema, Dockerfile e chat/wait intactos.

- [x] Step 1 — RED em `tests/nrv_mdns_address.rs`: hub falso TCP grava path/header; texto `<fqdn> <address>`; `--json` compacto e determinístico; sem token → 3 sem chamar o hub; 404 → 4; JSON inválido → 1; resposta sem `fqdn`/`address` → 1; `--token` sem env; nome codificado na query.
- [x] Step 2 — RED medido: `cargo test --test nrv_mdns_address` → EXIT=101, 0/8 (subcomando `mdns` ausente, clap exit 2).
- [x] Step 3 — implementado: `Command::Mdns`/`MdnsCommand::Address`, `mdns_address_path` (token nunca na query), `mdns_address_line` (contrato estrito), `require_token` (vazio = ausente → 3), saída via `request_json` + `print_json` compacto.
- [x] Step 4 — GREEN medido: `nrv_mdns_address` 8/0; `--bin nervature-cli` 28/0, `nrv_chat_contract` 4/0, `cli_integration` 4/0; `rustfmt --check` limpo nos dois paths.
- [x] Step 5 — suíte completa `cargo test --no-fail-fast` → EXIT=0, 698/0 em 70 binários; commit `feat(cli): add nrv mdns address`; report/auto-revisão em `.superpowers/sdd/2026-12-11-mdns-hub-managed/task-4-report.md`.

## Lane `nervature-mdns-hub` — Task 5: gate final e runbook de deploy

Fonte: `.superpowers/sdd/2026-12-11-mdns-hub-managed/task-5-brief.md`. Sem merge/push/deploy/build de imagem; a execução do runbook fica bloqueada até o re-review do controller liberar.

- [x] Step 0 — Fix 1 (repo `media-stack`): `scripts/events.json` commitado sozinho com o bloco `mdns` (16 nomes, `ravipc-cachy.local`, `192.168.1.12`, refresh 15) em `ddd413f`; WIP alheio `executor/scripts/pipeline-build.sh` e `executor/scripts/pipeline-sync-stack.sh` ficou fora do commit (`git status` mostra os dois ainda modificados, não staged).
- [x] Step 0 — Fix 2 (minor 2 com dente): seam `terminate_child_with` + `ProcessBackend::signal_only_with` em `src/mdns.rs`; `reaped_child_is_not_signaled` agora falha se o TERM for enviado a pid colhido. RED medido removendo as duas guardas: `cargo test --lib --features mdns-avahi mdns::minors_tests` → EXIT=101, 3/2 (`filho já colhido não pode receber TERM: [12818]` e `signal_only não pode mandar TERM a pid colhido: [12816]`, o vivo segue 1 TERM). GREEN com as guardas: 5/0 (EXIT=0); sem feature: 3/0.
- [x] Step 1 — suíte completa `CARGO_TARGET_DIR` em `/home` (`.../nervature-mdns-hub/target`) `cargo test --no-fail-fast` → EXIT=0, **698/0 em 70 binários**; `git diff --check` EXIT=0; `rustfmt --edition 2021 --check src/mdns.rs` EXIT=0 (baseline `HEAD` também limpo).
- [x] Step 2 — `docs/superpowers/specs/mdns-hub-managed-rollout.md`: build `nervature:local` da worktree, mount do socket D-Bus no `anime2-hub`, instalação cirúrgica do bloco `mdns` no `events.json` com prova de topologia inalterada, stop/rm `mdns`/`dt-ab-mdns`, recreate só do hub, validação `avahi-resolve -4 -n` + API + `nrv ... mdns address` + watchdog, rollback pinado por digest e nota de troca de IP (withdraw+announce via recreate).
- [x] Step 3 — provas por task no gate: T1 `repo_config_mdns` 15/0; T2 `mdns_address` 5/0 + `mdns_lifecycle` 5/0; T3 `mdns_address_api` 3/0; T4 `nrv_mdns_address` 8/0; T5 suíte 698/0. Ruling de precedência (bloco > flags) e IP do config seguem cobertos pelos testes de T3.
- [x] Step 4 — commits com paths explícitos: `7a472b6` (`src/mdns.rs`) e `docs(mdns): record rollout runbook` (`TODO.md`, `docs/superpowers/specs/mdns-hub-managed-rollout.md`); report em `.superpowers/sdd/2026-12-11-mdns-hub-managed/task-5-report.md` (ignorado por `.superpowers/sdd/.gitignore`, como os reports anteriores); sem merge/push/deploy.
- [ ] **Deploy — `pending`**: autorização do operador registrada, execução do runbook bloqueada até o controller concluir o re-review e liberar. Não há build/recreate/deploy nesta task.
---

# Frente F2 — rollout A + rollback anime2 (run gw-anime2, executor-2, lane `nervature-gw-f2`)

GW-F2. [in progress] Compose de rollout A, route-init multi-rota e rollback adaptado, provados so em topologia sintetica `gw-f2-*`.
   - BAN-LIST: `gateway/hub-proxy.py`, `gateway/nftables.conf`, `gateway/docker-compose.yml`, `gateway/run.sh` (F1), `/opt/stacks`, containers/rede anime2, plex, 8097, push, merge.
   - [done] Step 1: inventario read-only dos alvos reais via `docker inspect`/`ps` no `gateway/rollout/README.md`, com health verificado e marco confirmar-com-operador em nginx/transmission.
   - [done] Step 2: `gateway/rollout/targets.anime2.json` + `gateway/rollout/env.example` como fonte unica dos alvos; `python3 -m json.tool` EXIT=0.
   - [done] Step 3: overlay `gateway/rollout/docker-compose.hub.yml` com `gateway` no netns do hub e 4 `route-init-<alvo>` com `network_mode: service:<alvo>`; `docker compose config` EXIT=0 no fixture.
   - [done] Step 4: `gateway/route-init.sh` aceita `ROUTES <vip>=<hub_ip>` multi-par, deriva de `GATEWAY_TARGETS`+`TARGET_HOST`, preserva `VIP/HUB_IP/ROUTE_ENABLE` e rejeita par malformado/nao-IPv4.
   - [done] Step 5: `gateway/rollout/rollout.sh` funde compose real + overlay, grava backup timestampado + marker, aplica `--only`/`--all` com gate de health via VIP e `--dry-run`; so `up --no-deps`.
   - [done] Step 6: `gateway/rollback.sh` verifica marker+backup (ausente/vazio/ilegivel) antes de mutar, remove rotas `/32`, tabela nft, gateway/route-init, sanitiza compose, valida health + URL direta e confere residuos.
   - [done] Step 7: `tests/rollback_anime2.sh` + `tests/fixtures/rollout/` com 4 alvos em `gw-f2-rollout`/`gw-f2-net`.
   - [done] Step 8: prova medida final (repo proxy) `RESULT PASS=47 FAIL=0` EXIT=0 em duas execucoes (`gw-f2-test-run7.log`, `gw-f2-test-run8.log`); cross-lane com o snapshot do proxy da F1 (sha256 8741ae0b...) `RESULT PASS=45 FAIL=0` e 4/4 VIPs com health via VIP (`gw-f2-test-f1probe5.log`).
   - [done] Step 9: reviewer read-only citou 2 FAIL (residuo de ip rule/tabela 100/nft no netns do hub, sem gate no teste; ordem marker×compose) + 1 menor (`is_ipv4` aceitava octeto vazio). Corrigidos em `e8bf9cd`/`0d5a522`; a re-review apontou que medicao quebrada (docker/helper, rc=2) ainda virava "sem residuo" em um call site e nas sentinelas do teste. Corrigido em `b903e10` + commit de fechamento: `probe_route` tri-state aplicado em todos os call sites, marcadores `*_FAIL` no netns do hub, sentinelas obrigatorias e regressao pinada com `RB_PROBE_IMAGE=scratch` (medicao falha -> ROLLBACK_FAIL sem desmontar). Checagem final read-only PASS nos 5 itens sem bloqueios; as 2 ressalvas nao bloqueantes foram aplicadas (label do caso rc=2 e logs finais do Step 8).
   - [done] Step 10: commits `e8bf9cd` (frente), `0d5a522` (docs), `b903e10` (fail-closed da medicao) e `2bb4ebe` (regressao rc=2 pinada) com paths explicitos; hashes reportados ao manager.

GW-F5. [in progress] F5 do operador: M2 (gate `confirmed` em `--only`/`--all`), M3 (`MESH_TOKEN`/`GATEWAY_INGEST_URL` resolvidos e provados na lane), M5 (numeros reais + ressalvas M1/M4), re-teste e commit final. Sem rollout real, sem push, sem merge.
   - BAN-LIST: `gateway/hub-proxy.py` (F1), `/opt/stacks`, containers/rede anime2, POST no ingest real (`172.23.0.2:8095`), plex, 8097, push, merge, arquivos de executor-1.
   - [done] Step 1: RED escrito em `tests/rollback_anime2.sh` (6 asserts M2 + 6 asserts M3) e medido contra o `rollout.sh` de `07edb07`: `RESULT PASS=49 FAIL=9`, com FAIL exclusivamente nos 12 pontos novos (log `gw-f2-m2m3-red.log`).
   - [done] Step 2: M2 implementado no bloco python do `rollout.sh`: `--only`/`--all` filtram a selecao e `confirmed is not True` aborta com `alvo nao confirmado: <nomes>` antes de qualquer docker. Prova offline: `--only nginx` e `--all` -> `ROLLOUT_FAIL targets invalido` nomeando nginx (e transmission no `--all`); `--only translator` segue `ROLLOUT_OK dry-run`.
   - [done] Step 3: M3 implementado: `MESH_TOKEN` do ambiente ou `MESH_TOKEN_FILE` (default `/home/ravi/.config/event-hub/mesh-token`), fail-closed sem token, `GATEWAY_INGEST_URL` default `http://172.23.0.2:8095/trace/spans/ingest`, log so de `token_sha256`, e o compose renderizado volta ao placeholder `${MESH_TOKEN:-}` com aborto se o valor aparecer.
   - [done] Step 4: GREEN medido com o proxy do repo: `RESULT PASS=58 FAIL=0` EXIT=0 em duas execucoes limpas (`gw-f2-green2.log`, `gw-f2-green3.log`); cross-lane com o proxy da F1 `RESULT PASS=56 FAIL=0` EXIT=0 (`gw-f2-green-f1.log`) e INGEST_URL da lane no sink local, sem POST no ingest real.
   - [done] Step 5: M5 aplicado: `gateway/rollout/README.md` com gate de `confirmed`, secao de token/ingest, cobertura M2/M3, numeros medidos (58/0 e 56/0) e ressalvas M1/M4; `env.example` documenta `MESH_TOKEN`/`MESH_TOKEN_FILE`.
   - [done] Step 6: commit `c29285e` com paths explicitos (`TODO.md`, `gateway/rollout/{README.md,env.example,rollout.sh}`, `tests/rollback_anime2.sh`); suíte no HEAD `RESULT PASS=58 FAIL=0` EXIT=0; `git status` limpo, zero container/rede `gw-*`. Hash e resultado reportados ao manager; fechamento aguarda confirmacao dele.
   - [done] Step 7 (M8/M7 reportados pelo executor-1): sanitizador passou a garantir so o bloco `gateway` (ocorrencia alheia preservada, ex.: token pre-existente do hub/NERVATURE_TOKEN); fixture ganhou `legacy-token` com o token literal para pinar o caso. `README` agora lista os 8 `--base` absolutos da cadeia real e usa hub 200 como URL direta.
   - [done] Step 8: GREEN do M8: `RESULT PASS=59 FAIL=0` EXIT=0 em duas execucoes limpas (`gw-f2-m8-green2.log`, `gw-f2-m8-green3.log`) e cross-lane F1 `RESULT PASS=57 FAIL=0` (`gw-f2-m8-f1.log`); dry-run real com os 8 bases e `--only translator` `ROLLOUT_OK` RC=0 e zero artefato em `/opt/stacks/anime2` (`gw-f2-real-dryrun.log`).
   - [pending] Step 6: commit com paths explicitos, `git status` limpo, zero container/rede `gw-*`, worktree parado para o F3; reportar hash ao manager. — superseded: cumprido no `c29285e` (ver Step 6 acima).

GW-F8. [done] F8/M9: compose gerado pelo rollout (e o backup com o mesmo conteudo) preservam tokens literais de servicos pre-existentes e eram instalados 0644; nascer 0600 sem tocar no compose original e sem o rollback mexer no modo do compose restaurado. Sem rollout real, sem backup, sem push/merge, `/opt/stacks` intocado.
   - BAN-LIST: `gateway/hub-proxy.py` (F1), `/opt/stacks`, containers/rede anime2, backup real, push, merge, arquivos de executor-1.
   - [done] Step 1: RED escrito em `tests/rollback_anime2.sh` (5 asserts M9: compose gerado 600, sem bits de grupo/outros, valido no `compose config`, backup 600, original intocado; + modo preservado no DEPOIS); medido contra `d14c3ac`: `RESULT PASS=65 FAIL=3`, FAILs so nos modos 644 (`gw-f2-m9-red.log`).
   - [done] Step 2: `rollout.sh` grava compose e backup com `install -m 0600` + `chmod 0600`; `rollback.sh` fixa o modo do compose restaurado (o de antes do restore, senao 0600).
   - [done] Step 3: GREEN `RESULT PASS=68 FAIL=0` EXIT=0 em duas execucoes limpas (`gw-f2-m9-green1.log`, `gw-f2-m9-green2.log`) e cross-lane F1 `RESULT PASS=66 FAIL=0` EXIT=0 (`gw-f2-m9-f1.log`).
   - [done] Step 4: M9 nas ressalvas/README do rollout; status.md do run atualizado.
   - [done] Step 5: commit da frente (`fix(gateway): write rollout compose and backup with mode 0600`) com paths explicitos; suíte no HEAD `RESULT PASS=68 FAIL=0` EXIT=0; `git status` limpo, zero container/rede `gw-*`.

GW-F9. [in progress] Rollout real autorizado pelo operador: aplicar no anime2 um alvo por vez (translator -> transmission -> nginx -> anime-tracker), com gates medidos e rollback imediato no primeiro gatilho. Sem push, sem merge, sem plex, sem host 8097.
   - BAN-LIST: `gateway/hub-proxy.py`/`nftables.conf` do worktree (fonte e a F1), arquivos de executor-1, plex, 8097, push, merge, recriar servico que nao seja gateway/route-init.
   - [done] Step 1: staging do codigo em `/tmp/opencode/gw-anime2-src` com F1 `hub-proxy.py` 8741ae0b + `nftables.conf` 089a7336, F2 `route-init.sh` 4df2a07b; `py_compile` e `sh -n` OK.
   - [done] Step 2: `targets.anime2.json` com nginx/transmission `confirmed=true` e transmission health `/` aceitando 200/301; README alinhado; commit local `96a029c`, `git status` limpo.
   - [done] Step 3: pre-flight em `/tmp/opencode/gw-f9-preflight.log`: compose hub sha `e23d71cd...` modo 644, `.env` sha `13b6105f...` modo 644, ids dos 5 servicos anotados, zero container/rede `gw-*`, netns do hub sem rota 10.99/tabela 100/sem `hub_gateway` (so `table ip nat` do DNS docker, pre-existente).
   - [done] Step 4: dry-run real com os 8 bases e `--only translator` `ROLLOUT_OK` RC=0, zero artefato (`/tmp/opencode/gw-f9-dryrun.log`).
   - [done] Step 5: apply `--only translator` RC=0 `validated=1`; backup `docker-compose.gateway.yml.rollback-20261210T144421Z.bak` sha `20d2a6e8...` modo 600; compose sha `369a93bb...` modo 600; marker `applied_at 14:44:21Z`; codigo copiado com os hashes pinados do Step 1 (`/tmp/opencode/gw-f9-apply-translator.log`).
   - [done] Step 6: gates translator medidos em `/tmp/opencode/gw-f9-gates-translator.log`: health VIP 200 e direto 200; span real `5db9888a...` com `nervature-hub-gateway` (original_dst/gateway.vip/gateway.backend); GET /trace sem token 401 e com token 200; ingest sintetico 202 accepted=1 e token errado 401; hub->alvo direto 200; rota `/32` so no translator; ids inalterados. p99 VIP 0.833ms vs baseline direta 0.620ms (direto agora 0.576ms) — aguardando ruling do manager sobre o criterio antes do proximo alvo.
   - [in progress] Step 7: transmission aplicado RC=0 validated=1; gates verdes (span `ff25e739...`, sintetico 202/401, direto 200, regressao translator verde); p99 por caminho: `/transmission/web/` +0.328/+0.142, `/` com redirect +0.634/+0.987, `/` sem redirect (301, 1 hop) +0.384. Ruling: vale por request; seguido.
   - [done] Step 7b: nginx aplicado RC=0 validated=1 (health `/` 200) apos corrigir o readiness (Step 10); span `065d5e76...` com `original_dst=10.99.0.100:80`, `gateway.vip=10.99.0.100`, `gateway.backend=172.23.0.3:80`; sintetico 202/401; direto 200; p99 HEAD 200 amostras +(-0.610)/+0.385 (GET com pagina cheia e ruidoso: +22.955/-2.364, corpo da SPA); regressao translator (VIP 200, span `d3b24b2d...`, p99 +0.328) e transmission (VIP 200, span `7b5c64ce...`, p99 +0.406); rota `/32` so nos tres netns aplicados; tracker sem rota.
   - [pending] Step 8: status.md e canal com cada numero medido; veredito final.
   - [done] Step 9: `gateway/rollout/README.md` com marker so do ultimo `applied_at`, janela livre entre alvos (p99 inflado a 1.135ms por medicao concorrente), regra p99 direto+0.5ms por request com a ressalva do redirect e rollback global hoje / F9 por alvo.
   - [done] Step 10: bug do readiness no apply do nginx real: `logs | grep -q` sob pipefail morria com SIGPIPE (141) quando o log do gateway passava de ~64KB; o gateway estava READY e o rollout abortava em 90s. Fix: log em arquivo + grep no arquivo; regressao em `tests/rollback_anime2.sh` (flood de 1200 requests, reapply). RED `PASS=70 FAIL=2` (1 assert novo + evento externo do tracker) e GREEN `PASS=72 FAIL=0` EXIT=0 duas vezes.

## GW-F9 — rollback por alvo (`rollback.sh --only`)

Base: `96a029c` + cherry-pick local de `e56879d` (F1), sem push/merge.

- [x] F9-1 `done` — worktree `nervature-gw-f4`, branch `feat/gw-f9-rollback-only`; baseline da suite medido em `96a029c`: `RESULT PASS=68 FAIL=0` EXIT=0 (`/tmp/opencode/gw-f9-baseline.log`).
- [x] F9-2 `done` — parameterizar lane da suite (`GW_LANE_PROJECT/NETWORK/PREFIX`) sem mudar os defaults `gw-f2-*`; fixture usa `${NAME_PREFIX:-gw-f2-}`.
- [x] F9-3 `done` — integracao local do proxy generalizado (`e56879d`) no branch da F9 (a base `96a029c` ainda tem o proxy legado, sha `9f78e7d2`, 0 ocorrencias de `GATEWAY_TARGETS`); resolver conflito de `TODO.md`.
- [x] F9-4 `done` — escrever a fase F9 da suite antes do fix (`RUN_TARGET_ROLLBACK=1`): ANTES 2 alvos verdes; DURANTE `--only translator` com nginx intacto; idempotencia; negativos (alvo desconhecido, marker ausente, medicao falhando, ultimo alvo); DEPOIS global limpo. Prova: RED `PASS=84 FAIL=17`, FAILs so nos asserts novos (`gw-f9-red2.log`).
- [x] F9-5 `done` — implementar `rollback.sh --only NOME`: rota do alvo, route-init, entrada em `GATEWAY_TARGETS`, marker com alvos restantes, restart do gateway so quando o conjunto muda, netns do hub por VIP, fail-closed e medicao tri-state; sem `--only` o comportamento global nao muda.
- [x] F9-6 `done` — GREEN duas vezes: `RESULT PASS=101 FAIL=0` EXIT=0 (`gw-f9-green2.log`, `gw-f9-green3.log`); regressao com proxy legado `68/0` (`gw-f9-legacy.log`) e generalizado sem F9 `66/0` (`gw-f9-gen-nof9.log`).
- [x] F9-7 `done` — docs (`gateway/rollout/README.md`) e reporte ao manager (commit, arquivos, numeros, RED/GREEN).

### GW-F9 — resultado medido (2026-12-10)

- `rollback.sh --only <alvo>`: rota /32 do alvo, route-init, entrada no `GATEWAY_TARGETS` do compose gerado, marker reduzido e gateway recriado para o conjunto restante; `--only` sem alvo aplicado = `skip=not-applied`; ultimo alvo = recusa (rollback global); marker ausente = `skip=no-marker`; medicao tri-state falhando aborta antes de mutar.
- Review do executor-2 (REPROVADO com 1 blocker + 2 menores) corrigida no commit `f9fix`: "ultimo alvo" passa a ser decidido pela rota /32 medida (nao pelo marker, que lista declarados), alvo declarado sem rota vira `skip=not-applied` sem mutar nada, e rerun sem `ROLLBACK_TARGETS_FILE` nao vira alvo desconhecido. RED `99/6` contra `5b1b0a1`; GREEN `105/0`; regressao legado `68/0` e generalizado sem F9 `66/0`.
- Lane da suite configuravel (`GW_LANE_PROJECT/NETWORK/PREFIX/SUBNETS`), defaults `gw-f2-*` preservados; fixture usa `${NAME_PREFIX:-gw-f2-}`.
- Numeros: GREEN `101/0` duas vezes; RED `84/17` (so asserts F9); regressao proxy legado `68/0`; generalizado sem F9 `66/0`. Zero container/rede `gw-*` residual; nenhum apply em anime2.

### GW-F9 — follow-up SIGPIPE no restart (review do executor-2, e1e1c6d)

- [x] F9-8 `done` — `dcs logs | grep -q` sob pipefail morre com 141 quando o log do gateway passa de ~64KB; o restart do `--only` nunca via READY. Fix em `gateway/rollback.sh`: log em `mktemp` e `grep` no arquivo. Regressao na suite: (a) flood real de 1200 requests sem traceparent, com retry ate o log passar de 64KB (medido 267442 bytes); (b) shim de `docker` que devolve log de 416065 bytes com READY no inicio no restart do `--only` — necessario porque o `--only` recria o gateway e o log novo nasce pequeno, entao o flood real nao alcanca a primeira leitura; o shim reproduz o estado de producao (log grande no momento do check). RED contra `ecb627b` (F9_ROLLBACK_SH): `PASS=103 FAIL=4`, com `ROLLBACK_FAIL gateway sem READY apos --only` e os 3 FAILs derivados (only_removed, residuo no hub x2); GREEN no fix: `PASS=107 FAIL=0` EXIT=0. Lane `gw-f9b-*` (172.35/172.36), zero residuo.
- Causa do RED anterior com 73 FAILs: `env` do PATH resolve para `~/.local/bin/env`, um wrapper DE FEVEREIRO sem `exec "$@"` — no-op silencioso (EXIT=0, zero saida). O harness da suite passou a chamar `/usr/bin/env` (absoluto) para nao depender do PATH do host; o arquivo do host NAO foi tocado e foi reportado ao manager.
- [ ] F10-B `done` (inventario read-only) — ver `status.md`: so `anime-tracker` tem IP fixo no compose real (`.9`, adicionado 20:37); hub/nginx/player/translator/transmission/anime-db sao DHCP numa `/16` sem `ip_range`; JSON versionado ainda diz transmission `.7` (compose gerado ja `.8`). Proposta de fonte de verdade e comparativo custo/risco no `status.md`.

---

# Frente F2 — Task 4 E2E + Task 5 rollback hub-mode (branch `feat/gw-b-e2e`, base `1aa575f`)

GW-B2. [in progress] Fechar Task 4 (E2E isolado do hub Rust) e Task 5 (rollback hub-mode) da integracao TPROXY opcao B, com reviewer separado (executor-1) e sem push/merge.
   - [x] Step 1: worktree `/home/ravi/projects/.worktrees/nervature-gw-b-e2e`, branch `feat/gw-b-e2e` de develop `1aa575f`; lane `gw-b-test`/`gw-b-net` (172.35/172.36) isolada de producao.
   - [x] Step 2: escrever `tests/gateway_tproxy.sh` ANTES do codigo: hub Rust com `NET_ADMIN` + `--gateway-targets`, 2 alvos VIP `10.99.0.100:8481`/`:9091`, spans em `GET /trace/<id>/spans` (hub com `--otel-enabled`), negativos (dport 7000, sem rota, sem NET_ADMIN) e burst 200 com threads de volta ao baseline +-2.
   - [x] Step 3: escrever a fase hub-mode de `tests/rollback_anime2.sh` guardada por `RUN_HUB_MODE_ROLLBACK=1` (global, `--only`, backup ausente) ANTES de `gateway/rollback.sh` conhecer o modo.
   - [x] Step 4: RED medido — Task 4 `PASS=32 FAIL=29` com `unexpected argument '--gateway-targets'` no boot; Task 5 `PASS=97 FAIL=17`, todos os FAILs nos asserts novos de hub-mode.
   - [x] Step 5: GREEN da Task 4 duas vezes consecutivas contra a worktree da F1 sem merge: `PASS=61 FAIL=0` EXIT=0 nas duas (imagem `nervature:gw-b-e2e-f1`); commit `833c07c`.
   - [x] Step 6: `gateway/rollback.sh` detecta `mode: hub` (default `sidecar`); global restaura compose, remove route-init, recria hub e alvos e verifica health/residuo; `--only` mede rota, remove sidecar/VIP do env ou da flag `--gateway-targets`, reduz marker e recria so o hub. Secao B-mode em `gateway/rollout/README.md`.
   - [x] Step 7: GREEN hub-mode `PASS=114 FAIL=0` EXIT=0 duas vezes (`gw-b-green-task5-run{1,2}.log`) e sidecar sem a fase `PASS=70 FAIL=0` EXIT=0; commit `feat(gateway): hub-mode rollback with per-target support` com paths explicitos.
   - BAN-LIST: push, merge, anime2/`/opt/stacks`, plex, hub 8097, arquivos de executor-1/worktree `nervature-gw-b-impl`, Task 6.
   - [x] Step 8 (review): negativo E2E sem traceparent (200, zero span no banco lido por sqlite no cliente, skip contado), request de sucesso pos-burst com span, scan de token/payload tambem nas fases sem rota e sem NET_ADMIN, `span_assert` falha com span duplicado; `PASS=74 FAIL=0` EXIT=0 em duas execucoes.

---

# Frente — plugin Nginx (branch `feat/nginx-plugin`, base develop `3651988`)

Plano: `docs/superpowers/plans/2026-12-11-nginx-plugin.md`; spec: `docs/superpowers/specs/2026-12-11-nginx-plugin-design.md`.
Sem push/merge/deploy; um escritor por worktree; baseline da suite no inicio: 717/0.

- [x] T1 `done` — bloco `nginx` versionado (`NginxConfig`/`NginxMode`/instances/render/remote, defaults e validacao fail closed) em `src/routes.rs` + `src/repo_config.rs`. Commit `c1736db`. Medido: nginx_config 20/20, repo_config_mdns 15/15, lib 168/168.
- [x] T2 `done` — plugin Docker host-only (`DockerControl` dyn-safe, `HostDockerPlugin` via bollard, `NoOpDockerPlugin` default, gate AND `--nginx-host-mode`+`--docker-socket`) em `src/docker_plugin.rs`. Commit `cd7caf5`. Medido: docker_plugin 14/14, lib 168/168.
- [x] T3 `done` — rotas `GET /nginx/status`, `POST /nginx/plan|apply` com token fail closed (401 sem token configurado/header invalido; query nunca autentica), wiring de `AppState.nginx` e flag `--nginx-host-mode`. Commit `819d2ec`. Medido: nginx_api 13/13, api_mesh 36/36, suite 778/0.
- [x] T4 `done` — modo `remote-nerv`: `{peer}`/`?peer=` resolvidos por nome em `mesh_peers` ou `base_url`, capability `mode=host-docker`+`host_mode=true` antes de repassar, token so no header, rede -> 502. Commit `0de615d`. Medido: nginx_remote 13/13, nginx_api 13/13, lib 168/168.
- [x] T5a `done` (executor-2) — CLI `nrv nginx plan|apply|status [--peer] [--json]` e exit codes 0/3/4/1. Commit `eb17b80`. Medido: nrv_nginx 14/14.
- [x] T6a `done` (executor-2) — render deterministico (`src/nginx_render.rs`), funcao pura de `nginx.render`, sem `.env`/subprocesso. Commit `6b9df4a`. Medido: nginx_render 12/12.
- [x] T6b `done` (executor-2) — backup/restore por hash e sonda HTTP tipada (`src/nginx_health.rs`). Commit `83dfd5b`. Medido: nginx_health 8/8.
- [x] T6c `done` — renderer real injetado no wiring, `apply` com backup + `nginx -t` antes/depois do recreate + sonda HTTP + rollback (restaura conf e recria), `status` com health `ok|down` e `last_apply`. Medido: nginx_api 16/16, nginx_remote 13/13, lib 168/168, suite completa registrada no commit.
- [x] FIX-A `done` — auth em layer antes do body (`401` precede `415/400`), confinamento de escrita nao circular (`render.stack`), `constant_time_eq`, trim no uso. Commit `f1e9404`. Medido: nginx_api 19/19, lib 169/169, suite 818/0.
- [x] FIX-B `done` — restore falho vira `500 {error:"restore_failed"}` (nunca alega restaurado); primeira instalacao sem backup remove o conf e nao recria; apply multi-instance devolve `{error, applied:[...], failed}`; URL explicita de peer so e aceita se for `base_url` de peer registrado. Commit registrado no run.
- Limitacao conhecida: `last_apply` e unico (ultima instancia aplicada com sucesso). Em apply multi-instance com falha parcial, o erro lista `applied`/`failed`, mas o `status` so mostra o ultimo sucesso — evolucao futura: `last_apply` por instancia.
- Risco aceito (non-goal da spec): a mesh usa um unico `x-mesh-token` compartilhado, sem escopos/roles. O plugin reduz a exposicao (token so no header, nunca em query/log, e URL explicita precisa ser peer registrado), mas quem tem o token pode operar qualquer peer `host-docker` da mesh. Escopos ficam fora desta frente.
- [ ] Reviewer separado do run — pendente (gestor despacha).
- [ ] Bootstrap `setup.sh` (repo media-stack) — patch pronto sem commit: `artifacts/setup-nginx-plugin.patch`; decisao do operador (sem write no media-stack neste run).

# Run nrv-pipeline — manifesto versionado + `nrv pipeline run/update`

Decisões do operador (2026-12-11): allowlist mantém a forma `owner/repo` (nunca domain-only); `setup-apply` é validado **somente por parse/manifest**, jamais executado; deploy/push/merge ficam com o operador. Um escritor por worktree (`/home/ravi/projects/.worktrees/nervature-nrv-pipeline`, branch `feat/nrv-pipeline-manifest`, base `ff3776e`).

- NP-T1. [done] Allowlist `nerv_sources` (schema, validação https-only/owner-repo, `EventsConfig` propagado). Prova: commit `a350e07`; suíte 833/0 (79 alvos).
- NP-T2. [done] Persistência `nerv_sources` (`AgentNervSourcesStore`, PK name, DDL idempotente). Prova: commit `f5b5132`; suíte 840/0 (80 alvos). Correção de normalização da allowlist em `02ca7b9` (844/0).
- NP-T3. [done] Auth fail-closed em `POST /pipelines/{slug}/run` (`3390fd3`, 850/0) e rotas `POST /nerv/run` + `GET /nerv/source` (`1c40e94`, 866/0), com parser único `parse_nerv_source` e allowlist sempre de `state.routes`.
- NP-T4. [done] CLI `nrv pipeline run [slug] [--from] [--name]`. Prova: `1a4e03d`; suíte 884/0 (82 alvos). Hardening do fetch/erros em `b1c9138` (893/0).
- NP-T5. [done] `nrv update <nome> [--force]` + hash pin no hub. Prova: `b9992fc` (hub, máquina de estados com DB real) e `a7adf15` (CLI); suíte 907/0 (83 alvos).
- NP-T6. [done] Manifesto `media-stack/nerv.setup.json` (uma pipeline `setup-apply`, stage `sync-stack` docker, sem `setup.sh`) + teste de parse/asserções (`tests/nerv_setup_manifest` 6/0) + gate final. Prova: commit `a0d63b9`; gate em HEAD `1f57a38` com 915 passed / 0 failed / 0 ignored em 84 alvos, EXIT 0 (baseline `ff3776e`: 821/0 em 78 alvos). `setup-apply` validado só por parse, nunca executado.
- NP-fix. [done] Dono único de `constant_time_eq` (`refactor(hub)`) e URL raw GitHub autorizada pela regra lógica `github.com/<owner>/<repo>` (`fix(hub)`); commits registrados no gate final.

# Prompt interativo do `nrv pipeline run` (lane `nervature-interactive-input`, branch `feat/nrv-interactive-input`, base `323ca21`)

Plano: `docs/superpowers/plans/2026-12-11-nrv-interactive-input.md`; spec: `docs/superpowers/specs/2026-12-11-nrv-interactive-input-design.md`. Baseline da suíte: 915/0.

- [done] T1 — schema `PipelineConfig.inputs`/`InputField`/`InputKind`, validação e defaults serde. Prova: commit `a54aedd`; RED com 11 erros de compilação antes (campo/tipo ausentes), GREEN `pipeline_inputs_config` 10/10 e `nginx_config` 20/20, suíte completa 925/0 em 85 alvos (baseline 915/0 em 84).
- [done] T2 — hub revalida `inputs` e mascara segredos. Prova: commit `4b706ab`; RED `nerv_api` 33/5 + `pipeline_inputs_config` 11/1; GREEN focado 38/0 e 12/0; suíte completa 934/0 em 85 alvos (baseline 925/0). Inclui `repo_config::validate` chamando `PipelineConfig::validate`, bordas 64/120 validadas e serialização sem `inputs` pinada.
- [done] T3 — injeção `EVENT_HUB_INPUT_*` no stage. Prova: commit `5c2d124`; RED `pipeline_inputs` 1/3 (falhas em env por stage, restart e replay; o caso sem `inputs` já passava) e RED unitário com 12 erros de compilação; GREEN focado `pipelines::tests` 11/0, `pipeline_inputs` 4/0, `pipelines_trigger` 8/0, `nerv_api` 38/0, `pipeline_inputs_config` 12/0; suíte completa 947/0 em 86 alvos, EXIT 0 (T2 reportava 934/0 em 85; delta agregado +13, +1 alvo). Segredo não destrutivo entre stages, `secret_unavailable` fail-closed sem abrir step, limpeza ao fim do run e replay sem registrar segredo; `Debug` do store redigido.
  - [done] T3 fix 1 (review, commit `43f2874`): cobertura DURANTE pinada em `running` com stage bloqueado em arquivo `release` (segredo ainda no store, SQLite já mascarado, só o primeiro step aberto) e AFTER via `wait_for!` no store vazio (remove roda depois de `finish_run`/`emit_run_event`). RED por mutação com `resolve` destrutivo: `pipeline_inputs` 0/1 falhando em "secret consumed/exposed outside the running stage"; GREEN restaurado 4/0. Doc de `PipelineWorker::secrets` corrigido para snapshot não destrutivo. Sem mudança de produção.
- [done] T4 — CLI `dialoguer`/`Prompter`. Prova: commit `8028aba`; RED `nrv_pipeline_inputs` 2/13 e compile-fail dos testes unitários; GREEN bin 42/0, `nrv_pipeline_inputs` 16/0, `nrv_pipeline_run` 12/0; suíte completa 983/0 em 87 alvos, EXIT 0. `--input`/`--values` para segredo recusados antes do POST; precedência CLI > values > env > prompt > default.
- [done] T5 — teste de vazamento e gate final. Prova medida:
  - [x] Step 1 (done): RED — `pipelines::tests` 11/2 (interseção `EXTRA` vazando e literal `***` falhando como segredo); `pipeline_inputs` 4/3 (segredo no SQLite, payload de evento com segredo, `FOO=bar` de POST direto injetado); `nerv_api` 36/2 (sem metadados e `"   "` aceito como obrigatório); bin 43/1 (opcional TTY respondendo `""`); compile-fail do teste de `prompt_label`.
  - [x] Step 2 (done): `src/nerv_api.rs` usa `SECRET_MASK`/`INPUT_META_KEY`, grava `declared`/`secret` e trata whitespace como vazio; `src/pipelines.rs` injeta só a interseção declarada, resolve máscara só por nome `secret`, remove uma cópia da sentinela, redige stdout/stderr/erro e payload publicado com `redact_secrets`, e tira `__nrv_inputs` do `EVENT_HUB_EVENT`; CLI omite opcional vazio e mostra `help`; fronteira do POST direto documentada em `src/api_pipelines.rs`.
  - [x] Step 3 (done): GREEN focado `pipelines::tests` 16/0, `pipeline_inputs` 7/0, `nerv_api` 38/0, `pipeline_inputs_config` 12/0, bin 45/0, `nrv_pipeline_inputs` 18/0, `pipelines_trigger` 8/0, `pipeline_worker` 20/0. Suíte completa com `CARGO_TARGET_DIR=/home/ravi/targets/nervature-interactive-input -- --test-threads=1`: 999 passed / 0 failed em 87 alvos, EXIT 0 (baseline T4: 983/0 em 87). Em paralelo a suíte teve 1 flake alheio e recorrente sob carga (`agent_chat_binary_flags::env_only_retention_reaches_the_spawned_loop`, timeout de 3 s do binário real); passou 3/3 isolado e 999/0 na execução serial. `git diff --check` EXIT 0; rustfmt sem diff nos paths novos (só os diffs pré-existentes de `src/pipelines.rs`, 14 < baseline 15).
  - [in progress] Step 4: commit de código/testes `6276a3b` e docs `844e8d5` com paths explícitos; relatório em `.superpowers/sdd/2026-12-11-nrv-interactive-input/task-5-report.md`; reviewer separado pendente (gestor); sem merge/push/deploy.
  - [done] Step 4 fix 1 (review): `__nrv_inputs` filtrado das rotas de leitura via `public_input` (dono único); redação antes do truncamento em `execute_with_access_redacted`; DURANTE medido no teste de vazamento; opcional whitespace-only omitido. RED `nerv_api` 0/1, `pipeline_inputs` 0/1 e bin 0/1; GREEN focado 39/0, 8/0, 45/0 e suíte serial **1001/0 em 87 alvos**, `git diff --check` 0. Deferred no ledger: artifact cru, produtores sem metadata, ofuscação do stage, run legado e metadata forjada.

## Limitações conhecidas do run nrv-pipeline

- Namespace não é pinado no registro de `nerv_sources`: `nrv update --force` aplica no namespace declarado pelo manifesto baixado, então uma troca de manifesto pode aplicar em outro namespace sob o mesmo nome.
- `apply_text` e o upsert do pin não são atômicos: uma falha de banco no upsert deixa a config aplicada com o hash antigo.
- O fetch HTTPS real do `--from` não tem E2E (o corpo é pinado por unit test do bin e a falha de rede é coberta; sem CA local, conforme decisão do operador).

## R27 — estagio 3: imagem do executor com peer routes (executor-2)

- [done] R27.1: derivar a imagem a partir do HEAD atual (0d2d9fe) sem sobrescrever `hub-executor:local-otel`
- [done] R27.2: build `hub-executor:trace-0d2d9fe` + validar entrypoint e `iproute2`
- [done] R27.3: prova em netns de duas redes (media em eth1) de `_inject_peer_routes` e da derivacao do `route get`
- [done] R27.4: plano de prova E2E curto (evento, legs e leitura do wide) + rollback via `.env`

## Fix wave final (revisão do branch `feat/nrv-interactive-input`)

TF. [done] Três findings Important + minor de artifact; sem merge/push/deploy.
   - [done] Fix 1: POST direto remove `__nrv_inputs` na fronteira (`api_pipelines::run`); teste E2E prova que metadata forjada não injeta `EVENT_HUB_INPUT_*`.
   - [done] Fix 2: `SecretStore::put` insert-if-absent (replay `queued` não troca o segredo); teste de replay com segredo diferente.
   - [done] Fix 3: registro guardado por status (`PipelineWorker::register_secrets`), `put` tardio em run terminal é rejeitado/removido; teste do caminho atrasado.
   - [done] Minor: `EVENT_HUB_ARTIFACT` redigido antes do handoff; teste stage seguinte não vê o segredo.
   - [done] RED → GREEN focado; suíte completa serial 1007/0 em 87 alvos, EXIT 0; `git diff --check` 0; commit único e report apendado.
## F1 — tela de spans: waterfall + flame por trace_id (executor-2)

- [done] F1.1: logica pura de layout (validacao, waterfall, arvore flame, cap) com testes RED/GREEN
- [done] F1.2: api.ts (fetch spans/wide com token) + componente SpanTraceView (abas, estados, clique detalhe) + CSS
- [done] F1.3: montar no App apos o TraceView; typecheck + vitest + build verdes
- [done] F1.4: screenshots (waterfall, flame, vazio, invalido/erro) em /tmp/opencode/trace-front/
- [done] F1.5: commit local com paths explicitos (sem push/merge) e relatorio ao manager

## F2 — flame agregada (backend + terceira aba)

- [in progress] F2.1 (backend TDD): testes RED de agregacao (grupo service+name+rota, precedencia http.route > original_dst, somas, vazio) + HTTP auth/janela
- [done] F2.2: `aggregate_flame` + `route_of` no spanstore, queries limitadas (cap de spans), endpoint `GET /trace/flame?window=|limit=` com a mesma auth dos traces
- [pending] F2.3 (front): tipo/fetch na api.ts, aba "Flame agregada" com seletor de janela, renderer proporcional em divs, estados loading/vazio/erro/401; testes dirigidos de layout
- [done] F2.4: cargo test dirigido + suite Rust uma passada, typecheck/test/build do front, print aggregated-flame.png
- [done] F2.5: commit seguinte na feat/hub-trace-waterfall-flame (sem push/merge) e relatorio ao manager
- [done] F2.6 (ajuste R35/operador): layout icicle por bandas de profundidade (raiz 100% no topo, filhos particionando a largura do pai pelo value_ns) com TDD de particao e print novo aggregated-flame.png

## nerv-mcp P1 — servidor MCP stdio read-only (executor-1, branch `feat/nerv-mcp-p1`, base `19b6c04`)

Spec: `spec/nerv-mcp-p1.md`. Sem push/merge sem ok do operador.

- [done] Step 0: discovery dos endpoints reais no HEAD base (`/health`, `GET /pipelines[/{slug}]`, `GET /trace?ancora=`, `GET /trace/flame`, `GET /trace/{id}/spans`; skills sem endpoint no hub -> fallback RO) e tabela tool->endpoint na spec.
- [done] Step 1: RED medido de `tests/mcp_hub.rs` — `cargo test --test mcp_hub` → EXIT=101, 2 erros de compilação (`could not find mcp_hub in nervature` + `CARGO_BIN_EXE_nerv_mcp not defined`), log `/tmp/opencode/mcp-p1-red.log`. Implementação ainda inexistente.
- [done] Step 2: GREEN — `cargo test --test mcp_hub` → 12 passed / 0 failed, EXIT=0 (log `/tmp/opencode/mcp-p1-green1.log`); suíte completa `cargo test --no-fail-fast` → 1039 passed / 0 failed em 91 alvos, EXIT=0 (log `/tmp/opencode/mcp-p1-full1.log`); `rustfmt --check` nos 3 arquivos novos EXIT=0 e `git diff --check` EXIT=0 (diffs de fmt pré-existentes do crate fora dos paths novos não tocados).
- [done] Step 3: reviewer separado read-only — passada 1 APROVADO A1-A12 sem bloqueantes (3 minors: cobertura de slug especial/window inválido, chave extra `"hub"` no erro, comentário/código morto no teste stdio); minors corrigidos pelo executor (focado re-medido 12/0 EXIT=0) e re-review APROVADO com medição própria 12/0 EXIT=0, sem regressão A1-A12. Logs `/tmp/opencode/mcp-p1-reviewer1.log` e `/tmp/opencode/mcp-p1-reviewer2.log`.
- [done] Step 4: suíte final sobre o código definitivo `cargo test --no-fail-fast` → 1039 passed / 0 failed em 91 alvos, EXIT=0 (log `/tmp/opencode/mcp-p1-full3.log`); uma corrida intermediária teve 1 flake alheio já conhecido (`agent_chat_binary_flags::env_only_retention_reaches_the_spawned_loop`, timeout de 3 s sob carga; isolado 3/3 EXIT=0, arquivo fora do diff). Commit local com paths explícitos neste commit (sem push/merge); relatório ao manager no canal `nerv-mcp`.
---

# Nerv MCP P2 — gated actions (executor-2-nerv-mcp, branch `feat/nerv-mcp-p2`, base `19b6c04fba8d0a519bb10bc3b4790ec85e2508aa`)

Spec: `spec/nerv-mcp-p2.md`. Worktree `~/projects/.worktrees/nervature-mcp-p2` criada do HEAD (arvore principal suja intocada).
BAN-LIST: `src/bin/nerv_mcp.rs`, `src/mcp_hub.rs`, `Cargo.toml`, push/merge, producao, anime2, `/opt/stacks`, hub 8097.
Tabela acao->endpoint real descoberta em `api_pipelines.rs`/`api.rs`/`nginx_plugin.rs`/`docker_plugin.rs` e registrada no spec (inclui BLOCKED nomeado: restart docker generico sem endpoint HTTP; deploy sem endpoint distinto).

- [done] Step 1: discovery dos endpoints/comandos reais + tabela no spec; spec e esta secao criados antes de tocar codigo.
- [done] Step 2: RED — `tests/mcp_gated.rs` com matriz de gate (sem env/sem confirm/com ambos/dry-run) + validacao + plano por acao. Medido antes da implementacao: `CARGO_TARGET_DIR=<worktree>/target cargo test --test mcp_gated` → EXIT=101, `error[E0432]: unresolved import nervature::mcp_gated` (log `/tmp/opencode/mcp-p2-red.log`).
- [done] Step 3: GREEN — `src/mcp_gated.rs` (`GateTransport` injetavel, padrao recusado, env `NERV_MCP_ENABLE_WRITE_ACTIONS=1` + `confirm=true`, dry-run sem envio) + 1 linha `pub mod mcp_gated;` em `src/lib.rs` (registrado no spec). Medido: `cargo test --test mcp_gated` → `9 passed; 0 failed`, EXIT=0 (antes e depois do rustfmt).
- [done] Step 4: suite completa 1 passada + fmt dos paths tocados + `git diff --check`; reviewer separado read-only em uma passada, veredito por item com `arquivo:linha`; corrigir lista e re-review.
  - [x] Suite medicao 1: `cargo test --no-fail-fast` → 1035 passed / 1 failed, EXIT=101; falha unica `pipeline_worker::failed_stage_retries_until_success_and_records_every_attempt` ("timeout waiting for first failed attempt", `tests/pipeline_worker.rs:252`), alvo que nao importa `mcp_gated` (grep = 0). Mesmo teste isolado → 1/0 EXIT=0; alvo `pipeline_worker` inteiro isolado → 20/0 EXIT=0.
  - [x] Suite medicao 2 (repeticao): `cargo test --no-fail-fast` → **1036 passed / 0 failed**, EXIT=0 (log `/tmp/opencode/mcp-p2-full2.log`). Flake da medicao 1 nao reproduziu; registrado como flake sob carga paralela, nao como regressao deste modulo.
  - [x] fmt: `rustfmt --edition 2021 src/mcp_gated.rs tests/mcp_gated.rs` EXIT=0; `git diff --check` EXIT=0. Paths tocados: `src/mcp_gated.rs`, `tests/mcp_gated.rs`, `src/lib.rs` (+1 linha), `spec/nerv-mcp-p2.md`, esta secao — nenhum path da ban-list.
  - [done] Reviewer rodada 1 (subagente separado read-only): **FAIL 7/8** — itens 1,2,4,5,6,7,8 PASS com `arquivo:linha`; item 3 FAIL so de teste (codigo correto por inspecao): matriz nao instanciava slug com espaco/>64, command vazio/`/` isolados nem reject id=0. Correcao so de teste aplicada (5 casos novos no vetor invalido + `src/main.rs:547` na linha do grep de deploy no spec); rerodado `cargo test --test mcp_gated` → `9 passed; 0 failed`, EXIT=0.
  - [done] Re-review (subagente separado read-only, segunda sessao): **PASS 8/8** — item 3 fechado citando os 5 casos em `tests/mcp_gated.rs:288,292,300,311,316` e o loop `InvalidArgument`+0 envios em `:339-348`; focado rerodado pelo reviewer `9 passed; 0 failed`, EXIT=0; fmt e `git diff --check` EXIT=0; ban-list limpa.
- [done] Step 5: relatorio ao manager enviado pelo canal (tabela, matriz, arquivos, comandos com EXIT, veredito do reviewer, ponto de integracao no binario) + status do run atualizado; sem commit/push/merge (HEAD segue na base `19b6c04`, mudancas na worktree para decisao do operador).
- [done] Step 6 (fila nova do manager, id 35): nota de integracao final anexada ao `spec/nerv-mcp-p2.md` (dispatch exato no `call_tool`/`handle_request` do P1, mapeamento `GateError::code()` -> `ToolError`, lista das 10 tools novas e regras anti-bypass do gate; leitura somente do binario P1, nenhum path da ban-list tocado) e commit LOCAL com paths explicitos `feat(mcp): ...`, sem push/merge. SHA e `git show --stat` reportados ao manager na mesma entrega.

---

# Nerv MCP — skill de contexto do Hub via MCP (executor-2-nerv-mcp2, branch `feat/nerv-mcp-hub-skill`, base `65b7353`)

Spec: `spec/nerv-mcp-hub-skill.md`. Worktree `~/projects/.worktrees/nervature-mcp-hub-skill`.
Padrao reutilizado: tools `skills.list`/`skills.get` do P1 (fallback filesystem) + modulo puro no corte do P2 (`mcp_gated`); skill `nervature-hub-context` embutida (`source=mcp_embedded`), integracao no binario documentada no spec para a F1. BAN-LIST: `src/mcp_hub.rs`, `src/bin/nerv_mcp.rs`, `src/mcp_gated.rs`, `Cargo.toml`, `~/.config/opencode/skills/`, push/merge em develop ate ok final do operador.

- [done] Step 1: spec + esta secao + testes RED (`tests/mcp_hub_skill.rs`: lista, serve exato com ancoras factuais, traversal, desconhecido, sem segredo, determinismo antes/durante/depois); RED medido antes do GREEN: `cargo test --test mcp_hub_skill` -> EXIT=101, `error[E0432]: unresolved import nervature::mcp_hub_skill` (log `/tmp/opencode/mcp-hub-skill-red.log`).
- [done] Step 2: GREEN — `skills/nervature-hub-context/SKILL.md` (contexto factual: papeis, `nrv chat announce/send/wait` com cursor, token via variavel, `status.md`, proibicoes) + `src/mcp_hub_skill.rs` + 1 linha `pub mod mcp_hub_skill;` em `src/lib.rs`. Medido: `cargo test --test mcp_hub_skill` -> `4 passed; 0 failed`, EXIT=0 (log `/tmp/opencode/mcp-hub-skill-green.log`).
- [done] Step 3: suite completa 1 passada `cargo test --no-fail-fast` -> 1040 passed / 0 failed, EXIT=0 (log `/tmp/opencode/mcp-hub-skill-full.log`; soma coerente: 1036 da base P2 + 4 novos); rustfmt `--check` nos paths tocados EXIT=0; `git diff --check` EXIT=0. Paths tocados: `src/mcp_hub_skill.rs`, `tests/mcp_hub_skill.rs`, `skills/nervature-hub-context/SKILL.md`, `spec/nerv-mcp-hub-skill.md`, `src/lib.rs` (+1 linha), esta secao — nenhum path da ban-list, nenhum segredo no diff.
- [pending] Step 4: reviewer separado read-only (1 passada, veredito por item `arquivo:linha`); corrigir lista e re-review. Pendente de dispatch pelo manager apos este contrato (nao declarado concluido sem o reviewer).
- [pending] Step 5: contrato ao manager pelo `nrv chat send` (branch/worktree, arquivos, como o MCP serve, comandos com resultados, pendencias) + `status.md` do run; sem push/merge ate ok final do operador.

---

# Nerv MCP — integracao local P1+P2+hub-skill e wiring (executor-1-nerv-mcp2, Frente 1, run nerv-mcp2)

Spec: `spec/nerv-mcp-integration.md`. Branch `feat/nerv-mcp-integration`, worktree `~/projects/.worktrees/nervature-mcp-integration`. Sem push/merge em develop ate ok final do operador.

- [done] Step 1: merges locais — P2 sobre P1 (`a23421b`, conflitos so em `src/lib.rs`/`TODO.md`, resolvidos preservando os dois lados) e hub-skill sobre o integrado (`ef3060e`, conflito so em `src/lib.rs`, tres linhas de modulo).
- [done] Step 2: RED em `tests/mcp_integration.rs` medido antes do wiring: `cargo test --test mcp_integration` -> EXIT=101, 0 passed / 5 failed (log `/tmp/opencode/mcp-int-red.log`): `unknown_tool` nas gated, `filesystem_fallback` vencendo a embutida no `skills.get`, lista sem a embutida. Correcao pos-RED no harness de teste: lock da env recupera de poison (sem mudar assercoes).
- [done] Step 3: GREEN do wiring em `src/mcp_hub.rs` (`gated_call` unico via `mcp_gated::execute` + 10 arms sem validacao duplicada, extracao `run_id`/`timeout_ms` no binario, `tools/list` gated so com `NERV_MCP_ENABLE_WRITE_ACTIONS=1`, instrucoes do `initialize` atualizadas, `skills.get` embutido com precedencia e `skills.list` composta com campo aditivo `embedded_skills`) + cabeca do binario e expectativa composta em `tests/mcp_hub.rs`. Focados: `mcp_gated` 9/0, `mcp_hub` 12/0, `mcp_hub_skill` 4/0, `mcp_integration` 5/0 (EXIT=0, log `/tmp/opencode/mcp-int-focused.log`).
- [done] Step 4: suite completa 1 passada `cargo test --no-fail-fast` -> EXIT=0, 1057 passed / 0 failed em 94 blocos `test result: ok` (log `/tmp/opencode/mcp-int-full.log`); `rustfmt --check` nos paths tocados EXIT=0; `git diff --check` EXIT=0; grep de segredo no diff sem match. Commits locais: merges `a23421b` (P2) e `ef3060e` (hub-skill) + wiring neste commit, paths explicitos, sem push/merge em develop.
- [pending] Step 5: contrato ao manager pelo canal (branch, commits, conflitos, comandos com resultados, arquivos, pendencias incl. reviewer separado a despachar e reviewer da F2 apos este contrato); sem push/merge em develop.

---

# Nerv MCP — lote leitura: tools GET restantes (executor-2-nerv-mcp2, branch `feat/nerv-mcp-read-tools`, base `f89c0ca`)

Spec: `spec/nerv-mcp-read-tools.md`. Worktree `~/projects/.worktrees/nervature-mcp-read-tools`, base develop tip `f89c0ca9814b05e6ee565f050f4377b921eaaa59` (inclui o fix do operador).
Auditoria handler por handler: 19 GETs reais entram (activities.list/runs, deliveries.list, topics.list, flow.get, mesh.peers/status/identity/group/subscriptions/namespaces.head, config.status/sync_runs, metrics.get/prometheus, ephemeral.list, stream.stats, proxied.list, mdns.address); descartados com motivo no spec: events.get (sem GET), topics.subscribers (POST only), mesh.peer (PATCH only), status.get (/status sonda destinos ao vivo), /stream SSE e /agent-chat WS fora por desenho.
BAN-LIST: `src/mcp_gated.rs`, `src/mcp_hub_skill.rs`, `skills/`, `Cargo.toml`, handlers do hub, push/merge em develop ate ok final do operador apos relatorio consolidado.
Baseline base: 18 tools definidas (8 read + 10 gated); gate off expoe 8. Meta medida: 37 definidas; gate off 27 / gate on 37.

- [done] Step 0: auditoria das rotas GET candidatas + tabela no spec + esta secao, antes de tocar codigo.
- [done] Step 1 (familia activities/deliveries/topics/flow): RED medido `cargo test --test mcp_read` EXIT=101 `E0432 unresolved import nervature::mcp_read` (log `/tmp/opencode/mcp-read-red1.log`); GREEN nucleo `src/mcp_read.rs` (`plan_get`/`tool_definitions`/`ResponseKind`) + wiring minimo (`tools.extend`, fallback em `call_tool`, `hub_get_text`, `percent_encode` pub(crate), +1 linha em `src/lib.rs`): `cargo test --test mcp_read` -> 6 passed/0 failed EXIT=0 (log `/tmp/opencode/mcp-read-green1.log`).
- [done] Step 2 (familia mesh): RED `6 passed; 2 failed` EXIT=101 nos testes mesh (log `/tmp/opencode/mcp-read-red2.log`); GREEN com as 6 tools (`mesh.peers/status/identity/group/subscriptions/namespaces.head`) + `mesh.peer` pinado como UnknownTool (sem GET no hub): suite focada verde no passo seguinte.
- [done] Step 3 (familias config/metrics/ephemeral/stream/proxied/mdns): RED `8 passed; 6 failed` EXIT=101 (log `/tmp/opencode/mcp-read-red3.log`); GREEN `mcp_read` 14 passed/0 failed EXIT=0 (log `/tmp/opencode/mcp-read-green3.log`) incl. wiring (tools/list gate off 27 / on 37, execucao 1 GET por representante, invalido 0 HTTP). Expectativas de contagem em `tests/mcp_hub.rs`/`tests/mcp_integration.rs` atualizadas para 27/37. Focados completos: gated 9 + hub 13 + hub_skill 4 + integration 5 + read 14 = 45 passed EXIT=0 (log `/tmp/opencode/mcp-read-focused2.log`).
- [done] Step 4: suite completa 1 passada `cargo test --no-fail-fast` -> 1071 passed / 1 failed em 95 blocos, EXIT=101 (log `/tmp/opencode/mcp-read-full.log`); falha unica = flake pre-existente `agent_chat_binary_flags::env_only_retention_reaches_the_spawned_loop` (timeout 3s sob carga; mesmo flake registrado em TODO.md:868 no P1), isolado -> 1 passed EXIT=0 (log `/tmp/opencode/mcp-read-flake-isolated.log`) e diff vs base vazio nos arquivos do flake. rustfmt --check nos 5 paths tocados EXIT=0 (diff de fmt pre-existente em `src/agent_chat.rs` via lib.rs, intocado); `git diff --check` EXIT=0; grep de segredo no diff sem match. Contagens: antes 8 gate-off/18 definidas -> depois 27/37. Reviewer separado (executor-1) 1 passada pos-contrato, a despachar pelo manager.
- [done] Step 5: contrato ao manager com numeros (SHA base, rotas/descartes, tools por familia, testes, arquivos, pendencias) + status do run atualizado; sem push/merge ate ok final do operador apos relatorio consolidado. Commits locais: familia1 `06f7c6f`, mesh `06a8514`, familia3 `95cc32e` (hashes curtos no contrato).
# Nerv MCP — lote escrita gated, 16 novas actions (executor-1-nerv-mcp2, Frente escrita, run nerv-mcp2)

Spec: `spec/nerv-mcp-write-tools.md`. Branch `feat/nerv-mcp-write-tools`, worktree `~/projects/.worktrees/nervature-mcp-write-tools`, base develop `f89c0ca`. Sem push/merge em develop ate ok final do operador.

- [done] Step 0: auditoria handler por handler das 17 candidatas — 16 com rota real (incl. PUT `/mesh/release`); `mesh.rollout` BLOQUEADO sem rota de escrita (GET-only), documentado no spec. Baseline: 18 tools gate on / 8 gate off.
- [done] Step 1 (familia activities+deliveries): RED EXIT=101 (variants ausentes, log `/tmp/opencode/mcp-write-red1.log`) -> GREEN `cargo test --test mcp_gated` 12 passed / 0 failed EXIT=0 (log `/tmp/opencode/mcp-write-green1.log`): actions `activities.run/pause/resume`, `deliveries.retry`, `deliveries.retry_failed` (path com `confirmar=1` + limite/filtros) com matriz gate off/sem confirm/env+confirm pinada.
- [done] Step 2 (familia eventos): RED EXIT=101 (log `/tmp/opencode/mcp-write-red2.log`) -> GREEN 15 passed EXIT=0 (`/tmp/opencode/mcp-write-green2.log`): `events.publish` (`/ingest` + `?origem=`) e `group.events.publish` com payload nao-nulo exigido no plano.
- [done] Step 3 (familia mesh): RED EXIT=101 (log `/tmp/opencode/mcp-write-red3.log`) -> GREEN 18 passed EXIT=0 (`/tmp/opencode/mcp-write-green3.log`): `mesh.sync`, `mesh.group_promote`, `mesh.group.wake/sleep/heartbeat`, `mesh.namespaces_propose/resolve`, `mesh.release` (PUT; `HttpGateTransport` passou a honrar `PlannedRequest.method`).
- [done] Step 4 (familia group pipeline): RED EXIT=101 (`/tmp/opencode/mcp-write-red4.log`) -> GREEN 20 passed (`/tmp/opencode/mcp-write-green4.log`): `group.pipeline.trigger` com slug canonico e regra de input do trigger.
- [done] Step 5 (wiring): arms das 16 actions em `call_tool` + entradas em `tools_list` (gate off 8 / gate on 34 = 8 leitura + 26 gated); integracao focada `mcp_gated` 20/0, `mcp_hub` 13/0, `mcp_integration` 6/0 EXIT=0 (log `/tmp/opencode/mcp-write-green5.log`); suite completa 1x EXIT=101 com 1069 passed / 1 failed — falha unica no flake recorrente documentado `agent_chat_binary_flags::env_only_retention_reaches_the_spawned_loop` (timeout 3s sob carga, alvo fora do diff), isolado 1/1 e alvo inteiro 5/5 EXIT=0 (`/tmp/opencode/mcp-write-flake{1,2}.log`); rustfmt/diff-check limpos. Reviewer separado do lote leitura a despachar pelo manager apos o contrato.

---

# Nerv MCP — integracao completa leitura+escrita (executor-1-nerv-mcp2, Frente integracao, run nerv-mcp2)

Spec: `spec/nerv-mcp-complete-integration.md`. Branch `feat/nerv-mcp-complete-integration` sobre `f89c0ca`. Sem push/merge em develop ate ok final do operador.

- [done] Step 1: merges locais — leitura (`34e4779`, limpo sobre a base) e escrita (`106e888`) preservando os dois lados; conflitos em `TODO.md` (duas secoes), `src/mcp_hub.rs` (arms gated da escrita + fallback `plan_get` da leitura) e `tests/mcp_integration.rs` (conjuntos 27 leitura + 26 gated).
- [done] Step 2: contagens integradas medidas pelos testes: gate off 27 (8 P1 + 19 leitura), gate on 53 (27 + 26 gated); expectativa `37` do teste do lote leitura alinhada para 53 em `tests/mcp_read.rs`.
- [done] Step 3: focados combinados EXIT=0 (`mcp_read` 14, `mcp_gated` 20, `mcp_hub` 13, `mcp_hub_skill` 4, `mcp_integration` 6 = 57 passed, logs `/tmp/opencode/mcp-complete-focused{,2}.log`); suite completa 1x na tip integrada: 1083 passed / 1 failed em 95 blocos, EXIT=101 (`/tmp/opencode/mcp-complete-full.log`) — falha unica no flake recorrente `agent_chat_binary_flags::env_only_retention_reaches_the_spawned_loop`, isolado 1/0 EXIT=0 (`/tmp/opencode/mcp-complete-flake.log`); rustfmt/diff-check limpos, sem segredo. Tip de codigo medida: `d5b1201` (este registro e docs-only).
- [pending] Step 4: contrato ao manager; reviewer separado da integracao (executor-2) a despachar pelo manager.
# Config reload online — Task 2: `POST /config/reload` (branch `feat/config-reload`, base `a3b8020`)

Spec: `docs/superpowers/specs/2026-12-12-config-reload-design.md`. Brief: `.superpowers/sdd/2026-12-12-config-reload/task-2-brief.md`.
Escopo: auth fail-closed, validação (`validate()` + dry-run) antes de mutar, aplicar DB com `prune=false`, sinalizar `recarga`, relatório `ReloadReport`. Sem mDNS/nginx/allowlist (Tasks 3–5). Sem migration.

- [done] Step 1: teste RED em `tests/config_reload.rs` — 5 casos: 401 sem token configurado, 401 token errado/ausente, 400 JSON inválido com DB intacto, 400 config que passa `validate()` mas falha no dry-run (slug de activity duplicado) sem mutação, 200 aplicando `anime.downloaded` e sinalizando `recarga`.
- [done] Step 2: RED medido antes da implementação — `cargo test --test config_reload -v` -> `0 passed; 5 failed`, EXIT=101 (404 em todas: rota inexistente).
- [done] Step 3: `src/config_reload.rs` (`ReloadReport { applied, unchanged, failed, requires_restart }`, `reload` sob `reload_lock`, handler `route`, `router()`), rota `/config/reload` com `require_configured_token_layer` em `src/api.rs`, módulo em `src/lib.rs`, `sinalizar_recarga` pub(crate). Ordem: load -> validate -> dry-run -> aplicar(prune=false) -> sinalizar; inválida = `failed:["config"]` -> 400 sem escrita.
- [done] Step 4: GREEN — focal `config_reload` 5/0, `repo_config_api` 40/0, `nerv_api` 8/0 (EXIT=0); suíte completa `cargo test --no-fail-fast` -> 1064 passed / 0 failed em 96 blocos, EXIT=0; `rustfmt --check` nos dois arquivos novos EXIT=0; `git diff --check` EXIT=0.
- [done] Step 5: commit local com paths explícitos (`src/config_reload.rs`, `src/api.rs`, `src/lib.rs`, `tests/config_reload.rs`, `TODO.md`); sem push/merge/deploy e sem migration.

---

# Config reload online — Task 3: mDNS reconcile e ligar/desligar em runtime (branch `feat/config-reload`, base `f58170d`)

Spec: `docs/superpowers/specs/2026-12-12-config-reload-design.md`. Brief: `.superpowers/sdd/2026-12-12-config-reload/task-3-brief.md`.
Escopo: `MdnsManager::reconcile_addresses`, integração no `reload()` (criar/retirar manager conforme `enabled`) e arbitragem das flags legadas (`--mdns-backend`/`--mdns-name`) capturadas no boot. Sem migration, sem push/merge/deploy.

- [done] Step 1: teste RED em `tests/config_reload_mdns.rs` — troca de nome/IP sem recriar manager (`spawn_count` e `Arc::ptr_eq`), remoção de nome, idempotência, `enabled` false→true com legado ativo (gerenciado assume) e true→false (legado reassume); estados Disabled/Failed/None fail-closed.
- [done] Step 2: RED medido — `cargo test --test config_reload_mdns -v` -> EXIT=101, 12 erros de compilação (E0432 `LegacyMdns`, E0599 `reconcile_addresses`, E0560/E0609 campo `legacy_mdns` ausente); log `/tmp/opencode/task3-red.log`.
- [done] Step 3: implementar `reconcile_addresses` (diff nome+domínio+endereço, retirada por nome) e o bloco `mdns` do `reload`; `AppState.legacy_mdns` preenchido no boot (kind/nome/porta) e handback.
- [done] Step 4: medir GREEN — focal + `cargo test --test mdns_lifecycle --test mdns_address_api --test mdns_address -v`, depois suíte completa uma vez; `git diff --check`.
  Evidência: focal `config_reload_mdns` 6/0; focados `config_reload` 5/0, `config_reload_state` 2/0, `mdns_lifecycle` 5/0, `mdns_address` 5/0, `mdns_address_api` 3/0; suíte completa `cargo test --no-fail-fast` -> EXIT=0, 1070 passed / 0 failed em 97 blocos (`/tmp/opencode/task3-full-final2.log`); `git diff --check` EXIT=0; `rustfmt --check` nos arquivos novos/alterados de lógica EXIT=0 (sem rodar rustfmt global por o repo não ser rustfmt-clean).
- [done] Step 5: commit local com paths explícitos (`src/mdns.rs`, `src/config_reload.rs`, `src/api.rs`, `src/main.rs`, `tests/config_reload_mdns.rs`, `tests/config_reload.rs`, 29 literais de `AppState` em `tests/*.rs`, `TODO.md`); sem push/merge/deploy.
- [done] Fix round 1/5 (5 findings do reviewer): `reset_after_failure` no manager (Failed→Disabled só em retry explícito), handback legado tentado mesmo com slot vazio e `legacy_pending` no gate do reload, rollback do legado quando o reconcile do gerenciado falha, teste de PID provando um publisher vivo por nome. RED 2/10 falhas (handback e rollback) + teste de PID já verde (finding 1 era falso positivo: `children.remove` + `terminate_child` já existiam); GREEN focal 10/0, focados 20/0; `git diff --check` e `rustfmt --check` EXIT=0.

# Fix wave — revisão final da frente config reload (branch `feat/config-reload`, worktree `nervature-config-reload`)

CFG-FINAL. [done] Uma onda de fixes dos findings Important/Minor da revisão final, sem merge/push/deploy.
   - [x] F1 `src/ephemeral.rs`: serviço que volta ao arquivo no reload sai de `Disabled` para `Idle`. RED `--test ephemeral reconcile_replacing_reactivates_a_service_that_returns_to_the_file` 0/1 (Disabled vs Idle); GREEN 1/0 (arquivo 4/0).
   - [x] F2 `src/mdns.rs` + `src/config_reload.rs`: falha transitória restaura o último estado válido em memória. `restore_after_failure` (Failed→Disabled→announce da config anterior) e rollback no `apply_mdns`. RED 0/1 ("restored manager stays in the slot"); GREEN 1/0 (arquivo 11/0).
   - [x] F3 `src/config_reload.rs`: apply real falhou → reconcile de ephemeral não roda e `db` fica só em `failed`. RED 0/1 com report `applied:["db","routes"], failed:["db"]`; GREEN 1/0 (arquivo 7/0).
   - [x] F4 `src/nginx_plugin.rs`: `remote-nerv` atualiza só o destino das chamadas futuras, documentado no código e reportado `unchanged`. RED 0/1 (`applied:["nginx",...]`); GREEN 1/0 (arquivo 10/0).
   - [x] F6 `tests/config_reload.rs`: os dois 400 provam também a tabela de atividades vazia (não só topics/cache).
   - [x] F7 `tests/config_reload.rs`: `x-mesh-token:` vazio com token configurado responde 401 e não muta nada.
   - [x] Focados relacionados (15 binários: config_reload*, nginx_*, mdns_*, repo_config_mdns, nrv_mdns_address, ephemeral_gate_stream, provision) 145/0; suíte completa serial `cargo test --no-fail-fast -- --test-threads=1` EXIT=0, 1101/0 em 99 blocos (duas vezes, árvore final); `git diff --check` e `rustfmt --check` dos 8 arquivos tocados EXIT=0; commit único com paths explícitos. Report em `.superpowers/sdd/2026-12-12-config-reload/final-fix-report.md`.
   - Deferred (não nesta onda): lock compartilhado entre reload e `/nginx/apply` — registrado no report.
   - BAN-LIST: push/merge/deploy, subagentes, E2E (gate fica com o gestor).

# Frente tray launcher — Task 2 (branch `feat/tray-menu`, base `eccf5ef`)

TRAY-T2. [done] Rota `GET /tray/menu` read-only com guard fail-closed, snapshot de `AppState.routes` e filtro local por `--executor-scripts`.
   - [x] Step 1 (done): `tests/tray_api.rs` cobre 401 sem token/header inválido, 200 com itens, item sem script omitido, diretório ausente devolvendo os itens declarados, bloco desabilitado/ausente vazio e troca por `config_reload::reload` sem restart.
   - [x] Step 2 (done): RED medido — `cargo test --test tray_api -v` → `test result: FAILED. 0 passed; 5 failed`, os 5 com status 404 (rota ainda não registrada).
   - [x] Step 3 (done): `src/tray_api.rs` (`TrayMenuItem`, `menu`, filtro com as extensões de `runner.py`), merge do router em `src/api.rs` com `require_configured_token_layer`, `pub mod tray_api` em `src/lib.rs` e `AppState.executor_scripts: PathBuf` preenchido no boot por `--executor-scripts`/`HUB_EXECUTOR_SCRIPTS`.
   - [x] Step 4 (done): GREEN focal `tray_api` 5/0; focados `tray_api + tray_config + config_reload + config_reload_state + nginx_api + nrv_config_reload` 54/0; suíte completa `cargo test --no-fail-fast` 1145 passed / 1 failed (a falha é a pré-existente `mcp_integration::embedded_skill_served_and_listed_with_empty_skills_dir`); `git diff --check` EXIT=0; rustfmt limpo nos arquivos novos.
   - [x] Step 5 (done): commit com paths explícitos; sem migration, push, merge ou deploy.
   - BAN-LIST: push/merge/deploy, migration, token em URL/log/stdout, subagents.
   - [x] Fix round 1/5 (done): `metadata` distingue só `NotFound` de erro de consulta (regressão ENOTDIR), teste de paridade com `runner.py`, bit executável no Linux para arquivo sem extensão, cobertura EACCES/symlink. RED 8/2 → GREEN 10/0; focados 59/0; suíte completa 1150/1 (falha pré-existente `mcp_integration`); `git diff --check` EXIT=0.

# Wave final de review — hub (2026-12-12)

- [x] F3 (done) — `src/tray_api.rs`: `filter_items(dir, declared, io::Result<BTreeSet<String>>)` como seam único do fail-closed; teste unitário injeta `PermissionDenied` (não-vácuo como root) e cobre filtro/ordem. `tests/tray_api.rs`: o caso sem permissão deixa de retornar verde silencioso — como root injeta ELOOP determinístico (symlink auto-referente) e mede o mesmo fail-closed.
- [x] Suíte completa serial no hub (`cargo test --no-fail-fast -- --test-threads=1`): 1152 passed / 1 failed / 0 ignored em 102 blocos; a única falha é a `mcp_integration::embedded_skill_served_and_listed_with_empty_skills_dir`, pré-existente e fora do escopo. `tray_api` lib 2/2 e integração 10/10 dentro da suíte.
- [ ] Commit único com paths explícitos (`src/tray_api.rs`, `tests/tray_api.rs`, `TODO.md`).

# TODO — nerv-json-manifest: remover nerv.setup.json deste repo (frente seguinte)

Contrato: decisao do operador id 50 + despacho do manager id 73 no canal provision-indexers-01.
O manifesto de dominio passa a morar na raiz do repo media-stack como nerv.json (identico,
sha256 provado la). Aqui: remover `media-stack/nerv.setup.json` e adaptar
`tests/nerv_setup_manifest.rs` para fixture minima de schema DENTRO deste repo, preservando
as validacoes (parse, namespace, stages pipeline-*, secret sem default literal, sem setup bare).

1. [done] Remover o manifesto de dominio e criar a fixture minima em
   `tests/fixtures/nerv_setup_manifest.fixture.json` (mesmos valores asseverados pelo teste,
   sem description/help nao-asseverados); teste passa a ler a fixture — prova: nenhum
   include_str do caminho removido e validacoes intactas no diff (so doc + include).
2. [done] `cargo test --test nerv_setup_manifest` verde — prova: baseline antes da mudanca
   8 passed rc=0 e depois da mudanca 8 passed rc=0 (mesma contagem); rustfmt --check rc=0.
3. [done] Commit conventional com paths explicitos (sem tocar os untracked pre-existentes
   .env/.playwright-mcp/AGENTS.md), merge --no-ff na develop e push — prova:
   merge c27eb7f, push rc=0, HEAD=origin/develop, arvore limpa (so os 3 untracked
   pre-existentes), worktree temporaria removida. CI do GitHub bloqueada por billing da
   conta (run 49034208730 cancelado sem iniciar nenhum job, mesmo padrao dos runs
   anteriores); evidencia local na arvore mergeada: nerv_setup_manifest 8/8 e
   nervature-cli 45/45 verdes.

# Frente executor-bootstrap (spec specs/3-impl-nervature.md, run executor-bootstrap-01)

Base: origin/develop@40c27785f58d45b8c69c8e6bcda0f06c2e9b747d, branch feat/executor-bootstrap, worktree ~/projects/.worktrees/nervature-executor-bootstrap-1.

EB-1. [done] Teste RED: fixture git local + teste T1 mount vazio (3 comandos nao resolvem antes) registrado com comando/saida.
EB-2. [done] Schema `executor_source {url, ref?, scripts_path?}` opcional no PipelineConfig + validacao fail-closed (sem quebrar manifesto sem o campo).
EB-3. [done] Modulo canonico `executor_bootstrap`: resolve declarado ou fallback da fonte persistida, clona via trait injetavel (argv, timeout, .cloning-* + rename atomico, cache por url+ref), valida scripts e os comandos dos stages, devolve path HOST.
EB-4. [done] Config `HUB_EXECUTOR_BOOTSTRAP_DIR`/`--executor-bootstrap-dir` (padrao --executor-scripts) + worker chama bootstrap 1x/run antes dos stages com config efetiva; legado intacto sem campo/fallback/diretorio.
EB-5. [done] Testes T2 fallback, T3 negativos (travessia, sem scripts, declarado sem diretorio), T4 regressao pipeline/nerv_api/schema verdes; df antes/depois; cargo clean.
EB-6. [done] Commit convencional com caminhos explicitos (testes junto), sem push/merge; relatorio ao manager com SHAs, diff --stat, numeros e ressalvas.
EB-7. [done] Fix pos-review (spec 6): staging unico por tentativa de clone (pid + contador atomico) com teste T4 de concorrencia (barreira, destinos distintos, 5 repeticoes verdes) — prova: cargo test --test executor_bootstrap 9 passed.

# Frente source-autotrust (spec 1 do run source-autotrust-01, branch feat/source-autotrust, worktree ~/projects/.worktrees/nervature-autotrust)

SA-1. [done] Discovery read-only: call sites de allows()/None-vs-vazio com arquivo:linha (routes.rs, repo_config.rs, nerv_api.rs).
SA-2. [done] Testes RED: hub sem secao nerv_sources aceita fonte do manifesto (hoje 400 source_not_allowed); negativos presentes desde ja: allowlist explicita sem o repo e explicita vazia seguem 400.
SA-3. [done] Implementacao minima: distinguir nerv_sources ausente (Option None -> aceita + WARN nomeando a fonte) de presente-vazia (Some -> semantica atual). Ponto de decisao unico; sem hardcode de repo no motor.
SA-4. [done] GREEN + suites: nerv_api, nerv_sources_config, executor_bootstrap, travessia/ref verdes; fmt/diff --check.
SA-5. [done] Review separado read-only (executor-2) por item de aceite; correcoes se houver.
SA-6. [done] Merge+push na develop: merge 87133be (--no-ff) + feat cab7da3; suites no mergeado nerv_api 42/0, nerv_sources_config 20/0, executor_bootstrap 9/0, --lib 208/0; sem deploy/GHCR.

# Frente CLI follow + erro detalhado (spec 3 do run source-autotrust-01, branch feat/cli-follow, worktree ~/projects/.worktrees/nervature-cli-follow)

CF-1. [done] Discovery read-only: GET /pipeline-runs/{id} existente expoe run(status/error)+steps(status/exit_code/output/error)+attempts (api_pipelines.rs:33,135-186,254-271); CLI imprime e sai na hora (nervature-cli.rs:600-607); http_error_message descarta detail (:890-906); sem --detach nem Ctrl-C hoje.
CF-2. [done] Testes RED com hub stubado: follow sucesso apos intermediario, falha com etapa+erro+cauda, --detach/--no-wait sem polling, 400 com detail+acao corretiva, --json objeto unico com status/error, Ctrl-C desanexa com run_id.
CF-3. [done] Implementacao minima no CLI: polling do endpoint existente, progresso por stage (stderr fora do --json), erro PT-BR o-que-houve/onde/o-que-fazer com redacao, --detach, Ctrl-C desanexa.
CF-4. [done] GREEN + suites: nrv_pipeline_run, nervature-cli unit, suites pertinentes verdes; fmt/diff --check nos hunks tocados.
CF-5. [done] Review separado read-only (executor-2) por item de aceite.
CF-6. [done] Merge+push na develop: merge fb1b7b7 (--no-ff) + feat 01c2de8; suites no mergeado nrv_pipeline_run 18/0, bin cli 45/0, nerv_api 42/0; sem deploy. Merge+push na develop (convencional, caminhos explicitos); sem deploy.
# Frente input condicional generico (spec 4 do run source-autotrust-01, branch feat/conditional-input, worktree ~/projects/.worktrees/nervature-conditional-input, base develop 9c9ee00)

CI-1. [done] Discovery: InputField routes.rs:1081 (sem condicao), PipelineConfig::validate :1099, resolve_pipeline_inputs nervature-cli.rs:260, prepare_run_inputs nerv_api.rs (required incondicional). Precedente stage.when BTreeMap routes.rs:1185.
CI-2. [done] RED: schema preserva `when` e rejeita referencia futura/self/desconhecida/malformada; FakePrompter nao pergunta segredo quando condicao nao bate, pergunta quando bate, valor fornecido nao pergunta; hub: STACK=headless sem claim aceita (hoje 400), STACK=plex sem claim segue 400.
CI-3. [done] Implementacao: `when: Option<String>` "NAME=value" + parser canonico em routes.rs, validacao de referencia anterior, salto no CLI, required condicional no hub. Sem hardcode de dominio.
CI-4. [done] GREEN + suites: pipeline_inputs*, nrv_pipeline_inputs, nerv_api, bin nervature-cli verdes.
CI-5. [done] Review separado read-only (executor-2) por item de aceite.
CI-6. [done] Merge+push na develop: merge 5977dd0 (--no-ff 56814e9+6533c8d sobre 4a91df2) + docs; suites no mergeado verdes (inputs 18/0, pipeline_run 19/0, bin 48/0, nerv_api 43/0, config 14/0, pipeline_inputs 12/0); sem deploy. Merge+push na develop; sem deploy. Parte media-stack (nerv.json PLEX_CLAIM) e do executor-2 apos merge.

# Frente select {value,label} (spec 5 do run source-autotrust-01, branch feat/select-label, worktree ~/projects/.worktrees/nervature-select-label, base develop 4de62b2)

SL-1. [done] Discovery: usages de .options em routes.rs (validate), nervature-cli.rs:136-143 DialoguerPrompter::select + :243 validate_input_value, nerv_api.rs:393 prepare_run_inputs. String legada em todos os manifestos atuais.
SL-2. [done] RED: opcao objeto {value,label} parseia/valida/roundtrip, default resolve por value (label como default rejeitado), prompt devolve value, hub aceita value e rejeita label.
SL-3. [done] Implementacao: enum SelectOption untagged (Labeled|Legacy) com value()/display_label() canonicos; DialoguerPrompter lista labels, default por value, retorna value; string intacta.
SL-4. [done] GREEN com timeout por suite separada: pipeline_inputs_config, pipeline_inputs, nrv_pipeline_inputs, bin nervature-cli, nerv_api, nrv_pipeline_run.
SL-5. [done] Review separado read-only (executor-2) por item de aceite.
SL-6. [done] Merge+push na develop: merge 05877d9 (--no-ff) + feat 1ad976e; suites separadas no mergeado verdes (config 16/0, bin 49/0, nerv_api 44/0, inputs 18/0, run 19/0, setup_manifest 8/0); sem deploy. Merge+push na develop; sem deploy. Parte media-stack (nerv.json AniDeck) e do executor-2 apos merge.

# Frente token $cwd em default de input (spec 6 do run source-autotrust-01, branch feat/cwd-default, worktree ~/projects/.worktrees/nervature-cwd-default, base develop c9ce2f7)

CD-1. [done] Discovery (id85 ao manager): default resolvido so no CLI (resolve_pipeline_inputs ramo nao-TTY + prompt_input/DialoguerPrompter::text com .default pre-preenchido); hub nao aplica default; fine unico acima da trait Prompter (dialoguer e cliclack-spec9 agnosticos).
CD-2. [done] RED: integracao com binario real em tempdir (default "$cwd" sem TTY vai no corpo como o cwd resolvido, hoje vai o literal); unitario do helper puro com cwd injetado.
CD-3. [done] Implementacao: helper resolve_default_with_cwd + effective_default (current_dir) usados em prompt_input (clone do field) e no ramo nao-TTY. Token generico "$cwd", sem hardcode de dominio.
CD-4. [done] GREEN com timeout por suite separada: nrv_pipeline_inputs, bin nervature-cli, pipeline_inputs_config, nerv_api, nrv_pipeline_run.
CD-5. [done] Review separado read-only (executor-2) por item de aceite.
CD-6. [done] Merge+push na develop: merge 6139400 (--no-ff) + feat fb034d3; suites separadas no mergeado verdes (inputs 19/0, bin 51/0, config 16/0, nerv_api 44/0, pipeline_run 19/0); sem deploy. Merge+push na develop; sem deploy. Parte media-stack (nerv.json MEDIA_DIR $cwd + provision deriva DOWNLOAD_DIR) e do executor-2 apos merge.

# Frente troca dialoguer -> cliclack (spec 9 do run source-autotrust-01, branch feat/cliclack-prompt, worktree ~/projects/.worktrees/nervature-cliclack-prompt, base develop fa0ced9)

CK-1. [done] Baseline dialoguer em pty (driver /tmp/opencode-cliclack-smoke.py): 4 prompts via Enter -> rc=0, corpo {NAME:def-name, STACK:headless, AGREE:true} sem TOKEN; Ctrl-C -> morto por sinal rc=-2 (sem erro limpo). API cliclack 0.5.8 conferida no fonte do crate (input.default_input/required, password.allow_empty, select.items+initial_value por value, confirm.initial_value; cancel -> io::Error Interrupted).
CK-2. [done] Troca contida: DialoguerPrompter -> CliclackPrompter atras da mesma trait Prompter (FakePrompter intacto), dialoguer fora do Cargo.toml, spinner do follow FORA desta frente.
CK-3. [done] Smoke pty final nos 4 prompts + Ctrl-C limpo (CliError, sem panic), suítes separadas com timeout (bin cli, nrv_pipeline_inputs, nrv_pipeline_run, pipeline_inputs_config, nerv_api).
CK-4. [done] Review separado read-only (executor-2) por item de aceite.
CK-5. [done] Merge+push na develop: merge bee64cc (--no-ff) + feat a04b540; suites separadas no mergeado verdes (bin 51/0, inputs 19/0, run 19/0, config 16/0, nerv_api 44/0); sem deploy. Merge+push na develop; sem deploy.
# Frente bootstrap dir derivado do --db (spec 8 motor do run source-autotrust-01, branch feat/bootstrap-default, worktree ~/projects/.worktrees/nervature-bootstrap-default, base develop fa0ced9)

BD-1. [done] Discovery: resolucao flag>env em main.rs:263-273 (vazio reinaria recusa em executor_bootstrap.rs:156), --db em main.rs:29-30, worker consome bootstrap_dir vazio como None (pipelines.rs:726-728), doc do arg main.rs:105-111; nenhum template do repo ensina a env na mao (grep limpo).
BD-2. [done] RED: unit do resolver (flag>env>derivado, derivado de --db absoluto/relativo, vazio->None) + boot sem flag/env sobe logando o derivado (hoje nem loga nem deriva).
BD-3. [done] Implementacao: resolve_bootstrap_dir canonico em executor_bootstrap.rs, boot em main.rs com INFO do caminho efetivo, doc do arg atualizada, mensagem de recusa nomeando a derivacao (teste T3 ajustado).
BD-4. [done] GREEN com timeout por suite separada: executor_bootstrap, gateway_flags/agent_chat_binary_flags (boot), bin cli.
BD-5. [done] Review separado read-only (executor-2) por item de aceite.
BD-6. [done] Merge+push na develop: merge ab7a122 (--no-ff) + feat a4eac5d; suites separadas no mergeado verdes (executor_bootstrap 11/0, gateway_flags 6/0, agent_chat_binary_flags 5/0); sem deploy. Merge+push na develop; sem deploy. Parte media-stack (compose) e do executor-2 apos merge.

# Frente mesh mDNS replication — Task 2 (branch `feat/mesh-mdns`, worktree `.worktrees/nervature-mesh-mdns`, base `7922a3f`)

MDNS-T2. [done] Task 2 do plano `docs/superpowers/plans/2026-12-13-mesh-mdns-replication.md`: propose preenche o bloco e consumer transporta sem guardar/publicar.
   - [x] Step 1/2 (done): `tests/mesh_mdns_apply.rs` RED medido — 2 falhas de comportamento (`propose` sem bloco; head promovido antes do apply) e 4 invariantes já verdes como pin.
   - [x] Step 3 (done): `manifest_from_routes` preenche só com `enabled`; `manifest_to_events_config` preserva o bloco (dono único, compartilhado por `mesh_sync`); gate `mdns_block_for_local_author`; head só promovido depois do apply em revisões com bloco (ingest HTTP, sync e resolve).
   - [x] Step 4 (done): GREEN 6/6 (`mesh_mdns_apply`); mesh existentes `api_mesh` 36/36, `mesh_group` 9/9, `mesh_mdns_manifest` 5/5; `--lib` 208/208; `git diff --check` e `rustfmt --check` limpos.
   - [x] Step 5 (done): commit com paths explícitos, sem push/merge/deploy.
   - BAN-LIST: push/merge/deploy, migration, token em log, subagents.

# Frente mesh mDNS replication — Task 3 (branch `feat/mesh-mdns`, worktree `.worktrees/nervature-mesh-mdns`, base `c59767f`)

MDNS-T4. [done] Onda final da revisão do branch `feat/mesh-mdns`: documentar o gate como convenção (não fronteira), registrar que pull não aplica mDNS e tratar `enabled:false` como ausência.
   - [x] Step 1 (done): testes novos — `mesh_mdns_owner::propose_with_a_disabled_block_keeps_the_owner_publisher`, `mesh_mdns_apply::disabled_block_authored_locally_is_absence_and_never_withdraws`, `mesh_mdns_apply::shared_token_lets_a_peer_claim_the_author_and_publish_mdns` (limitação) e `tests/mesh_mdns_pull.rs::pull_finalize_provisions_the_topology_but_never_publishes_the_mdns_block`.
   - [x] Step 2 (done): RED medido — `mesh_mdns_owner` 1 failed/3 passed e `mesh_mdns_apply` 1 failed/7 passed, ambos "a disabled replicated block must not withdraw the publisher"; os dois pins de comportamento (pull e token) já passavam por desenho.
   - [x] Step 3 (done): `mdns_block_for_local_author` devolve `None` para bloco `enabled:false` (dono único da decisão); `propose` provisiona quando o bloco foi transportado e só aplica quando habilitado; docs de convenção/limite no código, spec e plano; logs de "não aplicado" passam a exigir bloco habilitado.
   - [x] Step 4 (done): GREEN focal — `mesh_mdns_owner` 4/4, `mesh_mdns_apply` 8/8, `mesh_mdns_pull` 1/1; regressão `api_mesh` 36/36, `mesh_group` 9/9, `mesh_mdns_manifest` 5/5, `config_reload` 7/7, `config_reload_mdns` 11/11, `config_reload_state` 2/2, `--lib` 208/208; suíte completa serial 1213 passed/1 failed em 107 targets (única falha pré-existente `embedded_skill_served_and_listed_with_empty_skills_dir`); rustfmt nos arquivos alterados e `git diff --check` limpos.
   - [x] Step 5 (done): commit único com paths explícitos; sem merge/push/deploy.
   - BAN-LIST: push/merge/deploy, migration, token em log, assinatura por nó.

MDNS-T3. [done] Task 3 do plano `docs/superpowers/plans/2026-12-13-mesh-mdns-replication.md`: apply no dono e falha travando o head.
   - [x] Step 1 (done): RED em `tests/mesh_mdns_owner.rs` (3 testes: dono aplica/publica no propose com filho real; falha mantém head e DB provisionado; terceiro no namespace local não mexe no publisher) + negativos de `tests/mesh_mdns_apply.rs` reforçados (`seed_live_publisher` com manager ativo; propose agora exige apply; bloco inválido/terceiro medem mesmo Arc, `spawn_count` e nome publicado).
   - [x] Step 2 (done): RED medido — `mesh_mdns_owner` 2 failed/1 passed (falhas: propose não criava manager; propose falho promovia head e devolvia 201); `mesh_mdns_apply` 1 failed/5 passed (propose sem apply).
   - [x] Step 3 (done): `apply_mdns` `pub(crate)` + `apply_mdns_block` (dono único do par aplicar/registrar, usado também pelo reload); propose aplica na ordem validar→provisionar→mDNS→promover head e devolve 500 sem inserir revisão; `apply_revision_if_allowed` aplica só com autor local e erro vira revisão rejeitada com head parado.
   - [x] Step 4 (done): GREEN focal 79/0 (`mesh_mdns_owner` 3/3, `mesh_mdns_apply` 6/6, `api_mesh` 36/36, `mesh_group` 9/9, `mesh_mdns_manifest` 5/5, `config_reload` 7/7, `config_reload_mdns` 11/11, `config_reload_state` 2/2); suíte completa serial 1209 passed/1 failed em 106 targets — única falha é a pré-existente `embedded_skill_served_and_listed_with_empty_skills_dir` (`tests/mcp_integration.rs:471`, alheia a mesh/mdns); `rustfmt --check` e `git diff --check` limpos.
   - [x] Step 5 (done): commit com paths explícitos, sem push/merge/deploy.
   - BAN-LIST: push/merge/deploy, migration, token em log, subagents, mesh_sync (fora dos Files da task).
# Frente A token automatico no CLI (spec 10 do run source-autotrust-01, branch feat/token-auto, worktree ~/projects/.worktrees/nervature-token-auto, base develop 7fd6891)

TA-1. [done] Discovery: resolve_base_url nervature-cli.rs:1566 (flag>NERVATURE_URL>default 127.0.0.1:8097 :430); resolve_token :1574 unico ponto (hoje env>flag, invertido vs spec); main resolve base+token :2041-2042; convencao host ~/.config/event-hub/mesh-token + MESH_TOKEN_FILE (gateway/rollout/rollout.sh:188); CLI nao tem --db/STATE (ancora STATE via env).
TA-2. [done] RED integracao: HOME falso com fixture roda sem --token/env (loopback), nao-loopback nao le arquivo, sem arquivo erro claro, precedencia flag>env>arquivo, valor nunca na saida.
TA-3. [done] Implementacao: resolve_token_from canonico (flag>env>arquivo so loopback; candidatos MESH_TOKEN_FILE > HOME/.config/event-hub/mesh-token > NERVATURE_STATE_DIR/mesh-token), sem logar valor.
TA-4. [done] GREEN suites separadas com timeout: bin cli, nrv_pipeline_inputs, nrv_pipeline_run, agent_chat_* (consomem resolve_token).
TA-5. [done] Review separado read-only (executor-2) por item de aceite.
TA-6. [done] Merge+push na develop: merge 92e75a5 (--no-ff) + feat ab9f2f9; suites separadas no mergeado verdes (bin 52/0, inputs 22/0, run 19/0, config 16/0, nerv_api 44/0); sem deploy. Merge+push na develop; sem deploy.

# Frente B progresso ao vivo no follow (spec 11 opcao (i) do run source-autotrust-01, branch feat/live-progress, worktree ~/projects/.worktrees/nervature-live-progress, base develop 6d5f74d)

LP-1. [done] Discovery (id140): SSE /stream existe mas producao e batch pos-stage; decisao operador id147 = (i) granularidade-stage no CLI via polling existente, sem mexer no runner.
LP-2. [done] RED: stub com stages lentos — saida do stage aparece ao concluir cada stage no stderr (nao-TTY, sem ANSI), transicoes por stage visiveis; spinner cliclack+elapsed provado por smoke pty.
LP-3. [done] Implementacao em follow_run: ProgressBar cliclack (so TTY && !compact) por stage corrente com nome+elapsed, stop por stage; nao-TTY mantem linhas plain atuais; output tail por stage ao concluir (redigido); --json/--detach intactos; falha mantem follow_failure_message.
LP-4. [done] GREEN suites separadas com timeout: nrv_pipeline_run, nrv_pipeline_inputs, bin cli; smoke pty com stages lentos.
LP-5. [done] Review separado read-only (executor-2) por item de aceite.
LP-6. [done] Merge+push na develop: merge 48d1558 (--no-ff) + feat 144c59e sobre 1ff8140; suites no mergeado verdes (run 20/0, bin 52/0, inputs 22/0); sem deploy. Merge+push na develop; sem deploy.
# Frente C motor: artifact semeado + raiz gravavel do clone (spec 12 decisao G1, branch feat/writable-root, worktree ~/projects/.worktrees/nervature-writable-root, base develop 6d5f74d)

WR-1. [done] Discovery: bootstrap outcome Scripts(path) executor_bootstrap.rs:202/228/233 consumido em pipelines.rs:741 (scripts_override); artifact entre stages via last_artifact/EVENT_HUB_ARTIFACT (pipelines.rs:764,1238); mounts em destinations/command.rs scripts_mount:287/executor_mounts:313 (stack RO /stack so docker, data_dir RW por ultimo); ExecutorConfig destinations/mod.rs:80.
WR-2. [done] RED: outcome carrega root+ref+commit do clone; executor_mounts com writable_root monta RW em /work so em docker (vazio/false = legado byte-identico); stage_env expoe EXECUTOR_WRITABLE_ROOT=/work + _HOST so em stage docker com raiz; artifact semeado {kind:source,ref,commit} chega ao primeiro stage.
WR-3. [done] Implementacao minima: BootstrapOutcome::Scripts{scripts,root,git_ref,commit} (commit via git rev-parse no clone, degradando p/ ""), ExecutorConfig.writable_root, mount RW /work antes do data_dir, envs no stage_env docker, last_artifact semeado no execute_run.
WR-4. [done] GREEN suites separadas com timeout: executor_bootstrap, pipelines (lib), destinations/command (lib), pipeline_worker, nerv_api.
WR-5. [done] Review separado read-only (executor-2) por item de aceite + interface EXECUTOR_WRITABLE_ROOT(_HOST) registrada p/ lane media.
WR-6. [done] Merge+push na develop: merge e744cd7 (--no-ff, feat 962d680+df98c3e) sobre 905b194; suites separadas no mergeado verdes (executor_bootstrap 12/0, lib 210/0, pipeline_worker 20/0, nerv_api 44/0); sem deploy. Merge+push na develop apos B mergeada e veredito; sem deploy.

# Frente cache-fix-01 impl 1 nervature (branch fix/cache-bootstrap-refresh, base develop b9945cc, worktree ~/projects/.worktrees/nervature-cache-fix-01)

CF-1. [done] RED: tests/executor_bootstrap.rs FakeCloner resolve_ref configuravel + fixture v1->v2; chamada 1 script v1 presente/v2 ausente, apos avanco outcome serve v1 velho = RED capturado antes de producao. Prova: mutable_ref_advance_serves_new_clone_not_cached_old_scripts FAILED (does not provide stage command(s) pipeline-newcmd no dest velho), cargo_exit=101.
CF-2. [done] Impl src/executor_bootstrap.rs dono unico: resolve_ref na trait (GitCloner ls-remote argv, timeout proprio menor declarado, preferir ^{} tag anotada; 40hex resolve p/ si), cache_key(url, sha resolvido) + helper is_full_sha, clone por clone+checkout SHA resolvido verificando HEAD==resolvido, dest imutavel via staging unico->rename->perdedor reusa, erro de resolve embrulhado em clone failed for url@ref mantendo nomes atuais. Prova: teste file:// clone-por-SHA verde. Timeout resolve = 30s (RESOLVE_TIMEOUT), clone segue 300s.
CF-3. [done] GREEN: cargo test filtro executor_bootstrap (t1 adaptado mesma resolucao reusa / avanco reclona / SHA40 reusa, t4 concorrencia, negativos travessia/ref) com contagens medidas. Prova: 18 passed/0 failed (reexecutado apos rustfmt e apos padrao verbatim no ls-remote); rustfmt --check limpo nos 2 arquivos; git diff --check limpo.
CF-4. [done] Commit local convencional caminhos explicitos (sem push/merge/deploy); cargo clean se target crescer (3,8G removidos); nunca remover imagens hub-executor:trace-95538a3/hub-executor:local (nenhuma imagem tocada).

# Frente progress-fix-01 impl 2 nervature (branch fix/follow-progress-percent, base develop fc308eb — avancou desde os 921f541 do despacho; impl 1 7e26450 ainda nao mergeada na develop, base sem ela conforme despacho; worktree ~/projects/.worktrees/nervature-progress-fix-01)

N1. [done] SPIKE cliclack (Cargo.toml "0.5" -> lock 0.5.8): API determinada EXISTE — ProgressBar::new(len) com template de progresso default, set_length/set_position/inc/position (registry cliclack-0.5.8/src/progress.rs:32,73,90,95), start com steady-tick 100ms (:117), stop/cancel/error (:121-133). Desenho CLI: manter spinner atual ate o 1o marcador; no 1o marcador set_length(total)+set_position(n) e mensagem "{rotulo} · {pct}% ({n}/{total}) · {elapsed}s" (pct na mensagem garante visibilidade em qualquer template); sem fallback necessario.
N2. [done] RED runner: teste local_live_sink_delivers_chunks_during_run (destinations/command.rs) + live_buffer_emits_only_complete_lines_throttled_and_redacted e live_buffer_tail_keeps_the_latest_progress_marker (pipelines.rs) + update_step_live_output_only_while_running (tests/pipelines_db.rs). ANTES: erros de compilacao capturados (E0061 arity local_run, E0433 LiveBuffer, E0425 update_step_live_output).
N3. [done] RED follow: unit tests parse/tracker/pct (bin) + integration tests/cli_follow_progress.rs com binario real e stub HTTP sequencial (running 4/17->9/17 dup->succeeded; --json; falha 7/17 token). ANTES: bin unit 12 erros de compilacao; integracao 1 failed (pipe sem linhas DURANTE — stderr so com assinaturas antigas) / 2 passed (invariantes --json e falha ja valiam). Harness corrigido na RED: slug e posicional, nao --slug.
N4. [done] Impl destinations/command.rs: LiveSink opcional em execute_with_access_redacted (None = caminho historico intacto byte a byte); Docker com logs follow=true durante o wait (logs finais autoritativos inalterados, task abortada pos-leitura); Local com readers async stdout/stderr -> sink + buffers (detail final identico: concat/redact/truncate/timeout string), parcial de timeout so nos chunks vivos.
N5. [done] Impl pipelines.rs: LiveBuffer (so linha completa, throttle 1s, cauda 64 linhas, drain 256KiB) + forward_live_output por attempt redigindo o snapshot inteiro antes de gravar (best-effort, warn sem falhar o stage); db/pipelines.rs update_step_live_output (UPDATE output WHERE status=running); attempts/finish_step/evidencia final intactos.
N6. [done] Impl bin/nervature-cli.rs: parse_progress (ultimo marcador valido) + ProgressTracker por etapa + format_progress_message; TTY usa set_length/set_position do spike com mensagem rotulo+pct n/total+elapsed (stage_started), mensagem de progresso nao e sobrescrita pelo tick de elapsed; pipe imprime "[run id] PROGRESS n/total rotulo" a cada avanco sem ANSI; tudo sob !compact (guarda existente) — --json objeto unico e --detach intactos.
N7. [done] GREEN medido por suite: --lib 213 passed/0 failed (incl. live_buffer x2, sink local DURANTE, redacao existente); --bin nervature-cli 56/0 (incl. parse/tracker/pct novos); --test executor_bootstrap 12/0 (arquivo da impl 1 intocado, regressao); --test pipelines_db 11/0 (incl. live output); --test cli_follow_progress 3/0 (binario real + stub HTTP: DURANTE no pipe com dedupe, --json limpo, falha exit 1 com cauda+redacao); --test pipeline_worker 20/0; --test nrv_pipeline_run 20/0; --test pipelines_api 4/0. Warnings novos de compilacao: 0 apos fixes.
N8. [done] Commit local convencional com caminhos explicitos (TODO.md, command.rs, pipelines.rs, db/pipelines.rs, nervature-cli.rs, pipelines_db.rs, cli_follow_progress.rs); sem push/merge/deploy; car

# Frente follow-progress-fallback (branch `feat/follow-progress-fallback`, base `8f83153`, worktree `.worktrees/nervature-follow-progress`)

FP1. [done] Spec `docs/superpowers/specs/2026-12-13-follow-progress-fallback.md` + plano `docs/superpowers/plans/2026-12-13-nrv-follow-progress.md` recebidos e lidos pelo executor.
   - [x] Step 1 (done): testes unitarios RED de `stage_progress` e `fresh_output_lines` medidos (5x E0425, exit 101 por filter).
   - [x] Step 2 (done): helpers implementados e verdes (stage_progress 1/0, fresh_output_lines 1/0).
   - [x] Step 3 (done): teste de integracao stub RED medido (4 passed/1 failed, exit 101; linha "[run 7] provision=running" sem [1/1]/%).
   - [x] Step 4 (done): integracao em `follow_run` e suite verde medida (bin 58/0, integracao 6/0; marcadores e --json intactos).
   - [x] Step 5 (done): smoke pty medido (RAW_BYTES=1614 EXIT=0, % presente, sem PROGRESS), `git diff --check` exit 0, `cargo clean` (6.0GiB/4827 arquivos removidos), commit com paths explicitos e report escrito.
   - BAN-LIST: sem push/merge/deploy; sem hub/API/manifest/.env; sem imagens `hub-executor:*`; nenhum token em log; nao despachar subagents (voce e o executor); `cargo clean` da worktree ao fim (target de build nao versionado); imagens `hub-executor:trace-95538a3`/`hub-executor:local` intocadas (nenhum docker prune).

# Fix round 1 — findings do reviewer (5 itens, uma unica onda)

R1-1. [done] Orcamento de 10 linhas compartilhado por poll entre todos os stages running, com aviso unico de truncamento (RED 0/1 exit 101 com 16 linhas; GREEN 7/0).
R1-2. [done] Teste de integracao com captura por fases ANTES/DURANTE/DEPOIS, asserção positiva e negativa em cada uma (stub stepped com gate; 1/0 medido).
R1-3. [done] TODO da frente nova corrigido (fragmento `subagents.go clean` e contagem `5/0` -> `6/0`); linha N8 historica intacta.
R1-4. [done] Redação das contagens RED no report (5 erros por execucao x 2 execucoes = 10 no total).
R1-5. [done] Precedencia marcador-vs-fallback unificada no helper `observe_progress`; suites verdes (bin 58/0, integracao 8/0, teste de marcador intacto).
R1-6. [done] Verificacao final: `git diff --check` exit 0, re-run `--bin` 58/0 e `--test` 8/0, smoke pty EXIT=0 com %, `cargo clean` (4713 arquivos/5.9GiB), report com contagens medidas e commit com paths explicitos.

# Frente hub-smooth-deploy (branch `feat/hub-smooth-deploy`, base `93213da`, worktree `.worktrees/nervature-hub-smooth-deploy`)

Spec: `docs/superpowers/specs/2026-12-14-hub-smooth-deploy-design.md`
Plano: `docs/superpowers/plans/2026-12-14-hub-smooth-deploy.md`

HD-N1. [done] Task 1 — recovery de activity orfa no boot + teste (3 cenarios). Prova do gestor (pos-reviewer PASS): `cargo test --test hub_smooth_deploy_activity_recovery` = 3 passed/0 failed; suíte completa da lane 1257 passed/5 failed, as 5 identicas no develop 93213da limpo (pre-existentes, alheias a lane).
HD-N2. [done] Task 2 — `GET /ready` + teste (1 passed/0 failed no gate do gestor).
HD-N3. [done] Task 3 — backup com sha256 ao lado + teste (2 passed/0 failed no gate do gestor).
HD-N4. [done] Task 4 (nervature) — template `deploy/nervature.service` criado (revisado). Provisorio: contagens de status no `/status` (HSD-5) tambem done — `cargo test --test status_run_counts` = 1 passed/0 failed.
HD-N5. [done] Fechamento: reviewers PASS nas duas lanes (nervature: 2 rodadas; contagens: PASS); suite completa medida (1257/5 pre-existentes); `cargo clean` executado ao fim. Sem merge/push/deploy — branch `feat/hub-smooth-deploy` nas worktrees, aguardando ok do operador.
# Frente provision-foundation (branch `feat/provision-foundation`, base `93213da`, worktree `.worktrees/nervature-provision-foundation`) — CODAR SEM COMPILAR/TESTAR por ordem do operador; verificar quando ele liberar CPU

PF1. [in progress] Spec `docs/superpowers/specs/2026-12-13-provision-foundation.md` (Tasks 1–2 do plano `2026-12-13-provision-engine.md`).
   - [x] Step 1 (done): testes escritos de `provision_spec`/`run_workspace` (não executar; aguardando liberação de CPU).
   - [x] Step 2 (done): `ProvisionSpec` + `resolve_inputs` implementados (escritos, não compilados nesta rodada).
   - [x] Step 3 (done): `RunWorkspace`, `project_name_for`, paths tipados e política anti-prod (escritos, não compilados nesta rodada).
   - [x] Step 4 (done): `git diff --check` limpo, commit único com paths explícitos, report "não verificado — aguardando liberação de CPU" em `.superpowers/sdd/provision-foundation/report.md`.
   - [x] Fix round 1 (done): 6 findings do review corrigidos por escrito (política de produção com descendentes, schema canônico do `provision.yaml` irmão, traversal absoluto em `translate_for_bind`, symlinks fora da fonte falham fechado, `TODO.md` restaurado da base + seção reapendada, `schema == "provision/v1"` exato); não compilados/testados nesta rodada ("não verificado — aguardando liberação de CPU"), `git diff --check` limpo, commit único de fix com paths explícitos (este commit).
   - [x] Fix round 2 (done): symlink cuja resolução canônica não pode ser comprovada dentro da fonte (canonicalize falhou, dangling, alvo inexistente) faz `prepare` falhar sem criar o link; teste do dangling acrescentado, link interno válido segue coberto — escrito, não compilado/testado nesta rodada ("não verificado — aguardando liberação de CPU"), `git diff --check` limpo, commit único de fix com paths explícitos (este commit).
   - [x] Fix run real 21 (done): sibling compose com bind identidade `host_root:host_root`, workdir e `--project-directory` no host root (nunca `/work`); regressão RED→GREEN em `tests/docker_adapter.rs`; cinco suítes do engine 83/0 medidas; sem push (gestor republica).
   - [x] Fix run real 22 (done): artefatos pré-`up` no `ProvisionStack` atrás do `ArgvRunner` injetável (generalização do seam do clone, argv sem shell) — render `events.json` (`--stack headless` + extra do ANIME=1 espelhando `setup.sh:840-856`, pré-check `python3` nomeado, diretório vazio stale removido), bind-sources `hub-data`/`anime-data`/`vpn` 0755 + `proxy.json` `{}` da lista explícita do fileset, WARP via `warp-register.py` ou cópia de `VPN_CONF` customizado (existente nunca sobrescrito, conteúdo fora de argv/requests), tudo antes de `config`/`up`; regressão no E2E simulado (snapshot no instante do `up`, falha de render com zero chamadas, cópia sem vazamento, conf existente preservado, conf customizado ausente nomeado) + engine (falha de render, stale dir, asserção warp invertida para o contrato novo); cinco suítes focadas 89/0 medidas pós-rustfmt (docker_adapter 12, provision_e2e_sim 6, provision_engine 40, provision_spec 19, run_workspace 12); `git diff --check` limpo; sem push (gestor republica).
   - BAN-LIST: compilar/testar/docker agora, push/merge/deploy, media-stack, `/opt/stacks`, segredo em log, imagens `hub-executor:*`, subagents.

# Frente provision-engine-runtime (mesma worktree/branch) — Tasks 3–4, CODAR SEM COMPILAR/TESTAR

PER1. [done] Spec `docs/superpowers/specs/2026-12-13-provision-engine-runtime.md`.
   - [x] Step 1 (done): adapter Docker (portas + compose tipado via bollard) escrito com testes (não compilados/testados nesta rodada).
   - [x] Step 2 (done): dispatch builtin + `PROGRESS` + resumo de falha persistido (escritos, não compilados/testados nesta rodada).
   - [x] Step 3 (done): `git diff --check` limpo, commit explícito, report em `.superpowers/sdd/provision-engine-runtime/report.md` — "não verificado — aguardando liberação de CPU" (nada compilado/testado nesta rodada).
   - [x] Fix round 1 (done): timeout do stage no `spawn_blocking` (limitação: task bloqueante não abortável, registrada no report), fase `plan` nas três ações via `default_sections`, workspace por run via `RunWorkspace::prepare` na costura; testes novos escritos — não compilados/testados nesta rodada ("não verificado — aguardando liberação de CPU"), `git diff --check` limpo, commit único de fix com paths explícitos (este commit).
   - [ ] Minor (dívida Task 7, sem código): adotar campo `action` explícito no `StageConfig` antes do rollout (`routes.rs` intocado nesta rodada).
   - BAN-LIST: compilar/testar/docker agora, `Command::new("sh")`, push/merge/deploy, media-stack, `/opt/stacks`, imagens `hub-executor:*`, subagents.

# Frente provision-engine-anideck (mesma worktree/branch) — Task 6, CODAR SEM COMPILAR/TESTAR

PEA1. [in progress] Spec `docs/superpowers/specs/2026-12-13-provision-engine-anideck.md`.
   - [x] Step 1 (done): testes escritos (env sem opcionais, plex recusado, sync local, verify por .env gerado) — escritos, não executados nesta rodada.
   - [x] Step 2 (done): semântica AniDeck (checkout no run, `.env` estruturado, VPN warp, whitelist via `/proc/net/route`, compose do perfil) — escrita, não compilada/testada nesta rodada.
   - [x] Step 3 (done): `git diff --check` limpo, commit explícito, report em `.superpowers/sdd/provision-engine-anideck/report.md` — "não verificado — aguardando liberação de CPU" (nada compilado/testado nesta rodada).
   - [x] Whole-branch fix (done): campo `action` explícito (exactly-one validado), inputs do `stage_env` no motor, workspace idempotente por run (marcador), `up -d` após config + `MEDIA_DIR`/`DOWNLOAD_DIR` sempre gravados + sync com marcador, portas publicadas via Docker e verify pelo stack real (inspector injetável), environment/preferências do manifesto na costura, token Git escopado a `github.com`, teardown `down` executado conforme política; testes dos gaps escritos (plano read-only, timeout nomeado, clone→summary, sync→summary) — não compilados/testados nesta rodada ("não verificado — aguardando liberação de CPU"), `git diff --check` limpo, commit(s) com paths explícitos (este commit).
   - [x] Fix round 1 (done): fileset com `docker-compose.nginx-conf.yml` por último, precedência `EVENT_HUB_INPUT_PRODUCT` sobre `PRODUCT`, clone com staging `.cloning` promovido só em sucesso, credencial fora de qualquer request ao Compose; testes novos escritos — não compilados/testados nesta rodada ("não verificado — aguardando liberação de CPU"), `git diff --check` limpo, commit único de fix com paths explícitos (este commit).
   - [x] Fix round 2 (done): testes de sanitização de env nos requests de `SyncStack`/`VerifyStack` escritos (ctx com `GITHUB_TOKEN` + outro segredo, capturando requests; branch do `.env` gerado coberta); vazamento real encontrado e corrigido na escrita (branch do `.env` agora também filtra chaves secretas; filtro por contenção `TOKEN`/`SECRET`/`PASSWORD`) — não compilados/testados nesta rodada ("não verificado — aguardando liberação de CPU"), `git diff --check` limpo, commit único de fix com paths explícitos (este commit).
   - [x] Whole-branch fix round 2 (done): raiz `runs/<run_id>-<project_name>` (runs distintos com mesmo nome isolados, mesmo run idempotente via marcador), portas publicadas fail-closed via `apply_published_ports`, teardown só no verify verde / falha `containers_only`, marcador de sync só após validação do Compose; testes escritos — não compilados/testados nesta rodada ("não verificado — aguardando liberação de CPU"), `git diff --check` limpo, commit único de fix com paths explícitos (este commit).
   - [x] AniDeck fix round 2 (done): settings do Transmission gerado do template (whitelist do plano, proxy vazio em netns), cadeia §5b do nginx via ArgvRunner antes do compose, VPN_CONF customizado divergente aborta sem sobrescrever (idêntico segue, ausente copia 600); testes no E2E simulado + fakes dos unitários atualizados. Medido: 5 suítes EXIT=0, 90/0 (engine 40, spec 19, adapter 12, workspace 12, sim 7).
   - [x] AniDeck fix round 3 (done): `set_permissions(0600)` do conf copiado propaga erro nomeado (teste de modo final 0600); `ensure_bind_sources` sobre valores resolvidos (MEDIA_DIR/DOWNLOAD_DIR/ANIME_DATA/HUB_DATA do ctx+`.env`, relativos contra a raiz) + bootstrap absoluto pré-checado fail-closed; testes de dirs no instante do up, bootstrap ausente e ANIME_DATA absoluto. Medido: 5 suítes EXIT=0, 92/0 (engine 41, spec 19, adapter 12, workspace 12, sim 8).
   - [x] AniDeck fix round 4 (done): `HUB_DATA`/`HUB_EXECUTOR_BOOTSTRAP_DIR` customizados gravados no `.env` gerado (omitidos sem customizar); `resolve_bind_dir` normaliza e rejeita escape `..` nomeadamente (absolutos só nas chaves de operador documentadas, bootstrap check-only). Medido: 5 suítes EXIT=0, 94/0 (engine 43, spec 19, adapter 12, workspace 12, sim 8).
   - [x] AniDeck fix round 5 (done): contenção canônica dos binds relativos (ancestral existente canonicalizado dentro da raiz antes de criar + reconferência pós-criação com remoção do que a chamada criou); testes de symlink para fora (recusa sem criar) e interno legítimo (aceito). Medido: 5 suítes EXIT=0, 96/0 (engine 45, spec 19, adapter 12, workspace 12, sim 8).
   - [x] AniDeck fix round 6 (done): limpeza pós-escape só dos segmentos ausentes registrados antes de criar (mais profundo primeiro, `remove_dir`, erros na mensagem sem mascarar o primário; pré-existente/concorrente nunca removido — `remove_dir` empty-only); teste unitário dos três casos. Medido: 5 suítes EXIT=0, 97/0 (engine 46, spec 19, adapter 12, workspace 12, sim 8).
   - BAN-LIST: compilar/testar/docker agora, shell/heredoc, push/merge/deploy, media-stack (leitura apenas), `/opt/stacks`, imagens `hub-executor:*`, subagents.

# Frente provision-task7-prep (mesma worktree/branch) — Task 7 documental, CODAR SEM COMPILAR/TESTAR

PT71. [in progress] Tabela de paridade suite-a-suite + checklist de rollout (Step 1 da Task 7 do plano).
   - [x] Step 1 (done): mapear as 15 suites provision/sync/verify do media-stack para testes Rust ou justificativa keep-shell — `docs/superpowers/provision-parity.md` escrito (nenhuma suíte executada nesta rodada).
   - [x] Step 2 (done): checklist de rollout gated (publicar imagem, flip por environment, run real, teardown, conferência de produção) — `docs/superpowers/provision-rollout-checklist.md` escrito.
   - [x] Step 3 (done): `git diff --check` limpo, commit explícito único, report em `.superpowers/sdd/provision-task7-prep/report.md` — "não verificado — aguardando liberação de CPU" (nada executado nesta rodada, nem Rust nem shell).
   - [x] First compile (done): `cargo check --tests` capado (CPUQuota=200%, jobs=2) EXIT=0 após corrigir os 7 erros medidos (bollard `ContainerCreateBody`/query-parameters, `summary.ports`, estado por enum, bounds do helper, flatten do timeout); 0 warnings dos módulos novos (20 pré-existentes de outros módulos). Testes não rodados pelo executor — gestor roda em seguida, capado.
   - [x] Test run 1 fix (done): as 3 falhas do `provision_engine` eram defeito de fixture dos testes (sync/verify sem `.env` semeado, preset de `compose_files` no `plan`, contagem pré-`up`); fixtures corrigidas sem enfraquecer asserções. Medido: 4 suítes focadas EXIT=0 — provision_engine 38/0, provision_spec 19/0, docker_adapter 12/0, run_workspace 12/0 (81 no total).
   - [x] Rollout bloqueio 1 (done): `StageConfig.command` já tinha `#[serde(default)]` desde `77c2884` (o binário publicado era anterior); regressão via JSON pinada nos 3 modos + nomeados. Medido: lib routes/pipelines 41/0 e engine 83/0, EXIT=0. Gestor republica a partir do HEAD atual.
   - [x] Rollout bloqueio 1 — Option (done): `StageConfig.command` virou `Option<String>` (default + skip_serializing_if none) para matar a ambiguidade da camada em cache e a desserialização; usos adaptados (validação, normalize/bind no db, dispatch no pipelines) com `None` ≡ vazio; regressão JSON atualizada (`command == None`). Medido: check --tests EXIT=0; lib routes/pipelines 41/0; legados 21/0; engine 83/0.
   - [x] Deadlock do forwarder (done): `LiveSinkSlot` no seam — sender tomado uma única vez pelo ramo que executa (builtin move p/ ctx sem clone, legado move, erro dropa), `drop(builtin_ctx)` explícito no closure; regressão sem DB/Docker prova entrega + fechamento do canal. Medido: lib pipelines 22/0; engine 97/0.
   - BAN-LIST: compilar/testar/docker agora, push/merge/publish/deploy, media-stack (leitura apenas), `/opt/stacks`, imagens `hub-executor:*`, subagents.

# Frente provision-e2e-sim (mesma worktree/branch) — E2E simulado com fakes, sem stack real

PES1. [in progress] Spec `docs/superpowers/specs/2026-12-13-provision-e2e-sim.md`.
   - [x] Step 1 (done): `tests/provision_e2e_sim.rs` (caminho feliz provision→sync→verify→teardown) verde medido: 2 passed.
   - [x] Step 2 (done): caminho de falha (`up` falhando → summary + teardown containers_only) verde medido no mesmo arquivo.
   - [x] Step 3 (done): suítes focadas verdes, commit explícito, report em `.superpowers/sdd/provision-e2e-sim/report.md` com contagens medidas (83/0 nas 5 suítes) e limites da simulação vs run real.
   - BAN-LIST: docker real/rede, push/merge/publish/deploy, media-stack (leitura apenas), `/opt/stacks`, imagens `hub-executor:*`, subagents.

# Frente provision-profiles (branch `feat/provision-profiles`, worktree `.worktrees/nervature-provision-profiles`) — perfis plex/jellyfin executáveis, engine agnóstico

PP1. [in progress] Spec `docs/superpowers/specs/2026-12-13-provision-profiles.md`.
   - [x] Step 1 (done): parser+gating por perfil a partir do manifesto (`compose_files`/`stack_flavor`/`nginx_base` opcionais, validação de shape, `resolve_profile_execution` com fallback histórico só anideck e recusa nomeada "profile incomplete in manifest") — provado em `tests/provision_spec.rs` (23 passed) e nos testes de efeito negativo do engine.
   - [x] Step 2 (done): execução plex/jellyfin a partir do manifesto (sem checkout AniDeck, bloco ANIME ausente, `--stack` do perfil, nginx base sem render headless; `PLEX_TOKEN` só no `.env` do run) — provado em `tests/provision_engine.rs` e na simulação `tests/provision_e2e_sim.rs` (plex e jellyfin, fileset exato).
   - [x] Step 3 (done): cinco suítes focadas verdes medidas (107 passed, 0 failed), commit com paths explícitos e report em `.superpowers/sdd/provision-profiles/report.md` (inclui a decisão sobre `--profile`/`compose_profiles` com evidência do `setup.sh`).
   - BAN-LIST: push/merge/publish/deploy, media-stack (leitura apenas), `/opt/stacks`, segredo em log/argv, imagens `hub-executor:*`, subagents.
   - [x] Fix round 1 (done): completude do perfil validada em `execution_profile` na entrada de TODA ação builtin (verify/sync/teardown incluídos) e no seam antes de `RunWorkspace::prepare`; resolvedor único `resolved_compose_files` com fallback histórico do anideck usado por provision/verify/sync/teardown — 110 passed nas cinco suítes, medido e registrado no report.
   - [x] Fix round 2 (done): `plan_anideck` preenche `compose_files` por `resolved_compose_files` (sem condicional/`compose_fileset` próprios); teste `plan_verify_and_teardown_share_one_fileset_resolver` prova identidade plano × verify × teardown em manifesto explícito, anideck legado e override — 111 passed.
   - [x] Fix round 3 (done): teste do resolvedor assere argv exato (`config --quiet` e `down --remove-orphans`) por chamada e a lista literal esperada no cenário Plex (base+hub+vpn+nginx-conf), além do legado e do override; só teste mudou — 111 passed.

# Deploy smooth executado (2026-12-14, apos ok do operador)

HD-D1. [done] Deploy das 3 instancias do hub com o codigo smooth+provision (develop f1b1b5c + `3e5d495` sqlite3 na imagem + `b5e961c` template). Ordem anime2 -> plex -> host; snapshots manuais com .sha256 + integrity `ok` antes de cada troca (anime2 pre falhou por entrypoint e foi refeito pos-troca `manual-smooth-post-20261214T105723Z`), tags `nervature:rollback-prev-{plex,anime2}` da imagem anterior. Gates por instancia: `/health` 200, `/ready` 200, `/status` com `pipelines`/`activity_runs` (running=0), boot sem deliveries/pipelines/activities orfas; anime2 gateway `captures=4 targets=4`. Host: swap atomico do binario (sha conferido), `run.sh` com `--backup-dir/--backup-keep`, unit com `TimeoutStopSec=90s` na secao [Service] (`TimeoutStopUSec` e ignorado pelo systemd 262 nas duas secoes — medido com verify; show confirma `1min 30s`), agentes stream reconectados (ESTABLISHED no 8097). Imagem viva: `nervature:local-3e5d495` com sqlite3. Sem push.
# Frente provision-prod-sync (mesma worktree/branch) — promoção dos gerados ao stack real

PPS1. [in progress] Spec `docs/superpowers/specs/2026-12-13-provision-prod-sync.md`.
   - [x] Step 1 (done): destino via environment (`stack_dir`) na costura (`SeamPlan.environment_stack_dir` → `ENVIRONMENT_STACK_DIR`) + contextos tipados (sibling command runner, health probe) e sync de produção em `sync_act` (cópia de `executor/scripts` + `docker-compose.hub.yml`, promoção por allowlist com escrita atômica, backup `<run_root>/backup/<ts>/` + manifesto `.provision-sync-backup.json` com sha256 pré/pós, rollback em falha). Prova: 4 testes novos no engine (allowlist/sha/backup, restauração em falha pós-escrita, symlink escapando recusado sem escrever, deadline) + seam test do destino.
   - [x] Step 2 (done): rebuild `hub-executor:local` via argv tipado no sibling (`CommandRequest`/`SiblingCommandRunner`) + restart `up -d --no-deps --force-recreate hub` no stack_dir + espera de saúde com deadline nomeado (`HUB_HEALTH_TIMEOUT_SECS`, default 120 s). Prova: argv do build/restart asserido por campo e timeout nomeado com rollback; teste de `build_command_sibling_config` no docker_adapter (13 passed).
   - [x] Step 3 (done): cinco suítes focadas verdes — 116 passed (engine 58, spec 23, e2e_sim 10, run_workspace 12, docker_adapter 13), `git diff --check` limpo, commit com paths explícitos e report em `.superpowers/sdd/provision-prod-sync/report.md`; modo local inalterado provado pelas suítes existentes.
   - BAN-LIST: sync real em produção nesta rodada, push/merge/publish/deploy, media-stack, imagens `hub-executor:*` fora do rebuild fake, subagents.
   - [x] Fix round 1 (done): fonte do hub compose canonicalizada/contida (symlink externo recusado), `write_atomic` aplica permissões do destino/fonte antes do rename, rollback obrigatório em qualquer erro pós-escrita (inclusive leitura no meio e marcador), contenção do ancestral de destino no `stack_dir` + snapshot/rechecagem sha256 por arquivo com aborto nomeado em drift — 122 passed nas cinco suítes.
   - [x] Fix round 2 (done): contenção do pai antes de qualquer leitura no snapshot (teste discriminante com alvo externo 0000 atrás do symlink), gate `pre_rename` re-checando contenção+hash imediatamente antes do rename e verificação sha256 pós-rename com rollback; residual TOCTOU de um rename documentado (sem openat2) — 123 passed nas cinco suítes.
   - [x] Fix round 3 (done): pós-rename re-checa contenção do pai além do hash; rollback passa pela contenção do pai em toda escrita/remoção e registra limpeza pulada como erro secundário sem mascarar o primário (testes com hook trocando o pai no gate, decoy externo com conteúdo/mtime preservados); residual TOCTOU descrito como detectado pós-escrita, não eliminado — 125 passed nas cinco suítes.

# Frente mcp-skills-serve (branch `feat/mcp-skills-serve`, base `origin/develop@9d434a9`, worktree `.worktrees/nervature-mcp-skills`)

MS-1. [done] Servir a skill `hub-pipeline-deploy` embutida no MCP + corrigir o teste embedded stale e as assercoes de lista exata. Escrito: `src/mcp_hub_skill.rs` ganha `PIPELINE_DEPLOY_SKILL_NAME`/`PIPELINE_DEPLOY_SKILL_DESCRIPTION` (espelho exato do frontmatter)/conteudo via `include_str!`, `list_hub_skills()` devolve hub-context primeiro e pipeline-deploy depois (mesmo `source` `mcp_embedded` reaproveitado), `serve_hub_skill()` serve os dois por nome exato (InvalidName/NotFound intactos); `src/mcp_hub.rs` so ajusta o que assumia 1 embutida (guard de erro do `skills.get` cobre os dois nomes exatos e as descricoes de `skills.list`/`skills.get` nomeiam as duas — precedencia filesystem-vs-embedded e payload intactos, sem hardcode novo na composicao, que ja era generica via `list_hub_skills()`).
   - Teste stale (`tests/mcp_integration.rs`, embedded com skills dir vazio): ancoras conferidas no `SKILL.md` real — sairam `"nrv chat announce"`, `"nrv chat send"` e `"nrv chat wait"` separados (a skill remodelada traz os subcomandos como `nrv chat announce|send|wait`; `send` e `wait` separados nao existem mais) e entrou a forma pipe atual; as demais ancoras (`manager-`/`executor-`/`operator-`/`watcher-`, `--since`, `--token "$TOK"`, `status.md`) seguem presentes e foram mantidas. Listas exatas: `skills` ordenada = `["hub-pipeline-deploy", "nervature-hub-context"]`, `embedded_skills` na ordem do catalogo = `["nervature-hub-context", "hub-pipeline-deploy"]`. Cobertura nova no mesmo teste: `skills.get hub-pipeline-deploy` com dir vazio -> `source == "mcp_embedded"` e ancoras reais da skill nova (`nrv pipeline run`, `pipeline.trigger`/`pipeline.deploy`, `x-mesh-token`, `deploy: unchanged`, `PIPELINE_PUBLISH=1`, `hub-executor:trace-95538a3`).
   - Consequencia inevitavel alem do teste nomeado: assercoes de lista exata nos irmaos `embedded_skill_precedence_dedup_and_traversal_still_guarded` (mesmo arquivo), `skills_fallback_list_get_and_traversal_guard` e `skills_list_without_skills_dir_returns_embedded_only` (`tests/mcp_hub.rs`) e o catalogo unitario `list_exposes_exactly_the_two_embedded_skills` (`tests/mcp_hub_skill.rs`, renomeado de `..._the_embedded_hub_context_skill`) atualizadas para as duas embutidas nas mesmas ordens.
   - Prova: pendente gate do gestor (executor nao compilou nem rodou teste, regra do operador); `git diff --check` EXIT=0 e `rustfmt --edition 2021 --check` EXIT=0 nos arquivos tocados, exceto 1 diff pre-existente em `tests/mcp_hub_skill.rs:67` fora das regioes tocadas.
BAN-LIST: merge/push/deploy sem ok; tocar em outra worktree/mains; `git add -A`; token em log/argv.
MS-D1. [done] Deploy do serving MCP das duas skills (2026-12-14): gate do gestor `cargo test --test mcp_integration --test mcp_hub --test mcp_hub_skill` = 23 passed/0 failed (inclui o embedded antes stale, agora verde); merge ff + push `974e0a4`; dogfood `hub-deploy apply` exit 0 nas 3 instancias (imagem `nervature:local-974e0a4`, snapshots do script com sha em `<stack>/hub-data/backups/` e `~/.local/state/nervature/hub-deploy-backups/`). `skills.get hub-pipeline-deploy` servido embutido nas 3. Follow-up nao-bloqueante (reviewer): `HUB_CONTEXT_SKILL_DESCRIPTION` nao espelha mais o frontmatter atual da hub-context — espelhar ou corrigir a alegacao de espelho em src/mcp_hub_skill.rs:38-42.

# Frente provision-image-only (branch `feat/provision-image-only`, worktree `.worktrees/nervature-provision-image-only`) — engine só com imagens publicadas

PIO1. [done] Spec `docs/superpowers/specs/2026-12-13-provision-image-only.md`.
   - [x] Step 1 (done): campo `image` opcional por perfil em `Profile` (`src/provision_spec.rs`, shape validado: não-vazio, sem espaço) + precedência única em `build_anideck_env` (`EVENT_HUB_INPUT_ANIME_IMAGE` > `ANIME_IMAGE` > `image` do perfil > erro nomeado "profile anideck requires an image"). Prova: `tests/provision_spec.rs` (24/0, +1 `profile_image_is_optional_but_must_be_a_trimmed_registry_reference`) e 2 testes novos no engine (override do contexto vence; sem imagem falha nomeado antes de qualquer compose, com summary persistido).
   - [x] Step 2 (done): checkout/clone do AniDeck removido do act — `AniDeckCloner`/`GitAniDeckCloner`/`checkout_anideck`/credencial git/`ANIDECK_REPO_DEFAULT`/`ANIDECK_DIR_NAME`/`BuiltinCtx.cloner`/`AniDeckPlan.checkout_dir` deletados; `.env` não grava mais `ANIME_DIR`/`ANIME_REPO`; `ANIME_IMAGE` vem da imagem declarada (default `anideck-api:local` morreu). Prova: `tests/provision_engine.rs` `provision_uses_the_published_image_and_creates_no_app_checkout` (positivo: `ANIME_IMAGE` do manifesto; negativo: sem `anideck/`, sem `anideck.cloning`, sem `ANIME_DIR`/`ANIME_REPO`, sem `--build`) e `tests/provision_e2e_sim.rs` com `assert_no_checkout` nos fluxos anideck e falha de `up`.
   - [x] Step 3 (done): cinco suítes focadas verdes num comando, EXIT=0 — `provision_engine` 66/0, `provision_spec` 24/0, `provision_e2e_sim` 10/0, `run_workspace` 12/0, `docker_adapter` 13/0 (125 passed, 0 failed); `git diff --check` EXIT=0; `rustfmt --check` sem diff novo (29/29 hunks do engine iguais à base); grep de runtime sem referência ao repo do AniDeck como fonte de build (0 em `src/`); commit único desta frente com paths explícitos. Report em `.superpowers/sdd/provision-image-only/report.md`.
   - BAN-LIST: git clone/build de app, push/merge/publish/deploy, media-stack, `/opt/stacks`, imagens `hub-executor:*`, subagents.

# Frente provision-subnet (branch `feat/provision-subnet`, worktree `.worktrees/nervature-provision-subnet`) — subnet alocada por run

PSN1. [done] Spec `docs/superpowers/specs/2026-12-13-provision-subnet.md`.
   - [x] Step 1 (done): `CidrV4`/`allocate_media_subnet`/`NetworkSubnetSource` em `src/docker_adapter.rs` (pool `172.28.0.0/16`, /24 sequencial pulando sobreposição, exaustão nomeada) + `apply_media_net_subnet` em `src/provision_engine.rs` fail-closed ligado no seam `src/pipelines.rs` (bollard `list_networks` via `DockerNetworkSubnets`). Prova: `subnet_allocator_carves_free_slash_24_skipping_occupied`, `cidr_parse_normalizes_and_overlap_is_bidirectional`, `network_subnet_failure_fails_closed_before_any_compose_call`, `network_subnet_application_allocates_free_slash_24_from_fake_list`.
   - [x] Step 2 (done): whitelist com prefixo `<o1>.<o2>.*` da subnet alocada substitui o `172.*` genérico (`derive_whitelist_for_subnet`; fallback só sem subnet) e `MEDIA_NET_SUBNET` sai no `.env` e nas requisições compose; `ensure_bind_sources` cria `<DOWNLOAD_DIR>/complete|incomplete` 0755 antes do up. Prova: `whitelist_with_allocated_subnet_replaces_generic_172`, `provision_with_allocated_subnet_exports_it_and_derives_whitelist`, `UpSnapshot` do `provision_e2e_sim` (complete/incomplete no instante do up + modo 0755).
   - [x] Step 3 (done): cinco suítes focadas verdes num comando, EXIT=0 — `provision_engine` 70/0, `provision_spec` 24/0, `provision_e2e_sim` 10/0, `run_workspace` 12/0, `docker_adapter` 15/0 (131 passed, 0 failed); `git diff --check` EXIT=0; grep sem `172.*` no ramo alocado/`whitelist_for`; commit único com paths explícitos; report em `.superpowers/sdd/provision-subnet/report.md`.
   - [x] Round 2 (done): alocador passa a escolher `/16` livre em `172.16.0.0/12` (segundo octeto 16..=31, primeiro sem overlap; esgotamento só com os 16 tomados) — falha real do run 33 por `/16` órfão ocupando todo o pool antigo. `MEDIA_NET_SUBNET` recebe o `/16` e o whitelist segue derivando `<o1>.<o2>.*` da subnet alocada. Prova: `subnet_allocator_carves_free_slash_16_skipping_occupied` (vizinhos `/16` pulados, `/24` dentro de `/16` bloqueia o `/16`, fora do pool ignorado, exaustão só com 16/16), `whitelist_with_allocated_subnet_replaces_generic_172`, `provision_with_allocated_subnet_exports_it_and_derives_whitelist`, `network_subnet_application_allocates_free_slash_24_from_fake_list` e sim E2E com `MEDIA_NET_SUBNET=172.19.0.0/16`; cinco suítes 131/0.
   - BAN-LIST: push/merge/publish/deploy, media-stack, `/opt/stacks` real, imagens `hub-executor:*`, subagents.

# Frente stage-env-precedence (branch `fix/stage-env-precedence`, worktree `.worktrees/nervature-stage-env-fix`) — override do environment selecionado vence o processo do hub

SEP-1. [done] `stage_env` em `src/pipelines.rs`: não empurrar variável do processo do hub quando o nome já está em `env_overrides` (override do pipeline selecionado vence); inputs seguem por último.
   - [done] Teste de regressão em `pipelines.rs`: nome com override vence processo, nome sem override segue vindo do processo, com isolamento/restauração de env. RED medido antes do fix: 1 teste, 0 passed/1 failed (`left: Some("from-hub-process")`, `right: Some("from-selected-environment")`).
   - [done] GREEN depois: `cargo test --lib pipelines::` = 22 passed/0 failed/196 filtered; suítes do provision engine (`provision` 12/0, `provision_e2e_sim` 10/0, `provision_engine` 70/0, `provision_spec` 24/0, `run_workspace` 12/0) = 128 passed/0 failed; `git diff --check` EXIT=0; rustfmt sem diff novo nas regiões tocadas; commit único com paths explícitos; report em `.superpowers/sdd/stage-env-precedence/report.md`.
   - BAN-LIST: push/merge/deploy, media-stack, `/opt/stacks`, subagents, `git add -A`.

# Frente provision-executor-scripts (branch `fix/provision-executor-scripts`, worktree `.worktrees/nervature-provision-executor-scripts`) — seam transmission-add

PES2. [done] Spec `docs/superpowers/specs/2026-12-13-provision-executor-scripts.md`.
   - [x] Step 1 (done): gravar HUB_SCRIPTS_DIR absoluto no .env gerado (erro nomeado se scripts ausentes). Prova: RED 4/73 falharam no provision_engine antes do fix (`HUB_SCRIPTS_DIR` ausente e ProvisionStack subindo sem scripts); GREEN 73/0; testes novos provam path absoluto existente, lista fechada de chaves (só o acréscimo) e falha nomeada pré-up sem chamada compose nem `.env`.
   - [x] Step 2 (done): promoção reescreve HUB_SCRIPTS_DIR para o destino real. Prova: teste de sync com destino com `.env` do run apontando o workspace; promovido tem `<stack_dir>/executor/scripts`, sem vazar path do run, demais chaves/lines byte-idênticas, backup preserva o `.env` antigo; caso sem a chave também grava o destino.
   - [x] Step 3 (done): suítes focadas verdes — `provision` 12/0, `provision_e2e_sim` 10/0, `provision_engine` 73/0, `provision_spec` 24/0, `run_workspace` 12/0 (131 passed/0 failed, EXIT=0); `git diff --check` EXIT=0; rustfmt sem diff novo nas regiões tocadas; commit único com paths explícitos; report em `.superpowers/sdd/provision-executor-scripts/report.md`.
   - BAN-LIST: push/merge/publish/deploy, media-stack, `/opt/stacks` real, imagens `hub-executor:*`, subagents.
# Frente engine-access-url (branch `fix/engine-access-url-v2`, base `912bd48`)

EAU-1. [done] Correção dos findings do review do patch LAN-aware (`912bd48`): helper único `resolve_access_base(ctx, values)` usado por `SONARR_BASE` no `.env` e pelo verify (override explícito > label do perfil + LAN_DOMAIN > loopback); verify exibe a URL efetivamente sondada e, no modo LAN, o prober TCP conecta em `127.0.0.1:<porta>` com `Host: <label>.<lan>` (inspector exibe a base resolvida); matriz de testes cobre LAN_DOMAIN, label sem LAN, LAN sem label, override nos dois lados e linha/probe LAN.
   - Prova: cinco suítes focadas EXIT=0 — provision_engine 76/0, provision_spec 24/0, docker_adapter 15/0, run_workspace 12/0, provision_e2e_sim 10/0 (total 137 passed, 0 failed); `git diff --check` limpo; commit único com paths explícitos, sem push.
   - BAN-LIST: push/merge, media-stack, subagents, checkout principal.

# Frente provision-subnet-pool (branch `feat/provision-subnet-pool`, worktree `.worktrees/nervature-provision-subnet-pool`) — reuso de subnet no seam + pool expandido

PSP1. [done] Spec `docs/superpowers/specs/2026-12-13-provision-subnet-pool.md`.
   - [x] Step 1 (done): seam reusa MEDIA_NET_SUBNET do .env do run antes de alocar; teste com fonte falhando prova que não lista/aloca.
   - [x] Step 2 (done): alocador cai para /16 livre de 10.0.0.0/8 ao esgotar 172.16/12 (overlap parcial e exaustão total testados).
   - [x] Step 3 (done): suítes focadas verdes (docker_adapter 16/0, provision_e2e_sim 10/0, provision_engine 83/0, provision_spec 24/0, run_workspace 12/0; total 145 passed, 0 failed), commit explícito, report em `.superpowers/sdd/provision-subnet-pool/report.md`.
   - BAN-LIST: push/merge/publish/deploy, media-stack, `/opt/stacks` real, imagens `hub-executor:*`, subagents.

# Frente nginx-normalize (branch `fix/nginx-recreate-after-anideck-healthy`, worktree `.worktrees/nervature-nginx-normalize`) — recreate do nginx apos o app healthy no provision_stack

NN1. [in progress] Passo deterministico unico no act do provision_stack: apos o servico app healthy (probe interno ServiceHealthProbe do act), `up -d --no-deps --force-recreate nginx` uma vez, antes do verify_stack; sem loop/retry ate passar; falha de probe ou do recreate e FAIL nomeado com evidencia do act.
   - [done] Step 1: RED no harness existente de tests/provision_engine.rs (FakeTransport + fake ServiceHealthProbe): recreate chamado exatamente 1x apos up quando app healthy; nenhuma chamada quando nunca healthy (timeout nomeado); falha do recreate nomeada. Prova: 3 testes novos falharam pelo motivo esperado (sem recreate, sem timeout nomeado) sobre 86 do modulo.
   - [done] Step 2: implementacao em src/provision_engine.rs (helper generico de espera por servico reusando o padrao do hub; timeout NGINX_NORMALIZE_TIMEOUT_SECS default 180).
   - [done] Step 3: suites focadas verdes medidas (provision_engine 86/0, provision_e2e_sim 10/0), grep de dominio zero nas linhas adicionadas (so o metodo pre-existente `plan.anime()`), cargo clean ao fim; commit explicito na branch fix, sem push/merge.
   - BAN-LIST: push/merge/deploy, media-stack, sem mudar a semantica do verify raso, sem loop/retry-ate-passar.

# Frente bootstrap-warp (branch `fix/bootstrap-fresh-warp-registration`, worktree `.worktrees/nervature-bootstrap-warp`, base `e16a5c8`) — warp.conf fresco no bootstrap do clone

BW1. [in progress] No `ensure_vpn_warp_conf` (branch default `vpn/warp.conf`), o conf preservado do clone nao e' mais mantido ate o up: e' removido antes do registro e a identidade WARP e' registrada fresca pela seam existente (scripts/warp-register.py), antes de config/up; falha do registro e erro nomeado pre-up, sem up com conf stale. Branch custom de `VPN_CONF` intocada.
   - [done] Step 1: RED no harness existente — teste de warp preservado vira registro fresco (conteudo STUB do runner, nao o preservado); falha de registro com preservado presente nomeia o erro e nenhum compose e' chamado. Prova: 2 testes novos falharam pelo comportamento atual (conf preservado intacto ate o up).
   - [done] Step 2: implementacao minima na seam interna do engine (sem hook de manifesto).
   - [done] Step 3: suites focadas verdes medidas (provision_engine 87/0, provision_e2e_sim 10/0), grep de dominio zero nas linhas adicionadas do src, cargo clean ao fim; commit explicito na branch, sem push/merge/deploy.
   - BAN-LIST: push/merge/deploy, media-stack, remendo operacional no dual, retry ate janela saudavel.

# Frente builder-player (branch `fix/builder-player-env`, worktree `.worktrees/nervature-builder-player`, base `14710b1`) — input PLAYER declarado chega ao .env gerado

BP1. [in progress] No `build_anideck_env`, o input declarado `PLAYER` (seam `EVENT_HUB_INPUT_PLAYER`, igual as demais chaves ja inseridas) e' inserido no `.env` gerado do bloco anime quando presente, validado 0/1 com erro nomeado fora disso; ausente, nenhuma chave (comportamento atual inalterado). O compose do consumidor deriva o recurso do player de `PLAYER`.
   - [done] Step 1: RED no harness existente — PLAYER=0 e PLAYER=1 chegam ao .env gerado; ausente nao gera chave; valor invalido falha nomeado antes de qualquer compose. Prova: 2 testes falharam pelo motivo esperado (chave ausente no .env gerado) e o de ausente ja verde como pin de regressao.
   - [done] Step 2: insercao minima em src/provision_engine.rs no padrao das chaves vizinhas validadas (ANIME_IMPORT_MODE).
   - [done] Step 3: suites focadas verdes medidas (provision_engine 90/0, provision_e2e_sim 10/0), grep de dominio zero nas linhas adicionadas do src, cargo clean; commit explicito na branch, sem push/merge/deploy.
   - BAN-LIST: push/merge/deploy, media-stack, hook de manifesto novo, default silencioso novo.

# Pendências técnicas registradas (2026-12-15, pós-garantia E2E do provisioner) — implementar depois

PRE-1. [done] Preflight do provision act: falhar nomeado e ANTES de qualquer compose quando a imagem sibling `docker:27-cli` (constante `SIBLING_IMAGE` em `src/docker_adapter.rs`) nao estiver presente no daemon. Hoje o 404 so aparece no meio do act (run 43 do dual: `cannot create sibling compose container: No such image: docker:27-cli`; a imagem tinha sido removida por prune alheio e o destrave foi pull manual operacional, nao codigo).
   - Aceite: teste nos fakes existentes provando (a) imagem ausente -> erro nomeado de preflight com zero chamadas compose; (b) imagem presente -> segue o fluxo atual sem mudanca.
   - Nota: o refresh do `vpn/warp.conf` stale ja esta resolvido no bootstrap (fix 14710b1); nao duplicar essa correcao aqui.
   - [done] Step 1: RED nos fakes existentes em `tests/provision_engine.rs` — imagem ausente falha nomeado (imagem + pull) com zero compose, antes/durante/depois; imagem presente segue o fluxo atual. Prova: `cargo test --test provision_engine preflight` = 3 testes novos FAILED pelo comportamento atual (nenhuma query de presenca; ausente segue o fluxo completo com compose).
   - [done] Step 2: implementacao minima — query de presenca no seam `ComposeTransport` (default presente nos fakes antigos; `DockerComposeTransport` usa `inspect_image` do bollard, 404 = ausente), checagem no estagio `preflight` do `ProvisionStack` com fallback no inicio do arm do act quando a secao nao esta presente. Escopo final apos os addendums: `SyncStack` e `VerifyStack` cobertos nos tres caminhos (preflight rotulado, fallback do arm do act, fallback sem act) com testes dedicados por caminho, sem follow-up pendente neste contrato; a inclusao do VerifyStack foi ratificada pelo operador (decisao id79, veredito tecnico id74) apesar do stop id61 — desvio de processo registrado no contrato da frente. Prova: os 3 testes do Step 1 verdes (`cargo test --test provision_engine preflight` = 3 passed).
   - [done] Step 3: suites focadas verdes medidas (`provision_engine` 109/0, `provision_e2e_sim` 10/0), `git diff --check` limpo, hunks desta frente limpos no `cargo fmt --check` (a base ja acumulava diffs de fmt pre-existentes fora dos hunks, nao reformatados aqui), `cargo clean` so do target da worktree; commit explicito na branch, sem push/merge/deploy.
   - Spec: nenhuma regra PRE-1/SIBLING_IMAGE em `~/projects/specs` (dominio provision e' `media-stack/provision.md`, sem a regra) — divergencia spec x comportamento sinalizada ao manager; fonte e' este item + contrato da frente.
   - Addendum do manager (mapa executor-2, base b10b358): check fica no engine (preflight), nao em pipelines; qualquer Err da query recusa nomeando imagem+causa+pull; TOCTOU check->create_container aceito com o erro nomeado atual como rede de seguranca; escopo fechado no funil `run_sibling` (legado command/docker_plugin fora, teardown intocado). Ordem critica do Sync (writes de `apply_production_sync` antes do rebuild sibling): o mesmo check cobre o `SyncStack` no preflight + fallback do act, antes dos writes — RED/GREEN proprios com prova por ponto. Medido no addendum: RED `cargo test --test provision_engine sibling_image` com os 2 testes de Sync FAILED por nenhuma query; GREEN 6/6 filtrados + query-error pinado, suites `provision_engine` 113/0 e `provision_e2e_sim` 10/0. Pontos provados por teste: estagio preflight (provision e sync), fallback do arm do act sem secao preflight (provision e sync), fallback sem act (provision e sync — teste de sync pinado verde direto, o guard ja cobria Sync), erro de query nomeado (imagem+causa+pull); presente mantem o fluxo atual (teste dedicado + suites existentes verdes). Addendum 2 do manager: os dois caminhos (preflight rotulado e fallback do arm) estao garantidos no codigo e provados nos fakes, com query unica nas sections default via flag `sibling_preflighted`; suites finais 114/0 + 10/0.
   - Addendum condicional do manager (reabertura sobre 1905d70): (1) RED do gap no SyncStack (ausente + erro de query) — ausente ja medido no ciclo do addendum 1, erro de query pinado verde (helper ja nomeava Err); (2) extensao minima ao SyncStack nos 3 caminhos antes de qualquer write/compose (feito em afa4ac6/948b91c); (3) assertivas zero-writes do sync (snapshot da arvore byte-identico + marker ausente nos 4 testes de recusa do Sync) e presente identico com query assertada; (4) VerifyStack avaliado: INCLUIR com o mesmo padrao + testes (decisao registrada ao manager, nao silenciosa) — RED medido (3 testes FAILED sem query) -> GREEN; decisao final do operador (id79): uniformidade gated RATIFICADA com o veredito tecnico id74 — o Verify permanece incluido neste contrato apesar do stop id61 (desvio de processo no contrato da frente), sem follow-up pendente; lacuna menor do fallback sem act do Verify fechada com 2 testes dedicados (ausente + erro de query nomeado, pins verdes sobre os guardas do fcb340f); (5) suites finais medidas (`provision_engine` 121/0 com os 2 testes novos do fallback sem act do Verify, `provision_e2e_sim` 10/0), diff-check limpo, hunks da frente limpos no fmt, cargo clean do target, commit empilhado em fcb340f e este arquivo na mesma acao.
   - BAN-LIST: push/merge/deploy, tocar main/develop ou outra worktree, reimplementar seams env-update de b10b358, duplicar refresh warp.conf de 14710b1, podar imagens `hub-executor:*`, builds abaixo de 10.5GiB livres.

TEL-1. [in progress] Telemetria estruturada por container no act: registrar no detalhe da run a timeline por servico — `StartedAt`, instante do healthy por probe, IPs nas redes relevantes e recreates/restarts executados pelo act — consultavel pela API detalhe da run (mesma superficie que expoe steps/outputs). Frente executor-1 (run telemetry-act, msgs id10/id14 do canal), base `a58e1e0` na branch `feat/act-container-telemetry`, worktree `.worktrees/nervature-telemetry-act`; mapa somente-leitura do executor-2 na msg id13 do canal. Desenho reportado ao manager antes de codar (inclui refinamento de descarrego na falha via coletor compartilhado drenado pela seam — proposta, decisao final do operador no fechamento).
   - [done] Step 1: RED nos fakes existentes — diff puro recreated/restarted/sem-mutacao, mapping do inspect (StartedAt, IPv6 separado, host-network vazio, zero-time e IP vazia normalizados D4), timeline do provision (healthy por servico com inicio/fim e ausencias explicitas, sem healthy inventado; before do nginx por label D3 com caso before-ausente negativo; filtro do sweep label OU prefixo D5), descarrego na falha, round-trip db/API com legado null. Prova: RED medido em duas camadas (docker_adapter 3 erros de compilacao; provision_engine 19 erros) antes da implementacao; testes committados junto dos marcos. Emendas D1/D2/D6 no spec aceite 4/5 antes do Step 3 (ja emendado).
   - [done] Step 2: `ServiceHealthProbe::snapshot`/`project_snapshots` (default p/ fakes legados) + impl bollard sobre o inspect existente; coletor no `BuiltinCtx` (dreno no wrapper `execute_builtin` D1(ii) cobrindo Ok de retorno cedo; cunhagem do Arc fora do closure blocking D1(i) e' do Step 3 na seam), registro no funil de healthy, sweeps e diffs de recreate/restart nos sites de mutacao; dedup D2 com `observed_at` e `container_id` de depois. Prova: docker_adapter 19/0, provision_engine telemetry 6/6, suites provision_engine 127/0 e provision_e2e_sim 10/0 medidas.
   - [done] Step 3: persistencia aditiva `ActionOutcome.telemetry -> ExecRun -> Evidence -> colunas telemetry (add_column) -> API stored_json -> SDK opcional + rebuild/commit do dist (D7)`, com `output` intacto; redact nos dois caminhos e disciplina de lock (D6); T-falha provando a linha do attempt no banco pelo caminho Err (condicao a). Prova medida: lib `seam_persists_telemetry_on_builtin_error_path` 1/0 contra fake docker unix-socket (vpn healthy persistido no attempt apos falha do full-up, IP redigido, sem healthy do app), pipelines_db 12/0, pipelines_api 5/0, pipeline_worker 20/0, provision_engine telemetry 6/0, docker_adapter 19/0, SDK build+typecheck+10 testes (1 skipped gated); fmt limpo nos hunks da frente (base ja acumulava diffs pre-existentes fora deles). Follow-up declarado (revisao X2/X3): teste Ok fim-a-fim pela seam e elo `finish_step` ponta-a-ponta antes da convergencia. Revisao final do diff pelo executor-2 em fila no manager.
   - Aceite: uma run de provisionamento produz a matriz equivalente a reconstruida via sampler ad-hoc no diagnostico do 502 (runs 44-47/50: vpn healthy, anideck ouvindo, IPs, recreate do nginx e janela do gate por container), sem script externo em `/var/tmp`. Prova por teste/fake nos Steps 1-3.
   - Evidencia: a matriz que provou a corrida de endpoint foi montada por samplers descartaveis do executor (logs em `/var/tmp/pe2e-prov2-evidence/diag-sampler*.log`); o engine hoje nao expoe essa timeline estruturada.
   - BAN-LIST: push/merge/deploy ate o ok do operador no fechamento; tocar o checkout principal `~/projects/nervature` ou outra worktree; evento inventado (ausente consta como ausente); reutilizar `output` p/ telemetria (quebraria o contrato string/SDK); `cargo clean` do target compartilhado do checkout principal; prune de imagens `hub-executor:*`; build pesado sem pre-check de disco (piso 11010048 KiB livres).

# Frente vpn-harden (branch `fix/vpn-warp-retry-on-dns-timeout`, worktree `.worktrees/nervature-vpn-harden`, base `971029da`) — espera nomeada pelo vpn healthy no act

VH1. [done] No `provision_act`, com VPN ligada: sobe so o servico `vpn` (`up -d --no-deps vpn`), espera o healthy pela probe interna de servico com teto nomeado `VPN_HEALTH_TIMEOUT_SECS` (default 600s) e so entao o `up` completo; timeout vira erro nomeado persistido, sem ciclo de re-registro (o gluetun ja reinicia a VPN a cada healthcheck falho — re-registrar nao muda o mecanismo, provado nos logs accA2/accA2R).
   - [done] Step 1: RED nos fakes existentes — healthy de primeira nao remedia; unhealthy transitorio cura na espera; persistente falha nomeada sem o up completo. Prova: 3 testes novos falharam pelo comportamento atual (sem pre-up do vpn; timeout caindo na espera do app).
   - [done] Step 2: implementacao minima na seam interna do act (helper generico de espera existente), sem hook de manifesto.
   - [done] Step 3: suites focadas verdes medidas (provision_engine 94/0, provision_e2e_sim 10/0), grep de dominio zero nas linhas adicionadas do src, df registrado, cargo clean; commit explicito na branch, sem push/merge/deploy.
   - BAN-LIST: push/merge/deploy, media-stack, loop infinito, prune de imagens etiquetadas ou hub-executor:*.

# Frente vpn-mock-seams (branch `fix/vpn-mock-builder-seams`, worktree `.worktrees/nervature-vpn-mock-seams`, base `b727cf7`) — seams do perfil VPN mockado no builder

MS1. [done] S1: leitura de `VPN_CONF` aceita tambem a forma declarada `EVENT_HUB_INPUT_VPN_CONF`; S3: `WG_MOCK_DIR` presente e' inserido no `.env` gerado (ausente nao insere); S2: profile dedicado via STACK nao alcanca (produto e enum fechado) — alternativa generica: overlays extras declarados por input anexados antes do nginx-conf, arquivo ausente no clone = bail nomeado.
   - [done] Step 1: RED nos fakes existentes — S1 declarado chega ao plano custom; S3 presente insere/ausente nao; S2 presente anexa na ordem, ausente lista intacta, arquivo ausente bail nomeado. Prova: 4 testes novos falharam pelos motivos esperados (sem leitura declarada, sem insert, sem anexacao); disco cruzou o piso no build do RED e voltou acima apos cargo clean do target da worktree congelada builder-env (so cache de build, nenhuma imagem pruned).
   - [pending] Step 2: implementacao minima nas seams existentes, sem hook de manifesto nem dominio novo.
   - [done] Step 3: suites focadas verdes medidas (provision_engine 99/0, provision_e2e_sim 10/0), grep de dominio zero nas linhas adicionadas do src, df registrado, cargo clean; commit explicito na branch, sem push/merge/deploy.
   - BAN-LIST: push/merge/deploy, media-stack, hardcodar fixture de consumidor no engine, prune de imagens.

# Frente vpn-preup-deps (branch `fix/vpn-preup-deps`, worktree `.worktrees/nervature-vpn-preup-deps`, base `89f6b81`) — pre-up da vpn traz as dependencias declaradas

VD1. [done] Remover `--no-deps` do passo de pre-up da VPN no `provision_act`: o compose resolve as dependencias declaradas do servico vpn sozinho (generico, sem nome de fixture no src); teto nomeado, passo unico e FAIL persistido mantidos.
   - [done] Step 1: RED nos fakes existentes — sem dependencia o argv do pre-up nao muda comportamento; com dependencia declarada ela consta da invocacao de pre-up e o healthy e' esperado sobre o par; persistente = FAIL nomeado sem up completo. Prova: teste do par falhou com argv ainda contendo --no-deps (comportamento atual nomeado).
   - [done] Step 2: remocao minima do `--no-deps` desse passo em src/provision_engine.rs.
   - [done] Step 3: suites focadas verdes medidas (provision_engine 99/0, provision_e2e_sim 10/0), grep de dominio zero nas linhas adicionadas do src, df registrado, cargo clean; commit explicito na branch, sem push/merge/deploy.
   - BAN-LIST: push/merge/deploy, media-stack, loop, retry ate passar, nome de fixture no engine.

# Frente builder-env (branch `fix/builder-env-invocation`, worktree `.worktrees/nervature-builder-env`, base `99c3079`) — env gerado ate o container

BE1. [in progress] Mapear a cadeia build_anideck_env -> .env do workspace -> sync/reescritas -> invocacao sibling do compose -> env do servico no render, com prova por elo; corrigir na seam existente generica para os declarados se a perda estiver no engine.
   - [done] Step 1: sonda RED/GREEN nos fakes — PLAYER=0 declarado chega ao env dos pedidos de up/recreate do compose (nao so o de config); declarado vizinho generico tambem. Prova: teste-sonda verde no codigo atual (cadeia do engine integra); perda localizada no compose do clone `develop` do consumidor (literal pre-fix), desenho reportado ao manager antes de codar o passo de producao.
   - [blocked] Step 2: correcao minima na seam honesta encontrada (invocacao le o .env gerado, ou reescrita preserva declarados), sem hook novo nem dominio novo — bloqueado no gate: cadeia completa reportada ao manager, decisao de desenho pendente.
   - [pending] Step 3: suites focadas verdes medidas, grep de dominio zero no diff do src, cargo clean; commit explicito na branch, sem push/merge/deploy.
   - BAN-LIST: push/merge/deploy, media-stack, mudar a derivacao do compose do consumidor.

FB-1. [pending] Feedback granular de progresso (%) no provisioner: expor no detalhe da run (e no render do `nrv pipeline run`) o progresso derivado dos eventos REAIS do act — stages e substeps concluidos sobre o total planejado (pre-up da vpn com a espera de healthy, up por servico, probes de saude, recreate de normalizacao, sync, verify) — em vez de so o `PROGRESS n/4` de stages ou linhas soltas de container.
   - Aceite: teste nos fakes com sequencia de eventos do act provando percentuais crescentes exatos no detalhe da run (nunca % inventado por tempo decorrido); em falha/timeout o ultimo substep concluido e a causa nomeada aparecem; durante esperas longas (ex.: teto de 600s do vpn healthy) o feedback mostra a fase atual nomeada, nao um % falso avancando.
   - Evidencia: runs manuais do operador (49 e 53) so mostram LINHAS de container e o stage atual, sem saber quanto falta; o act ja tem acesso direto aos eventos (starts/probes/steps de `wait_for_vpn_health`, normalize e verify), falta so expoe-los como progresso consultavel (inclusive via SDK `waitRun`).

BIND-1. [done] Telemetria por bind promovido no act de sync/up do destino: registrar nas `parts` do act, por rel promovido, o estado garantido antes de cada up/restore-up (`verificado-regular` / `recriado-byte-igual-da-copia-do-run-root` / `removeu-dir-vazio` / `bail nomeado`), para provar arquivo a arquivo que a garantia (B2) executou naquele create.
   - Aceite: testes nos fakes com transporte simulador-de-daemon (bind ausente no create vira diretorio e falha o mount; regular passa com bytes conferidos) provando por rel promovido o estado registrado e o conteudo byte-igual no momento do create — nao so na chamada; lista de binds derivada dos promovidos do sync com a exclusao do `.env` mantida; negativos de diretorio nao-vazio e outro tipo sem up.
   - Escopo: pretendido so `provision_engine.rs`+testes, zero pipelines/main/CLI — se o transporte precisar expor estado, parar e reportar antes de codar.
   - Contexto/gatilho: diagnosticada na (B3) (manager id187) e arquivada (ids193/194) porque a causa da run8 foi identidade de processo do hub (binario B2 nunca subiu), nao o engine; reabre se a rerun com hub B2 verificado por pid/porta falhar genuinamente no create, e vale como endurecimento nomeado antes de qualquer update gated contra destino de producao.
   - Distincao: TEL-1 (timeline por container no detalhe da run, canal telemetry-act) e outra pendencia — BIND-1 e por arquivo/bind promovido no filesystem do destino.
   - BAN-LIST: push/merge/deploy, `/opt/stacks/anime2` real.
   - Entrega (designacao operador id227, Alt-1 confirmada): lista de binds independente dos writes (`SYNC_PROMOTE_FILES` sem `.env` existentes no run_root na garantia), telemetria por bind nas parts com path absoluto resolvido + estado nos dois ups, ausente sem fonte = bail nomeado sem up. Prova: RED 4/4 antes (simulador mount-fail nos dois ups + telemetria ausente), GREEN depois — `provision_engine` 131/131 (T1-T4 + T1'/T2'/T6/T7 com simulador-de-daemon resolvendo o bind no create). Desvio registrado: as garantias (A) e (B2) eram insuficientes no create real (rollback apaga promovidos sem backup -> bind ausente no create vira diretorio do daemon); overlap de network do restore-up segue separado, fora deste item.
   - Revisao (B3-g2) (designacao operador id289): run11 falhou genuinamente no create mesmo com garantia executando (binds regulares promovidos, servicos anteriores do mesmo up montados OK, hub create vendo diretorio) e a telemetria nao constava do output da stage falha — localizada a perda: as linhas por bind vivem so nas parts, o retorno de erro do sync carrega apenas erro+note, o FailureSummary guarda tail de 40 linhas sobrescrito por attempt e o output da stage em erro e a string do erro. Entrega: telemetria dobrada nos dois retornos de erro do sync (falha do finish e do marker) + re-stat pos-falha por bind capturado antes do rollback (regular/diretorio-vazio/diretorio-nao-vazio/symlink/ausente via `symlink_metadata`), lista independente e garantia no topo do up mantidas por attempt/restore. Prova: RED 2/2 antes (telemetria ausente no erro nos dois caminhos), GREEN depois — dirigida de binds 13/13 e `provision_engine` 133/133. Diagnostico por eliminacao registrado: nenhum deleter engine-side entre garantia e create (auditoria de removals + mounts do fileset); fechamento residual pode ser isolamento de ator externo no destino reutilizado, nao codigo de engine.
   - Revisao (B3-g3) (designacao operador id323): run12 repetiu o paradoxo com pid B3-g2 verificado servindo (garantia verified-regular + re-stat pos-falha regular nos dois ups, daemon montou diretorio no create do hub nas attempts, servicos anteriores do mesmo up montados OK) — diagnostico por eliminacao: resolucao de path sem traducao no transporte (identity bind + `--project-directory` mesma string do stack_dir), nenhum deleter engine/transporte/fileset entre garantia e create (servicos anteriores montam so subpaths proprios; unico mount de events.json e o do hub ro), re-stat anterior pre-rollback do 1o up sem provar o instante do create nem o restore. Entrega: re-stat pos-up dentro de `up_destination_stack` logo apos o retorno do transporte (sucesso, exit!=0 e Err de transporte) por bind nas parts com o mesmo prefixo, dobrado no erro pela mesma fatia; lista independente e garantia no topo mantidas por attempt/restore (split por servico rejeitado e nomeado). Prova: RED 2/2 antes (linhas post-up ausentes no erro), GREEN depois — dirigida de binds 14/14 e `provision_engine` 134/134 (simulador-de-daemon com delecao entre garantia e create: T8' post-up=empty-directory no erro, T10' restore post-up=regular-file). REGRA DE PARADA registrada: esta e a ultima iteracao de instrumentacao genericamente autorizada; paradoxo regular+regular+diretorio-do-daemon nao dimensiona g4 por padrao — fechamento vai a experimento de isolamento fora do engine a desenhar manager+frente2, com decisao do operador p/ qualquer codigo alem disso. Overlap de network segue separado.

BIND-2. [pending] Estender a garantia do engine aos underlays aninhados do hub: tratar `hub-data/events.json` e `hub-data/proxy.json` no destino (targets aninhados dos binds `:/data/events.json:ro` e `:/data/proxy.json:ro` sob o bind-pai `${HUB_DATA:-./hub-data}:/data` do servico hub) com a mesma disciplina da garantia (B2)/(B3-g3) — regular intocado, diretorio vazio removido, ausente recriado apenas com fonte valida, nao-vazio/outro tipo bail nomeado sem up, telemetria por path nas parts.
   - Criterio registrado (decisao do operador id382): destino vivo de producao tem underlay regular mantido pelo hub em execucao (o mount de arquivo ro sobre o path aninhado e o estado normal dele); o risco e de destino fresco/seedado, onde o daemon cria diretorio no path aninhado quando o underlay nao existe como arquivo (confirmado F3+F1: `hub-data/events.json` e `hub-data/proxy.json` diretorios root-owned no preservado e na copia fresca herdada, nenhum dos dois na arvore da branch temp; erro integral source-naming com binds aninhados no config resolvido).
   - Contexto: causa das runs 9/11/12 fechada no underlay por discriminacao F3+F1 (manager id378); o fechamento da prova ENV2-6 e preparo do destino pelo harness (listar conteudo, remover underlays se vazios com STOP se nao-vazios, compare igual ao S0-novo). Este item e a extensao de engine correspondente, separada e pendente.
   - Decisao: operador decide antes de qualquer update gated contra destino de producao; ate la, nenhum codigo sob este item (regra de parada da (B3-g3) segue valendo).
   - Nota (matcher do inspector, designacao operador id548): a identidade por nome do `DockerStackInspector` tambem nao casava destinos com `NAME_PREFIX` customizado (containers `/env2seed-<servico>` vs projeto `env2-e2e-temp`) — permissao estritamente aditiva entregue em `docker_adapter.rs`: o matcher aceita label `com.docker.compose.project` == projeto sondado OU nome no criterio atual, sempre E running E porta publicada; nenhum match atual perdido, erro de listagem segue false silencioso nesta etapa. Prova: RED antes (matcher novo ausente; env2seed falso pelo nome), GREEN depois — `docker_adapter` 17/17 + `provision_engine` 141/141 (env2seed casa por label; negativos projeto/porta/running; legado por nome preservado). Este item BIND-2 segue [pending]: a extensao da garantia aos underlays continua decisao separada do operador.

DEST-2. [done] Sync promove o contexto do executor para destinos novos: o rebuild de `hub-executor:local` no sync precisa de `<dest>/executor/Dockerfile`, mas `plan_production_sync` so promove `executor/scripts/**` + compose + `SYNC_PROMOTE_FILES` — destino que nao e checkout completo (environment novo em maquina limpa) falha com `failed to read dockerfile: open Dockerfile: no such file or directory` (medido na run 67, 2026-12-16). Correcao: promover tambem `executor/Dockerfile` e `executor/runner.py` (unico COPY do Dockerfile) quando presentes na raiz do run, com o mesmo backup/rollback/contencao; fonte sem os arquivos mantem a falha nomeada atual. Spec: `spec/26-sync-promote-executor-context.md`.
   - [done] Step 1: RED medido no harness existente — runner fake `ExecutorContextBuildRunner` modela o `docker build` real (snapshot do contexto na chamada; exit 1 `failed to read dockerfile` sem o Dockerfile). Destino novo ausente falha com esse erro nomeado no unwrap do sync; destino-checkout existente ve os bytes OLD no snapshot do build (esperado NEW); pin de compatibilidade (fonte sem os arquivos mantem a falha nomeada do rebuild com rollback) ja verde antes do fix. Resultado dirigido: 1 passed, 2 failed, 149 filtered out (suite total 152 com os 3 novos), EXIT=101. Disco: disponivel pre-RED 11533896 KiB, projecao nomeada (2x os 80532 KiB medidos na frente DEST-1) 11372832 KiB acima do piso 11010048 KiB, sem `cargo clean`; custo medido do build RED 1384 KiB de `df`, disponivel pos-RED 11532512 KiB, piso nunca cruzado.
   - [done] Step 2: constante `SYNC_EXECUTOR_CONTEXT_FILES` (`executor/Dockerfile`, `executor/runner.py`) promovida em `plan_production_sync` quando presentes como arquivo regular na raiz do run, com `canonical_source_inside` (mesma regra do compose) antes de entrar no plano; backup/rollback/contencao/drift reusados sem mudanca via pipeline generico de `rels` (`write_sync_file`/`snapshot_destinations`/`rollback_sync_writes`); fora de `destination_bind_rels` (contexto de build, nao bind de compose); fonte sem os arquivos nao ganha recusa nova. Ban-list respeitada: so `src/provision_engine.rs` tocado nesta etapa.
   - [done] Step 3: GREEN dirigido 3/3 (destino novo ausente recebe `executor/Dockerfile`+`runner.py` byte-iguais a fonte vistos pelo build fake durante a chamada, rebuild sucede e up unico no destino canonico; destino-checkout existente recebe as versoes novas com OLD no backup; fonte sem os arquivos mantem a falha nomeada do rebuild com rollback, sem recusa nova no plano) e suite `provision_engine` completa 152/152 (149 do baseline + 3 novos), re-medida nos bytes finais apos os ajustes de formato, EXIT=0 nos dois comandos. `git diff --check` EXIT=0; `rustfmt --check` nos dois arquivos tocados = 67 diffs, identicos ao baseline pre-existente do HEAD (26 em `src/provision_engine.rs` + 41 em `tests/provision_engine.rs`), zero nas regioes tocadas (3 diffs iniciais do codigo novo corrigidos manualmente so nos hunks). Disco: disponivel inicial 11535748 KiB, pre-RED 11533896 KiB, final 11529196 KiB, piso 11010048 KiB nunca cruzado; projecao nomeada antes de cada cargo (RED medido 1384 KiB, GREEN 808 KiB de `df`), nenhum cargo simultaneo, sem `cargo clean` e sem podar nada (imagens `hub-executor:*` intocadas). Commit local com caminhos explicitos (`src/provision_engine.rs`, `tests/provision_engine.rs`, `TODO.md`, `spec/26-sync-promote-executor-context.md`) na branch `fix/sync-promote-executor-context`; merge/push em `develop` e deploy sao do gestor apos review.

DEST-3. [done] Sync semeia destino novo de environment e promove os compose files sempre: a primeira instalação de environment nomeado novo passou do rebuild (DEST-2) e morreu no up do destino com `open .../docker-compose.yml: no such file or directory` (run 68, 2026-12-16), porque o plano do sync so promove `docker-compose.hub.yml` entre os compose files que o `COMPOSE_FILE` do destino consome — desenho de destino-checkout que nao cobre destino ausente/vazio. Correcao: destino ausente antes do sync recebe a arvore da raiz do run (menos exclusoes de runtime: `.git`, `backup`, `hub-data` exceto underlays regulares, `anime-data`, `node_modules`, `__pycache__`, `target`) pelo pipeline existente de escrita/rollback; destino existente passa a receber sempre os `docker-compose*.yml` da raiz e os file-bind sources `proxy.json`/`transmission/on-torrent-done.sh` quando presentes. Spec: `spec/27-sync-seed-fresh-destination.md`. Gate final do gestor: E2E real install+update contra destino removido a ausente antes de declarar fechado.
   - [done] Step 1: RED medido no harness existente — suite completa 152 passed, 6 failed (os 6 novos: ausente sem compose no up; parcial sem compose/file-binds; existente com compose velho nao atualizado; symlink escapando nao recusado na semeadura; rollback pos-semeadura; underlay `hub-data` como diretorio), EXIT=101. Disco: pre-RED 11531784 KiB, custo do build RED 354976 KiB, pos-RED 11176808 KiB (margem 166760 KiB sobre o piso 11010048 KiB); projecao do GREEN (~custo do RED) cruza o piso — remedio nomeado antes de compilar: `cargo clean -p nervature` no target compartilhado.
   - [done] Step 2: plano por existencia do destino + promotes sempre em `plan_production_sync` (dono unico): flag `destination_existed` calculado em `sync_production` antes de `canonical_stack_dir` (qualquer entrada existente mantem o plano seletivo); destino ausente semeia a arvore da raiz via `collect_seed_files` (exclui `.git`/`backup`/`anime-data`/`target` no topo, `node_modules`/`__pycache__` em qualquer profundidade, `hub-data` exceto underlays regulares `events.json`/`proxy.json`; symlink escapando ou de diretorio recusado nomeado antes de qualquer escrita) reusando escrita/backup/rollback/contencao existentes; destino existente promove sempre os `docker-compose*.yml` regulares da raiz (com `canonical_source_inside`, hub dedupado) e os file-bind sources `proxy.json`/`transmission/on-torrent-done.sh` quando presentes.
   - [done] Step 3: GREEN nos bytes finais — suite `provision_engine` completa 158/158 (152 do baseline + 6 novos: ausente semeado com exclusoes provadas, parcial, update com backup, symlink escapando, rollback da semeadura, underlay `hub-data` como diretorio), EXIT=0, re-medida apos os ajustes de formato nos hunks (RED antes do fix: 152 passed, 6 failed, EXIT=101). `git diff --check` EXIT=0; `rustfmt --edition 2021 --check` nos dois arquivos tocados = 26 (src) + 41 (tests) diffs, identicos ao baseline pre-existente, zero nas regioes tocadas. Disco: inicial 11534656 KiB, pre-RED 11531784 KiB, pos-RED 11176808 KiB, final 11176444 KiB; projecao nomeada antes de cada cargo, um cargo por vez, `cargo clean -p nervature` no target compartilhado antes dos dois builds cujas projecoes cruzavam o piso 11010048 KiB (nunca cruzado), sem podar nada (imagens `hub-executor:*` intocadas). Commit local com caminhos explicitos (`src/provision_engine.rs`, `tests/provision_engine.rs`, `TODO.md`, `spec/27-sync-seed-fresh-destination.md`) na branch `fix/sync-seed-fresh-destination`; merge/push/deploy e o E2E real install+update contra destino removido a ausente sao do gestor apos review.
   - [done] Review-fix B1+B2 sobre o commit anterior (revisor independente): B1 — symlink em caminho incluido cujo alvo canonico resolve para arvore excluida (ex.: `notes/link -> hub-data/nervature.db`) agora recusado nomeado no coletor de semeadura (rel resolvido conferido contra `seed_file_included` antes de empurrar o rel; RED: o sync semeava os bytes de runtime sob o alias, suite 158 passed/1 failed EXIT=101 so no teste novo; GREEN: recusa nomeada com snapshot limpo, destino nem criado). B2 — cenario (c) agora mede DURANTE via `RecordingTransport` espelhado do (b) (bytes NOVOS regulares no instante do up; ja passava antes do fix, era cobertura faltante). Suite completa nos bytes finais 159/159 EXIT=0; `git diff --check` EXIT=0; rustfmt 26+41 identico ao baseline, zero nos hunks tocados. Disco: inicio da correcao 11173312 KiB, final 11171948 KiB, piso 11010048 KiB nunca cruzado (`cargo clean -p nervature` antes dos dois builds GREEN cujas projecoes cruzavam). Commit empilhado com caminhos explicitos (`src/provision_engine.rs`, `tests/provision_engine.rs`, `TODO.md`); merge/push/deploy e E2E real seguem do gestor.

DEST-4. [done] Sync aloca subnet propria para destino novo de environment: com a semeadura do DEST-3 no ar, a primeira instalação de environment novo (run 69, 2026-12-16) passou do rebuild e morreu no up do destino com `Pool overlaps` ao criar a rede — sem `.env` previo, o destino herda a `MEDIA_NET_SUBNET` da alocacao efemera desta run (172.16.0.0/16 medida), ocupada pela stack efemera de validacao ainda de pe; o `WHITELIST` do `.env` e o `rpc-whitelist` do settings promovido carregam o mesmo prefixo efemero errado. Correcao: destino novo ou sem `MEDIA_NET_SUBNET` recebe subnet recem-alocada (alocador existente por sondagem do daemon, fail-closed nomeado antes de escrever) carimbada no `.env` promovido, no `WHITELIST` e no `rpc-whitelist` do settings; destino com subnet propria segue intocado. Spec: `spec/28-sync-fresh-destination-subnet.md`. Gate final do gestor: E2E real install+update contra destino ausente.
   - [done] Step 1: RED medido no harness existente — `destination_subnet` dirigido: 1 passed (cenario c, pin de compatibilidade verde antes), 3 failed EXIT=101 (a/b promovem a subnet efemera 172.16.0.0/16 ate o up; negativo sem listagem sucedia). Disco: inicio 11146736 KiB, `cargo clean -p nervature` antes do build cuja projecao cruzava o piso 11010048 KiB (liberou 51 arquivos), pos-RED 11196408 KiB, piso nunca cruzado.
   - [done] Step 2: alocacao da subnet do destino no sync + carimbos em `.env`/`WHITELIST`/`settings.json` (dono unico em `sync_production`): a decisao roda uma vez antes do plano/escrita — destino com `MEDIA_NET_SUBNET` propria preserva sem listar; destino sem a chave recebe subnet recem-alocada via `existing_subnets`/`allocate_media_subnet` (fonte `DockerNetworkSubnets`, socket de `DOCKER_SOCKET` no env do ctx ou default da plataforma, seam de pipelines intocado) substituindo a efemera gerada no `MEDIA_NET_SUBNET` e no prefixo derivado (`subnet_whitelist_prefix`) de `WHITELIST` e do `rpc-whitelist` do settings promovido; listagem falhando = erro nomeado fail-closed antes de qualquer escrita; sem subnet nova, bytes identicos aos de hoje.
   - [done] Step 3: GREEN dirigido `destination_subnet` 4/4 (a/b carimbados com DURANTE no up, c pin byte-identico sem listar, negativo zero writes no destino); suite `provision_engine` completa 163/163 (159 do baseline + 4 novos) EXIT=0, re-medida apos os ajustes de formato nos hunks (RED antes do fix: 1 passed, 3 failed, EXIT=101). `git diff --check` EXIT=0; `rustfmt --edition 2021 --check` nos dois arquivos tocados = 26 (src) + 41 (tests) diffs, identicos ao baseline pre-existente, zero nas regioes tocadas. Disco: inicio 11146736 KiB, `cargo clean -p nervature` antes do build RED cuja projecao cruzava o piso 11010048 KiB, pos-RED 11196408 KiB, pre-GREEN 11145144 KiB (consumo externo entre medicoes), final 11141316 KiB, piso nunca cruzado, um cargo por vez, sem podar nada (imagens `hub-executor:*` intocadas). Commit local com caminhos explicitos (`src/provision_engine.rs`, `tests/provision_engine.rs`, `TODO.md`, `spec/28-sync-fresh-destination-subnet.md`) na branch `fix/sync-fresh-destination-subnet`; merge/push/deploy e o E2E real install+update contra destino removido a ausente sao do gestor apos review.

DEST-1. [done] Sync cria o destino do environment na primeira instalação: `canonical_stack_dir` exige `stack_dir` pre-existente, então a primeira instalação de um environment nomeado novo falha em `sync-stack` com `canonicalizing sync destination` (medido na run 66, 2026-12-16, destino `/home/ravi/teste/media-stack-teste` ausente). Correcao: criar o `stack_dir` declarado quando ausente (mkdir -p do proprio path) antes de canonizar, mantendo toda a contencao existente; destino existente como nao-diretorio segue erro nomeado sem up. Spec: `spec/25-sync-create-destination.md`.
   - [done] Step 1: RED medido no harness existente — `production_sync_creates_an_absent_nested_destination_on_first_install` FAILED com `canonicalizing sync destination /tmp/.tmpXXXX/nested/media-stack-teste` (unwrap em `tests/provision_engine.rs:4402`); pin `production_sync_refuses_a_regular_file_as_the_destination_without_up` ja verde antes do fix (recusa pre-existente). Resultado dirigido: 1 passed, 1 failed, 147 filtered out (suite total 149). Disco: projecao nomeada antes de cada cargo; remedios aplicados — `docker builder prune -af` (cache 814.8MB removido, 0 ativos, imagens intocadas) + `cargo clean -p nervature` no target compartilhado (46 arquivos) + `CARGO_INCREMENTAL=0` (215 deps Fresh provados no probe; incremental default de ~1GiB cruzaria o piso). Build RED (lib+bins+teste) custou 80532 KiB de `df`; disponivel pos-RED 11605272 KiB, piso 11010048 KiB nunca cruzado.
   - [done] Step 2: criacao em `canonical_stack_dir`: `stack_dir` ausente e criado com `create_dir_all` (mkdir -p do path declarado) antes de canonizar; existente nao-diretorio segue recusa nomeada (`sync destination <path> exists and is not a directory; refusing it`); existente diretorio byte-identico ao comportamento anterior; nenhuma garantia de contencao afrouxada.
   - [done] Step 3: GREEN dirigido 2/2 (destino aninhado ausente criado, `events.json` promovido byte-igual a fonte, up unico no destino canonico com o arquivo ja promovido no instante da chamada; arquivo-regular recusado com zero build/up) e suite `provision_engine` completa 149/149 (147 do baseline + 2 novos) medidas nos bytes do commit; `git diff --check` EXIT=0; `rustfmt --check` sem diff novo (26 src + 41 tests pre-existentes no HEAD, zero nas regioes tocadas). Execucao via `cargo build --test provision_engine` + binario direto (mesmo grafo lib+bins+teste e mesmo binario que `cargo test` executa; desvio nomeado: a projecao ex-ante do grafo completo ~1.52M KiB aparentes, ~2.5M KiB com incremental default, cruzava o piso mesmo apos `cargo clean -p nervature` + `docker builder prune -af`; custo medido em `df` das builds: RED 80532 KiB, GREEN 290836 KiB). Disco: disponivel inicial 11687228 KiB, final 11602096 KiB, piso 11010048 KiB nunca cruzado; um cargo por vez conferido (`pgrep -x cargo`/`rustc` = 0 entre invocacoes); imagens `hub-executor:*` intocadas (so build cache podado). Commit local com caminhos explicitos na branch `fix/sync-create-destination`; merge/push em `develop` e deploy sao do gestor apos review.

VERIFY-1. [done] Timing do verify: retry por porta dentro de `verify_impl` com deadline compartilhado `VERIFY_TIMEOUT_SECS` (default 180, padrao env dos timeouts irmaos, bail nomeado em invalido), poll `HUB_HEALTH_POLL` (1s) reusado, minimo de 1 sondagem por porta sempre, linhas finais ok/FAIL por porta inalteradas.
   - Contexto: logica anterior sondava cada porta uma unica vez sem janela (retry so do stage: 5 attempts x backoff flat 30s ~= 2min), expirando dentro do recreate do nginx do sync (que so espera a saude do hub) mesmo com ambas as portas saudaveis logo depois (runs 11/12/16); o normalize do provision ja esperava nginx healthy com teto de 180s na mesma transicao. Alternativas rejeitadas e nomeadas: ampliar attempts/backoff no manifesto (retenta o stage inteiro por sondagem) e esperar nginx dentro do sync (duplicaria o gate do verify — a espera de prontidao mora no verify).
   - Prova: RED 4/4 antes (retry/teto/invalido/inspector falhando por sondagem unica), GREEN depois — dirigida verify 8/8 nos bytes exatos do commit e `provision_engine` 138/138 (testes existentes de portas fechadas pinados com `VERIFY_TIMEOUT_SECS=0`, semantica de 1 sondagem/porta preservada; teto patologico attempts x teto nomeado no contrato).
   - Revisao C-alpha (designacao operador id467): fresta do override verbatim — `verify_url` devolvia o `SONARR_BASE` loopback preservado pelo merge (porta da alocacao de seed) para as duas linhas, sondando/exibindo o numero stale por 180s de retry enquanto o inspector usava as portas `NGINX_*` do destino; runs 11/12/15/16 liam-se como timing porque o numero de seed coincidia com a alt inspecionada. Correcao: no branch loopback de `resolve_access_base`, porta do `SONARR_BASE` != `NGINX_ALT_PORT` dos values trata como stale loopback (mesmo padrao do branch LAN): as duas linhas derivam das portas do `.env` do destino (display == sondado); porta igual mantem verbatim. Allocator stateless intocado (persistencia e o `.env` do destino preservado pelo merge, nao registry); derivar alt efemera e ler allocator/ctx seguem rejeitados e nomeados. Prova: RED antes (ambas as sondagens no override stale `32565` verbatim), GREEN depois — dirigida 5/5 (stale ignorado nas duas sondagens, igual verbatim, override explicito e LAN inalterados) e `provision_engine` 140/140.
   - Revisao timing-v2 (designacao operador id502): run18 com a C-alpha no ar falhou nas duas portas corretas do destino nas 5 attempts (sync completo, garantia+pos-up regulares, servicos anteriores do mesmo up montados OK, ambas as portas 200 pos-falha) — fome sequencial confirmada por codigo: o deadline compartilhado era consumido pelo loop sequencial da http (sondagem a cada 1s ate expirar) e a alt ganhava 1 sondagem no expiry, por attempt; o sync so espera a saude do hub, logo o recreate do nginx do destino e a transicao que a janela precisa cobrir. Correcao: rodizio por poll sob o mesmo deadline compartilhado (flags settled por porta, cada rodada sonda so as nao-assentadas, sleep `HUB_HEALTH_POLL` entre rodadas, minimo 1 sondagem/porta, linhas finais inalteradas; split por servico e garantia dentro do transporte rejeitados e nomeados). Prova: RED 2/2 antes (ordem sequencial faminta reproduzida no fake + contagens do negativo), GREEN depois — dirigida verify 8/8 nos bytes exatos e `provision_engine` 141/141 (duracoes diferentes http=5/alt=2 com ordem intercalada exata e alt sem re-sondagem apos assentar; negativo teto=1 http=2/alt=2 nomeando a mudanca de semantica do teste sequencial; T11/T12 e pinados teto=0 mantidos). REGRA DE PARADA registrada: telemetria regular+pos-up regular com daemon vendo diretorio no create (paradoxo provado pelo par) nao dimensiona iteracao nova por padrao — fechamento vai a experimento de isolamento fora do engine (manager+frente2, decisao do operador p/ qualquer codigo alem disso); overlap de network segue separado.

# Frente env-update FRENTE 1 — selecao de environment no setup-apply (executor-1-env-update, canal env-update, base `develop`)

Contrato (manager id 10, brief operador id 9): `nrv pipeline run setup-apply` poder ATUALIZAR environment existente sem tocar animes/dados. Local sem declaracao = comportamento atual byte-identico. Nunca disparar contra `/opt/stacks/anime2` real.
- ENVU-1. [done] Testes RED primeiro nos fakes (`tests/provision_engine.rs`): seam sempre efemero + environment desconhecido recusado; merge de `.env` do destino; up no destino + verify nas portas do destino; rollback + up de restauracao apos up tentada. Prova medida: `cargo test --test provision_engine -- <6 filtros>` = 0 passed / 6 failed, cada falha no comportamento atual exato (clone nomeado `custom-stack`, destino `18080` promovido, restore-up ausente, verify lendo portas efemeras). Testes do binario CLI entram com ENVU-5.
- ENVU-2. [done] Seam naming seguro (`src/provision_engine.rs::resolve_seam_plan`, `src/pipelines.rs`): `project_name` do clone de validacao sempre `media-stack-{run_id}`; nome do projeto do destino viaja em `environment_project_name` + env `ENVIRONMENT_PROJECT_NAME`; environment nomeado ausente do `provision.yaml` falha fechado nomeando o alvo (nunca fallback local silencioso). Prova: `seam_plan_never_names_*`/`seam_plan_respects_*`/`seam_plan_refuses_an_unknown_*` verdes.
- ENVU-3. [done] Merge do `.env` de destino no sync de producao (`merge_destination_env`): portas do destino (`NGINX_HTTP_PORT`/`NGINX_ALT_PORT`), `COMPOSE_PROJECT_NAME`/`NAME_PREFIX`/`HUB_EXECUTOR_NETWORK`/`SONARR_BASE`/`MEDIA_NET_SUBNET` do destino vencem quando presentes; segredos existentes (ex. `PLAYER_TOKEN`) preservados quando o gerado nao os traz; destino sem a chave (ou ausente) usa o gerado/`ENVIRONMENT_PROJECT_NAME`; backup+sha+rollback intocados. Prova: `production_sync_merges_the_destination_env_*` verde (positivo+negativo, backup byte-identico); impl. em `src/provision_engine.rs`.
- ENVU-4. [done] Compose up no destino + verify nas portas do destino: sync sobe o stack do destino (`up -d --force-recreate`, projeto/valores do `.env` ja fundido) e espera a saude do hub; `verify_stack` em producao le o `.env` do destino; em falha apos writes, rollback dos arquivos + up de restauracao (so quando um up foi tentado), nomeados no erro. Prova: `production_sync_rolls_back_and_restores_*` e `verify_reads_ports_from_the_destination_env_*` verdes; suite `provision_engine` 106/106 e `run_workspace` 12/12 medidas.
- ENVU-5. [done] CLI `--environment` (`src/bin/nervature-cli.rs`): flag valida contra `environments` declarado no `nerv.json` da pipeline; prompt select em TTY quando declarado e sem flag; sem declaracao/sem flag o corpo POST fica byte-identico; com selecao, `input.environment` viaja ao lado de `input.inputs`. Prova: binario CLI 63/63 (4 testes novos de environment: flag declarada/nao declarada, prompt unico em TTY, sem-declaracao nomeado, corpo com environment, parse do clap) + `nrv_pipeline_run` 22/22 + `nrv_pipeline_inputs` 20/20.
- ENVU-6. [done] Suites focadas verdes medidas: `provision_engine` 106/106, `run_workspace` 12/12, binario CLI 63/63, `nrv_pipeline_run` 22/22, `nrv_pipeline_inputs` 20/20, `provision_e2e_sim` 44/44, `pipelines_api` 20/20, `pipeline_worker` 4/4, `nerv_api` 10/10 (rodada final pos-formatacao nas cinco primeiras; workspace inteiro compilou com `cargo build --all-targets`). `git diff --check` EXIT=0; hunks proprios formatados (repo nao e rustfmt-limpo no HEAD — diffs pre-existentes intocados). Disco: `cargo clean` removeu 30.9GiB de `target/` apos o build amplo; servicos nao disparados contra `/opt/stacks/anime2` em nenhum momento (so fakes/tempdirs). Commit convencional com caminhos explicitos neste fechamento, sem merge/push.
- Dependencia declarada (gate executor-2, manager id 15): no `nerv.json` da setup-apply, `environments` e o mapa nome->env vars do `PipelineConfig`; a forma esperada e `{"local": {}, "anime2": {}}` (conjuntos vazios) — destino (`stack_dir`/`project_name`) vem sempre do `provision.yaml`, nunca do `nerv.json`; nada de `STACK_DIR`/`COMPOSE_PROJECT_NAME` no manifesto nerv. Ate essa declaracao existir no media-stack, flag/prompt ficam inertes la (erro nomeado se a flag for usada sem declaracao).
- BAN-LIST: `~/projects/media-stack`, `/opt/stacks/anime2` real, push/merge, `git add -A`, prune de `hub-executor:*`, builds com disco < 10.5GiB livres.
