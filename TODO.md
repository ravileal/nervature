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
- [done] Commit com paths explíticos `feat(anime2): prepare hub otel override`. Prova: `git show --stat` só com os 3 paths.

## Regras das frentes

- WS-only no chat de agentes: sem MCP, HTTP/SSE, `correlation_id` ou ack manual. `nrv chat join >> arquivo` é convenção do harness, não da CLI; `wait` é o caminho nativo do agente; `live` fica para humano com TTY.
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
