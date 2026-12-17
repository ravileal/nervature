Leia /home/ravi/AGENTS-DEVELOPMENT.md inteiro antes de comecar.

# 37 — Progresso granular (%) do provisioner no detalhe da run e no `nrv pipeline run`

## Contexto

O backlog `FB-1` no `TODO.md` pede feedback granular de progresso (%) no
provisioner. Hoje o step builtin expõe apenas o marcador textual `PROGRESS
n/4 <stage>` (fases internas do builtin) em `pipeline_steps.output`; os
substeps reais do act (pre-up, config, vpn up/healthy, up, probes, normalize,
sync, verify) não aparecem estruturados, e durante esperas longas o operador
não sabe a fase atual nem quanto falta. O ato já atravessa os pontos reais
(`wait_for_vpn_health`, `wait_for_service_health`, `normalize_nginx_after_app_healthy`,
`apply_production_sync`, `rebuild_hub_executor`, `up_destination_stack`,
`verify_impl`), mas nada disso é exposto.

Critério de aceite do backlog:
- percentuais crescentes exatos derivados de eventos reais do act (nunca %
  inventado por tempo decorrido);
- em falha/timeout, o último substep concluído e a causa nomeada aparecem;
- durante esperas longas (ex.: teto de 600s do vpn healthy), mostrar a fase
  atual nomeada sem avançar percentual falso;
- consultável no detalhe da run e no render do `nrv pipeline run`, inclusive
  via SDK `waitRun`.

## Contrato

### 1. Estado estruturado por step (`progress`)

Campo JSON opcional em cada step de `GET /pipeline-runs/{id}` (e tipado no SDK):

```json
{
  "total": 8,
  "completed": 4,
  "percent": 50,
  "current": {"name": "vpn healthy", "waiting": true, "timeout_secs": 600},
  "last_completed": "vpn up",
  "failed": null,
  "done": false
}
```

- `total` = número de substeps do plano declarado pelo act para aquele step.
- `completed` = substeps efetivamente concluídos com sucesso observado.
- `percent` = `completed * 100 / total` (divisão inteira) **somente** se
  `total > 0`; `total == 0` ⇒ `percent: null`. Proibido derivar de tempo,
  heartbeat ou polling.
- `current` = substep ativo no momento (`name`, `waiting` bool,
  `timeout_secs` opcional quando a espera tem teto conhecido) ou `null`.
  Entrar/sair de espera atualiza só `current`, nunca `completed`/`percent`.
- `last_completed` = nome do último substep concluído (ou `null`).
- `failed` = `{"substep": <nome>, "cause": <causa nomeada>}` em falha/timeout
  do act/step; `null` em sucesso/execução normal. Causa deve passar pela
  redação de segredos já usada no step.
- `done` = `true` somente quando o plano terminou com `completed == total` e
  `failed == null`; após `done`, `current` é `null`.
- Step sem plano (commands legados, runs antigos) ⇒ `progress` ausente/null;
  comportamento atual intacto.
- Planos são condicionais aos fatos reais do act (ex.: só incluir `vpn up`/
  `vpn healthy` quando VPN habilitada; `app healthy`/`nginx recreate`/
  `nginx healthy` quando o flavor tem app/anime). Nada de contabilizar
  substep que não vai executar, e nada de pular substep planejado que
  executou sem concluir.

### 2. Planos e eventos reais (sem domínio hardcoded no mecanismo)

O coletor (`ProgressCollector` compartilhado no `BuiltinCtx`, no padrão de
`SharedTelemetry`, com snapshot final retido pelo seam para timeout) é
genérico: recebe `declare_plan`, `start/complete_substep`, `enter_wait`,
`fail_substep`, `fail_step`. Os nomes/labels vêm dos acts do
`provision_engine`; o mecanismo não conhece produto/serviço.

Planos mínimos por act (labels estáveis em inglês, derivados do código real):
- **provision:** `pre-up artifacts`, `run env`, `compose config`, e quando
  aplicável `vpn up`, `vpn healthy` (wait, timeout = teto real do
  `wait_for_vpn_health`), `stack up`, `app healthy` (wait), `nginx recreate`,
  `nginx healthy` (wait). A conclusão de cada substep só ocorre após a
  operação correspondente suceder (ex.: `vpn healthy` só completa depois do
  probe healthy real; timeout/falha marca `failed` com a causa existente).
- **sync:** `promote sync files` (ou equivalente real do `apply_production_sync`),
  `rebuild hub executor`, `destination up`, `hub healthy` (wait) — apenas os
  passos realmente executados pelo fluxo (local/produção).
- **verify:** um substep por porta/URL realmente sondada pelo round-robin do
  `verify_impl` (`probe <url>`); cada um completa quando aquela URL assenta,
  e a espera nomeia a(s) URL(s) pendente(s) com o deadline real. Falha/timeout
  preserva `last_completed` e nomeia `failed.substep` + causa.

`PROGRESS n/4 <stage>` atual continua sendo emitido como fallback compatível;
o novo estado não substitui o output textual legado.

### 3. Persistência, live e API

- Migração adiciona coluna nullable `progress TEXT` em `pipeline_steps`
  (`src/db/migration.rs`, padrão `add_column`), leitura no modelo da step.
- Novo helper `update_step_progress` em `src/db/pipelines.rs` atualiza o JSON
  somente enquanto `status='running'` (mesmo regime de
  `update_step_live_output`); no término (`finish_step`), o snapshot final é
  gravado junto de status/output/erro, congelando o estado.
- Atualizações de progresso durante a execução chegam ao worker pelo mesmo
  caminho de live output (canal/estrutura do seam builtin): cada transição
  real de substep deve ficar consultável no `GET /pipeline-runs/{id}` enquanto
  o step roda; nada de só no final. Em timeout, o seam drena o snapshot do
  coletor retido e grava com a fase atual, `last_completed` e `failed.cause`
  nomeado (`timed out ...`/erro real), respeitando redação.
- `step_json` (`src/api_pipelines.rs`) expõe `"progress": <objeto JSON>` ou
  `null`; não quebra campos existentes nem `--json`/`--detach`.
- SDK `sdk/test` (`src/types.ts`): adicionar tipo opcional do progresso em
  `PipelineStep`; `waitRun` continua retornando o `PipelineRunDetail` completo,
  agora com `progress` presente nos steps que o tiverem.

### 4. CLI `nrv pipeline run`

- `follow_run` prefere `step.progress` estruturado quando presente para o
  step corrente (e/ou transições), usando `completed/total/percent` e
  `current.name` diretamente; `parse_progress`/`stage_progress` atuais ficam
  como fallback para runs antigos/commands legados.
- TTY e pipe mostram o percentual real e o nome da fase; durante
  `waiting: true` mantém o mesmo percentual e mostra a fase nomeada (com teto
  quando houver), sem incrementar por tempo.
- Em falha/timeout, a mensagem de falha (`follow_failure_message`) inclui, se
  houver `progress.failed`, o substep falho, `last_completed` e a causa
  nomeada, além do erro/cauda atuais.
- `--json` continua imprimindo um único objeto final sem ruído no stderr;
  `--detach` intacto.

## Owner paths (por task)

Task 1 (engine + persistência + API):
- `src/provision_engine.rs`, `src/pipelines.rs`, `src/db/pipelines.rs`,
  `src/db/migration.rs`, `src/api_pipelines.rs`
- `tests/provision_engine.rs`, `tests/pipelines_db.rs`,
  `tests/pipelines_api.rs`, `tests/provision_e2e_sim.rs` (ajustes de
  compatibilidade se necessário)
- `TODO.md` (status/evidência desta frente)

Task 2 (CLI + SDK):
- `src/bin/nervature-cli.rs`, `tests/cli_follow_progress.rs`,
  `tests/nrv_pipeline_run.rs` (se necessário)
- `sdk/test/src/types.ts`, `sdk/test/test/fake-hub.mjs`,
  `sdk/test/test/sdk.test.mjs`
- `TODO.md`

## Ban-list

- `/opt/stacks/anime2` e Docker daemon real/produção; sem push/merge/deploy
  sem ok explícito do operador.
- Hardcode de domínio/produto/nome de serviço dentro do coletor genérico
  (planos/eventos ficam no act); `%` por tempo decorrido/timeout/heartbeat.
- Vazar segredos em `progress`/CLI (reusar redação existente); quebrar
  contrato de `--json`, `--detach`, commands legados ou runs antigos sem a
  coluna.
- Mexer na semântica de TEL-1 além de reutilizar o padrão de coletor; apagar/
  alterar testes existentes para acomodar regressão; `git add -A`.
- Disco: pre-check `df` antes de cargo; piso 11010048 KiB nunca cruzado; um
  cargo por vez; `CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/home/ravi/projects/nervature/target`;
  nunca podar `hub-executor:*`.

## Aceite (por task; medir antes/durante/depois, positivo e negativo)

1. **Task 1 — engine/coletor (RED→GREEN):** teste nos fakes com sequência
   de eventos do act provando `completed/percent` crescentes exatos
   (`total > 0`, aritmética exata), `current` nomeado durante espera longa
   sem mudar `percent` (positivo: fase nomeada presente; negativo: %
   inalterado), `done=true` só ao concluir tudo, falha e timeout preservando
   `last_completed` e nomeando `failed`/causa, e plano condicional sem
   substeps que não executam. Cobre provision (com/sem vpn, com/sem anime),
   sync e verify.
2. **Task 1 — persistência/API:** `update_step_progress` só grava com
   `status='running'`, `finish_step` congela snapshot final (inclusive falha/
   timeout), `GET /pipeline-runs/{id}` expõe `progress` (presente e correto
   durante/após; `null` em step legado sem progresso); teste de worker/seam
   prova que atualizações reais chegam ao detalhe antes do término.
3. **Task 2 — CLI:** com stub HTTP retornando progresso estruturado em
   estados antes/durante(espera)/depois/falha, render TTY e pipe mostram
   `completed/total`, `percent` e fase, mantendo `%` na espera; falha mostra
   substep/causa/last_completed; fallback textual antigo preservado; `--json`
   limpo e `--detach` inalterado.
4. **Task 2 — SDK:** teste do `waitRun` com progresso intermediário/final
   passa a carregar o tipo/campo no detalhe retornado; fixture antiga sem
   `progress` continua válida.
5. Suítes focadas verdes com números medidos; `git diff --check` limpo;
   rustfmt limpo nos hunks; commits locais com paths explícitos na branch
   `feat/fb1-granular-progress`; relatório com SHA/números/disco. Reviewer
   separado read-only e gate do gestor ficam fora do executor — item só vira
   `done` após review + gate.

## TODO (processo)

- [pending] Step 1 (Task 1): RED nos fakes do engine para plano/percentual/
  espera/falha/timeout provision+sync+verify.
- [pending] Step 2 (Task 1): coletor + eventos reais nos acts + migração/
  helper/step_json/seam live+timeout; GREEN + suítes focadas; commit.
- [pending] Step 3 (Task 2): CLI prefere progresso estruturado (TTY/pipe/
  falha/fallback/--json); testes RED→GREEN; commit.
- [pending] Step 4 (Task 2): SDK tipo + fixture/teste `waitRun`; suítes
  finais + fmt/diff-check; commit.
- [pending] Reviewer separado read-only por item de aceite + correções;
  gate do gestor e merge/push/deploy só com ok do operador.
