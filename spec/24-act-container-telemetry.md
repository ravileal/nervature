# TEL-1 — Telemetria estruturada por container no provision act

Leia `/home/ravi/AGENTS-DEVELOPMENT.md` inteiro antes de comecar.

- Contrato da frente: canal `telemetry-act`, mensagens id10 (frente do
  executor-1) e id14 (integracao do mapa do executor-2) do run
  `telemetry-act`; mapa somente-leitura na id13. Decisao final de
  fechamento: operador.
- Base: `a58e1e0` (origin/develop conferido), branch
  `feat/act-container-telemetry`, worktree
  `~/projects/.worktrees/nervature-telemetry-act`. Checkout principal
  `~/projects/nervature` intocado (diff nao relacionado pre-existente).
- Owner paths: `src/docker_adapter.rs` (snapshot via inspect existente),
  `src/provision_engine.rs` (coletor, funil de healthy, sweeps, diffs,
  `ActionOutcome.telemetry`), `src/destinations/command.rs` (`ExecRun`),
  `src/pipelines.rs` (seam Evidence), `src/db/pipelines.rs`,
  `src/db/migration.rs` (colunas via `add_column`), `src/api_pipelines.rs`,
  `sdk/test/src/types.ts` + `sdk/test/dist/types.d.ts` (rebuild D7),
  `tests/provision_engine.rs`, `tests/docker_adapter.rs`,
  `tests/pipelines_db.rs`/`pipelines_api.rs`, `tests/pipeline_worker.rs`
  (assinatura atualizada), `TODO.md` (TEL-1).
- Lacuna declarada (revisao X3, msg id52): o caminho Ok da seam com
  telemetria esta provado por construcao (dreno unico no Evidence) e
  pelos testes de engine/db/api, mas nao por um teste fim-a-fim Ok
  atraves da seam; teste Ok E2E e' follow-up antes da convergencia.
  O elo `finish_step` (step.telemetry) pela seam idem — o T-falha
  prova a linha do attempt (condicao a literal).
- Ban-list: push/merge/deploy ate ok do operador; tocar checkout
  principal/outras worktrees; evento inventado (observado, nunca
  readiness inferida); reusar `output` para telemetria; segredo/env no
  coletor; prune de imagens `hub-executor:*`; build pesado abaixo do
  piso de disco 11010048 KiB livres (pre-check `df` nomeado).
- Aceite (por item, com prova):
  1. Healthy: sucesso do funil unico `wait_for_service_health` registra
     instante + snapshot; servico sem probe nao ganha healthy inventado.
  2. Snapshot: StartedAt, restart_count, id e IPs por rede (IPv4/IPv6/
     gateway separados; host-network = mapa vazio explicito) do inspect
     existente, sem seam nova. Normalizacao D4: StartedAt zero do Docker
     (`0001-01-01T00:00:00Z`, com ou sem millis) vira ausente e string de
     IP vazia por rede vira ausente — nunca tempo/IP fantasma.
  3. Sweep final por projeto cobre servico sem wait (so snapshot).
     Filtro D5: label `com.docker.compose.project` OU nome com prefixo
     `<projeto>-` (sem a `/` inicial). No `up_destination_stack` o sweep
     usa o projeto do destino (variavel local da funcao), nao
     `ctx.project_name`.
  4. Recreate/restart do act provados por diff antes/depois de id e
     restart_count nos sites de mutacao (up completo, recreate do
     nginx, `up_destination_stack`). O `before` do nginx vem de
     `project_snapshots` casado pela label de servico (D3), nao por
     nome candidato; `before` ausente ⇒ nenhum evento recreated
     (assertiva negativa). Em recreated/restarted, `container_id` e o
     id DEPOIS e `before_container_id` o de antes. Dedup D2: snapshots
     dedupam por (kind, servico, container_id, observed_at) — sweeps em
     instantes distintos ficam; duplicacao cross-step
     provision×verify e' por desenho (evidencia por step).
  5. Persistencia aditiva: campo novo opcional do detalhe da run ate a
     API/SDK; `output` continua string; legado sem telemetria le como
     null. Descarrego (D1): o Arc do coletor nasce em `attempt_stage`
     ANTES do closure blocking e e' clonado para dentro do ctx, retido
     pela seam; drenagem no wrapper `execute_builtin` (apos o teardown)
     cobrindo tambem os Ok de retorno cedo e, no ramo Err, drenagem do
     Arc retido pela seam. Condicao (a): o T-falha prova a telemetria
     persistida na linha do attempt no banco pelo caminho Err ate o fim
     da seam, nao so o coletor em memoria. Condicao (b): `redact_secrets`
     sobre o JSON serializado nos DOIS caminhos, Ok e Err. Condicao (c):
     nunca snapshot/inspect segurando o mutex do coletor — coletar fora,
     gravar dentro (lock curto so no `record`). Condicao (d): healthy
     sem snapshot grava so `healthy_at` com nulls explicitos; sem probe
     continua falhando nomeado como hoje.
  6. Matriz equivalente a dos samplers do diagnostico do 502
     (vpn healthy, app ouvindo, IPs, recreate do nginx, janela do gate
     por container) provada por teste/fake, sem script em `/var/tmp`.
     Assimetria D8: fora do anime o app nao passa pelo wait do
     normalize — aparece so como snapshot (StartedAt/IPs), sem
     healthy_at; `healthy_at` carrega erro de ate ~1 poll (1s) de
     observacao. Timeout de stage (D8): drenagem parcial no instante do
     timeout; escrita posterior da thread detached nao e' persistida
     (declarado, nao pinado por corrida).
