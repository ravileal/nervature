# CLI progress granularity (A+B) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task.

**Goal:** A barra do `nrv pipeline run` fica mais precisa: (a) o estágio mais longo (`provision`) ganha subpassos reais no progresso estruturado (pré-up artefatos separados, sync com `precreate` separado) e (b) a mensagem da barra mostra a fase/subpasso atual (inclusive `aguardando, teto Ns`), para a linha mudar a cada transição real mesmo quando `completed` não muda.

**Architecture:** O motor builtin (`src/provision_engine.rs`) já declara planos no `ProgressCollector` (estruturado, exposto em `step.progress`); afinamos os planos e as chamadas `start_substep`/`complete_substep` para refletir os passos reais que hoje ficam escondidos dentro de `pre-up artifacts` e `promote sync files`. A CLI (`src/bin/nervature-cli.rs`, branch `feat/cli-progress-bar` já nesta worktree) já mostra `{step} · {c}/{t} · {percent}%`; passa a acrescentar `· {phase_label}` quando há `current` ou `last_completed`.

**Tech Stack:** Rust; testes em `tests/provision_engine.rs` (motor) e `#[cfg(test)]` do binário (barra).

**Spec:** discussão de 2026-12-17; sem spec de domínio própria.

## Global Constraints

- Progresso estruturado é o contrato do FB-1: só transições reais; nada de invented progress nem elapsed-time.
- `PROGRESS n/total` textual das seções (`preflight/plan/act/verify`) NÃO muda; só o plano estruturado interno.
- CLI: `BarPlan` continua puro; `total == 0` nunca vira barra; caminho não-TTY/`--compact`/`--json` inalterado.
- A ordem do plano do `provision` tem de casar EXATAMENTE com a ordem real de execução em `provision_pre_up_artifacts` e no `provision_act`.
- Executor escreve código+testes e NÃO compila/roda (gate do gestor após reviewer).
- Worktree `~/projects/.worktrees/nervature-cli-progress-bar`, branch `feat/cli-progress-bar`; sem merge/push/deploy; commits locais por task.

## Review Focus

1. **Condicionalidade do plano:** com `VPN` ausente, `vpn warp conf`/`vpn up`/`vpn healthy` não entram no plano nem são marcados; com `profile.anime=false`, `app healthy`/`nginx recreate`/`nginx healthy` não entram. Total declarado == total concluído no fim.
2. **Falha no meio:** se `ensure_events_rendered` (1º subpasso) falha antes do complete, `failed.substep` nomeia o subpasso ativo e `last_completed` fica o anterior (nunca o novo).
3. **Ordem/contagem em teste:** todos os testes de progresso do motor que pinam `(total, completed, percent)` devem ser atualizados para a nova contagem; nenhum teste existente pode ser afrouxado (sem remover assertiva).
4. **Mensagem da barra em waiting:** `current.waiting=true` com `timeout_secs` precisa aparecer como `(aguardando, teto Ns)`; sem `current`/`last_completed`, a mensagem continua exatamente no formato atual (sem sufixo).
5. **Sync:** `precreate destination dirs` conclui antes de `promote sync files`; uma falha em `apply_production_sync` nomeia `promote sync files` como ativo e `precreate destination dirs` como último concluído.

---

### Task 1: Provision — subpassos reais de pré-up no plano estruturado

**Files:**
- Modify: `src/provision_engine.rs` (`provision_act`, `provision_pre_up_artifacts`)
- Test: `tests/provision_engine.rs` (atualizar contagens)

**Interfaces:**
- Consumes: `ProgressCollector::start_substep/complete_substep`, `ensure_events_rendered`, `ensure_bind_sources`, `ensure_vpn_warp_conf`, `ensure_transmission_settings`, `ensure_nginx_conf`.
- Produces: plano do `provision_act` na ordem:
  1. `"events render"`
  2. `"bind sources"`
  3. `"vpn warp conf"` (somente se `plan.vpn_enabled`)
  4. `"transmission settings"`
  5. `"nginx conf"`
  6. `"run env"`
  7. `"compose config"`
  8. `"vpn up"`, 9. `"vpn healthy"` (se vpn)
  10. `"stack up"`
  11. `"app healthy"`, 12. `"nginx recreate"`, 13. `"nginx healthy"` (se anime)
  - `provision_pre_up_artifacts`: para cada artefato, `start_substep(nome)` → função → `complete_substep(nome)`; `vpn warp conf` só quando `plan.vpn_enabled`. Remover `start/complete "pre-up artifacts"` do `provision_act`.
  - Totais resultantes: vpn+anime=13, sem vpn+anime=10, vpn sem anime=10, sem vpn sem anime=7.

- [ ] **Step 1: Ajustar `provision_act`/`provision_pre_up_artifacts`** conforme a lista acima.
- [ ] **Step 2: Atualizar testes de progresso do motor** em `tests/provision_engine.rs` — `provision_progress_advances_exactly_and_waiting_phase_keeps_percent` (:10363), `progress_conditional_plans_only_count_substeps_that_execute` (:10468), `progress_failure_preserves_last_completed_names_substep_and_redacts_cause` (:10505) e quaisquer outros que pinem os totais/nomes do provision. Para cada `snapshot_at`, recalcule `completed`/`percent` pela ordem real (percent = completed*100/total inteiro). Ex.: total 13, gate `config --quiet` fica em 6 (46%), `up -d vpn` em 7 (53%), `up -d` em 9 (69%), `up -d --no-deps --force-recreate nginx` em 11 (84%); esperas: vpn healthy 8 (61%), app healthy 10 (76%), nginx healthy 12 (92%); final 13/13 (100%). **Nenhuma assertiva pode ser removida** — só valores e nomes atualizados.
- [ ] **Step 3: Commit** `feat(provision): split pre-up artifacts into real progress substeps`.

### Task 2: Sync — separar `precreate destination dirs` no plano

**Files:**
- Modify: `src/provision_engine.rs` (`sync_production`)
- Test: `tests/provision_engine.rs` (atualizar contagens)

**Interfaces:**
- Consumes: `precreate_destination_dirs`, `apply_production_sync`.
- Produces: plano do sync de produção: `["precreate destination dirs", "promote sync files", "rebuild hub executor", "destination up", "hub healthy"]` (5); `precreate` com `start/complete` próprios antes de `apply_production_sync`; `promote sync files` cobre só o apply (start antes, complete depois). Totais 4→5 nos testes (`progress_sync_production_plan_success_failure_and_wait_timeout` :10576, `progress_sync_production_captures_transitions_at_each_fake_operation` :10796, `progress_sync_production_marker_write_failure_names_step_not_last_substep` :11037 e outros que pinem total do sync). Ex.: rebuild ativo → completed 2 (40%); `up -d --force-recreate` ativo → 3 (60%); `hub healthy` → 4 (80%); final 5/5.

- [ ] **Step 1: Implementar** a separação no `sync_production`.
- [ ] **Step 2: Atualizar testes** (valores/nomes; sem remover assertivas).
- [ ] **Step 3: Commit** `feat(provision): split sync precreate into its own progress substep`.

### Task 3: CLI — mensagem da barra com a fase atual

**Files:**
- Modify: `src/bin/nervature-cli.rs` (`progress_bar_plan`, ramo estruturado)
- Test: `#[cfg(test)]` do binário

**Interfaces:**
- Consumes: `StepProgress::phase_label()` (já existente: nome do current; `(aguardando, teto Ns)` quando waiting; `concluido (last)`; `ultimo: last`).
- Produces: no ramo estruturado, `message = "{name} · {completed}/{total} · {percent}%"` e, quando `progress.current.is_some() || progress.last_completed.is_some()`, acrescenta ` · {progress.phase_label()}`. Sem current nem last_completed, formato atual inalterado (para não introduzir "aguardando" quando o payload é mínimo).

- [ ] **Step 1: Testes que falham** (nomeados): `bar_plan_message_carries_current_substep` (current {name:"stack up", waiting:false} → mensagem contém "stack up"); `bar_plan_message_shows_waiting_timeout` (current {name:"app healthy", waiting:true, timeout_secs:180} → contém "aguardando" e "180s"); e o caso mínimo sem current/last segue sem " · aguardando".
- [ ] **Step 2: Implementar** o sufixo.
- [ ] **Step 3: Commit** `feat(cli): show the current substep in the progress bar message`.

### Task 4: TODO e registro

**Files:**
- Modify: `TODO.md`
- [ ] **Step 1: Registrar** PG-1..PG-3 com status e prova pendente do gate.
- [ ] **Step 2: Commit** `docs(cli): track the progress granularity front`.

## TODO da frente

- [ ] PG-1 — provision pré-up substeps + testes atualizados (Task 1).
- [ ] PG-2 — sync precreate substep + testes atualizados (Task 2).
- [ ] PG-3 — CLI mensagem com fase/subpasso + testes (Task 3).
Prova de todas: gate do gestor (`cargo test --test provision_engine progress` + `cargo test --bin nervature-cli bar_` + suíte).
