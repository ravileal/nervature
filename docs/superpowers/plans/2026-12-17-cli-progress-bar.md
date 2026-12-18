# CLI progress bar (A+) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** No `nrv pipeline run` em TTY, trocar o spinner por stage por uma barra de progresso determinada cuja posição usa o progresso granular do step corrente (`step.progress` do FB-1 ou o marcador legado `PROGRESS n/total`) com fallback para o x/y de stages; nada muda em pipe, `--compact` ou `--json`.

**Architecture:** Uma função pura `progress_bar_plan(steps: &[Value]) -> Option<BarPlan>` decide `{total, position, message}` a partir dos helpers que o follow já tem (`parse_step_progress`, `parse_progress`, `stage_progress`, `progress_percent`). O loop de `follow_run` mantém no máximo UMA `cliclack::ProgressBar` ativa: quando o plano muda de `total` (step novo com total diferente), encerra a anterior com o texto final e cria a nova; senão aplica `set_position`/`set_message`. Sem plano (nenhum total conhecido), cai no spinner atual. Toda a decisão é testável com um sink fake; `cliclack` só é tocado na fiação.

**Tech Stack:** Rust, cliclack (já dependência), o padrão `Prompter`/fake já existente no binário.

**Spec:** discussão de 2026-12-17 (A+ aprovada pelo operador); não há spec de domínio para o hub.

## Global Constraints

- Só TTY: `use_spinner`/`use_bar` exige `IsTerminal` em stderr e `!compact`; `--json` e pipe intocados (texto atual do x/y preservado byte a byte no caminho não-TTY).
- Uma única barra ativa por vez; nunca duas na tela.
- `position` sempre `<= total`; `total == 0` nunca vira barra (fallback texto).
- Granularidade máxima disponível sem tocar emissores: `step.progress` estruturado > marcador `PROGRESS n/total` > stages x/y.
- Executor escreve código+testes e NÃO compila/roda (gate do gestor após reviewer).
- Worktree `~/projects/.worktrees/nervature-cli-progress-bar`, branch `feat/cli-progress-bar`; sem merge/push/deploy.

## Review Focus

1. **Troca de total no meio do step** (step novo com `total` diferente): a barra anterior é encerrada com texto final (nunca some muda) e exatamente uma nova nasce.
2. **Regressão de posição** (poll devolve `completed` menor que o último, retry/attempt): `set_position` não pode andar para trás na mesma barra; esperado manter o máximo já visto.
3. **Stage sem progresso nenhum**: cai no x/y de stages (nunca sem linha em TTY), e com `total == 0` no stage_progress cai no spinner atual.
5. **Percentual estruturado ausente mas completed/total presentes**: usa `progress_percent` (não quebra).
6. **Redação/secrets**: a mensagem da barra passa por `redact_stage_text` (mesmo tratamento do texto atual); nenhum token aparece na barra.

---

### Task 1: `BarPlan` + `progress_bar_plan` puro

**Files:**
- Modify: `src/bin/nervature-cli.rs`
- Test: `#[cfg(test)]` do mesmo arquivo

**Interfaces:**
- Consumes: `parse_step_progress(&Value) -> Option<StepProgress>`, `parse_progress(&str) -> Option<(u64,u64,String)>`, `stage_progress(&[Value]) -> (usize,usize,usize,String)`, `progress_percent(n,total) -> u64`.
- Produces:
  - `#[derive(Debug, Clone, PartialEq)] struct BarPlan { total: u64, position: u64, message: String }`
  - `fn progress_bar_plan(steps: &[serde_json::Value]) -> Option<BarPlan>`:
    1. prime step com `status == "running"`; se ele tiver `parse_step_progress` → `BarPlan { total: total.max(1), position: completed.min(total), message: "<name> · <completed>/<total> · <percent>%" }` (name do step; percent de `step.progress.percent` quando presente e u64, senão `progress_percent`).
    2. senão se o output do step tiver `parse_progress` → idem com o label do marcador.
    3. senão `stage_progress`: se `total > 0` → `BarPlan { total: total as u64, position: done as u64, message: format!("[{idx}/{total}] {name}") }`.
    4. senão `None`.
- [ ] **Step 1: Testes que falham** (nomeados): `bar_plan_prefers_structured_step_progress`, `bar_plan_uses_legacy_marker_when_no_structured`, `bar_plan_falls_back_to_stage_xy`, `bar_plan_none_without_any_total`, `bar_plan_clamps_position_to_total`, `bar_plan_zero_total_is_none`, todos com assertivas positivas e negativas (ex.: não usa o marcador quando o estruturado existe; não escolhe step não-running).
- [ ] **Step 2: Implementar** o struct e a função pura ao lado dos helpers existentes.
- [ ] **Step 3: Commit** `feat(cli): plan the pipeline progress bar from step progress`.

### Task 2: Fiação no `follow_run` (uma barra determinada)

**Files:**
- Modify: `src/bin/nervature-cli.rs` (`follow_run`, região ~1340-1470)
- Test: `#[cfg(test)]` com `trait BarSink { fn start(&mut self, total: u64, msg: &str); fn set(&mut self, pos: u64, msg: &str); fn stop(&mut self, msg: &str); fn error(&mut self, msg: &str); }` + `FakeBar` que registra a sequência de operações; a fiação real (`CliclackBar(ProgressBar)`) é o único ponto que toca `cliclack`.

**Interfaces:**
- Consumes: `progress_bar_plan` (Task 1), `redact_stage_text`, `observe_progress`/`stage_progress` atuais.
- Produces:
  - `fn drive_bar(sink: &mut dyn BarSink, current: &mut Option<(u64, u64, String)>, plan: Option<BarPlan>)`:
    - `plan` com `total` igual ao atual → `set(max(position_atual, novo.position), message)`;
    - `plan` com `total` diferente → `stop("...")` da anterior (com a última mensagem) e `start(novo.total, msg)`;
    - `plan == None` → nada (o spinner atual assume);
    - fim do run (status terminal) → `stop` com o resumo final.
  - No `follow_run`: quando `use_spinner` e houver plano, usa a barra determinada em vez do spinner de stage; caso contrário mantém exatamente o caminho atual.
- [ ] **Step 1: Testes que falham** com `FakeBar`: `bar_starts_determinate_when_plan_exists`, `bar_updates_position_monotonically` (posição nunca regride), `bar_recreates_on_total_change` (stop da anterior + start da nova, uma só ativa), `bar_stops_on_run_finish`, `bar_none_keeps_spinner_path` (nenhuma op de barra quando o plano é None), `bar_message_is_redacted`.
- [ ] **Step 2: Implementar** o trait/sink e a fiação mínima.
- [ ] **Step 3: Commit** `feat(cli): render a determinate progress bar in pipeline run follow`.

### Task 3: TODO e fechamento local

**Files:**
- Modify: `TODO.md`
- [ ] **Step 1: Registrar** PB-1/PB-2 (status + prova pendente do gate).
- [ ] **Step 2: Commit** `docs(cli): track the progress bar front`.

## TODO da frente

- [ ] PB-1 — `BarPlan`/`progress_bar_plan` + testes (Task 1).
- [ ] PB-2 — fiação `BarSink` + testes (Task 2).
- [ ] PB-3 — TODO/commits (Task 3).
Prova de todas: gate do gestor após reviewer (`cargo test --bin nervature-cli progress` + suíte).
