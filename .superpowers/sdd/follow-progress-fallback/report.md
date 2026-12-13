# Report — follow-progress-fallback

Branch `feat/follow-progress-fallback`, base `8f83153`, worktree `.worktrees/nervature-follow-progress`.
Owner paths alterados: `src/bin/nervature-cli.rs`, `tests/cli_follow_progress.rs`, `TODO.md` e este relatório.

## Ambiente medido

- `cargo 1.98.1`, `rustc 1.98.1`. Cargo exige `export PATH="$HOME/.cargo/bin:$PATH"` (não estava no PATH).
- Comandos rodados sempre dentro da worktree, com esse PATH.

## RED — testes unitários (antes do GREEN)

Comandos:
```
cargo test --bin nervature-cli stage_progress -- --nocapture
cargo test --bin nervature-cli fresh_output_lines -- --nocapture
```

Medido: `5` erros `error[E0425]: cannot find function` **por execução**, em `2` execuções
(uma por filter), totalizando `10` erros. Cada execução terminou com `EXIT=101` e
`could not compile nervature (bin "nervature-cli" test) due to 5 previous errors`.
Log bruto: `.superpowers/sdd/follow-progress-fallback/red.log`.

## GREEN — testes unitários (helpers implementados)

Mesmos comandos após implementar `stage_progress` e `fresh_output_lines`:

Medido:
- `stage_progress_derives_done_total_and_current_from_statuses ... ok` — `1 passed; 0 failed`, `EXIT=0`.
- `fresh_output_lines_emits_only_new_complete_lines ... ok` — `1 passed; 0 failed`, `EXIT=0`.

## RED — teste de integração (stub hub, sem `PROGRESS`)

Comando:
```
cargo test --test cli_follow_progress -- --nocapture
```

Medido: `test result: FAILED. 4 passed; 1 failed`, `EXIT=101`.
Único falho: `follow_pipe_shows_status_fallback_and_live_lines_without_markers`.
Saída capturada na asserção (DURANTE) provando a falha:
```
[run 7] provision=running
[run 7] provision=succeeded
```
Ou seja: assinatura antiga `name=status`, sem `[1/1]` e sem `%`.
Log bruto: `.superpowers/sdd/follow-progress-fallback/red-integration.log`.

## GREEN — suíte focada completa

Comandos:
```
cargo test --bin nervature-cli
cargo test --test cli_follow_progress -- --nocapture
```

Medido:
- `--bin nervature-cli`: `58 passed; 0 failed`, `EXIT=0`.
- `--test cli_follow_progress`: `6 passed; 0 failed`, `EXIT=0`.

Casos pinnados (além dos novos): `follow_pipe_prints_progress_during_run_and_dedupes`,
`follow_json_keeps_single_object_and_no_progress_anywhere` e
`follow_failure_preserves_detail_marker_and_redacts` seguem verdes — marcadores `PROGRESS`
continuam com prioridade e `--json` segue com stdout de um único objeto.

Cobertura nova por estado (com asserção positiva e negativa):
- `stage_progress`: ANTES/DURANTE/DEPOIS — 4 stages (1 `succeeded`, 1 `running` idx 1, 1
  `skipped`, 1 `queued`) → `(2,4,2,"gates")`; negativas: `queued` não conta, índice é 1-based,
  nome é o do `running`; sem stages → `(0,0,0,"")`.
- `fresh_output_lines`: ANTES linha parcial não sai; DURANTE só a linha nova (`["c"]`), sem
  repetir `a`/`b`; DEPOIS output encolhido reseta contador e devolve só `["a"]`.
- Pipe sem marcador: DURANTE `[run 7] [1/1]` + `0%` + `provision │ <linha>` com dedup (1×),
  negativas: sem `PROGRESS`, sem `\x1b`, stdout sem progresso/detalhe.
- Redação/limite: `token=test-token` vira `token=***REDACTED***`, nenhuma superfície vaza
  `test-token`; 15 linhas novas → 10 impressas + aviso `+5 linhas neste poll`, linha 10 ausente.

## Smoke PTY (TTY real)

Driver: `/tmp/opencode/fp_pty_smoke.py` (fora do repo). Sobe stub HTTP que responde POST de
dispatch e 4 polls GET de um stage `running` com output crescendo, sem nenhum `PROGRESS`,
depois `succeeded`. Roda o binário real num `pty.fork()` com `TERM=xterm` e
`NERV_PIPELINE_POLL_MS=200`, capturando os bytes brutos do terminal.

Comando: `python3 /tmp/opencode/fp_pty_smoke.py`
Medido: `RAW_BYTES=1614 EXIT=0`, `HAS_PCT=True HAS_1_OF_1=True HAS_LIVE=True HAS_PROGRESS=False`.

Trecho renderizado (após limpar escapes, registro em `/tmp/opencode/fp_pty_smoke.clean`):
```
◐  [1/1] provision · 0% · 0s                                                     provision │ mais um passo
◓  [1/1] provision · 0% · 0s                                                    provision │ quase pronto
◇  provision concluido em 0s
```
Veredito: a barra TTY mostra `%`, as linhas de detalhe surgem ao vivo sem corromper o desenho
(o cliclack redesenha a barra depois de cada linha) e nenhum `PROGRESS` é inventado.

## Checks finais

- `git diff --check` → `DIFF_CHECK_EXIT=0` (sem whitespace errors).
- `git diff --stat`: 3 arquivos versionados alterados, `285 insertions(+), 36 deletions(-)`.
- `cargo clean` executado na worktree ao terminar (remoção do `target/` de build).

## Ban-list respeitada

Sem push, merge, deploy, recreate de container; API/hub/manifests/`.env`/imagens
`hub-executor:*` intocados; nenhum token registrado em log/relatório (stub usa `test-token`);
nenhum subagent despachado; um único escritor; paths explícitos no commit.

## Fix round 1 (review) — findings do reviewer

1. Important: limite de 10 linhas é por stage; com 2 stages running pode imprimir 20. Compartilhar orçamento por poll.
2. Important: teste de integração mede stderr agregado; faltam capturas ANTES/DURANTE/DEPOIS com asserção positiva e negativa em cada fase.
3. Minor: TODO da frente nova tem fragmento `subagents.go clean` e conta 5/0 onde o report mede 6/0. (A linha N8 truncada no topo do TODO é preexistente na base — fora de escopo.)
4. Minor: redação das contagens RED confuse (`×3 + ×3` vs `5 por execução`).
5. Minor: arbitragem marcador-vs-fallback duplicada em `has_marker` (`:878-886`) e na observação (`:999-1032`); centralizar decisão.

## Fix round 1 — execução e medições

Todos os comandos rodados na worktree com `export PATH="$HOME/.cargo/bin:$PATH"`.

### R1-1 — orçamento por poll (RED → GREEN)

Teste novo: `follow_live_budget_is_shared_across_stages_per_poll`, dois stages `running`
com 8 linhas novas cada (16 no total).

Comando RED: `cargo test --test cli_follow_progress follow_live_budget_is_shared_across_stages_per_poll -- --nocapture`
Medido: `test result: FAILED. 0 passed; 1 failed`, `EXIT=101`; a asserção capturou
`checkout │ a1`…`a8` **e** `gates │ b1`…`b8` (16 linhas) e nenhum aviso de truncamento.
Log bruto: `.superpowers/sdd/follow-progress-fallback/red-round1-budget.log`.

Implementação: `LIVE_LINES_PER_POLL = 10` compartilhado; `line_budget` decrementado por
linha impressa, `omitted` contabiliza o excedente e **um** aviso
`[run N] … (+K linhas neste poll)` é emitido ao final do poll.

Medido após o fix: `--test cli_follow_progress` `7 passed; 0 failed`, `EXIT=0`
(a suíte ainda não tinha o teste de fases).

### R1-2 — fases ANTES/DURANTE/DEPOIS

Stub `serve_stepped` + `spawn_cli_stepped`: cada corpo só é servido quando o teste libera
um `gate`, e stdout/stderr são lidos linha a linha por canais enquanto o processo vive.

Teste: `follow_pipe_phases_antes_durante_depois_without_markers`.
Comando: `cargo test --test cli_follow_progress follow_pipe_phases_antes_durante_depois_without_markers -- --nocapture`
Medido: `test result: ok. 1 passed; 0 failed`, `EXIT=0`.

- ANTES: dispatch aceito (`arrived`), nenhum poll servido — positiva: processo ativo;
  negativas: sem `[1/1]`, sem `provision │`, sem `0%`, sem `PROGRESS`.
- DURANTE (poll 1): positivas `[run 7] [1/1]`, `0%`, `provision │ compilando`,
  `try_wait() == None` (hub ainda `running`); negativas: sem `concluido com sucesso`,
  sem `PROGRESS`, sem `\x1b`, stdout ainda sem JSON.
- DURANTE (poll 2): positiva `provision │ mais um passo`; negativa: `compilando` emitida
  1 única vez (dedup); `try_wait() == None`.
- DEPOIS: gate do terminal liberado — positivas `status: succeeded` no stdout e
  `[run 7] concluido com sucesso` no stderr; negativas: stdout sem `[1/1]` e sem
  `provision │`, stderr sem `PROGRESS` e sem `\x1b`.

### R1-5 — precedência unificada

Novo helper `observe_progress(tracker, steps) -> (Vec<PipelineProgress>, bool)` é o único
ponto que decide marcador vs fallback. `has_marker` e os avanços vêm do mesmo retorno;
o loop de renderização consome `progress_events`. Comportamento preservado: marcador
válido vence, fallback por status só quando não há marcador.

Comandos: `cargo test --bin nervature-cli` e `cargo test --test cli_follow_progress -- --nocapture`
Medido: `--bin` `58 passed; 0 failed`, `EXIT=0`; `--test cli_follow_progress`
`8 passed; 0 failed`, `EXIT=0` — incluindo `follow_pipe_prints_progress_during_run_and_dedupes`
(marcadores) e os testes de `--json`.

### R1-3 / R1-4 — documentação

- TODO da frente nova: fragmento `subagents.go clean` substituído pela ban-list correta
  (`não despachar subagents` + `cargo clean`); contagem `5/0` corrigida para `6/0`.
  A linha N8 histórica do topo não foi tocada.
- Contagens RED reescritas: 5 erros por execução × 2 execuções = 10 no total.

### Checks e smoke da rodada

- `git diff --check` → `DIFF_CHECK_EXIT=0`.
- `cargo build --bin nervature-cli` + `python3 /tmp/opencode/fp_pty_smoke.py` →
  `RAW_BYTES=1614 EXIT=0`, `HAS_PCT=True HAS_1_OF_1=True HAS_LIVE=True HAS_PROGRESS=False`.
  A barra TTY segue mostrando `%`; o aviso de truncamento não aparece neste cenário (3 linhas).
- `cargo clean` executado ao terminar: `Removed 4713 files, 5.9GiB total`, `EXIT=0`, sem `target/`.
