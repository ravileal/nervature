# nrv pipeline run — porcentagem e detalhes mesmo sem marcadores

Data: 2026-12-13. Mudança pequena, localizada em `src/bin/nervature-cli.rs`.

## Intent e causa raiz medida

A `nrv` instalada já tem suporte a progresso por marcadores `PROGRESS <n>/<total> <label>`
(commit `97f3a01`, publicado às 12:18). O usuário ainda vê só `stage · Ns`, sem `%` e sem
detalhes, porque:

1. Os marcadores são emitidos **pelos scripts de stage**. Os quatro stages da pipeline
   `event-hub` (`checkout`, `gates`, `build`, `restart`) não emitem nenhum — o output do
   gates do run 959 tem **0** linhas `PROGRESS`. Sem marcadores, o parser não tem o que
   mostrar e o fallback é o spinner com segundos.
2. Mesmo com marcadores, o caminho **sem TTY** imprime
   `[run N] PROGRESS n/total label` — sem porcentagem. O `%` existe só no caminho TTY
   (`format_progress_message`). É exatamente o caminho de subprocesso/pipe usado aqui.
3. Detalhes de saída (`stage_output_tail`) só saem na transição `succeeded`/`failed`;
   durante `running` não há linha nova de output.

## Goals

- Mostrar porcentagem derivada dos **statuses dos stages** quando não há marcadores:
  `done = succeeded|failed|skipped`, `pct = done*100/total`, rótulo `[i/n]`.
- Manter os marcadores `PROGRESS` como fonte prioritária quando existirem (não regredir
  a frente `97f3a01`).
- Incluir `%` também na linha sem TTY.
- Emitir linhas **novas** de output do stage em execução, deduplicadas e redigidas.
- Nada de ANSI em pipe; stdout segue com um único objeto JSON; `--json` inalterado.

## Non-goals / anti-goals

- Não mudar protocolo da API nem o hub/pipeline.
- Não editar os scripts da `event-hub` nesta frente — a porcentagem por status cobre
  qualquer pipeline, inclusive as que não emitem marcadores.
- Não imprimir output inteiro a cada poll, não vazar token/secret, não gerar flood.

## Constraints

- `GET /pipeline-runs/{id}` devolve `steps[]` com `idx` (0-based), `status`, `output`
  (string acumulada) e `attempts[]`.
- `cliclack::ProgressBar` tem `set_length`, `set_position`, `set_message`, `with_template`.
- Texto de progresso/detalhe vai para stderr; `print_json` fica em stdout.
- Nomes de campos/flags em inglês; texto humano em PT-BR.
- Todo bug corrigido nasce com teste que falha antes e passa depois; cobrir
  ANTES/DURANTE/DEPOIS com asserção positiva e negativa.
- `target/` não limpa sozinho: limpar ao terminar a frente.

## Approaches

1. **Derivar % dos status + tail deduplicado, preservando marcadores (escolhida).**
   Uma frente, um arquivo, sem coordenar com os scripts do media-stack. Fonte de
   progresso passa a ser: marcador `PROGRESS` se disponível, senão status dos stages.
   Cobre imediatamente a `event-hub` e qualquer pipeline futura.
2. **Adicionar marcadores `PROGRESS` nos quatro scripts da `event-hub`.**
   Funciona com o código atual, mas exige 4 edições em outro repo + deploy dos scripts
   no hub; também deixa sem `%` quem roda pipeline sem marcador.
3. **Só corrigir a linha sem TTY para incluir `%`.**
   Insuficiente: sem marcadores continua sem porcentagem nenhuma.

## Design

- `stage_progress(steps) -> (done, total, current_idx, current_name)` com
  `done = count(status in {succeeded, failed, skipped})`, `total = steps.len()`,
  `current_idx = idx+1` do primeiro `running`, ou `total` se não houver running.
- `progress_percent(n, total)` existente é reaproveitado (já faz clamp a 100).
- **TTY e `!compact`**: manter a `ProgressBar`; quando houver marcador, usar
  `set_length/set_position` como hoje; senão `set_length(total)`/`set_position(done)` e
  mensagem `[i/n] stage · pct% · Ns` via `format!`.
- **sem TTY e `!compact`**: assinatura de mudança de estado vira
  `[run N] [i/n] stage · pct% · Ns` (no lugar de `name=status,...`); linha de marcador
  passa a `[run N] PROGRESS n/total pct% label`.
- **Tail ao vivo**: por stage, contador de linhas já impressas de `output`; só linhas
  completas **novas** são emitidas, prefixadas `stage │ `, redigidas com `redact_text` e
  `redactions`; limite de 10 linhas por poll com aviso de truncamento; nenhuma linha
  quando output vazio; contador persistido entre polls.
- **Redundância**: status que não mudou não reimprime assinatura; marcador com `n <= last`
  continua ignorado pelo `ProgressTracker`; linhas novas de output são independentes
  da mudança de status (saem a cada poll).
- **`--json`**: inalterado, nenhuma linha de progresso/detalhe.

## Verificação

- Testes unitários de `stage_progress` e da seleção de linhas novas (dedup), com RED
  antes do GREEN.
- Teste de integração em `tests/cli_follow_progress.rs` com stub HTTP: estágio `running`
  **sem** nenhum `PROGRESS`, capturando stderr em pipe; medir ANTES/DURANTE/DEPOIS com
  asserção positiva (`[1/4] · 25%`) e negativa (sem ANSI, sem `PROGRESS`, stdout com
  um único JSON).
- Regressão da frente anterior: teste com marcadores continua verde; `--json` continua
  sem PROGRESS no stdout.
- `cargo test` focado, `git diff --check`, `cargo clean` da worktree ao terminar.
