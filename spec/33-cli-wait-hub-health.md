Leia `/home/ravi/AGENTS-DEVELOPMENT.md` inteiro antes de começar.

# 33 — `nrv pipeline run` espera o hub ficar pronto (oneshot sem loop de health no shell)

Emenda do gestor (gate em container limpo, 2026-12-17): a espera só antes do POST não basta. `run()` resolve o token no início (`resolve_token`, antes do dispatch) e, num oneshot recém-subido, o arquivo `mesh-token` ainda não existe nesse instante — o CLI falha `mesh token required` antes de qualquer espera. Correção: no caminho `pipeline run`, esperar o hub ficar pronto **antes** de resolver o token (se a primeira resolução veio vazia, esperar e resolver de novo; flag/env já presentes seguem vencendo sem espera extra). A espera antes do POST pode ser mantida como sonda imediata ou removida se a espera inicial a tornar redundante — um dono só da decisão. Regressão nova obrigatória: token ausente no instante zero + hub que sobe atrasado provisionando o arquivo durante a espera => resolve depois da espera (teste com HOME/state temporário e fake de health atrasado, ou equivalente com o resolvedor injetado).

## Pedido (operador, 2026-12-17)
Tirar do oneshot o loop de health no shell (`until curl -sf .../health`) e o log em arquivo. Decisão do operador: embutir a espera no `nrv`.

## Comportamento esperado
- `nrv pipeline run` (antes do `POST /nerv/run`, depois de ler/validar o manifesto): sonda `GET {base}/health` sem token, repetindo até resposta 2xx ou estourar o orçamento (default 30s, intervalo ~250ms entre tentativas; timeout por tentativa curto, ~2s).
- Erro de conexão recusada/timeout durante a espera é transitório (retry); resposta não-2xx também é retry até o orçamento (hub subindo pode responder antes de pronto).
- Estourado o orçamento: erro código 4 nomeando base, orçamento e último erro — sem token em mensagem/log (a sonda não envia token).
- Hub já pronto: uma sonda só e segue (sem sleep artificial).
- Sem flag nova: orçamento interno constante; a função de espera recebe timeout/intervalo como parâmetros (testável). Fora de escopo: `update` e demais comandos (só `pipeline run`, o caminho do oneshot).

## Contrato
- Helper único em `src/bin/nervature-cli.rs` (ex. `wait_for_hub_health(base_url, timeout, interval)`), chamado uma vez em `pipeline_run` imediatamente antes do POST `/nerv/run`.

## Owner paths
- `src/bin/nervature-cli.rs` (helper + call-site único + testes)
- `spec/33-cli-wait-hub-health.md`, `TODO.md` (item CLI-WAIT-1, mesma ação)

## Ban-list
- Sem mexer no hub, no resolvedor de token, em `request_raw`/`request_json` genéricos (a sonda usa cliente próprio com timeout curto ou parâmetro equivalente, sem afrouxar os 30s dos demais pedidos).

## Aceite (antes/durante/depois)
1. RED: fake HTTP que só responde após atraso (≥600ms) — a espera com orçamento folgado passa; sem a mudança, o POST imediato falharia `connection refused`. Timeout curto contra porta fechada falha nomeando orçamento (código 4).
2. GREEN medido: `--bin nervature-cli` verde (inclui regressão nova + suíte existente).
3. `git diff --check` limpo; rustfmt limpo nos hunks.
4. Disco: `CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/home/ravi/projects/nervature/target ~/.cargo/bin/cargo`, df antes de cada cargo, piso 11010048 KiB, um por vez.
5. Commit local na branch, caminhos explícitos, sem push/merge/deploy; gate do gestor: container efêmero limpo com o comando mínimo (sem loop de health, sem arquivo de log) despachando o run.

## TODO (processo)
- [done] Step 1: RED (fake atrasado + timeout nomeado). Medido: sem o helper, `cargo test --bin nervature-cli wait_for_hub_health` = 4 erros de compilacao (`wait_for_hub_health` ausente, EXIT=101); com stub temporario que so devolve erro, 0 passed / 4 failed / 64 filtered, EXIT=101 (atrasado, porta fechada, nao-2xx e pronto-imediato falham).
- [done] Step 2: helper `wait_for_hub_health(base, budget, interval)` em `src/bin/nervature-cli.rs` — sonda `GET /health` sem token, cliente próprio com timeout de 2s por tentativa (builder + `timeout` limitado ao restante do orçamento), retry em recusada/timeout/não-2xx, estouro = código 4 nomeando base/orçamento/último erro com a cadeia de causas; call-site único em `pipeline_run` imediatamente antes do `POST /nerv/run`, após ler/validar o manifesto. Orçamento default interno 30s/250ms, sem flag nova.
- [done] Step 3: GREEN dirigido `wait_for_hub_health` = 4 passed / 0 failed / 64 filtered (EXIT=0; 1ª rodada medida 3/1 — a mensagem parava no nível superior do reqwest, corrigido com a cadeia de `source()`); suíte completa `--bin nervature-cli` = 68 passed / 0 failed (EXIT=0); `git diff --check` limpo; rustfmt limpo nos hunks (diffs pré-existentes do crate fora dos hunks, não tocados); disco pré-cargo 39448996 KiB livres (piso 11010048 KiB, sem `cargo clean`); commit explícito dos 3 caminhos. Gate do gestor (container efêmero limpo, comando mínimo sem loop de health nem log em arquivo) pendente. [Esse gate pegou a corrida token×boot da emenda acima.]
- [done] Step 4 (emenda): RED da regressão nova — `resolve_token_after_hub_ready_reresolves_when_initial_token_absent` (token ausente no instante zero em HOME temporário, health atrasado 650ms via fake existente, arquivo `mesh-token` provisionado aos 300ms durante a espera; antes = `None`, depois = token provisionado, com asserções de elapsed ≥600ms, sonda `GET /health` sem token) + `resolve_token_after_hub_ready_keeps_present_token_without_waiting` (token presente contra porta fechada: sem sonda, sem re-resolução). Medido pré-fix: `cargo test --bin nervature-cli resolve_token_after_hub_ready` = EXIT=101, 2 erros `cannot find function resolve_token_after_hub_ready`; com stub temporário (devolve a resolução inicial sem esperar) = 1 passed / 1 failed / 68 filtered, EXIT=101 (token provisionado durante a espera resolveu `None`). Disco pré-RED/stub: 39441488 / 39440692 KiB livres (piso 11010048 KiB).
- [done] Step 5 (emenda): helper único `resolve_token_after_hub_ready(initial, base, budget, interval, resolve_again)` — inicial presente volta sem espera extra; inicial vazia espera via `wait_for_hub_health` existente e re-resolve pelo resolvedor injetado; call-site único em `run()` apenas para `pipeline run`, antes do dispatch; espera antes do POST mantida (sonda imediata quando o hub já está pronto); demais comandos intactos.
- [done] Step 6 (emenda): GREEN dirigido = 2 passed / 0 failed / 68 filtered (EXIT=0); suíte completa `--bin nervature-cli` = 70 passed / 0 failed (EXIT=0); `git diff --check` EXIT=0; rustfmt limpo nos hunks (9 diffs no arquivo = os 9 pré-existentes do HEAD, nenhum nos hunks novos); `df` antes de cada cargo (39441488 → 39440692 → 39440320 → 39441420 → 39441184 → 39418592 KiB livres, piso 11010048 KiB, um por vez, sem podar `hub-executor:*`); commit local com caminhos explícitos, sem push/merge/deploy. Gate do gestor (container efêmero limpo, comando mínimo) pendente.
