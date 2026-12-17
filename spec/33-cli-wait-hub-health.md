Leia `/home/ravi/AGENTS-DEVELOPMENT.md` inteiro antes de começar.

# 33 — `nrv pipeline run` espera o hub ficar pronto (oneshot sem loop de health no shell)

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
- [done] Step 3: GREEN dirigido `wait_for_hub_health` = 4 passed / 0 failed / 64 filtered (EXIT=0; 1ª rodada medida 3/1 — a mensagem parava no nível superior do reqwest, corrigido com a cadeia de `source()`); suíte completa `--bin nervature-cli` = 68 passed / 0 failed (EXIT=0); `git diff --check` limpo; rustfmt limpo nos hunks (diffs pré-existentes do crate fora dos hunks, não tocados); disco pré-cargo 39448996 KiB livres (piso 11010048 KiB, sem `cargo clean`); commit explícito dos 3 caminhos. Gate do gestor (container efêmero limpo, comando mínimo sem loop de health nem log em arquivo) pendente.
