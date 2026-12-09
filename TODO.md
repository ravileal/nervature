# TODO — `prometheus` (lane `nervature-prometheus`, branch `feat/prometheus-metrics`)

Spec: `docs/superpowers/specs/2026-12-09-prometheus-design.md`.
Plano: `docs/superpowers/plans/2026-12-09-prometheus.md`.
Base: branch criada em `663dbc8` + commit de docs `74d018a`. Controller faz reviewer e merge; **sem push, sem merge, sem cargo clean, sem remover worktree**.

Decisão de cardinalidade: `destination` em `proxied_requests` é arbitrário (host:porta/URL vindos do proxy), então o label `destino` é **omitido** — expor cada destino criaria uma série por URL. O total sai como `nervature_proxied_requests_total` sem label (alias de `nervature_proxied_total`, preservando os dois nomes do contrato). `status` de `deliveries` é conjunto fechado: label mantido, escapado e ordenado. `topics`/`subscribers` são gauges (entidade atual), não contadores monotônicos.

1. [done] Step 1 — formatter puro `src/metrics_prometheus.rs` + testes (prefixo/valores idênticos, `# TYPE` counter vs gauge, escapes válidos `\\`/`\"`/`\n` com CR literal, ordem determinística, ausência de `destino=`, resiliência a JSON inválido).
   - RED medido com stub: `cargo test --lib metrics_prometheus` → `1 passed; 6 failed; 127 filtered out`. Testes vacuos reforçados com asserção positiva antes do RED final.
   - GREEN: `cargo test --lib metrics_prometheus` → `7 passed; 0 failed; 127 filtered out`.
2. [done] Step 2 — rota `GET /metrics/prometheus` em `src/api.rs` + 4 testes de integração em `tests/prometheus_metrics.rs`.
   - RED medido: `cargo test --test prometheus_metrics` → `1 passed; 3 failed` (404 na rota nova; golden do `/metrics` já passava e fixou os bytes baseline).
   - GREEN: `cargo test --test prometheus_metrics` → `4 passed; 0 failed`.
   - Golden byte-idêntico: `{"attempts_total":0,"deliveries":{"pending":1},"events_total":1,"proxied":{"http://example.invalid:8080":1},"proxied_total":1,"subscribers":1,"topics":1}`.
3. [done] Step 3 — E2E local, suíte completa, fmt, commit `feat(metrics): expose prometheus text endpoint` com paths explíticos (ver `git log -2`).
   - Baseline medido na base `74d018a`: `cargo test --no-fail-fast` → `551 passed; 0 failed` (52 binários, 0 ignored). Spec corrigida: acceptance = `551/0 + 11 novos = 562/0`; `main` do controller já em `562/0`.
   - Suíte após a frente: `cargo test --no-fail-fast` → `562 passed; 0 failed`.
   - fmt: `rustfmt --edition 2021 --check src/metrics_prometheus.rs tests/prometheus_metrics.rs` → OK. `cargo fmt --check` global **falha em arquivos pré-existentes não tocados** com rustfmt `1.9.0-stable` (ex.: `src/trace.rs` do HEAD tem diffs); nenhum diff de formatação nas linhas novas de `src/api.rs`/`src/lib.rs`.
   - E2E: detalhe na seção abaixo, executada na porta 18096 com `target/debug/nervature --db <temp>`.
4. [done] Ajustes pós-review: só escapes válidos do formato Prometheus (`\\`, `\"`, `\n`); `\r` escapado removido (CR fica literal). Evidências: porta E2E e baseline da spec corrigidos para o medido. Commit `fix(metrics): use valid prometheus label escapes` com paths explíticos (gerado nesta ação; ver `git log -1`).
   - RED medido: `cargo test --lib metrics_prometheus` → `6 passed; 2 failed; 127 filtered out` (escape helper e formatter emitiam `\r` escapado; asserção negativa `!contains("\\r")` falhou nos dois).
   - GREEN: `cargo test --lib metrics_prometheus` → `8 passed; 0 failed; 127 filtered out`. Escape só `\\`/`\"`/`\n`; CR literal; asserções positivas e negativa presentes.
   - Suíte final: `cargo test --no-fail-fast` → `563 passed; 0 failed; 0 ignored` (562 + 1 novo teste). `rustfmt --edition 2021 --check src/metrics_prometheus.rs tests/prometheus_metrics.rs` → OK.

## E2E local (hub real)

Comandos: build `cargo build --bin nervature`; subir `./target/debug/nervature --port 18096 --db /tmp/opencode/nervature-prometheus-e2e-2/hub.db`; aguardar `GET /health`; `curl -D ... -o ... http://127.0.0.1:18096/metrics` e `.../metrics/prometheus`; `POST /topics {"name":"orders"}`; repetir GETs; `kill` + `wait` com `trap` de limpeza.

Medido ANTES do seed: `/metrics` = `{"attempts_total":0,"deliveries":{},"events_total":0,"proxied":{},"proxied_total":0,"subscribers":0,"topics":0}` (byte-idêntico ao golden de DB zerada); `/metrics/prometheus` → 200, `content-type: text/plain; version=0.0.4; charset=utf-8`, contadores `nervature_{events_total,attempts_total,proxied_total,proxied_requests_total} 0` e gauges `nervature_{topics,subscribers} 0`, sem `destino=` e sem `example.invalid`.

Medido DEPOIS do `POST /topics`: `/metrics` → `"topics":1`; `/metrics/prometheus` → `nervature_topics 1`, demais contadores inalterados. Shutdown: PID morto e `wait` concluído, sem processo órfão (`dispatcher encerrado`, `scheduler encerrado`).

Regras desta lane: um escritor por worktree; nenhuma query SQL nova; nenhuma dependência nova; `/metrics` JSON inalterado; sem OTel; sem mudança de DB; sem push/merge/cargo clean/remoção de worktree.
