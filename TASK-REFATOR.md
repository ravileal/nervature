# TASK: refatoraçãthe of modularidade (the 3 pontos of_the review)

Estado atual: `cargo test` (5 tests) e `cargo build --release` passam; os E2E em `tests/e2e/` passam
(`tests/e2e/e2e.sh` é o funcional, `tests/e2e/e2e-recuperacao.sh` prova a recuperação de delivery em voo).

**Não mude o contrato dos endpoints nem o schema.** Os E2E precisam continuar passando.

## 1. Extrair the signature HMAC for the módulo próprio

Hoje `src/api.rs` faz `use crate::dispatcher::verify_signature;` — uma dependência "de cima pra cima".

- Create `src/signature.rs` com `sign` e `verify_signature` (e tudo que for exclusivo de HMAC/cripto)
  que hoje vivem em `src/dispatcher.rs`.
- `api.rs` e `dispatcher.rs` passam a importar de `signature`. A API **não** deve mais importar `dispatcher`.
- Levar junto os tests dessas funções, se existirem.

## 2. Extrair the lógica of ingest of_the handlers

- Create `src/service.rs` com algo como
  `pub async fn ingest_event(pool, cache, hmac_secret, topic, body, idempotency_key, signature)`
  contendo o que hoje está dentro do handler `receber_event`: validar HMAC (quando configurado),
  dedupe por key de idempotência, inserir o event e create as deliveries (fan-out).
- O handler fica fino: extrai do request, chama o serviço, mapeia o resultado para o status HTTP
  (202 / 200 duplicado / 401 signature inválida / 404 tópico not_found / 500).
- **Corrigir o `/metrics`**: hoje usa `unwrap_or(0)`, então error de banco vira "0" silencioso — uma
  métrica que mente. Logar o error e responder 500 quando a contagem falhar, em vez de mascarar.
- Trocar os `serde_json::to_value(...).unwrap()` dos handlers por tratamento de error sem panic.

## 3. Quebrar the `db.rs` by agregado + tests of integraçãthe

- `src/db.rs` (468 lines, 22 funções) vira `src/db/mod.rs` reexportando:
  `db/topics.rs`, `db/subscribers.rs`, `db/events.rs`, `db/deliveries.rs` (e `db/migration.rs` para o
  schema/`init` se ajudar). **Mantenha os names públicos idênticos** (ex.: `db::create_topic(...)`)
  para não tocar nos chamadores.
- Adicionar `tests/integracao.rs` com 2–4 tests usando um SQLite temporário (dev-dependency `tempfile`),
  cobrindo:
  a) ingest creates uma delivery por subscriber active do tópico;
  b) `fetch_lote_deliveries` pega o vencido e deixa `delivering`;
  c) `recover_delivering` devolve `delivering` → `pending`;
  d) `backoff_ms` cresce e respeita o teto de 1h.

## Critérios of aceite

- `cargo test` passa (os 5 atuais + os novos) e `cargo build --release` passa.
- `grep -n "dispatcher" src/api.rs` não retorna nada.
- Nenhuma dependência de produção new (só dev-dependency).
