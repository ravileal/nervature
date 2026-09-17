# TASK: webhook-bus — POC of hub of events by webhook (Rust + SQLite)

## Objetivo
Serviço HTTP que **receives webhooks** (events), faz **fan-out para N subscribers** e
**delivery cada event por webhook HTTP**, com **retry configurável POR ASSINANTE**,
registro das attempts, **retenção de 30 days** e **cleanup automática**.
Restrições: **apenas SQLite** (sem Postgres/MySQL) e **cache em memória**. Sem Redis, sem broker.

## Stack (nãthe usar nada além disso)
Rust edition 2021; tokio (features full), axum 0.8, sqlx (features sqlite + runtime-tokio),
serde/serde_json, reqwest (rustls, sem openssl), tracing + tracing-subscriber, clap (derive),
sha2 + hmac + hex, anyhow, chrono (serde). Sem build.rs, sem diesel, sem redis, sem async-std.

## Estrutura of files
- `Cargo.toml`
- `src/main.rs` — clap (args) + bootstrap + sobe as tokio tasks
- `src/db.rs` — pool SQLite (WAL), migrações embutidas (sqlx::migrate! ou SQL inline no boot), queries
- `src/models.rs` — structs serde
- `src/api.rs` — handlers axum + router
- `src/dispatcher.rs` — loop de delivery + retry/backoff
- `src/retention.rs` — cleanup periódica
- `src/cache.rs` — cache em memória dos subscribers por tópico (RwLock<HashMap>) + reload via tokio::sync::watch
- `tests/backoff.rs` — test do cálculo de backoff
- `Dockerfile` — multi-stage (rust:1-slim build → debian:bookworm-slim runtime, só o binário)
- `README.md` — como rodar + exemplos de curl

## Schema SQLite (created in_the boot, idempotente)
```sql
topics(id INTEGER PRIMARY KEY, name TEXT UNIQUE NOT NULL, description TEXT, created_at TEXT NOT NULL);
subscribers(id INTEGER PRIMARY KEY, topic_id INTEGER NOT NULL REFERENCES topics(id),
  name TEXT NOT NULL, url TEXT NOT NULL, active INTEGER NOT NULL DEFAULT 1, secret TEXT,
  max_attempts INTEGER NOT NULL DEFAULT 5, backoff_ms INTEGER NOT NULL DEFAULT 30000,
  created_at TEXT NOT NULL);
events(id INTEGER PRIMARY KEY, topic_id INTEGER NOT NULL REFERENCES topics(id),
  payload TEXT NOT NULL, headers TEXT, idempotency_key TEXT, received_em TEXT NOT NULL);
deliveries(id INTEGER PRIMARY KEY, event_id INTEGER NOT NULL REFERENCES events(id),
  subscriber_id INTEGER NOT NULL REFERENCES subscribers(id), status TEXT NOT NULL,
  attempts INTEGER NOT NULL DEFAULT 0, proxima_attempt_em TEXT, ultimo_error TEXT,
  created_at TEXT NOT NULL, updated_at TEXT NOT NULL);
attempts(id INTEGER PRIMARY KEY, delivery_id INTEGER NOT NULL REFERENCES deliveries(id),
  numero INTEGER NOT NULL, status_http INTEGER, error TEXT, ms INTEGER, created_at TEXT NOT NULL);
-- status de deliveries: pending | delivered | temporary_failure | permanent_failure
-- indices: deliveries(status, proxima_attempt_em), deliveries(updated_at),
--          deliveries(subscriber_id), attempts(delivery_id), events(idempotency_key)
```

## HTTP (port padrãthe 8095, flag --port; db padrãthe ./bus.db, flag --db)
- `POST /events/{topic}` — body = JSON livre. Headers opcionais: `X-Idempotencia`
  (se repetido, responde 200 com `duplicado: true` e não creates delivery new).
  Se `--hmac-secret` estiver setado, exigir `X-Signature: sha256=<hex>` (HMAC-SHA256 do body
  cru); inválida/missing → 401. Creates o event e **uma delivery pending por subscriber active**.
  Responde `202 {id, deliveries_created}`; tópico not_found → 404.
- `POST /topics` `{name, description?}` → 201 (idempotente por name: se exists, devolve o existente)
- `GET /topics` → lista tópicos com seus subscribers (active, max_attempts, backoff_ms, url)
- `POST /topics/{topic}/subscribers` `{name, url, secret?, max_attempts?, backoff_ms?}` → 201
- `GET /deliveries?status=&topic=&limite=` (limite padrão 50) → lista com event (id, topic),
  subscriber (name, url), status, attempts, proxima_attempt_em, ultimo_error
- `POST /deliveries/{id}/retry` → destrava: status=pending, attempts=0, agenda agora → 202
- `GET /health` → `{ok: true, version}`
- `GET /metrics` → contadores: events total, deliveries por status, attempts total, tópicos, subscribers

## Dispatcher (tokio task, loop of 500ms)
1. Pega até 20 deliveries com status `pending` ou `temporary_failure` e `proxima_attempt_em <= agora`,
   numa transação `BEGIN IMMEDIATE` com `UPDATE ... SET status='delivering' ... RETURNING *`
   (SQLite não tem SKIP LOCKED: serializar o pickup é suficiente aqui).
2. Para cada delivery: POST na URL do subscriber, body = payload do event, headers
   `X-Webhook-Bus-Event: <event_id>`, `X-Webhook-Bus-Attempt: <n>`,
   `X-Webhook-Bus-Signature: sha256=<hmac do body com o secret do subscriber, se houver>`,
   timeout de 10s. Mede a latência em ms.
3. Grava em `attempts` (numero, status_http, error, ms) e updates a delivery:
   - 2xx → `delivered`
   - senão: `attempts += 1`; se `attempts < max_attempts` →
     `proxima_attempt_em = agora + backoff_ms * 2^(attempts-1)` com **teto de 1h** e status
     `temporary_failure`; senão → `permanent_failure` (guarda o `ultimo_error`).
4. Usa o cache em memória para resolve URL/secret do subscriber; o cache é recarregado quando
   um tópico/subscriber é created (canal `tokio::sync::watch`).

## Retençãthe (tokio task)
- A cada 6h (e uma vez no boot): apaga `deliveries` com `updated_at < agora - --retention-days`
  (padrão 30; aceitar `--retention-days 0` = disabled), depois `attempts` órfãs e
  `events` sem deliveries; em seguida `PRAGMA wal_checkpoint(TRUNCATE)`.
- Loga quantas lines removeu.

## Tests
- `tests/backoff.rs`: valida a progressão do backoff e o teto de 1h (exponha a função como
  `pub fn backoff_ms(base: u64, attempt: u32) -> u64`).
- `cargo test` precisa passar.

## Critérios of aceite
- `cargo build --release` sem warnings graves e `cargo test` passando.
- O binário sobe, creates o SQLite e responde `/health`.
- README com commands curl de example (create tópico, subscriber, publicar event, list deliveries,
  retry).
