# TASK: webhook-bus — POC de hub de eventos por webhook (Rust + SQLite)

## Objetivo
Serviço HTTP que **recebe webhooks** (eventos), faz **fan-out para N assinantes** e
**entrega cada evento por webhook HTTP**, com **retry configurável POR ASSINANTE**,
registro das tentativas, **retenção de 30 dias** e **limpeza automática**.
Restrições: **apenas SQLite** (sem Postgres/MySQL) e **cache em memória**. Sem Redis, sem broker.

## Stack (não usar nada além disso)
Rust edition 2021; tokio (features full), axum 0.8, sqlx (features sqlite + runtime-tokio),
serde/serde_json, reqwest (rustls, sem openssl), tracing + tracing-subscriber, clap (derive),
sha2 + hmac + hex, anyhow, chrono (serde). Sem build.rs, sem diesel, sem redis, sem async-std.

## Estrutura de arquivos
- `Cargo.toml`
- `src/main.rs` — clap (args) + bootstrap + sobe as tokio tasks
- `src/db.rs` — pool SQLite (WAL), migrações embutidas (sqlx::migrate! ou SQL inline no boot), queries
- `src/modelos.rs` — structs serde
- `src/api.rs` — handlers axum + router
- `src/dispatcher.rs` — loop de entrega + retry/backoff
- `src/retencao.rs` — limpeza periódica
- `src/cache.rs` — cache em memória dos assinantes por tópico (RwLock<HashMap>) + reload via tokio::sync::watch
- `tests/backoff.rs` — teste do cálculo de backoff
- `Dockerfile` — multi-stage (rust:1-slim build → debian:bookworm-slim runtime, só o binário)
- `README.md` — como rodar + exemplos de curl

## Schema SQLite (criado no boot, idempotente)
```sql
topicos(id INTEGER PRIMARY KEY, nome TEXT UNIQUE NOT NULL, descricao TEXT, criado_em TEXT NOT NULL);
assinantes(id INTEGER PRIMARY KEY, topico_id INTEGER NOT NULL REFERENCES topicos(id),
  nome TEXT NOT NULL, url TEXT NOT NULL, ativo INTEGER NOT NULL DEFAULT 1, segredo TEXT,
  max_tentativas INTEGER NOT NULL DEFAULT 5, backoff_ms INTEGER NOT NULL DEFAULT 30000,
  criado_em TEXT NOT NULL);
eventos(id INTEGER PRIMARY KEY, topico_id INTEGER NOT NULL REFERENCES topicos(id),
  payload TEXT NOT NULL, cabecalhos TEXT, chave_idempotencia TEXT, recebido_em TEXT NOT NULL);
entregas(id INTEGER PRIMARY KEY, evento_id INTEGER NOT NULL REFERENCES eventos(id),
  assinante_id INTEGER NOT NULL REFERENCES assinantes(id), status TEXT NOT NULL,
  tentativas INTEGER NOT NULL DEFAULT 0, proxima_tentativa_em TEXT, ultimo_erro TEXT,
  criado_em TEXT NOT NULL, atualizado_em TEXT NOT NULL);
tentativas(id INTEGER PRIMARY KEY, entrega_id INTEGER NOT NULL REFERENCES entregas(id),
  numero INTEGER NOT NULL, status_http INTEGER, erro TEXT, ms INTEGER, criado_em TEXT NOT NULL);
-- status de entregas: pendente | entregue | falha_temporaria | falha_permanente
-- indices: entregas(status, proxima_tentativa_em), entregas(atualizado_em),
--          entregas(assinante_id), tentativas(entrega_id), eventos(chave_idempotencia)
```

## HTTP (porta padrão 8095, flag --porta; db padrão ./bus.db, flag --db)
- `POST /eventos/{topico}` — corpo = JSON livre. Headers opcionais: `X-Idempotencia`
  (se repetido, responde 200 com `duplicado: true` e não cria entrega nova).
  Se `--hmac-segredo` estiver setado, exigir `X-Assinatura: sha256=<hex>` (HMAC-SHA256 do corpo
  cru); inválida/ausente → 401. Cria o evento e **uma entrega pendente por assinante ativo**.
  Responde `202 {id, entregas_criadas}`; tópico inexistente → 404.
- `POST /topicos` `{nome, descricao?}` → 201 (idempotente por nome: se existe, devolve o existente)
- `GET /topicos` → lista tópicos com seus assinantes (ativo, max_tentativas, backoff_ms, url)
- `POST /topicos/{topico}/assinantes` `{nome, url, segredo?, max_tentativas?, backoff_ms?}` → 201
- `GET /entregas?status=&topico=&limite=` (limite padrão 50) → lista com evento (id, topico),
  assinante (nome, url), status, tentativas, proxima_tentativa_em, ultimo_erro
- `POST /entregas/{id}/reenviar` → destrava: status=pendente, tentativas=0, agenda agora → 202
- `GET /saude` → `{ok: true, versao}`
- `GET /metricas` → contadores: eventos total, entregas por status, tentativas total, tópicos, assinantes

## Dispatcher (tokio task, loop de 500ms)
1. Pega até 20 entregas com status `pendente` ou `falha_temporaria` e `proxima_tentativa_em <= agora`,
   numa transação `BEGIN IMMEDIATE` com `UPDATE ... SET status='em_entrega' ... RETURNING *`
   (SQLite não tem SKIP LOCKED: serializar o pickup é suficiente aqui).
2. Para cada entrega: POST na URL do assinante, corpo = payload do evento, headers
   `X-Webhook-Bus-Evento: <evento_id>`, `X-Webhook-Bus-Tentativa: <n>`,
   `X-Webhook-Bus-Assinatura: sha256=<hmac do corpo com o segredo do assinante, se houver>`,
   timeout de 10s. Mede a latência em ms.
3. Grava em `tentativas` (numero, status_http, erro, ms) e atualiza a entrega:
   - 2xx → `entregue`
   - senão: `tentativas += 1`; se `tentativas < max_tentativas` →
     `proxima_tentativa_em = agora + backoff_ms * 2^(tentativas-1)` com **teto de 1h** e status
     `falha_temporaria`; senão → `falha_permanente` (guarda o `ultimo_erro`).
4. Usa o cache em memória para resolver URL/segredo do assinante; o cache é recarregado quando
   um tópico/assinante é criado (canal `tokio::sync::watch`).

## Retenção (tokio task)
- A cada 6h (e uma vez no boot): apaga `entregas` com `atualizado_em < agora - --retencao-dias`
  (padrão 30; aceitar `--retencao-dias 0` = desligado), depois `tentativas` órfãs e
  `eventos` sem entregas; em seguida `PRAGMA wal_checkpoint(TRUNCATE)`.
- Loga quantas linhas removeu.

## Testes
- `tests/backoff.rs`: valida a progressão do backoff e o teto de 1h (exponha a função como
  `pub fn backoff_ms(base: u64, tentativa: u32) -> u64`).
- `cargo test` precisa passar.

## Critérios de aceite
- `cargo build --release` sem warnings graves e `cargo test` passando.
- O binário sobe, cria o SQLite e responde `/saude`.
- README com comandos curl de exemplo (criar tópico, assinante, publicar evento, listar entregas,
  reenviar).
