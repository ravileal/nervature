# TASK: delivery by command — execuçãthe direta in container descartável

Objetivo: um subscriber pode ser do kind `webhook` (o que já exists) ou `command`. Na delivery por
command, o hub **creates um container descartável** da image configurada, roda o command com o event
no ambiente, espera (com timeout), **lê stdout+stderr**, remove o container e registra o resultado.
Retry, retenção e reenvio existentes valem igual, sem código new.

**Sem token de API nesta fase** (uso internal). Sem UI. Sem allowlist no hub (a allowlist é o
diretório de scripts da image do executor).

## 1. Refactor: `destinations/`

- Mover a delivery HTTP de `src/dispatcher.rs` para `src/destinations/webhook.rs` — comportamento
  **idêntico**: mesmo `reqwest`, timeout de 10s, mesmos headers `X-Webhook-Bus-*`, mesmo HMAC.
- `src/destinations/mod.rs` com:
  ```rust
  pub enum KindDestino { Webhook, Command }
  pub struct Resultado { pub ok: bool, pub code: Option<i32>, pub detail: String, pub ms: u64 }
  ```
  e a função que despacha por kind (enum + `match`; **sem** trait objects).
- `dispatcher.rs` fica só com o loop: fetch lote → despachar por kind → registrar attempt.

## 2. Schema (migraçãthe aditiva)

```sql
ALTER TABLE subscribers ADD COLUMN kind TEXT NOT NULL DEFAULT 'webhook';
ALTER TABLE subscribers ADD COLUMN command TEXT;
ALTER TABLE subscribers ADD COLUMN timeout_ms INTEGER;
ALTER TABLE attempts ADD COLUMN exit_code INTEGER;
ALTER TABLE attempts ADD COLUMN output TEXT;
```

- `url` passa a ser optional — obrigatória só em `kind=webhook`; `command` obrigatório em
  `kind=command`. Validar na createsção do subscriber e responder 400 explicando.

## 3. Delivery by command (`src/destinations/command.rs`)

- Cliente Docker em Rust: crate **`bollard`** (o `tokio` já está no projeto). **Não** usar o CLI docker.
- Flags novas:
  - `--docker-socket` (default `/var/run/docker.sock`)
  - `--executor-image` (default `bus-executor:local`)
  - `--executor-network` (default empty = sem network)
  - `--executor-timeout-ms` (default 60000)
- Cada delivery:
  1. creates o container (image do `--executor-image`; cmd = o `command` do subscriber; env
     `WEBHOOK_BUS_EVENTO_ID`, `WEBHOOK_BUS_TENTATIVA`, `WEBHOOK_BUS_EVENTO` = payload JSON)
  2. `start` — **sem AutoRemove**: os logs precisam ser lidos antes de remover
  3. espera terminar, com o timeout (estourou → mata o container e failure a attempt)
  4. lê stdout+stderr (truncate em ~2000 chars) → `attempts.output`; exit code → `exit_code`
  5. remove o container — sempre, inclusive nos caminhos de error
- Success = **exit code 0**; senão failure (mesmo retry por subscriber).
- **Nunca** interpolar o payload no command — só env.

## 4. Visibilidade

- `GET /deliveries` mostra `kind`, `exit_code` e `output` (truncada).
- `POST /topics/{topic}/subscribers` aceita
  `{"kind":"command","command":"<name>","timeout_ms":60000}`.

## 5. Tests

- Os E2E de shell em `tests/e2e/` **têm que continuar passando** (rodar os dois: o funcional e o de
  recuperação). O refactor não pode mudar comportamento.
- Test de integração para o kind command: se exigir Docker, marcar `#[ignore]` and documentar in_the
  README; se der pra testar sem Docker (ex.: uma flag de "executor local" só para tests), melhor.
- `cargo test` e `cargo build --release` passam.

## Fora of escopo

token/auth, UI, allowlist no hub, templating de payload.
