# TASK: entrega por comando — execução direta em container descartável

Objetivo: um assinante pode ser do tipo `webhook` (o que já existe) ou `comando`. Na entrega por
comando, o hub **cria um container descartável** da imagem configurada, roda o comando com o evento
no ambiente, espera (com timeout), **lê stdout+stderr**, remove o container e registra o resultado.
Retry, retenção e reenvio existentes valem igual, sem código novo.

**Sem token de API nesta fase** (uso interno). Sem UI. Sem allowlist no hub (a allowlist é o
diretório de scripts da imagem do executor).

## 1. Refactor: `destinos/`

- Mover a entrega HTTP de `src/dispatcher.rs` para `src/destinos/webhook.rs` — comportamento
  **idêntico**: mesmo `reqwest`, timeout de 10s, mesmos headers `X-Webhook-Bus-*`, mesmo HMAC.
- `src/destinos/mod.rs` com:
  ```rust
  pub enum TipoDestino { Webhook, Comando }
  pub struct Resultado { pub ok: bool, pub codigo: Option<i32>, pub detalhe: String, pub ms: u64 }
  ```
  e a função que despacha por tipo (enum + `match`; **sem** trait objects).
- `dispatcher.rs` fica só com o loop: pegar lote → despachar por tipo → registrar tentativa.

## 2. Schema (migração aditiva)

```sql
ALTER TABLE assinantes ADD COLUMN tipo TEXT NOT NULL DEFAULT 'webhook';
ALTER TABLE assinantes ADD COLUMN comando TEXT;
ALTER TABLE assinantes ADD COLUMN timeout_ms INTEGER;
ALTER TABLE tentativas ADD COLUMN codigo_saida INTEGER;
ALTER TABLE tentativas ADD COLUMN saida TEXT;
```

- `url` passa a ser opcional — obrigatória só em `tipo=webhook`; `comando` obrigatório em
  `tipo=comando`. Validar na criação do assinante e responder 400 explicando.

## 3. Entrega por comando (`src/destinos/comando.rs`)

- Cliente Docker em Rust: crate **`bollard`** (o `tokio` já está no projeto). **Não** usar o CLI docker.
- Flags novas:
  - `--docker-socket` (default `/var/run/docker.sock`)
  - `--executor-imagem` (default `bus-executor:local`)
  - `--executor-rede` (default vazio = sem rede)
  - `--executor-timeout-ms` (default 60000)
- Cada entrega:
  1. cria o container (imagem do `--executor-imagem`; cmd = o `comando` do assinante; env
     `WEBHOOK_BUS_EVENTO_ID`, `WEBHOOK_BUS_TENTATIVA`, `WEBHOOK_BUS_EVENTO` = payload JSON)
  2. `start` — **sem AutoRemove**: os logs precisam ser lidos antes de remover
  3. espera terminar, com o timeout (estourou → mata o container e falha a tentativa)
  4. lê stdout+stderr (truncar em ~2000 chars) → `tentativas.saida`; exit code → `codigo_saida`
  5. remove o container — sempre, inclusive nos caminhos de erro
- Sucesso = **exit code 0**; senão falha (mesmo retry por assinante).
- **Nunca** interpolar o payload no comando — só env.

## 4. Visibilidade

- `GET /entregas` mostra `tipo`, `codigo_saida` e `saida` (truncada).
- `POST /topicos/{topico}/assinantes` aceita
  `{"tipo":"comando","comando":"<nome>","timeout_ms":60000}`.

## 5. Testes

- Os E2E de shell em `tests/e2e/` **têm que continuar passando** (rodar os dois: o funcional e o de
  recuperação). O refactor não pode mudar comportamento.
- Teste de integração para o tipo comando: se exigir Docker, marcar `#[ignore]` e documentar no
  README; se der pra testar sem Docker (ex.: uma flag de "executor local" só para testes), melhor.
- `cargo test` e `cargo build --release` passam.

## Fora de escopo

token/auth, UI, allowlist no hub, templating de payload.
