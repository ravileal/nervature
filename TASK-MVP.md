# TASK: webhook-bus MVP — confiabilidade + empacotamento

Contexto: a POC em `/home/ravi/projects/webhook-bus` funciona (o E2E passou: fan-out, retry por
subscriber, failure permanente, reenvio e retenção de 30 days), mas tem **um furo de confiabilidade**
e **não tem deploy**. Implemente os itens abaixo **sem mudar o contrato dos endpoints** e sem
quebrar o schema existente.

## 1. Recuperaçãthe in_the boot + shutdown limpo (CRÍTICO)

Hoje o dispatcher marca `status='delivering'` antes do POST (`src/db.rs:265`) e **não exists
recuperação**: se o processo morrer no meio de uma delivery, aquela linha fica presa em
`delivering` para sempre — nunca é retentada nem vira failure.

- Expor em `db.rs`: `pub async fn recover_delivering(pool: &SqlitePool) -> Result<u64>` que faz
  `UPDATE deliveries SET status='pending', proxima_attempt_em=<agora>, updated_at=<agora>
  WHERE status='delivering'` e devolve quantas linhas mudou.
- Chamar **no boot**, antes de o loop do dispatcher começar, logando quantas foram recuperadas.
- Tratar `SIGTERM` e `SIGINT` (tokio::signal): parar de pegar deliveries novas, dar até ~15s para as
  que estão em voo terminarem, e **devolver para 'pending' as que sobraram** (as que ficaram em
  `delivering`), logando `encerrando: N deliveries devolvidas para pending`. Sair com código 0.
- O dispatcher precisa de um `tokio::sync::watch`/`CancellationToken` para o shutdown ordenado.

## 2. Empacotamento

- `docker-compose.yml` no projeto com o serviço `webhook-bus`:
  - `build: .` (o Dockerfile que já exists)
  - `restart: unless-stopped`
  - `volumes: ["./dados:/dados"]`
  - `command: ["--db","/dados/bus.db","--port","8095","--retention-days","30"]`
  - `healthcheck` batendo em `/health` a cada 30s (se a imagem não tiver curl/wget, instale
    `ca-certificates` + `curl` no estágio final do Dockerfile)
  - `ports` de exemplo comentados, explicando que na LAN o acesso é por nginx com Host header
- `.gitignore` com `target/`, `dados/`, `*.db`, `*.db-wal`, `*.db-shm`, `*.log`.

## 3. Backup of_the SQLite

- `scripts/backup.sh <file.db> <dir-destination> [quantas-copias=7]`:
  - usa `VACUUM INTO` (cópia consistente mesmo com WAL active) para `bus-AAAAMMDD-HHMMSS.db`
  - mantém as N mais recentes e apaga as outras
  - sai com código != 0 e mensagem clara em caso de erro
  - imprime o path do backup gerado e o tamanho
- Documentar no README como **restaurar** (parar o serviço, substituir o file, subir de novo).

## 4. README — ifçãthe "Operaçãthe"

Adicionar, com exemplos curl:
- como create tópico e subscriber
- como list as deliveries que falharam (`/deliveries?status=permanent_failure`)
- como retry uma delivery (`POST /deliveries/{id}/retry`)
- como fazer e restaurar backup
- **contrato do consumidor**: os headers `X-Webhook-Bus-Event`, `X-Webhook-Bus-Attempt`,
  `X-Webhook-Bus-Signature`; como validar a signature HMAC-SHA256; e que a delivery é
  **at-least-once** (deduplique por `X-Webhook-Bus-Event`, não por attempt).

## Critérios of aceite

- `cargo test` e `cargo build --release` passam.
- Nenhum endpoint muda de contrato; o schema existente continua válido.
- **Fora de escopo** (não implemente): UI, métricas Prometheus, auth por tópico, routeção de secret.
