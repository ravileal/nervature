# TASK: webhook-bus MVP — confiabilidade + empacotamento

Contexto: a POC em `/home/ravi/projects/webhook-bus` funciona (o E2E passou: fan-out, retry por
assinante, falha permanente, reenvio e retenção de 30 dias), mas tem **um furo de confiabilidade**
e **não tem deploy**. Implemente os itens abaixo **sem mudar o contrato dos endpoints** e sem
quebrar o schema existente.

## 1. Recuperação no boot + shutdown limpo (CRÍTICO)

Hoje o dispatcher marca `status='em_entrega'` antes do POST (`src/db.rs:265`) e **não existe
recuperação**: se o processo morrer no meio de uma entrega, aquela linha fica presa em
`em_entrega` para sempre — nunca é retentada nem vira falha.

- Expor em `db.rs`: `pub async fn recuperar_em_entrega(pool: &SqlitePool) -> Result<u64>` que faz
  `UPDATE entregas SET status='pendente', proxima_tentativa_em=<agora>, atualizado_em=<agora>
  WHERE status='em_entrega'` e devolve quantas linhas mudou.
- Chamar **no boot**, antes de o loop do dispatcher começar, logando quantas foram recuperadas.
- Tratar `SIGTERM` e `SIGINT` (tokio::signal): parar de pegar entregas novas, dar até ~15s para as
  que estão em voo terminarem, e **devolver para 'pendente' as que sobraram** (as que ficaram em
  `em_entrega`), logando `encerrando: N entregas devolvidas para pendente`. Sair com código 0.
- O dispatcher precisa de um `tokio::sync::watch`/`CancellationToken` para o shutdown ordenado.

## 2. Empacotamento

- `docker-compose.yml` no projeto com o serviço `webhook-bus`:
  - `build: .` (o Dockerfile que já existe)
  - `restart: unless-stopped`
  - `volumes: ["./dados:/dados"]`
  - `command: ["--db","/dados/bus.db","--porta","8095","--retencao-dias","30"]`
  - `healthcheck` batendo em `/saude` a cada 30s (se a imagem não tiver curl/wget, instale
    `ca-certificates` + `curl` no estágio final do Dockerfile)
  - `ports` de exemplo comentados, explicando que na LAN o acesso é por nginx com Host header
- `.gitignore` com `target/`, `dados/`, `*.db`, `*.db-wal`, `*.db-shm`, `*.log`.

## 3. Backup do SQLite

- `scripts/backup.sh <arquivo.db> <dir-destino> [quantas-copias=7]`:
  - usa `VACUUM INTO` (cópia consistente mesmo com WAL ativo) para `bus-AAAAMMDD-HHMMSS.db`
  - mantém as N mais recentes e apaga as outras
  - sai com código != 0 e mensagem clara em caso de erro
  - imprime o caminho do backup gerado e o tamanho
- Documentar no README como **restaurar** (parar o serviço, substituir o arquivo, subir de novo).

## 4. README — seção "Operação"

Adicionar, com exemplos curl:
- como criar tópico e assinante
- como listar as entregas que falharam (`/entregas?status=falha_permanente`)
- como reenviar uma entrega (`POST /entregas/{id}/reenviar`)
- como fazer e restaurar backup
- **contrato do consumidor**: os headers `X-Webhook-Bus-Evento`, `X-Webhook-Bus-Tentativa`,
  `X-Webhook-Bus-Assinatura`; como validar a assinatura HMAC-SHA256; e que a entrega é
  **at-least-once** (deduplique por `X-Webhook-Bus-Evento`, não por tentativa).

## Critérios de aceite

- `cargo test` e `cargo build --release` passam.
- Nenhum endpoint muda de contrato; o schema existente continua válido.
- **Fora de escopo** (não implemente): UI, métricas Prometheus, auth por tópico, rotação de segredo.
