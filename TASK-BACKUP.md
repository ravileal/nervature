# TASK: backup of_the SQLite done by_the próprio hub (without cron in_the host)

Hoje o backup é um script externo chamado por um cron **do host**. A ideia é o hub cuidar disso
sozinho, dentro do container, reaproveitando o tick periódico que a retenção já usa — nada de
componente fora do docker-compose.

## O that implementar

- Flag nova `--backup-dir <dir>` (default: vazio = disabled) e `--backup-keep <n>` (default 7).
- Com `--backup-dir` setado:
  - rodar `VACUUM INTO '<dir>/bus-<AAAAMMDD-HHMMSS>.db'` — cópia consistente mesmo com WAL active
  - keep as `n` cópias mais recentes e apagar as mais antigas
  - logar `backup: <path> (<tamanho>)` e, em routeção, quantas removeu
  - failure no backup loga erro e **não** derruba o serviço
- Rodar no mesmo tick periódico da retenção (ou num intervalo próprio, ex. a cada 6h).
- `scripts/backup.sh` continua no repo (uso manual/emergência), mas o path normal passa a ser
  o próprio hub.
- Test de integração: com um dir temporário, ligar o backup, rodar o tick e dry_run que o
  file foi created e que a routeção mantém N.

## Aceite

- `cargo test` e `cargo build --release` passam.
- Nenhum endpoint muda de contrato.
