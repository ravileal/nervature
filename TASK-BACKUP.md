# TASK: backup do SQLite feito pelo próprio hub (sem cron no host)

Hoje o backup é um script externo chamado por um cron **do host**. A ideia é o hub cuidar disso
sozinho, dentro do container, reaproveitando o tick periódico que a retenção já usa — nada de
componente fora do docker-compose.

## O que implementar

- Flag nova `--backup-dir <dir>` (default: vazio = desligado) e `--backup-manter <n>` (default 7).
- Com `--backup-dir` setado:
  - rodar `VACUUM INTO '<dir>/bus-<AAAAMMDD-HHMMSS>.db'` — cópia consistente mesmo com WAL ativo
  - manter as `n` cópias mais recentes e apagar as mais antigas
  - logar `backup: <caminho> (<tamanho>)` e, em rotação, quantas removeu
  - falha no backup loga erro e **não** derruba o serviço
- Rodar no mesmo tick periódico da retenção (ou num intervalo próprio, ex. a cada 6h).
- `scripts/backup.sh` continua no repo (uso manual/emergência), mas o caminho normal passa a ser
  o próprio hub.
- Teste de integração: com um dir temporário, ligar o backup, rodar o tick e conferir que o
  arquivo foi criado e que a rotação mantém N.

## Aceite

- `cargo test` e `cargo build --release` passam.
- Nenhum endpoint muda de contrato.
