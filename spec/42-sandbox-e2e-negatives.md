# 42 — Regressões negativas no E2E de instalação do sandbox (F1.3/F1.8)

Leia `/home/ravi/AGENTS-DEVELOPMENT.md` inteiro antes de começar. Contexto:
`/home/ravi/projects/specs/media-stack/pipeline-rollout-plan.md` (rev. 6) e
`/home/ravi/projects/specs/media-stack/pipeline-inventory.md` (F0.4). Nesta
worktree/branch `feat/sandbox-e2e-neg` do nervature:
- estender `scripts/e2e-sandbox-install.sh` (e spec `spec/39-sandbox-install-e2e.md`)
  com dois casos negativos de regressão, mantendo o fluxo positivo e o cleanup
  do trap, sem tocar `nerv-sandbox` atual, `media-stack-dcf2a958` nem
  `/opt/stacks`:
  1. **cache velho da imagem do hub:** provar que com tag local
     `ghcr.io/ravileal/nervature:local` apontando para imagem inválida/velha o
     compose com `pull_policy: always` puxa a imagem corrigida do registry e o
     hub fica healthy; se tocar tag global no daemon do host, isolar/serializar
     com lock e restaurar o ID original no trap (ou usar daemon/alias isolado
     se viável) — negativo: sem o pull_policy/cache errado não pode passar;
  2. **falha de sync/primeiro install:** induzir falha observável de hub
     unhealthy/rollback (ex.: imagem de hub inválida em cenário controlado ou
     `HUB_HEALTH_TIMEOUT_SECS` curto se disponível) e provar que não sobra
     stack/arquivo parcial (docker-compose.yml/.env ausentes ou destino
     preservado), erro nomeado e cleanup total; antes/durante/depois com
     asserção positiva e negativa.
- Rodar o script de verdade (casos positivos + negativos) e registrar placar
  no spec/TODO; deixar opção de rodar só positivos? Se criar flag, default
  deve rodar tudo. Commit explícito na branch, sem push/merge/deploy.
BAN-LIST: `git add -A`, `/opt/stacks`, container `nerv-sandbox` atual,
`media-stack-dcf2a958`, segredos, publicar release.

## Resultado medido (2026-12-18)

- `scripts/e2e-sandbox-install.sh` estendido com os dois casos negativos; default roda positivos + negativos, `E2E_SKIP_NEGATIVES=1` roda só positivos (medido `CHECKS=31 FAILS=0`).
- Duas execuções reais consecutivas do default: `CHECKS=51 FAILS=0` (RC=0) nas duas, com cleanup total verde incluindo `cleanup: zero containers/volumes/redes do cenario de falha do primeiro install`, e protegidos (`nerv-sandbox`, `media-stack-dcf2a958`, `/opt/stacks`) intactos.
- Negativo 1: lock `flock` da tag global, tag envenenada com `alpine:3.20`, controle negativo `pull_policy: missing` não sobe, compose real com `pull_policy: always` puxa a imagem corrigida do registry (`hub healthy` + `/ready` `ready:true`), tag restaurada ao ID original no fluxo e no `trap`.
- Negativo 2: `HUB_DATA` inválido + `HUB_HEALTH_TIMEOUT_SECS=0` (hub do sandbox de teste reiniciado) induziu `hub did not become healthy within 0s (deadline hub-health)` no `sync-stack` de primeiro install; rollback nomeado `destination restore up skipped: no previous destination stack to restore`, `.env`/`docker-compose*.yml` ausentes no destino e resíduos removidos no cleanup.
- Saída completa e notas registradas em `spec/39-sandbox-install-e2e.md`; `bash -n` e `git diff --check` EXIT=0. Commit local explícito na branch `feat/sandbox-e2e-negatives`, sem push/merge/deploy.
