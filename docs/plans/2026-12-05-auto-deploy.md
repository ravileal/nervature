# Auto-deploy da imagem publicada (poll no hub)

Data: 2026-12-05 · Repos: `nervature` (Rust) + `media-stack` (compose/setup/executor)

## Objetivo

Quando a imagem `ghcr.io/<owner>/anime-tracker-api:latest` muda (push na `main` do anime-tracker),
o stack que roda aquele serviço se atualiza sozinho — sem webhook público, sem automação no host,
sem serviço residente novo.

## Desenho

1. **Gatilho:** uma activity do hub (intervalo, default 15 min) publica `deploy.poll` com o payload
   `{"reason":"schedule"}`. Activity é só agenda: quem decide é o script.
2. **Execução:** o subscriber `deploy` (kind `command`) roda no container descartável do executor,
   com dois mounts novos e o binário `docker` + plugin `compose` na imagem do executor:
   - `/var/run/docker.sock` (rw),
   - o diretório do stack no host (ro, em `/stack`).
3. **Idempotência:** `deploy.sh` roda `docker compose -p <projeto> --project-directory /stack pull <serviço>`
   e depois `up -d --no-deps <serviço>`. Compose só recria quando o digest mudou; o script sai 0 nos
   dois casos e reporta no stdout o que fez (`pulled` / `unchanged` / `recreated`).
4. **Trava:** projeto e serviço vêm de env (`DEPLOY_PROJECT`, `DEPLOY_SERVICE`); sem eles o script
   sai 64 sem tocar em nada. Nunca roda `up -d` sem `--no-deps` e nunca sem serviço nomeado.

## Mudanças

### nervature (Rust)

- `SubscriberConfig`, `Subscriber`, `NewSubscriberRequest`, `SubscriberSummary`, `CachedSubscriber`:
  novo campo `docker: bool` (default false), coluna `docker INTEGER NOT NULL DEFAULT 0`.
- `ExecutorConfig`: novo campo `stack_dir: String`; flag `--executor-stack-dir <host-path>`; vazio = nenhum mount.
- `destinations/command.rs`: quando `subscriber.docker`, os mounts passam a ser
  `[scripts(ro), /var/run/docker.sock(rw), stack_dir(ro → /stack)]`.
- Reconcile (`provision.rs`) compara o campo novo, senão o boot fica divergindo.
- Testes: mounts com e sem `docker`; default do campo; reconcile do campo.

### media-stack

- `executor/Dockerfile`: instalar `docker-cli` + plugin `compose` (alpine: `docker-cli`, `docker-cli-compose`).
- `executor/scripts/deploy.sh`: o script acima, com `set -euo pipefail` e mensagem final de estado.
- `scripts/events-render.py` (e o JSON de origem): incluir, **só quando `DEPLOY_AUTO=1`**, o tópico
  `deploy.poll`, a activity `deploy-poll` (intervalo de `DEPLOY_POLL_MINUTES`, default 15) e o
  subscriber `deploy` (`docker: true`).
- `docker-compose.hub.yml`: repassar `--executor-stack-dir` (de `DEPLOY_STACK_DIR`, default o
  directory do próprio stack) e `DEPLOY_PROJECT`/`DEPLOY_SERVICE` via `--executor-env`.
- `setup.sh`: opt-in `DEPLOY_AUTO=1` (default 0), grava no `.env`, idempotente; README do executor
  ganha a linha do `deploy` na tabela de commands.

## Provas

1. `cargo test` do hub verde, incluindo os testes novos de mount e de reconcile.
2. `setup.sh` com `DEPLOY_AUTO=1` renderiza `events.json` com o tópico/activity/subscriber; sem a env,
   o arquivo fica idêntico ao de hoje.
3. Smoke real: rodar o command `deploy` uma vez na mão, com o socket e o `/stack` montados, e ver o
   stdout dizer `unchanged` (nada a fazer) — e, depois de um push de teste, `recreated`.
4. Nenhum container residente novo; o socket só é montado no container descartável de quem declara
   `docker: true`.
