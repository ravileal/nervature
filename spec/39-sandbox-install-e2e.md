# 39 — E2E de instalação do usuário final no sandbox Arch

Leia `/home/ravi/AGENTS-DEVELOPMENT.md` inteiro antes de começar.

## Objetivo

Versionar em `scripts/e2e-sandbox-install.sh` um E2E black-box de **jornada
de instalação do usuário final**: imagem Arch limpa com o pacote `nervature`
instalado (`docker/Dockerfile.sandbox` / `nerv-sandbox:latest`), subir o hub,
rodar `nrv pipeline run --from ...@develop:nerv.json` não-interativo para AniDeck
e provar stack saudável + URLs + limpeza total.

É o teste que cobre o caminho que os E2E do media-stack não cobrem (engine de
provision/sync/verify declarativo atrás de pacote instalado). Não modificar os
E2E do media-stack.

## Contrato do script

- Executável na raiz do repo: `scripts/e2e-sandbox-install.sh` (bash, `set -euo pipefail`).
- Pré-condições: daemon Docker do host acessível; imagem `nerv-sandbox:latest`
  existente (opção `E2E_SANDBOX_BUILD=1` pode chamar `docker/build-sandbox.sh`,
  mas o default não rebuilda). Falha nomeada e exit 1 sem tocar nada se faltar.
- Cria **container sandbox próprio** (nome único, ex. `nerv-install-e2e-<id>`)
  a partir de `nerv-sandbox:latest`, com HOME bind **no mesmo caminho absoluto**
  no host e no container, ex. `/home/ravi/nerv-install-e2e-<id>`, dono uid 1000,
  socket do Docker do host montado + `--group-add` do GID do socket, `-e HOME=...`,
  `-w ...`. Nunca usar/parar/reusar o container atual `nerv-sandbox`.
- Nunca escrever em `/opt/stacks`, `/home/ravi/nerv-sandbox` nem alterar tags
  globais de imagem (`ghcr.io/ravileal/nervature:*`). Todo estado do teste
  vive no home temporário e nos containers/volumes/redes do daemon do host
  criados a partir dele.
- `MEDIA_DIR` do run = o HOME temporário do sandbox (`<temp-home>`); o stack
  destino esperado é `<temp-home>/media-stack-<8 hex>`.
- Cleanup obrigatório em `trap` (sucesso, falha ou interrupção): derrubar
  todos os stacks cujo compose project/working_dir nasça desse home temporário
  (`docker compose ... down -v --remove-orphans` com os `config_files` labels
  reais, incluindo clones de validação do provision), remover volumes/redes
  resíduos desses projetos, remover o container sandbox de teste e apagar o
  home temporário (helper root se precisar). `E2E_KEEP=1` preserva para debug
  e imprime como limpar manualmente.
- Saída estilo harness: `ok - <checagem>`, `FAIL - <checagem>`, placa final
  `CHECKS=<N> FAILS=<M>`; exit 0 só com FAILS=0. Nada de segredo/token em stdout.

## Jornada e asserções obrigatórias (antes/durante/depois)

ANTES:
1. Container sandbox sobe e o hub interno responde `GET http://127.0.0.1:8097/ready`
   com HTTP 200 e `"ready":true`.
2. `pacman -Qi nervature` tem versão instalada; `/usr/lib/systemd/user/nervature.service`
   existe; `nrv --version` funciona.
3. Home temporário não tem media-stack prévio (nenhum `media-stack-*`).

DURANTE (dentro do sandbox, não-interativo, sem TTY):
4. `cd "$HOME" && nrv pipeline run --from "$E2E_SOURCE" --input MEDIA_DIR="$HOME" --input STACK=anideck`
   com `E2E_SOURCE` default `https://github.com/ravileal/media-server-stack@develop:nerv.json`
   termina exit 0 e o corpo contém `"status": "succeeded"` (run id extraído ou
   consulta `/pipeline-runs/<id>` se necessário).
5. Existe exatamente um `<temp-home>/media-stack-<8 hex>`; `.env` tem
   `COMPOSE_PROJECT_NAME` igual ao basename do diretório e `NGINX_ALT_PORT`;
   `COMPOSE_FILE` inclui `docker-compose.ffmpeg.yml` se ainda for o contrato
   atual (ou verificar efeito real, não só string).

DEPOIS:
6. Containers do stack (prefixo do `.env`): `hub`, `anideck`, `nginx`,
   `player`, `translator`, `transmission` em runtime/healthy conforme healthcheck;
   `ffmpeg-tools` exited 0; imagem do player é a versão publicada esperada
   (`PLAYER_VERSION` do `.env`, ex. `ghcr.io/ravileal/liveplay:v0.6.17`);
   `docker inspect` do hub usa imagem de hub atual e está healthy.
7. URLs de saída acessíveis do host na `NGINX_ALT_PORT`:
   - raiz `http://127.0.0.1:<port>/` → 200;
   - `Host: anime.localhost:<port>` em `/tv` → 200;
   - `Host: transmission.localhost:<port>` em `/transmission/web/` → 200;
   - `Host: player.localhost:<port>` em `/api/health` → 200.
8. Regressão player/ffmpeg (o bug real que motivou o teste): gerar um mkv
   minúsculo de teste em `<stack>/media/` (ex. usando `/opt/tools/ffmpeg` da
   imagem `ffmpeg-tools:local`/`ffmpeg-tools` com lavfi testsrc 1-2s, libx264)
   e provar, pelo ingress `player.localhost`, `GET /thumb/local/<base64(/animes/<arquivo>)>?token=$PLAYER_TOKEN&t=30`
   → 200 `image/jpeg` e `/hls/local/.../master.m3u8?token=...` → 200 com
   playlist; se o ffmpeg-tools não permitir gerar o fixture de forma
   determinística, declarar a alternativa concreta usada (fixture embutido),
   nunca pular a checagem de thumb/HLS em silêncio.
9. Cleanup (sem `E2E_KEEP`): zero containers/volumes/redes originados do home
   temporário, container de teste e home temporário removidos; `nerv-sandbox`
   atual e `/opt/stacks` intocados.

## Arquivos (owner paths)

- `scripts/e2e-sandbox-install.sh` (novo, executável)
- `spec/39-sandbox-install-e2e.md` (este spec; pode anotar resultado/limites)
- `TODO.md` (plano com status e prova por item)
- Se precisar de fixture pequeno, caminho sob `scripts/` ou `tests/` documentado.

Ban-list: `src/` (não é para mudar engine aqui), `/opt/stacks/**`,
`/home/ravi/nerv-sandbox/**`, container `nerv-sandbox`, tags de imagem globais,
`git add -A`, push/merge (o executor só commita na branch do worktree).

## Critério de aceite + prova

- Rodar `scripts/e2e-sandbox-install.sh` no worktree usando `nerv-sandbox:latest`
  e anexar a saída (placa final com FAILS=0) — o teste precisa ser executado de
  verdade, não só escrito.
- Rodar `bash -n scripts/e2e-sandbox-install.sh`.
- Segunda execução seguida também passa (limpeza idempotente, sem colisão de
  nome/porta com a primeira); provar que a stack atual `media-stack-dcf2a958`
  e o container `nerv-sandbox` continuam healthy depois.
- Commit explícito dos caminhos acima na branch `feat/sandbox-install-e2e`.
- Reviewer separado depois fará review read-only; o executor deixa diff limpo.

## Resultado da execução (2026-12-18)

`scripts/e2e-sandbox-install.sh` implementado (executável; `bash -n` EXIT=0).

Notas do contrato implementado:
- Container `nerv-install-e2e-<timestamp>-<pid>-<rand>` e home `/home/ravi/nerv-install-e2e-<id>` (uid 1000, bind no mesmo path, socket do host + `--group-add`); o `nerv-sandbox` atual nunca é usado/reusado.
- Cleanup em `trap` EXIT/INT/TERM: descobre projetos por labels `com.docker.compose.project.working_dir`/`config_files` sob o home e por `.env` sob o home (destino `media-stack-<uuid8>` + clone de validação `media-stack-<run_id>`), derruba com `docker compose ... down -v --remove-orphans` usando os `config_files` reais, remove containers residuais (inclusive por mount sob o home), volumes/redes por label exato, container de teste e home temporário (helper root quando necessário), e valida zero resíduos. `E2E_KEEP=1` preserva container/home/stacks e imprime os comandos de limpeza manual.
- Player healthcheck tem `start_period=20s`/`interval=30s`: o script aguarda até 120s o estado healthy/running dos serviços antes das asserções.
- Fixture gerado com `/opt/tools/ffmpeg` de `ffmpeg-tools:local` (`testsrc` 2s 320x180 `libx264`, sem áudio) em `<stack>/media/e2e-fixture.mkv`. O `<ref>` do player é base64url sem padding do caminho absoluto do container `/animes/e2e-fixture.mkv` (variante URL-safe exigida pelas rotas reais `/thumb/local/<ref>` e `/hls/local/<ref>/...`, equivalente ao base64 do spec).

Saída medida da primeira execução com `nerv-sandbox:latest` (segunda execução imediatamente seguinte: placa idêntica `CHECKS=31 FAILS=0`, Exit 0):

```text
ok - antes: home temporario criado com uid 1000
ok - antes: container sandbox sobe e GET /ready responde HTTP 200 ready:true
ok - antes: pacman -Qi nervature tem versao instalada (1.14.2-1)
ok - antes: /usr/lib/systemd/user/nervature.service existe
ok - antes: nrv --version funciona (nrv 1.1.0)
ok - antes: home temporario sem media-stack-* previo
ok - durante: nrv pipeline run nao-interativo termina exit 0
ok - durante: corpo do run contem "status": "succeeded"
ok - durante: existe exatamente um <temp-home>/media-stack-<8 hex>
ok - durante: .env COMPOSE_PROJECT_NAME igual ao basename do diretorio
ok - durante: .env define NGINX_ALT_PORT (32564)
ok - durante: .env COMPOSE_FILE inclui docker-compose.ffmpeg.yml
ok - depois: container hub em runtime/healthy
ok - depois: container anideck em runtime/healthy
ok - depois: container nginx em runtime/healthy
ok - depois: container player em runtime/healthy
ok - depois: container translator em runtime/healthy
ok - depois: container transmission em runtime/healthy
ok - depois: container ffmpeg-tools exited 0
ok - depois: imagem do player e a versao publicada esperada (ghcr.io/ravileal/liveplay:v0.6.17)
ok - depois: hub usa a imagem de hub atual (ghcr.io/ravileal/nervature:local) e esta healthy
ok - depois: URL raiz http://127.0.0.1:<NGINX_ALT_PORT>/ responde 200
ok - depois: Host anime.localhost:<port> /tv responde 200
ok - depois: Host transmission.localhost:<port> /transmission/web/ responde 200
ok - depois: Host player.localhost:<port> /api/health responde 200
ok - depois: fixture mkv gerado em <stack>/media/ via ffmpeg-tools
ok - depois: /thumb/local/<base64url(/animes/e2e-fixture.mkv)>?token=...&t=30 responde 200 image/jpeg
ok - depois: /hls/local/<base64url(/animes/e2e-fixture.mkv)>/master.m3u8?token=... responde 200 com playlist
ok - cleanup: zero containers/volumes/redes originados do home temporario
ok - cleanup: container de teste e home temporario removidos
ok - protegidos: nerv-sandbox e media-stack-dcf2a958 healthy/intactos e /opt/stacks intocado
CHECKS=31 FAILS=0
```

Verificação independente após a segunda execução: sem `/home/ravi/nerv-install-e2e-*`, sem containers/volumes/redes dos projetos de teste; `nerv-sandbox` `running` e `/ready` 200 `{"ready":true,"version":"1.1.0"}`; `media-stack-dcf2a958` com `hub`/`anideck`/`player`/`translator` healthy e `nginx`/`transmission` running; `/opt/stacks` com os mesmos diretórios e hash de configuração antes/depois (coberto pela checagem de protegidos do próprio script).

## Resultado dos negativos (spec 42, 2026-12-18)

`scripts/e2e-sandbox-install.sh` estendido com os dois casos negativos de
regressão do spec 42 (default roda positivos + negativos; `E2E_SKIP_NEGATIVES=1`
roda só positivos, medido `CHECKS=31 FAILS=0`):

- **Negativo 1 (cache velho do hub):** sob `flock` em
  `/tmp/nerv-e2e-sandbox-hub-tag.lock`, captura o ID original da tag
  `ghcr.io/ravileal/nervature:local`, envenena a tag com `alpine:3.20`,
  verifica o contrato `pull_policy: always` do compose do hub, prova o controle
  negativo com `pull_policy: missing` (usa o cache inválido e não sobe), recria
  o hub pela composição real (`up -d --force-recreate --no-deps hub`) provando
  que a tag/container passam para a imagem corrigida do registry e o hub fica
  `healthy` + `/ready` `ready:true`, e restaura o ID original no fluxo normal e
  no `trap` de cleanup.
- **Negativo 2 (falha de sync/primeiro install):** deriva o `nerv.json` em
  `$HOME/.e2e/fail-manifest` adicionando o input oculto `HUB_DATA`, o nome
  `HUB_HEALTH_TIMEOUT_SECS` no `env` do `sync-stack` e `max_attempts=1` em
  todos os stages; reinicia apenas o hub do container sandbox de teste com
  `HUB_HEALTH_TIMEOUT_SECS=0`; prepara `HUB_DATA` inválido (`nervature.db` como
  diretório) para o hub não ficar healthy; roda o pipeline em background
  medindo antes (destino vazio), durante (destino promovido com `.env` +
  `docker-compose.yml` e containers do projeto criados) e depois (exit 1, erro
  nomeado `hub did not become healthy within 0s (deadline hub-health)` +
  `production sync failed after writing ...; rollback restored every replaced
  file; destination restore up skipped: no previous destination stack to
  restore`, sem `"status": "succeeded"` e sem `.env`/`docker-compose*.yml` no
  destino). Os containers/volumes/redes do cenário de falha são removidos pelo
  cleanup total e a checagem específica de zero resíduos fica verde; arquivos
  de runtime criados pelo app que subiu (`anideck.db*`) ficam sob diretórios
  pré-criados até o cleanup apagar o home temporário, sem config promovida
  restante.

Saída medida da primeira execução completa default (a segunda execução
imediatamente seguinte repetiu `CHECKS=51 FAILS=0`, RC=0):

```text
ok - antes: home temporario criado com uid 1000
ok - antes: container sandbox sobe e GET /ready responde HTTP 200 ready:true
ok - antes: pacman -Qi nervature tem versao instalada (1.14.2-1)
ok - antes: /usr/lib/systemd/user/nervature.service existe
ok - antes: nrv --version funciona (nrv 1.1.0)
ok - antes: home temporario sem media-stack-* previo
ok - durante: nrv pipeline run nao-interativo termina exit 0
ok - durante: corpo do run contem "status": "succeeded"
ok - durante: existe exatamente um <temp-home>/media-stack-<8 hex>
ok - durante: .env COMPOSE_PROJECT_NAME igual ao basename do diretorio
ok - durante: .env define NGINX_ALT_PORT (32564)
ok - durante: .env COMPOSE_FILE inclui docker-compose.ffmpeg.yml
ok - depois: container hub em runtime/healthy
ok - depois: container anideck em runtime/healthy
ok - depois: container nginx em runtime/healthy
ok - depois: container player em runtime/healthy
ok - depois: container translator em runtime/healthy
ok - depois: container transmission em runtime/healthy
ok - depois: container ffmpeg-tools exited 0
ok - depois: imagem do player e a versao publicada esperada (ghcr.io/ravileal/liveplay:v0.6.17)
ok - depois: hub usa a imagem de hub atual (ghcr.io/ravileal/nervature:local) e esta healthy
ok - depois: URL raiz http://127.0.0.1:<NGINX_ALT_PORT>/ responde 200
ok - depois: Host anime.localhost:<port> /tv responde 200
ok - depois: Host transmission.localhost:<port> /transmission/web/ responde 200
ok - depois: Host player.localhost:<port> /api/health responde 200
ok - depois: fixture mkv gerado em <stack>/media/ via ffmpeg-tools
ok - depois: /thumb/local/<base64url(/animes/e2e-fixture.mkv)>?token=...&t=30 responde 200 image/jpeg
ok - depois: /hls/local/<base64url(/animes/e2e-fixture.mkv)>/master.m3u8?token=... responde 200 com playlist
ok - neg1 antes: hub da stack positiva healthy antes do cenario de cache velho
ok - neg1 antes: lock exclusivo da tag global do hub adquirido
ok - neg1 antes: tag ghcr.io/ravileal/nervature:local existe com imagem valida distinta da invalida
ok - neg1 antes: compose do hub declara pull_policy always
ok - neg1 durante: tag local envenenada aponta para imagem invalida (alpine:3.20)
ok - neg1 controle negativo: compose com pull_policy missing usa cache velho invalido e nao sobe
ok - neg1 durante: compose com pull_policy always puxou imagem corrigida do registry e recriou hub
ok - neg1 depois: hub healthy e /ready ready:true com imagem corrigida do registry
ok - neg1 depois: tag global do hub restaurada ao ID original
ok - neg2 antes: destino de falha vazio sem media-stack-* previo
ok - neg2 antes: manifesto de falha derivado com HUB_HEALTH_TIMEOUT_SECS no sync-stack, max_attempts=1 e input HUB_DATA
ok - neg2 antes: HUB_DATA invalido preparado para deixar o hub unhealthy no up
ok - neg2 antes: hub do sandbox reiniciado com HUB_HEALTH_TIMEOUT_SECS=0 e /ready 200
ok - neg2 durante: sync escreveu destino temporario e tentou subir containers antes do rollback
ok - neg2 depois: run de falha termina exit != 0 (rc=1)
ok - neg2 depois: erro nomeado de hub unhealthy (deadline hub-health)
ok - neg2 depois: rollback nomeado sem restore-up em first install
ok - neg2 depois: saida do run de falha nao contem status succeeded
ok - neg2 depois: zero stack/arquivo parcial no destino de falha (.env/docker-compose.yml ausentes)
ok - cleanup: zero containers/volumes/redes originados do home temporario
ok - cleanup: container de teste e home temporario removidos
ok - cleanup: zero containers/volumes/redes do cenario de falha do primeiro install
ok - protegidos: nerv-sandbox e media-stack-dcf2a958 healthy/intactos e /opt/stacks intocado
CHECKS=51 FAILS=0
```

Verificação independente após as execuções: sem `/home/ravi/nerv-install-e2e-*`
nem containers de teste; tag `ghcr.io/ravileal/nervature:local` de volta a
`sha256:aea280f9fbf03ca418ba3843266edf6a22db6faf42f4730b2721e6783f8211d7`;
`nerv-sandbox` running e `media-stack-dcf2a958-hub` running/healthy;
`bash -n scripts/e2e-sandbox-install.sh` e `git diff --check` EXIT=0.
