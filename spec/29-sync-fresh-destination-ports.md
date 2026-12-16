Leia `/home/ravi/AGENTS-DEVELOPMENT.md` inteiro antes de começar.

# 29 — Sync aloca portas próprias para destino novo e re-semeia destino sem `.env`

## Bugs (medidos em run real, hub 8097, pós-DEST-3/DEST-4)
Run 70 (2026-12-16), primeira instalação do environment `teste` contra destino ausente:
- **Tentativa 1:** semeadura e rebuild passaram; o up do destino falhou com `Bind for 0.0.0.0:1024 failed: port is already allocated`. Sem `.env` prévio no destino, o merge promove as portas **geradas da efêmera** (`NGINX_HTTP_PORT=1024`, `NGINX_ALT_PORT=32561` medidos no `.env` do workspace da run 70) e a stack efêmera de validação, ainda de pé, publica exatamente essas portas.
- **Tentativas 2–5:** após o rollback da tentativa 1 remover os arquivos semeados, a pasta do destino **existe** (parcial), então `destination_existed=true` e o plano volta ao seletivo — que não re-semeia `nginx/nginx.conf` (underlay do nested mount `./nginx:/etc/nginx:ro` + `./nginx/nginx.generated.conf:/etc/nginx/nginx.conf:ro`) e o up morre com `create mountpoint ... openat nginx.conf: read-only file system`.

## Comportamento esperado
1. **Portas do destino:** quando o `.env` do destino está ausente ou não carrega `NGINX_HTTP_PORT`/`NGINX_ALT_PORT`, o sync aloca as portas que faltam para o destino com o `PortAllocator` existente (`with_taken`/published do daemon já aplicados no ctx pelo seam — incluindo as portas publicadas da efêmera viva), usando os valores gerados como preferência, e carimba no `.env` promovido (`NGINX_HTTP_PORT`/`NGINX_ALT_PORT`); quando aloca a ALT, reescreve também a porta de um `SONARR_BASE` loopback gerado para a ALT alocada (`.env` do destino self-consistente; a guarda C-alpha segue como segunda linha). Destino com as duas chaves: preservação atual byte-idêntica, sem alocar nem depender de listagem. Falha de listagem/exaustão = erro nomeado antes de qualquer escrita (fail-closed, padrão DEST-4).
2. **Gatilho de semeadura:** semear quando o destino está ausente **ou** sem `.env` no início do sync (destino parcial de tentativa anterior entra no mesmo ramo) — a decisão é calculada uma vez em `sync_production`, antes de `canonical_stack_dir` e da subnet (DEST-4), e passada ao plano. Destino com `.env` segue o plano seletivo atual (+promotes sempre do DEST-3).
3. Nenhuma mudança na alocação da efêmera, no ciclo de vida dela, nem no merge para destino completo.

## Contrato
- Dono único: `sync_production` decide portas+subnet do destino uma vez (helpers ao lado de `resolve_destination_subnet`) e os passa ao merge/`apply_production_sync` existentes; `merge_destination_env` continua dono da preservação de chaves do destino.
- Carimbo de portas só quando faltando no destino; `SONARR_BASE` só é reescrito quando sua porta é loopback e uma ALT nova foi alocada neste sync (nunca sobre valor preservado do destino).
- Exaustão/sem listagem: nomeado, zero writes, zero up (mesmo regime do DEST-4).

## Owner paths
- `src/provision_engine.rs` (decisão em `sync_production`, helpers de alocação/carimbo, gatilho do plano)
- `tests/provision_engine.rs` (regressões novas no harness existente)
- `TODO.md` (item DEST-5: status + evidência, mesma ação)

## Ban-list
- Alocação da efêmera (`apply_published_ports`, `PortAllocator` semântica): intocada.
- `src/pipelines.rs` (exceto se comprovadamente necessário — pare e reporte antes), `main.rs`, `bin/*`, `docker_adapter.rs` semântica: intocados.
- Sem afrouxar merge/contenção/backup/rollback/garantia; sem derrubar a efêmera antes do up.
- Disco: pre-check `df` antes de cada cargo; piso 11010048 KiB nunca cruzado; um cargo por vez; `CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/home/ravi/projects/nervature/target`; cruzar = `cargo clean -p nervature` antes. Nunca podar `hub-executor:*`.

## Aceite (antes/durante/depois, positiva e negativa)
1. RED primeiro: (a) destino novo sem `.env` com published da efêmera ocupando as preferidas — hoje o promovido carrega as portas da efêmera; (b) destino parcial com pasta mas sem `.env` — hoje plano seletivo (sem `nginx/nginx.conf` no up); (c) destino completo com portas próprias — pin verde antes/depois.
2. GREEN: (a) `.env` promovido com portas alocadas distintas das publicadas da efêmera (e entre si), `SONARR_BASE` loopback com a ALT alocada, up chamado com os valores do destino; (b) destino sem `.env` re-semeia (compose + `nginx/nginx.conf` presentes como regulares no up) mesmo com a pasta existindo; (c) bytes do `.env` do destino preservados, sem listagem (fonte de published falhando não afeta).
3. Negativo: fonte de published falhando quando alocação é necessária → erro nomeado, zero writes/up.
4. Suíte focada `provision_engine` verde medida nos bytes exatos; `git diff --check` limpo; rustfmt limpo nos hunks.
5. Commit local na branch `fix/sync-fresh-destination-ports`, caminhos explícitos; retorno com SHA/números/disco. Merge/push/deploy e o **gate E2E real do gestor** (install destino-ausente + segundo run update no hub real) são do gestor — sem isso este item NÃO fecha.

## TODO (processo)
- [done] Step 1: RED nos 3 cenários no harness existente — dirigido `destination_ports`: 1 passed (c, pin verde antes), 3 failed (a promovia a porta efêmera 18080; b `nginx/nginx.conf` absent no up; negativo de exaustão sucedia), test result FAILED; disco pré-RED 11468704 KiB, pós-RED 11180456 KiB, piso nunca cruzado nas medições.
- [done] Step 2: alocação de portas do destino + gatilho de semeadura por `.env` ausente em `sync_production` — decisão única ao lado de `resolve_destination_subnet`: destino sem as duas chaves aloca as que faltam via `PortAllocator::with_taken(ctx.published_ports)` (published já aplicado pelo seam, efêmera incluída) com os valores gerados como preferência; carimbo no merge só para chave faltando e rewrite loopback do `SONARR_BASE` só quando aloca a ALT e o destino não carrega `SONARR_BASE` próprio; semeadura quando destino ausente ou sem `.env` no início (antes de `canonical_stack_dir` e da subnet), passada ao plano.
- [done] Step 3: GREEN dirigido + suíte `provision_engine`, fmt/diff-check, commit explícito e retorno com números — dirigido 4/4 EXIT=0; suíte completa 167/167 EXIT=0 (163 baseline + 4 novos) nos bytes finais; `git diff --check` limpo; rustfmt 26+41 idêntico ao baseline, zero nos hunks; disco final 11109564 KiB, piso nunca cruzado nas medições; commit local com caminhos explícitos na branch `fix/sync-fresh-destination-ports` — merge/push/deploy e o E2E real install+update são do gestor, sem os quais o item não fecha.
