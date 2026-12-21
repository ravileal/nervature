Leia `/home/ravi/AGENTS-DEVELOPMENT.md` inteiro antes de começar.

# 26 — Sync promove o contexto do executor para destinos novos

## Bug (medido em run real)
Run 67 (2026-12-16, hub 8097): primeira instalação de um environment nomeado novo (`teste`, `stack_dir` recém-criado pelo DEST-1) falha na stage `sync-stack` em `rebuilding hub-executor:local exited 1: failed to read dockerfile: open Dockerfile: no such file or directory`. O rebuild roda `docker build -t hub-executor:local <dest>/executor` (`rebuild_hub_executor`), mas o plano do sync (`plan_production_sync`) só promove `executor/scripts/**` + `docker-compose.hub.yml` + `SYNC_PROMOTE_FILES` — nunca `executor/Dockerfile` nem `executor/runner.py` (único `COPY` do Dockerfile), então um destino que não é um checkout completo (máquina limpa, environment novo) não tem contexto de build. Destinos-checkout (ex.: `/opt/stacks/anime2`) mascaram o defeito porque já versionam `executor/` inteiro.

## Comportamento esperado
- O sync promove também `executor/Dockerfile` e `executor/runner.py` da raiz do run ao destino, com backup/rollback/contenção idênticos aos demais writes, quando presentes na raiz do run (mesmo regime dos `SYNC_PROMOTE_FILES`).
- Destino existente recebe as versões novas desses dois arquivos como qualquer promovido (atualizar o executor faz parte do update).
- Fonte sem esses arquivos mantém o comportamento atual (rebuild falha nomeado depois da promoção, rollback restaura) — nenhuma recusa nova além da existente; nenhuma mudança de ordem (promoção continua antes do rebuild).

## Contrato
- Dono único: `plan_production_sync` decide a lista; promoção/backup/rollback/garantia reusam os caminhos existentes sem duplicar decisão.
- Contenção intacta: arquivo presente na fonte passa pela mesma checagem de origem (`canonical_source_inside`) dos demais promoted; destino segue dentro do canonical stack dir.
- Nada de promover o `executor/` inteiro: só os dois arquivos que o `Dockerfile` consome (`Dockerfile`, `runner.py`). Scripts já são promovidos via `executor/scripts/**`.

## Owner paths
- `src/provision_engine.rs` (`plan_production_sync` e constantes do plano, ~1805-2096)
- `tests/provision_engine.rs` (teste de regressão novo no harness existente)
- `TODO.md` (item DEST-2: status + evidência, na mesma ação)

## Ban-list
- `src/pipelines.rs`, `src/main.rs`, `src/bin/*`, `src/docker_adapter.rs`, `canonical_stack_dir`/DEST-1: intocados.
- Sem afrouxar backup/rollback/contenção; sem `git add -A`.
- Disco: pre-check `df` antes de cada cargo nomeando a projeção; piso 11010048 KiB nunca cruzado; um cargo por vez com recheck; `CARGO_TARGET_DIR=/home/ravi/projects/nervature/target` e `CARGO_INCREMENTAL=0` (padrão medido na frente anterior); se a projeção cruzar o piso, `cargo clean -p nervature` no target compartilhado antes de compilar. Nunca podar imagens `hub-executor:*`; `docker builder prune` só ao fim da frente se o disco exigir, nomeado no retorno.

## Aceite (antes/durante/depois, asserção positiva e negativa)
1. RED primeiro: sync contra destino novo (ausente ou vazio) com raiz do run contendo `executor/Dockerfile`+`runner.py` — hoje o rebuild recebe contexto sem os arquivos (teste novo falha no build fake/do destino sem Dockerfile).
2. GREEN depois: destino recebe os dois arquivos byte-iguais à fonte antes do rebuild; durante: a chamada de build do transporte vê `<dest>/executor/Dockerfile` regular e `runner.py` byte-igual; depois: rebuild sucede e o up prossegue no destino canônico.
3. Negativo/compat: destino-checkout existente segue recebendo scripts/compose/promoted como antes; fonte sem os arquivos mantém a falha nomeada atual de rebuild com rollback (sem erro novo no plano).
4. Suíte focada `provision_engine` verde medida nos bytes exatos do commit; `git diff --check` limpo; hunks formatados (rustfmt só nos hunks tocados).
5. Commit local na branch `fix/sync-promote-executor-context` com caminhos explícitos; retorno ao gestor com SHA, números e disco. Merge/push em `develop` e deploy são do gestor após review.

## TODO (processo)
- [done] Step 1: RED no harness existente (destino novo sem contexto de build do executor) — 1 passed, 2 failed, 149 filtered, EXIT=101; destino novo falhou com `failed to read dockerfile: open Dockerfile: no such file or directory`, destino existente mostrou bytes OLD no snapshot do build, pin de compatibilidade já verde.
- [done] Step 2: promover `executor/Dockerfile`+`executor/runner.py` no plano do sync (dono único em `plan_production_sync`) — constante `SYNC_EXECUTOR_CONTEXT_FILES`, promoção condicional à presença como arquivo regular com `canonical_source_inside`, reusando backup/rollback/contenção do pipeline genérico de `rels`.
- [done] Step 3: GREEN dirigido + suíte `provision_engine`, fmt/diff-check, commit explícito e retorno com números — dirigido 3/3 e suíte completa 152/152 (149 do baseline + 3 novos) re-medida nos bytes finais do commit, EXIT=0; `git diff --check` limpo; rustfmt sem diff novo nas regiões tocadas (67 diffs pré-existentes no HEAD inalterados); disco: disponível inicial 11535748 KiB, final 11529196 KiB, piso 11010048 KiB nunca cruzado.
