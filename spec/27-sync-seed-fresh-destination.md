Leia `/home/ravi/AGENTS-DEVELOPMENT.md` inteiro antes de começar.

# 27 — Sync materializa destino novo de environment (install do zero)

## Bug (medido em runs reais, hub 8097)
- Run 67: primeira instalação de environment nomeado novo falhou no rebuild (`executor/Dockerfile` ausente) — corrigido no DEST-2 (`2660a57`, promovido `Dockerfile`+`runner.py`).
- Run 68 (2026-12-16, após DEST-2 no ar): rebuild passou e a run morreu no up do destino: `bringing up the destination stack ... exited 1: open /home/ravi/teste/media-stack-teste/docker-compose.yml: no such file or directory`. O sync só promovia `docker-compose.hub.yml` entre os compose files, mas o up do destino consome a lista `COMPOSE_FILE` inteira do `.env` gerado (medido na run 68: `docker-compose.yml:docker-compose.headless.yml:docker-compose.hub.yml:docker-compose.anime.yml:docker-compose.translator.yml:docker-compose.player.yml:docker-compose.nginx-conf.yml`).
- Outros file-binds do fileset que um destino vazio também não tem (medido nos compose da run 68): `./proxy.json:/data/proxy.json:ro`, `./transmission/on-torrent-done.sh:/config/on-torrent-done.sh:ro`, e o build do translator (`context: .`, `dockerfile: translator/Dockerfile`) precisa do contexto `translator/**` no destino.

## Causa estrutural
O sync foi desenhado para destino-checkout (ex.: `/opt/stacks/anime2`): promove só o subconjunto hub-relacionado confiando que o resto já existe versionado no destino. Para destino **novo/ausente** (criado pelo DEST-1), esse subconjunto não basta para o `up` — falta a árvore da stack. A prova antiga (ENV2-6/run20) mascarou isso porque o destino de prova foi semeado manualmente como checkout completo.

## Comportamento esperado
- **Destino ausente antes do sync** (detectado antes de `canonical_stack_dir` criar): o plano do sync semeia a árvore da raiz do run ao destino — todos os arquivos versionados/gerados presentes na raiz, exceto a lista de exclusão abaixo — reusando o pipeline existente de escrita (backup com `existed_before=false`, rollback remove criados, contenção, garantia de binds promovidos).
- **Destino existente:** plano seletivo como hoje, **mais** promoção sempre dos compose files da raiz (`docker-compose*.yml` regulares presentes na raiz do run, com `canonical_source_inside`) e dos file-bind sources `proxy.json` e `transmission/on-torrent-done.sh` quando presentes na raiz do run. Atualizar compose versionado no destino-checkout é a semântica de update desejada (mesmo regime do hub override atual).
- Exclusões da semeadura (runtime/lixo, nunca copy): `.git/**`, `backup/**` (SYNC_BACKUP_DIR), `node_modules/**`, `__pycache__/**`, `target/**`, `anime-data/**` (runtime do tracker; dir montado é criado pelo daemon), e `hub-data/**` **exceto** `hub-data/events.json` e `hub-data/proxy.json` quando existirem como arquivos regulares na raiz (underlays aninhados do BIND-2 no estado que a run efêmera produziu; diretório nesses paths NÃO é semeado como arquivo).
- Symlink que escapa da raiz do run continua recusa nomeada (mesma checagem dos promotes atuais) — arquivo semeado nunca segue symlink para fora.
- Ordem intacta: plano → (criação DEST-1) → promoção/semeadura → rebuild do executor → garantia de binds → up → verify. Rollback restaura removidos os criados (inclusive semeadura) quando `existed_before=false`.

## Contrato
- Dono único do plano: `plan_production_sync` (assinatura pode ganhar o flag `destination_existed: bool` calculado em `sync_production` antes de `canonical_stack_dir`).
- Nenhuma decisão nova fora do plano: escrita/backup/rollback/garantia/telemetria de binds reusam os caminhos atuais.
- Destino existente byte-compatível fora os promotes novos nomeados acima (compose files + 2 file-bind sources), que são versionados na fonte por definição.

## Owner paths
- `src/provision_engine.rs` (`plan_production_sync`, constantes do plano, call-site em `sync_production`)
- `tests/provision_engine.rs` (regressões novas no harness existente)
- `TODO.md` (item DEST-3: status + evidência, mesma ação)

## Ban-list
- `src/pipelines.rs`, `src/main.rs`, `src/bin/*`, `docker_adapter.rs`, `canonical_stack_dir` (DEST-1): intocados além do necessário no call-site.
- Sem afrouxar contenção/backup/rollback/garantia; sem promover runtime (`hub-data` DBs, `anime-data`, `backup/`) na semeadura.
- Sem `git add -A`; commits com caminhos explícitos.
- Disco: pre-check `df` antes de cada cargo nomeando projeção; piso 11010048 KiB nunca cruzado; um cargo por vez; `CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/home/ravi/projects/nervature/target`; cruzar o piso = `cargo clean -p nervature` antes de compilar. Nunca podar imagens `hub-executor:*`.

## Aceite (antes/durante/depois, positiva e negativa)
1. RED primeiro (3 cenários no fake): (a) destino ausente — hoje o up do transporte recebe destino sem `docker-compose.yml` (reproduzir a falha da run 68 no fake); (b) destino existente parcial sem os compose files nomeados — hoje não promovidos; (c) destino existente com compose velho — hoje não atualizado.
2. GREEN: (a) destino ausente termina semeado (compose fileset da `COMPOSE_FILE`, `translator/Dockerfile`, `proxy.json`, `transmission/on-torrent-done.sh`, `executor/Dockerfile` byte-iguais à fonte) e o up do transporte roda no destino canônico; exclusões provadas ausentes (`.git/config`, `hub-data/nervature.db` ou equivalente do fixture, `anime-data/<file>`); `hub-data/events.json` regular semeado quando presente na fonte como regular. (b) destino parcial recebe compose+file-binds sem tocar no resto (`keep.txt` do fixture intacto). (c) destino existente tem compose atualizado byte-igual e backup do anterior no manifesto.
3. Negativos: symlink escapando da raiz recusado nomeado sem escrita; rollback de falha pós-semeadura remove os criados (`existed_before=false`) e restaura os substituídos.
4. Suíte focada `provision_engine` verde medida nos bytes exatos; `git diff --check` limpo; rustfmt limpo nos hunks tocados.
5. Commit local na branch `fix/sync-seed-fresh-destination`, caminhos explícitos; retorno com SHA/números/disco. Merge/push/deploy são do gestor — **e o gate final é E2E real do gestor**: run contra environment novo com destino removido de volta a ausente, install + segundo run (update) verdes no hub real antes de declarar fechado.

## TODO (processo)
- [done] Step 1: RED nos 3 cenários no harness existente — suite completa 152 passed, 6 failed (os 6 novos, incluindo os negativos de symlink/rollback/underlay), EXIT=101; disco pre-RED 11531784 KiB, pos-RED 11176808 KiB, piso 11010048 KiB nunca cruzado.
- [done] Step 2: plano por existência do destino + promotes sempre (compose glob da raiz + file-bind sources) em `plan_production_sync` — destino ausente semeia a árvore da raiz (exclusões de runtime; `hub-data` só underlays regulares) pelo pipeline existente de escrita/backup/rollback; destino existente promove sempre compose da raiz + file-binds; symlink escapando recusado nomeado no plano.
- [done] Step 3: GREEN + suíte completa nos bytes finais — `provision_engine` 158/158 (152 baseline + 6 novos) EXIT=0; RED antes do fix: 152 passed, 6 failed, EXIT=101; `git diff --check` limpo; rustfmt nos hunks tocados = baseline pre-existente (26 src + 41 tests), zero diff novo; disco final 11176444 KiB, piso 11010048 KiB nunca cruzado (`cargo clean -p nervature` antes dos builds cujas projeções cruzavam); commit local com caminhos explícitos na branch `fix/sync-seed-fresh-destination` — merge/push/deploy e o E2E real install+update contra destino removido a ausente são do gestor.
