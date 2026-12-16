Leia `/home/ravi/AGENTS-DEVELOPMENT.md` inteiro antes de começar.

# 30 — Sync pré-cria os diretórios de bind do destino como o usuário do hub

## Bug (medido em run real, hub 8097)
Runs 72 (install) e 73 (update) do environment `teste` concluíram provision/sync/verify verdes, mas o container do destino `teste-anideck` ficou em crash-loop: `SqliteError: unable to open database file (SQLITE_CANTOPEN)`. Causa medida: `dest/anime-data` foi criado pelo daemon/compose (root, 0755) no up do destino porque o diretório não existia semeado, e o anideck roda como uid 1000 (`User 1000:1000` medido) — não escreve o DB num diretório root-owned. A stack efêmera não sofre porque `ensure_bind_sources` pré-cria os diretórios do workspace como o usuário do hub antes do up (comentário no código: "they must exist as 0755 dirs before `up` or the daemon creates them root-owned"). O verify do pipeline só sonda portas do nginx + saúde do hub, então o crash-loop do app passa despercebido pelo stage.

## Comportamento esperado
- Antes do rebuild/up do destino, o sync pré-cria no destino, como o usuário do processo do hub (0755), todos os diretórios presentes na árvore da raiz do run (incluindo os de conteúdo excluído da semeadura: `anime-data/`, `hub-data/`), com a mesma contenção dos writes (pai canônico dentro do canonical stack dir; escape = recusa nomeada antes do up).
- Diretório já existente no destino é preservado intocado (nada de chown/chmod em árvore existente); só ausentes são criados.
- Vale para destino semeado (novo) e para o seletivo quando faltar diretório (parcial pós-falha): a criação é idempotente e anterior a qualquer chamada ao sibling/daemon no sync.
- Rollback não remove diretórios criados (são contêineres vazios de estrutura, como os que writes já deixam); nenhum arquivo de runtime é tocado.

## Contrato
- Dono único: um helper de coleta de diretórios da árvore-fonte (mesmas podas da coleta de arquivos do seed: `.git`/`backup`/`target` podam a recursão na raiz; `node_modules`/`__pycache__` em qualquer profundidade) chamado uma vez em `sync_production`, antes de `apply_production_sync` (ordem: plano → canonical → pré-criação de dirs → writes → rebuild → garantia → up), com log nas parts nomeando os criados.
- Conteúdo excluído continua excluído: pré-criar o diretório não copia arquivo algum (o teste deve provar `anime-data/<file>` ausente e o diretório presente).

## Owner paths
- `src/provision_engine.rs` (helper de coleta/criação + call-site único em `sync_production`)
- `tests/provision_engine.rs` (regressão nova no harness existente)
- `TODO.md` (item DEST-6: status + evidência, mesma ação)

## Ban-list
- Sem tocar `ensure_bind_sources` da efêmera, semântica do alocador, merge/ports/subnet (DEST-4/5), `pipelines.rs`, `docker_adapter.rs`, `bin/*`.
- Sem chown/chmod em diretório existente; sem remover diretório algum no rollback.
- Disco: pre-check `df` antes de cada cargo; piso 11010048 KiB; um cargo por vez; `CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/home/ravi/projects/nervature/target`; cruzar = `cargo clean -p nervature` antes. Nunca podar `hub-executor:*`.

## Aceite (antes/durante/depois, positiva e negativa)
1. RED primeiro: sync contra destino novo registra no snapshot do transporte de up que `anime-data` (e `hub-data`) estão **ausentes** no instante do up — hoje falharia a asserção de presença.
2. GREEN: DURANTE o up, os diretórios-fonte (`anime-data`, `hub-data`, `sonarr/config`, `transmission/config` se presentes na fonte do fixture) existem como diretórios no destino; DEPOIS, conteúdo excluído segue ausente (`anime-data/<file>` do fixture não semeado) e arquivo pré-existente do destino (`keep.txt`) intocado.
3. Negativo: diretório-destino já existente como arquivo regular → recusa nomeada antes do up; symlink de diretório escapando da raiz → recusa nomeada sem criar nada fora.
4. Suíte focada `provision_engine` verde medida nos bytes exatos; `git diff --check` limpo; rustfmt limpo nos hunks.
5. Commit local na branch `fix/sync-precreate-destination-dirs`, caminhos explícitos; retorno com SHA/números/disco. Merge/push/deploy e o **gate E2E real do gestor** (install destino-ausente + update, conferindo `teste-anideck` healthy de pé, não só stages verdes) são do gestor — sem isso o item NÃO fecha.

## TODO (processo)
- [in progress] Step 1: RED no harness existente (diretórios de bind ausentes no up do destino).
- [pending] Step 2: pré-criação dos diretórios da árvore-fonte no destino em `sync_production`.
- [pending] Step 3: GREEN dirigido + suíte `provision_engine`, fmt/diff-check, commit explícito e retorno com números.
