Leia `/home/ravi/AGENTS-DEVELOPMENT.md` inteiro antes de começar.

# 25 — Sync cria o destino do environment na primeira instalação

## Bug (medido em run real)
Run 66 (2026-12-16, hub 8097): `nrv pipeline run --from ...@develop:nerv.json --environment teste` com `stack_dir` declarado `/home/ravi/teste/media-stack-teste` **ausente** no host. Provision efêmero concluiu; a stage `sync-stack` falhou com `canonicalizing sync destination /home/ravi/teste/media-stack-teste` (exit_code ?, etapa nomeada no report do CLI). Causa: `canonical_stack_dir` (`src/provision_engine.rs:1930`) chama `std::fs::canonicalize(stack_dir)` exigindo que o destino já exista; a primeira instalação de um environment nomeado novo não tem como passar sem o operador criar a pasta na mão antes.

## Comportamento esperado
Na primeira instalação/atualização contra um environment nomeado cujo `stack_dir` ainda não existe, o sync cria o diretório do destino (semântica mkdir -p sobre o próprio `stack_dir` declarado) e prossegue normalmente (promoção, garantia de binds, up e verify). Destino que já existe segue byte-idêntico ao comportamento atual.

## Contrato
- Criação apenas do próprio `stack_dir` declarado quando ausente; pais intermediários podem ser criados (create_dir_all) porque o path é configuração declarada do operador no `provision.yaml`, não input de usuário.
- Contenção intacta: depois de criado, o path é canonizado e todas as garantias existentes (destinos dentro do canonical stack, recusa de symlink que escapa, bail de não-vazio/outro tipo) seguem valendo sem afrouxar nada.
- `stack_dir` existente como arquivo regular (ou outro não-diretório) continua erro nomeado, sem up.
- Nenhuma outra mudança de comportamento: erro de canonização por outra causa segue nomeado com contexto.

## Owner paths
- `src/provision_engine.rs` (somente `canonical_stack_dir` e seu call-site único em `sync_production`, ~3178)
- `tests/provision_engine.rs` (teste de regressão novo no harness existente)
- `TODO.md` (item DEST-1: status + evidência, na mesma ação)

## Ban-list
- `src/pipelines.rs`, `src/main.rs`, `src/bin/*`, `src/docker_adapter.rs`, manifestos do media-stack: intocados.
- Sem afrouxar `ensure_parent_contained`, `canonical_source_inside` ou qualquer recusa existente.
- Sem `git add -A`; commits com caminhos explícitos.
- Disco: pre-check `df` antes de qualquer cargo nomeando a projeção; piso 11010048 KiB nunca cruzado; um cargo por vez com recheck de concorrência; `CARGO_TARGET_DIR=/home/ravi/projects/nervature/target` para reusar os deps já compilados; se a projeção cruzar o piso, `cargo clean -p nervature` no target compartilhado antes de compilar (só artefatos do pacote). Nunca podar imagens `hub-executor:*`.

## Aceite (antes/durante/depois, asserção positiva e negativa)
1. RED primeiro: sync contra `stack_dir` ausente (path aninhado sob o tmp do teste) falha hoje com `canonicalizing sync destination` — teste novo registrando esse RED antes do código.
2. GREEN depois: mesmo cenário sucede — depois: `stack_dir` existe como diretório, arquivo promovido presente byte-igual à fonte, transporte de up chamado com o destino canônico; durante: nenhum up antes da criação (ordem criação→canonização→promoção).
3. Negativo: `stack_dir` existente como arquivo regular → erro nomeado contendo o path, zero chamadas de up no transporte fake.
4. Suíte focada `provision_engine` verde medida nos bytes exatos do commit; `git diff --check` limpo; hunks formatados (rustfmt só nos hunks tocados).
5. Commit local na branch `fix/sync-create-destination` com caminhos explícitos; push SOMENTE da branch não é necessário — retorno ao gestor com SHA, números das suites e disco; merge/push em `develop` e deploy são do gestor após review.

## TODO (processo)
- [in progress] Step 1: RED no harness existente (destino ausente falha; arquivo-regular recusa).
- [pending] Step 2: criação do destino em `canonical_stack_dir` (ou call-site único equivalente).
- [pending] Step 3: GREEN dirigido + suíte `provision_engine` completa, fmt/diff-check, `cargo clean -p nervature` do target compartilhado somente se a projeção fechar, commit explícito e retorno com números.
