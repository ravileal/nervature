# Provision engine — rollout checklist (gated)

Data: 2026-12-13. Sequência completa do primeiro run real zero-config à
aposentadoria dos `.sh`. **Todo item tem comando-evidence esperado e
critério de parada/rollback.** Nada aqui foi executado ainda: o estado
atual é código escrito **não verificado** (round de código sem compilar
por ordem do operador). Executor para antes do Step 3 real (run de
produção é decisão do operador/manager, gated).

Regras que valem para todos os passos: gate vermelho = parar, reportar e
voltar um passo — nunca empurrar através; drift externo (container/projeto
recriado por outro ator) = abortar, re-baselinar e reportar; segredo
nunca em comando-evidência (mascarar saída com valores).

## 0. Baseline somente-leitura do ambiente de produção (antes de tudo)

- **Comando-evidence:** snapshot ANTES de qualquer mutação, gravado no
  report do rollout (só hashes e metadados, nunca conteúdo de segredo):
  - `sha256sum` do(s) compose(s) e do `.env` do stack de produção
    (hashes, não o conteúdo);
  - `docker ps --format '{{.Names}} {{.ID}} {{.Status}}'` do projeto de
    produção + `StartedAt`/restart count via inspect dos containers-chave;
  - saúde atual: endpoints públicos do stack respondem (status HTTP).
- **Parada:** baseline impossível de capturar (daemon fora, stack já
  quebrado) → rollout nem começa; reportar o estado real ao operador.

## 1. Compilar e testar tudo (quando a CPU for liberada)

- **Comando-evidence:**
  - nervature: `/home/ravi/.cargo/bin/cargo test --test provision_spec --test run_workspace --test docker_adapter --test provision_engine`
  - nervature: `/home/ravi/.cargo/bin/cargo test --lib` (vizinhança: `routes`/`pipelines`/`mesh` com o campo `action` novo)
  - nervature: suíte completa `cargo test --no-fail-fast` (contagens no report)
  - media-stack (worktree com o manifesto da Task 5): `bash scripts/tests/provision-yaml.test.sh` + as suítes shell dos perfis não migrados (`plex`/`jellyfin`) ainda verdes
  - `rustfmt --edition 2021 --check` nos arquivos tocados pelas frentes do engine.
- **Parada/rollback:** qualquer falha → **não publicar**. Abrir rodada de
  fix (primeira compilação é esperada: tipos bollard, `Send` do contexto,
  literais `StageConfig` fora dos arquivos tocados) e re-rodar o item
  inteiro. Nenhum verde é alegado a partir de log de executor: o manager
  roda a suíte por fora uma vez.

## 2. Publicar a imagem do hub pelo pipeline gated `event-hub`

- **Comando-evidence:** disparo do pipeline `event-hub` do nervature
  (superfície única: pipeline gated, nunca push manual de imagem); registrar
  run id, digest interno e, se `PIPELINE_PUBLISH=1` for ligado pelo
  operador, a referência/digest remotos. Gates do pipeline (build local +
  digest, deployable) verdes no report do run.
- **Parada/rollback:** estágio publish falha com token presente = derruba
  o estágio (não publica parcial); manter a imagem/digest anterior como
  rollback — o hub segue no digest antigo até o Passo 4.
- **Nota:** imagens `hub-executor:*` existentes **nunca** são removidas
  neste rollout (o capture do anime2 depende da tag pinada).

## 3. Atualizar o bootstrap do hub local para o novo digest

- **Comando-evidence:** apontar o bootstrap local (ref/digest do hub) para
  o artefato do Passo 2 e reiniciar **só o container do hub local**;
  evidência: hub sobe no novo digest (log de boot + `/health`), e um run
  trivial do pipeline (stage legado) continua funcionando (prova de que o
  fallback shell segue íntegro antes do flip).
- **Parada/rollback:** hub não sobe ou stage legado quebra → voltar o
  bootstrap para o digest anterior e reportar; não seguir ao flip.

## 4. Flip do environment local para dispatch builtin (fallback shell mantido)

- **Comando-evidence:** no pipeline de teste local, os stages passam a
  declarar `action: provision_stack|sync_stack|verify_stack` (campo novo
  em `StageConfig`); manter uma cópia do pipeline legado (stages por
  `command` shell) como fallback de um release. Evidência pré-run real:
  um run só de `verify_stack` builtin contra o stack local já existente
  emite `PROGRESS` e sai verde (ou falha nomeada sem derrubar nada).
- **Parada/rollback:** qualquer erro de carregamento do manifesto
  (exactly-one `command`/`action`), dispatch errado ou erro de seam →
  **reverter os stages para `command`** (shell) e parar; o fallback é o
  estado operacional normal, não uma emergência.

## 5. UM run zero-config real (AniDeck, `MEDIA_DIR` de teste)

- **Pré-condições:** `MEDIA_DIR` de teste vazio/descartável (nunca a
  biblioteca real); baseline do Passo 0 fresco (re-snapshot);
  portas/projeto livres segundo o daemon (o alocador deve provar isso —
  se listar portas falhar, o run aborta fail-closed por desenho).
- **Comando-evidence (antes/durante/depois):**
  - ANTES: raiz do run sem `.env` e sem summary; nenhum container
    `media-stack-<run_id>-*` publicado; portas do manifesto livres.
  - DURANTE: `PROGRESS 1/4…4/4` por stage no follow ao vivo; `.env`
    presente na raiz do run com projeto/portas **alocados** (conferidos
    contra `docker ps` — published nas portas do `.env`); nenhum segredo
    no output/summary.
  - DEPOIS: `verify_stack` verde pelo inspector (containers do projeto
    running nas portas publicadas); summary de falha **ausente**;
    health de ingress nas portas alocadas.
  - Registrar no report: run id, digest da imagem do hub, projeto
    alocado, portas alocadas, trechos de evidência (sem segredos).
- **Parada/rollback:** qualquer FAIL nomeado, porta colidindo com outro
  stack, ou summary presente no sucesso → parar, **não** tentar de novo
  sem entender; teardown manual do projeto do run (`docker compose down`
  do projeto alocado) se o Passo 6 não rodar sozinho; flip de volta ao
  shell (Passo 4) se a causa não for `MEDIA_DIR` de teste.

## 6. Teardown

- **Comando-evidence:** o `verify_stack` verde dispara exatamente um
  `down --remove-orphans` do projeto (teardown do manifesto); conferência:
  `docker ps -a` filtrado pelo projeto do run volta vazio, portas
  alocadas livres de novo (probe), raiz do run preservada como artefato
  (marcador + `.env` + marker de sync) para auditoria.
- **Parada/rollback:** container órfão do projeto após o down → remover
  pelo nome do projeto do run (escopo estrito do run; nunca por imagem)
  e registrar; se o down não rodar, o Passo 5 está inválido mesmo com
  verify verde.

## 7. Conferência somente-leitura do environment de produção

- **Comando-evidence:** repetir **literalmente** o snapshot do Passo 0 e
  diffar: hashes iguais, mesmos containers com mesmos `StartedAt`/restart
  counts, saúde igual. Nenhuma escrita no ambiente de produção em nenhum
  passo deste rollout (o engine local mira só raízes de run).
- **Parada/rollback:** qualquer divergência não explicada = abortar o
  rollout inteiro, flip de volta ao shell, e investigar antes de qualquer
  nova tentativa. Drift explicado por ator externo também aborta
  (re-baselinar e recomeçar do Passo 0).

## 8. Merge das branches (só depois dos Passos 1–7 verdes, com ok do operador)

- **Comando-evidence:** merge nervature (`feat/provision-foundation` →
  branch padrão) e media-stack (manifesto/`nerv.json` slim da Task 5),
  na ordem gate → relatório → ok; push acompanhado com CI do repo
  monitorado até o resultado final (GitHub Actions está desligado nos
  repos em trabalho — o deploy é pela pipe do nerv ou manual via compose,
  com os mesmos gates).
- **Parada/rollback:** conflito ou CI vermelha → não forçar; resolver na
  branch, re-rodar o Passo 1 inteiro antes de mergear de novo.

## 9. Aposentadoria dos `.sh` (por último, uma release depois)

- **Pré-condições:** Passo 8 publicado há um release com o fallback shell
  íntegro; tabela `provision-parity.md` sem linhas “parcial” no escopo
  AniDeck (ou waiver explícito do operador por linha); frentes próprias
  de `plex`/`jellyfin` concluídas ou waived por escrito.
- **Comando-evidence:** apagar/portar por último, nesta ordem: manifestos
  legados de inputs (suíte `pipeline-provision-test-inputs`), suítes
  shell substituídas uma a uma conforme a tabela, e só então os gêmeos
  `pipeline-provision-stack.sh`/`setup.sh` de provisionamento em pipeline
  (o `setup.sh` interativo e o bloco setup-deps/sudo **permanecem** —
  ver linha 14 da tabela de paridade).
- **Parada/rollback:** suíte shell só sai quando o teste Rust
  correspondente estiver verde executado (Passo 1 refeito no estado final
  da branch). Qualquer regressão pós-aposentadoria = restaurar do git
  (o shell sai em commit próprio, reversível).

## Follow-ups nomeados (fora dos passos acima)

- Perfis `plex` e `jellyfin` no engine (hoje recusados por nome).
- Sync de produção no engine (hoje só local; promoção/render/restart
  seguem shell — linha 15 da paridade).
- Matriz completa de verify por serviço (linha 12) e preflight de
  colisão de containers (linha 1).
- Default `ANIME_INDEXERS` e preservação de `.env` anterior (linhas 9/13).
- Campo `action` já antecipado nesta branch; a dívida restante é só
  aposentar o fallback por nome em `command` quando todo manifesto
  declarar `action` (Task 7 original).
