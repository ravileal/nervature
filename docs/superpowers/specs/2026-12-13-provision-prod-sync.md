# Spec — sync de produção no provision engine

Leia `/home/ravi/AGENTS-DEVELOPMENT.md` inteiro antes de começar.

Continuação na worktree `/home/ravi/projects/.worktrees/nervature-provision-profiles` (branch `feat/provision-profiles`, perfis plex/jellyfin já aprovados). Hoje o `SyncStack` do engine é local-only: valida os artefatos gerados na raiz do run e recusa qualquer destino fora dela. A promoção para um stack real é o comportamento atual de `executor/scripts/pipeline-sync-stack.sh` no media-stack (leitura apenas).

## Contrato

Com um environment selecionado cujo `stack_dir` é o destino (resolução já existente na costura/`assert_destination_allowed`), o `SyncStack` executa, nesta ordem:

1. **Cópia do repo:** `executor/scripts/` (recursivo, sem seguir symlink que escape da fonte) e `docker-compose.hub.yml` da raiz do run (cópia do clone) para `<stack_dir>/executor/scripts/` e `<stack_dir>/docker-compose.hub.yml`.
2. **Promoção dos gerados (allowlist):** `.env`, `events.json`, `nginx/nginx.generated.conf`, `nginx/nginx.player.conf`, `nginx/nginx.lan.conf`, `nginx/nginx.headless.conf`, `transmission/config/settings.json` — apenas os que existirem na raiz do run, copiados com escrita atômica (tmp no destino + rename) preservando diretórios relativos.
3. **Backup antes de sobrescrever:** todo arquivo de destino que será substituído vai antes para `<run_root>/backup/<timestamp UTC>/` com caminho relativo preservado, acompanhado de manifesto `.provision-sync-backup.json` na raiz do run com sha256 do backup e do destino pré/pós-cópia por arquivo. Em falha posterior à primeira escrita, restaurar os substituídos a partir do backup (melhor esforço nomeado) antes de retornar o erro.
4. **Rebuild do executor:** sibling `docker:27-cli` (argv tipado via adapter, bind identidade do stack_dir + socket) executando `docker build -t hub-executor:local <stack_dir>/executor`.
5. **Restart do hub:** sibling compose no stack_dir (`up -d hub`, projeto do environment, files do `DEPLOY_FILES` quando presentes no contexto — espelhar o restart-hub atual) e espera de saúde do container do hub via inspector com deadline nomeado (default 120 s); timeout = erro nomeado com rollback do passo 3.

Modo local (sem environment de produção / destino == raiz do run) permanece byte a byte o comportamento atual validado pelos testes.

## Owner paths

- `src/provision_engine.rs`, `src/docker_adapter.rs`
- `src/run_workspace.rs` (só se faltar helper de caminho contido reusável)
- `tests/provision_engine.rs`, `tests/provision_e2e_sim.rs`, `tests/docker_adapter.rs`
- `TODO.md`, `.superpowers/sdd/provision-prod-sync/report.md`

## Ban-list

- Sem push/merge/publish/deploy e sem executar sync real contra `/opt/stacks/anime2` nesta rodada (prova por testes com destino em tempdir e transportes fake).
- Não tocar media-stack; não remover imagens `hub-executor:*` (o rebuild apenas produz `hub-executor:local` novo no daemon de teste via fake).
- Zero shell: cópias em Rust, build/restart via argv tipado no sibling.
- Não despachar subagents.

## Aceite

Testes escritos e verdes para: allowlist exata promovida; backup+sha256 corretos; falha pós-primeira-escrita restaura os substituídos; symlink de fonte escapando é recusado sem escrever fora; rebuild+restart capturados com argv/espera corretos; modo local inalterado. Cinco suítes focadas verdes com contagens no report; a prova real em produção fica para o run gated do operador.
