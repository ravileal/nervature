Leia /home/ravi/AGENTS-DEVELOPMENT.md inteiro antes de começar.

# Fase 3 — Observabilidade + safety (repo config)

## Contexto
Worktree: `/home/ravi/projects/.worktrees/event-hub-repo-config` (branch `feat/repo-config`).
Fase 1+2 prontas: loader/apply (`src/repo_config.rs`), `/config/apply`, mappings + github sync + `config_sync_runs` (Fase 2). Não quebre F1/F2.

## Entrega
1. **Histórico/observabilidade**
   - `GET /config/sync-runs?limit=&namespace=&repo=` lista runs (mais recente primeiro). Protegido por mesh token quando configurado.
   - Guardar também `config_body` (texto aplicado) SOMENTE quando status=applied e body <= 256KB (para rollback); coluna nullable `config_body TEXT`.
   - Adicionar `GET /config/status` resumo: contagens por status, último run por repo/namespace.
2. **Dry-run/plan**
   - `POST /config/plan` com mesmo body de `/config/apply` mas força `dry_run=true` e retorna o summary (o que mudaria) sem aplicar. (Se `/config/apply` já aceita dry_run, garantir que o endpoint/contrato esteja documentado e testado; adicionar alias `/config/plan` é ok.)
3. **Rollback**
   - `POST /config/rollback` body `{namespace}`: acha o último run applied com `config_body` para o namespace e reaplica (via apply_text, dry_run=false, prune=false). Retorna o run usado + summary. Erro claro se não houver.
4. **Docs**
   - `docs/repo-config.md`: formato do arquivo (`.event-hub.yml`), exemplo completo, regras (namespace escopo, sem segredo inline, refs env), endpoints (`/config/apply`, `/config/plan`, `/config/mappings`, `/config/sync/github`, `/config/sync-runs`, `/config/rollback`), exemplo de mapping + curl.
5. **Testes**: listagem de runs; plan não aplica; rollback reaplica o último applied; endpoint retorna erro quando não há histórico. Use DB real in-memory/arquivo temp como os testes existentes.

## Prova
Rode testes novos + `cargo test --test repo_config` + `cargo test` completo. Reporte números.
