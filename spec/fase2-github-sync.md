Leia /home/ravi/AGENTS-DEVELOPMENT.md inteiro antes de começar.

# Fase 2 — GitHub fetch + push trigger (repo config sync)

## Contexto
Worktree: `/home/ravi/projects/.worktrees/event-hub-repo-config` (branch `feat/repo-config`).
Fase 1 já está pronta: `src/repo_config.rs` (parse/validate/apply_text) e `POST /config/apply` em `src/api.rs`. Não quebre a Fase 1.

## Entrega
1. **Mapeamento repo -> namespace** em DB (tabela `config_repo_mappings`): `id`, `provider` ('github'), `repo` (full_name `owner/name`), `namespace`, `config_path` (default `.event-hub.yml`), `enabled`, `created_at`, `updated_at`. CRUD mínimo via DB funcs + endpoints:
   - `GET /config/mappings` (lista)
   - `POST /config/mappings` (cria/upsert por provider+repo) body {provider?,repo,namespace,config_path?,enabled?}
   - `DELETE /config/mappings/{id}`
   Protegidos por mesh token quando configurado (mesmo padrão de /config/apply).
2. **Sync GitHub**: `POST /config/sync/github` recebe payload de push GitHub (JSON). Extrai `repository.full_name`, `after` (sha), `ref`. Ignora deletes (`after` all zeros) com 200. Resolve mapping por repo; se não houver mapping enabled, 200 {ignored:true, reason:"no_mapping"}. Faz dedupe por (provider,repo,sha) — se já aplicado com sucesso, 200 {deduped:true}. Busca o arquivo no ref/sha:
   - Usa `GITHUB_TOKEN` ou `GH_TOKEN` do ambiente (env do processo hub) para GET `https://api.github.com/repos/{owner}/{name}/contents/{path}?ref={sha}` com `Accept: application/vnd.github.raw+json` (ou raw). Se sem token, tenta raw público `https://raw.githubusercontent.com/{owner}/{name}/{sha}/{path}`.
   - Se arquivo não encontrado, tenta fallback `.event-hub/config.yml` e `.event-hub.json`.
   Aplica via `repo_config::apply_text` no namespace mapeado (dry_run=false, prune=false).
   Registra resultado em tabela `config_sync_runs` (id, provider, repo, namespace, ref_name, sha, config_path, status [applied|deduped|ignored|error], summary_json, error, created_at). Dedupe consulta essa tabela por provider+repo+sha status=applied.
   Retorna JSON com status + summary.
3. **Segurança**: endpoint sync exige mesh token quando configurado (mesmo padrão). Não logar token. Não aceitar namespace do payload (vem do mapping).
4. **Testes** (obrigatório): parsing do payload push (repo/ref/sha), dedupe, mapping ausente => ignored, apply real em DB via helper (mock do fetch por trait/injeção ou função que aceita texto já buscado — prefira fatorar para testar sem HTTP real). Pelo menos: mapping resolve + apply cria topics; dedupe na segunda chamada; repo sem mapping ignorado; sha all-zeros ignorado.

## Fora de escopo
- Verificação de assinatura X-Hub-Signature-256 (F3).
- UI (F3).
- Polling.

## Prova
Rode `cargo test --test repo_config` e os testes novos, e `cargo test` completo. Reporte números.
