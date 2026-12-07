# Repo Config Templates

- [x] Fase 1 — Loader + validate/apply (local)
  - Parser YAML/JSON de arquivo versionado (`.event-hub.yml`) com `version`+`namespace` e schema declarativo existente.
  - Validação: versão suportada, namespace bate com alvo, limite de tamanho, guardrail contra segredo inline.
  - `apply_text()` aplica via `provision::aplicar` (dry-run/prune) com escopo por namespace.
  - Endpoint `POST /config/apply` (token mesh quando configurado).
  - Prova: `cargo test --test repo_config` 4/4; suíte completa só falha `run_api` ambiental pré-existente.

- [ ] Fase 2 — GitHub fetch + push trigger
  - Mapear repo->namespace, buscar `.event-hub.yml` no ref (GitHub API/raw, token read-only), aplicar no push (HMAC + dedupe por SHA).
  - Prova: testes de seleção repo/ref/arquivo, rejeição de mapeamento errado, dedupe.

- [ ] Fase 3 — Observabilidade + safety
  - Histórico de sync (repo/ref/sha/resultado), dry-run/plan, rollback por revisão anterior, docs.
  - Prova: testes de registro/status + dry-run diff.
