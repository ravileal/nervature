# TODO — CLI fino (lane `nervature-cli-fino`, branch `feat/cli-fino`)

Spec: `docs/superpowers/specs/2026-12-08-cli-fino-design.md` (commit `a8562d4`).

1. [done] Baseline pré-implementação: `cargo test` 455/0 (40 linhas de resultado) e recipe 12/12 no host 8097 (seq 312).
2. [done] Inventariar worktrees: apenas main e `event-hub-exec-limits` (não nossa); abrir lane `nervature-cli-fino` em `feat/cli-fino`.
3. [done] TDD do renderizador de diff: teste com before/after, sinais `+`/`-` e asserção negativa; vermelho 0/1 e verde 1/0 medidos em `src/bin/nervature-cli.rs`. Prova: `cargo test --bin nervature-cli --quiet` → `1 passed; 0 failed`.
4. [pending] `config validate` local (`repo_config::parse`/`validate`) com exit code 3 e namespace divergente antes do diff.
5. [pending] Comandos HTTP: `hub status`, `config plan/apply/rollback/status`; `--base-url`, `--help`, exit codes 0–4.
6. [pending] Token `NERVATURE_TOKEN`/`--token` sem vazamento; `--json` determinístico; redação de `secret`.
7. [pending] Testes de integração/regressão/E2E: plan real com zero mutações, plan≠apply, json determinístico, redaction, exit codes.
8. [pending] Suíte final `455+N` verde + recipe 12/12 + E2E no host 8097.
9. [pending] Review do `opencode-main`, merge na main com suíte verde, limpeza só da nossa lane. Sem push.

Atualizar status na mesma ação que produz a mudança; nenhum item vira `done` sem prova medida.
