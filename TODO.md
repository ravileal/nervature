# TODO — CLI fino (lane `nervature-cli-fino`, branch `feat/cli-fino`)

Spec: `docs/superpowers/specs/2026-12-08-cli-fino-design.md` (commit `a8562d4`).

1. [done] Baseline pré-implementação: `cargo test` 455/0 (40 linhas de resultado) e recipe 12/12 no host 8097 (seq 312).
2. [done] Inventariar worktrees: apenas main e `event-hub-exec-limits` (não nossa); abrir lane `nervature-cli-fino` em `feat/cli-fino`.
3. [done] TDD do renderizador de diff: teste com before/after, sinais `+`/`-` e asserção negativa; vermelho 0/1 e verde 1/0 medidos em `src/bin/nervature-cli.rs`. Prova: `cargo test --bin nervature-cli --quiet` → `1 passed; 0 failed`.
   - RED registrado: `FAILED. 0 passed; 1 failed` antes da implementação, no mesmo dia do commit `ab885c2`; o teste e a impl entraram juntos, então o diff não reconstrói o RED.
   - Review `183e23ef…`: M1 corrigido com fixture `anime.legacy` só no BEFORE e `assert!(contains("- topic:anime.legacy"))`; M2 corrigido com `assert!(!contains("+ topic:anime.legacy"))` (negativa real, o topic existe e some).
4. [in progress] `config validate` local (`repo_config::parse`/`validate`) com exit code 3 e namespace divergente antes do diff.
   - RED medido ANTES da implementação: `cargo test --bin nervature-cli` → `FAILED. 2 passed; 2 failed` (namespace divergente e versão inválida não retornavam erro). Stub `validate_text` em `src/bin/nervature-cli.rs`.
   - [done] GREEN: `cargo test --bin nervature-cli` → `4 passed; 0 failed`; `cargo test --lib` → `127 passed; 0 failed`; suíte integral → `459 passed; 0 failed` (455 baseline + 4 novos). E2E real: `config validate` com namespace divergente → exit 3 e `invalid config: namespace mismatch: file declares "outro" but target is "anime2"`; arquivo válido → exit 0. `config validate` é local (`repo_config::parse`/`validate`), sem chamada a `/config/validate`, e falha antes de qualquer diff.
5. [pending] Comandos HTTP: `hub status`, `config plan/apply/rollback/status`; `--base-url`, `--help`, exit codes 0–4.
6. [pending] Token `NERVATURE_TOKEN`/`--token` sem vazamento; `--json` determinístico; redação de `secret`.
7. [pending] Testes de integração/regressão/E2E: plan real com zero mutações, plan≠apply, json determinístico, redaction, exit codes.
8. [pending] Suíte final `455+N` verde + recipe 12/12 + E2E no host 8097.
9. [pending] Review do `opencode-main`, merge na main com suíte verde, limpeza só da nossa lane. Sem push.

Atualizar status na mesma ação que produz a mudança; nenhum item vira `done` sem prova medida.
