# TODO — CLI fino (lane `nervature-cli-fino`, branch `feat/cli-fino`)

Spec: `docs/superpowers/specs/2026-12-08-cli-fino-design.md` (commit `a8562d4`).

1. [done] Baseline pré-implementação: `cargo test` 455/0 (40 linhas de resultado) e recipe 12/12 no host 8097 (seq 312).
2. [done] Inventariar worktrees: apenas main e `event-hub-exec-limits` (não nossa); abrir lane `nervature-cli-fino` em `feat/cli-fino`.
3. [done] TDD do renderizador de diff: teste com before/after, sinais `+`/`-` e asserção negativa; vermelho 0/1 e verde 1/0 medidos em `src/bin/nervature-cli.rs`. Prova: `cargo test --bin nervature-cli --quiet` → `1 passed; 0 failed`.
   - RED registrado: `FAILED. 0 passed; 1 failed` antes da implementação, no mesmo dia do commit `ab885c2`; o teste e a impl entraram juntos, então o diff não reconstrói o RED.
   - Review `183e23ef…`: M1 corrigido com fixture `anime.legacy` só no BEFORE e `assert!(contains("- topic:anime.legacy"))`; M2 corrigido com `assert!(!contains("+ topic:anime.legacy"))` (negativa real, o topic existe e some).
4. [done] `config validate` local (`repo_config::parse`/`validate`) com exit code 3 e namespace divergente antes do diff.
   - RED medido ANTES da implementação: `cargo test --bin nervature-cli` → `FAILED. 2 passed; 2 failed` (namespace divergente e versão inválida não retornavam erro). Stub `validate_text` em `src/bin/nervature-cli.rs`.
   - [done] GREEN: `cargo test --bin nervature-cli` → `4 passed; 0 failed`; `cargo test --lib` → `127 passed; 0 failed`; suíte integral → `460 passed; 0 failed` (455 baseline + 4 novos + 1 regressão M3; medição atual corrigida de 459). E2E real: `config validate` com namespace divergente → exit 3 e `invalid config: namespace mismatch: file declares "outro" but target is "anime2"`; arquivo válido → exit 0. `config validate` é local (`repo_config::parse`/`validate`), sem chamada a `/config/validate`, e falha antes de qualquer diff.
5. [in progress] Comandos HTTP: `hub status`, `config plan/apply/rollback/status`; `--base-url`, `--help`, exit codes 0–4.
   - RED medido ANTES da implementação: `cargo test --bin nervature-cli` → `FAILED. 6 passed; 3 failed` (`--help` não documentava `hub`, body do plan era `null`, base URL inválida não virava código 4). Stubs `config_body` e `request_json` em `src/bin/nervature-cli.rs`.
   - [done] GREEN: `cargo test --bin nervature-cli` → `9 passed; 0 failed`; `cargo test --lib` → `127 passed; 0 failed`; suíte integral → `464 passed; 0 failed`.
   - [done] E2E no host 8097 com token lido do processo do hub (nunca impresso): `hub status` exit 0; `config status` exit 0 com `counts_by_status` e `last_runs_by_target`; `config plan` exit 0 com `dry_run:true` e `changed:false`, `config status` idêntico antes/depois (zero mutações); `--base-url` inválido exit 4 sem vazamento de token; uso inválido exit 2; `--help` exit 0 documentando todos os comandos.
6. [in progress] Token `NERVATURE_TOKEN`/`--token` sem vazamento; `--json` determinístico; redação de `secret`.
   - RED medido ANTES da implementação: `cargo test --bin nervature-cli` → `FAILED. 10 passed; 5 failed` (json com timestamps, secret em JSON/texto, json_diff vazio e Debug do Cli com token). Stubs `redact_json`, `canonical_json`, `redact_text` e `json_diff` em `src/bin/nervature-cli.rs`.
   - [done] GREEN: `--bin` 15 passed / 0 failed; `--lib` 127 passed / 0 failed; suíte integral 470 passed / 0 failed. `Debug` manual de `Cli` omite `token`; verificado por teste. Minor do review `6b8e5bd2…` fechado.
7. [done] Testes de integração/regressão/E2E: plan real com zero mutações, plan≠apply, json determinístico, redaction, exit codes 0–4 exercitados. E2E no host: `config status --json` duas vezes com bytes idênticos, sem `created_at`/`checked_at`/`last_event_at`, sem vazamento de token; `config plan` exit 0 com DB inalterado (`config status` idêntico antes/depois).
8. [done] Suíte final 470 passed / 0 failed (455 baseline + 15 novos); recipe 12/12 no host 8097 (seq 342); `cargo test --lib` 127/0. Nenhuma mudança em `src/main.rs`; nenhum endpoint novo.
9. [pending] Review do `opencode-main`, merge na main com suíte verde, limpeza só da nossa lane. Sem push.

Atualizar status na mesma ação que produz a mudança; nenhum item vira `done` sem prova medida.
