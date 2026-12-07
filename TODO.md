# TODO - Ephemeral services

- [x] Criar worktree `feat/ephemeral-services` a partir de `main`
- [x] Escrever design doc curto
- [x] Escrever plano de implementação
- [x] Implementar modelo/config + migration + DB
- [x] Implementar reconcile/provision + validação
- [x] Implementar manager (touch access, wake/stop docker, state)
- [x] Implementar gate HTTP (A) + touch de acesso no hub (B)
- [x] Implementar reaper + wiring no main
- [x] Implementar endpoints de status/wake/sleep
- [x] Testes (config/DB/manager/gate/reaper) — 3 testes passam (validação, DB round-trip/touch, manager touch namespace)
- [x] Rodar suíte (cargo test --test ephemeral: 3/3 pass; suíte completa: falha única pré-existente run_api::run_returns_stdout_and_exit_code_of_the_command), revisar diff, commit
