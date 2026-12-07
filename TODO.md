# TODO — Restore Mesh UI (React)

- [x] Diagnose: painel vanilla perdido no rebuild React (commit e9371c5 + 1109be3); API mesh intacta no main
- [x] Spec: spec/01-mesh-ui-react.md
- [done] Implementar MeshView React + api.ts + views.ts + Shell tab + App wiring
- [done] Testes vitest MeshView (19 testes; suíte completa 121/121)
- [done] typecheck + build bundle (typecheck 0 erros; `pnpm --prefix front build` + cópia `front/dist/dashboard.html` → `static/dashboard.html`; `grep -ci mesh static/dashboard.html` = 4)
- [x] Reviewer separado (read-only) + prints: PASS 5/5; item 12 (overflow do input) corrigido e re-aprovado (`/tmp/opencode/mesh-review-fix.png`)
- [x] Commit local (sem push — instrução do usuário)

Worktree: /home/ravi/projects/.worktrees/event-hub-mesh-ui (branch feat/mesh-ui-main, base main@8df2605)

## Data dir mount (telegram-monitor migration, option A)

- [x] Design: `data_dir` host path -> RW bind at `/data` + `EVENT_HUB_DATA_DIR`; validation absolute-only
- [done] Task 1: hub feature (routes/models/db/cache/provision/destinations/pipelines/mesh mapping) + tests — spec/01-data-dir-mount.md (cargo test --no-fail-fast: 378 passed, 1 failed = pre-existing environmental run_api::run_returns_stdout_and_exit_code_of_the_command)
- [done] Task 2: telegram-monitor wiring (scripts in media-stack executor, DATA_DIR env adaptation, activity/pipeline) — deployed on anime2-hub (activity 10 min, state in /opt/stacks/anime2/telegram-monitor/data), host systemd timer desligado, E2E succeeded; dedupe persistence deferred to end-of-run (media-stack fix(telegram))
- [done] Reviewer separado PASS 7/7 + commit local (sem push)
- [x] Pendencias pos-review: journey local PASS 7/7 (player v0.6.3 do CI), translator recriado com ffmpeg/ffprobe, hub do host como unit systemd enabled (linger on)
