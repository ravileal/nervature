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

## Host group — Task 1: foundation + election (shadow)
- [done] Rust: MeshGroupConfig em mesh.rs + flags CLI + identity host_group/group_priority
- [done] src/mesh_group.rs: GroupGate (Electing/Leader/Idle/Waking/ActiveTemp), elect_leader puro, settle 10s, heartbeat/diretório TTL 15s, allows_execution() sempre true (shadow)
- [done] DB: mesh_group_state + mesh_group_pending (idempotente) + load/save/upsert/list/delete_pending em src/db/mesh.rs
- [done] API: GET /mesh/group + POST /mesh/group/heartbeat (404 sem grupo), AppState.group_gate, background settle/heartbeat 5s em main.rs
- [done] Front: tipos/fn em front/src/api.ts + seção Group read-only no MeshView (hidden sem grupo; sem rebuild do bundle)
- [done] Prova: `cargo test --lib mesh_group --test api_mesh` (12 lib, filtro mesh_group zera api_mesh) + `cargo test --test api_mesh` 32/32; suíte completa --no-fail-fast 394 passed / 1 failed (run_api ambiental pré-existente); front 124/124 (MeshView 22) + typecheck 0 erros; sem commit/push (aguarda reviewer)

## Host group — Task 2: idle gates + wake/sleep
- [done] Pré-condição Task 1: begin_settle(now) no 1º tick do background (reancorar janela de settle)
- [done] Gate real: wake/note_work/try_sleep com relógio injetável, contador de trabalho em voo, erros tipados (stale_epoch), allows_execution real
- [done] Claim gates: dispatcher batch, scheduler (nunca consome slot), pipeline worker; DeliveryContext.group: Option<Arc<GroupGate>>
- [done] Endpoints: POST /mesh/group/wake + /sleep, leader wake-node/sleep-node; persistir snapshot após transições; background com tick 1s de try_sleep
- [done] Prova: `cargo test --lib mesh_group` 21/21 (9 novos puros) + `cargo test --test api_mesh --test scheduler_tick` 36/36 + 5/5; `cargo test --no-fail-fast` 408 passed / 1 failed (só run_api ambiental pré-existente); sem commit/push (aguarda reviewer)
