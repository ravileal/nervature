# TODO — Restore Mesh UI (React)

- [x] Diagnose: painel vanilla perdido no rebuild React (commit e9371c5 + 1109be3); API mesh intacta no main
- [x] Spec: spec/01-mesh-ui-react.md
- [done] Implementar MeshView React + api.ts + views.ts + Shell tab + App wiring
- [done] Testes vitest MeshView (19 testes; suíte completa 121/121)
- [done] typecheck + build bundle (typecheck 0 erros; `pnpm --prefix front build` + cópia `front/dist/dashboard.html` → `static/dashboard.html`; `grep -ci mesh static/dashboard.html` = 4)
- [x] Reviewer separado (read-only) + prints: PASS 5/5; item 12 (overflow do input) corrigido e re-aprovado (`/tmp/opencode/mesh-review-fix.png`)
- [x] Commit local (sem push — instrução do usuário)

Worktree: /home/ravi/projects/.worktrees/event-hub-mesh-ui (branch feat/mesh-ui-main, base main@8df2605)
