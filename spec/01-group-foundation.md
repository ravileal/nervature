Leia /home/ravi/AGENTS-DEVELOPMENT.md inteiro antes de comecar.

# Task 1 — Host group foundation + election (shadow mode)

## Worktree
`/home/ravi/projects/.worktrees/event-hub-host-group` (branch `feat/host-group`, base main@e7fd34f)

## Read first (in order)
- `docs/superpowers/specs/2026-12-07-host-group-design.md` (inclui "Builder-check resolutions")
- `docs/superpowers/plans/2026-12-07-host-group-plan.md` — Task 1 é a sua entrega; interfaces lá são o contrato.

## Entrega (resumo)
- Flags `--mesh-host-group`, `--mesh-group-priority` (default 100), `--mesh-group-idle-timeout-secs` (default 120) -> `MeshGroupConfig` em `src/mesh.rs`.
- `src/mesh_group.rs`: `GroupGate` (estados Electing/Leader/Idle/Waking/ActiveTemp), eleição pura `(priority, node_id)`, settle 10s, heartbeat/`MemberInfo`/`Responsibilities`/`Heartbeat`, diretório com TTL 15s. **Nesta task `allows_execution()` retorna sempre true** (shadow — gates são da Task 2).
- DB: tabelas `mesh_group_state` + `mesh_group_pending` (migration idempotente) + funções em `src/db/mesh.rs`.
- API: `GET /mesh/group`, `POST /mesh/group/heartbeat`; identity ganha `host_group`/`group_priority`.
- Background: settle probe (peers do DB + registry local + `--mesh-peer`) e heartbeat 5s pro leader, spawn em `main.rs` só com group ligado.
- UI: seção Group read-only no MeshView (estado atual via /mesh/group), tipos/fns em `front/src/api.ts`. NÃO rebuildar bundle (Task 4).
- Testes: eleição/settle/expiry puros + endpoints com/sem grupo.

## Constraints
- Sem `--mesh-host-group`: comportamento idêntico (rotas de grupo ausentes/404, testes existentes verdes).
- Não commitar, não pushar. Reportar arquivos + números de teste medidos.
