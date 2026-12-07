Leia /home/ravi/AGENTS-DEVELOPMENT.md inteiro antes de comecar.

# Task 2 — Idle gates + wake/sleep

## Worktree
`/home/ravi/projects/.worktrees/event-hub-host-group` (branch `feat/host-group`, sobre a Task 1 revisada)

## Read first
- `docs/superpowers/specs/2026-12-07-host-group-design.md` (estados, wake, failure modes + resolutions 5/6)
- `docs/superpowers/plans/2026-12-07-host-group-plan.md` — Task 2
- `src/mesh_group.rs` (gate da Task 1), `src/dispatcher.rs`, `src/scheduler.rs`, `src/pipelines.rs`, `src/destinations/mod.rs`

## Pré-condição obrigatória (carry-over do review da Task 1)
- **Reancorar o settle:** `started_at` do gate nasce na construção em `main.rs` (antes do listener). Antes de ligar gating real, reancore o início da janela de settle para o primeiro tick do background (ex.: método `begin_settle(now)` chamado na primeira iteração de `run_group_background`), para boot lento não expirar a janela antes de sondar os peers.
- Janela de reuso de epoch pós-crash ≤5s (snapshot só do leader no endpoint): hardening fica para a Task 4 — não tente resolver aqui.

## Entrega
1. **Gate real** (`src/mesh_group.rs`): transições com relógio injetável (`now: Instant` nos métodos — testabilidade):
   - `wake_at(req, now)`: epoch confere → `ActiveTemp` + deadline `now+idle_timeout`; request_id duplicado (mapa em memória, TTL 10 min, prune preguiçoso) → mesmo ack, sem re-disparar nada.
   - `note_work_at(now)`: reseta deadline (só em ActiveTemp).
   - `try_sleep(now)`: ActiveTemp + deadline vencido + running==0 → Idle. Leader nunca dorme.
   - Contador de trabalho em voo no gate (`Arc<AtomicU64>` interno ou campo com Mutex): claim loops incrementam/decrementam.
   - Erros tipados: `StaleEpoch{current}` → 409 `{error:"stale_epoch", epoch}`.
2. **Gates de claim**: dispatcher (batch), scheduler (disparo de activity própria), pipeline worker (claim de run) consultam `allows_execution()` a cada iteração; idle/electing → sleep do poll normal e continua (nunca consome slot: activity devida continua devida p/ depois do wake). `DeliveryContext` ganha `group: Option<Arc<GroupGate>>` (None = sempre permite — testes legados).
3. **Endpoints** (token mesh em mutações, padrão `require_mesh_token`):
   - `POST /mesh/group/wake` `{reason, responsibility, request_id, epoch}` → `{status:"ready", node_id, state_until}`; epoch velho → 409; sem grupo → 404.
   - `POST /mesh/group/sleep` `{epoch}` (membro): dorme se running==0, senão 409 `{error:"running_work"}`.
   - Leader: `POST /mesh/group/wake-node/{node_id}` `{reason, responsibility, request_id}` → resolve no diretório (404/502), chama o wake do membro com epoch atual do leader, devolve o ack. `POST /mesh/group/sleep-node/{node_id}` análogo.
   - Persistir snapshot (`save_group_state`) após transições bem-sucedidas nos endpoints e na transição automática do background.
4. **Background**: no loop existente, a cada tick: `try_sleep` (com running do contador) + persistir se transicionou.

## Fora de escopo (Task 3/4)
Proxy de ingress, `/group/events`, schedule-wake, pending de config, UI de botões (só leitura continua).

## Testes (antes/durante/depois por transição)
- Puro: electing→idle (membro), idle→wake→active (deadline futuro), wake duplicado = mesmo ack, epoch velho → erro, note_work estende, deadline vencido com running>0 não dorme, sem running dorme, leader nunca dorme.
- API: wake sem token → 401 (quando token configurado); wake com epoch errado → 409; wake-node via leader acorda membro (dois gates em processo, diretório montado via heartbeat injetado).
- Claim: harness existente de scheduler (ou dispatcher) com gate em Idle → nada dispara/executa; após wake → executa; após timeout → dorme de novo.
- Suíte completa verde exceto `run_api` ambiental pré-existente.

## Constraints
- Sem grupo ou gate None: comportamento idêntico ao atual.
- Não commitar/pushar; reportar arquivos + números medidos.
