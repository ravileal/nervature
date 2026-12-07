Leia /home/ravi/AGENTS-DEVELOPMENT.md inteiro antes de comecar.

# Task 3 — Responsibilities directory, group ingress, schedule wake

## Worktree
`/home/ravi/projects/.worktrees/event-hub-host-group` (sobre a Task 2 revisada)

## Read first
- Spec completa: `docs/superpowers/specs/2026-12-07-host-group-design.md` (seções Ingress, Schedule wake + resolutions 2/5/6)
- Plano: `docs/superpowers/plans/2026-12-07-host-group-plan.md` — Task 3
- `src/mesh_group.rs` (Tasks 1-2), `src/api_mesh.rs`, `src/api.rs` (handlers /events/{topic}, /ingest, /stream/{topic}, /run, activity run_now), `src/api_pipelines.rs` (approve/reject), `src/db/{topics,activities,pipelines}.rs`

## Entrega
1. **Digest preenchido no heartbeat**: a cada heartbeat o background monta `Responsibilities` reais — topics com ≥1 subscriber (DB do nó), activities próprias ativas (slug + next_run_at), pipelines enabled (slugs). Cache de 30s aceitável; query simples por heartbeat também.
2. **Config de teste**: `MeshGroupConfig` ganha `settle_secs`/`heartbeat_secs` (defaults 10/5, sem CLI) para os testes de integração rodarem em ms.
3. **Leader ingress**:
   - `POST /group/events/{topic}`: owners = diretório (inclui o próprio leader se dono). Dono=self → ingest local via helper refatorado do handler atual. Dono≠self → wake (`reason=ingress`, epoch atual) + forward `POST /events/{topic}` com headers do caller verbatim + `X-Mesh-Token` + `X-Mesh-Group-Wake: <request_id>`. request_id = header `Idempotency-Key` do caller ou UUID novo; devolvido em `X-Request-Id`.
   - Trust interno no dono: request com mesh-token válido + `X-Mesh-Group-Wake` pula a checagem HMAC por-nó; chave de idempotência do ingest = `Idempotency-Key` do caller se houver, senão o request_id.
   - **Ack duplicado ≠ acordado:** wake replayado (mesma epoch, nó já voltou a idle) devolve ack `ready` sem acordar (Task 2). O forward interno carrega `X-Mesh-Group-Epoch` também, e o dono faz `ensure_awake(epoch)` antes do ingest — o leader nunca presume `ActiveTemp` só pelo ack.
   - Agregação: todos ack → 200 `{request_id, results:[{node_id,status:"acked",detail}]}`; parcial → 207; nenhum → 502 (results presentes). Sem dono → 404 `{error:"topic_not_in_group", topics:[...]}`.
   - `POST /group/pipelines/{slug}/run`: exatamente 1 dono no diretório (0 → 404, >1 → 409 `{error:"ambiguous_pipeline", owners:[...]}`); wake + proxy do trigger; resposta `{results:[{node_id, response:<body do dono verbatim>}]}`.
   - Chamada a `/group/*` em membro não-leader: forward pro leader (mesmo contrato); sem leader conhecido (electing) → 503 `{error:"group_electing"}`.
4. **Proxy de idle (api.rs)**: membro idle/electing recebendo `POST /events/{topic}`, `/ingest`, `/stream/{topic}` → forward pro leader (método/path/body/headers + `X-Mesh-Group-Hops` incrementado; ≥3 → 508; sem leader → 503 `group_electing`). `POST /run` em idle → proxy pro leader (executa lá). run_now de activity e approve/reject de run em idle → `ensure_awake` local (self-wake com epoch conhecido, reason=manual) e segue o handler; sem epoch conhecido → proxy pro leader.
5. **Schedule wake** (loop do leader no background): activity do diretório com `next_run_at` em ≤5s → wake (`reason=schedule`); retry a cada 5s até `next_run_at+60s`; depois disso só expõe `missed_schedules:[{node_id,slug,next_run_at}]` derivado em `GET /mesh/group` (sem persistir). Controle anti-spam em memória: chave `(node,slug,next_run_at)`.
6. **Testes** (`tests/mesh_group.rs`, dois axum servers reais em portas efêmeras, gates com settle/heartbeat curtos e idle_timeout ~1-2s):
   - evento via `/group/events` acorda owner idle, entrega 1x, owner volta a idle após timeout;
   - retry com mesmo `Idempotency-Key` → 1 ingest no dono;
   - chamada direta a `/events/{topic}` no idle → executada via leader (dono acorda);
   - activity vencida de membro idle dispara via schedule-wake sem chamada externa (runs_count sobe);
   - dono fake morto no diretório + dono real ok → 207 com results;
   - `/run` em idle executa no leader (efeito observável: stdout do comando do leader).
   Suíte completa verde exceto `run_api` ambiental.

## Constraints
- Sem grupo habilitado: nada muda (testes existentes verdes intocados).
- Não commitar/pushar. Reportar arquivos + números medidos.
