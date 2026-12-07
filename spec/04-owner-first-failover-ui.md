Leia /home/ravi/AGENTS-DEVELOPMENT.md inteiro antes de comecar.

# Task 4 — Owner-first config, failover hardening, UI finish

## Worktree
`/home/ravi/projects/.worktrees/event-hub-host-group` (sobre a Task 3 revisada)

## Read first
- Spec: `docs/superpowers/specs/2026-12-07-host-group-design.md` (Config ordering + resolutions 1/4)
- Plano: `docs/superpowers/plans/2026-12-07-host-group-plan.md` — Task 4
- `src/api_mesh.rs` (ingest_revision), `src/mesh_sync.rs` (pull_missing/push_missing/apply), `src/mesh.rs` (RevisionStatus/classify), `src/mesh_group.rs`

## Entrega
1. **Status `pending_owner_ack`**: novo membro em `RevisionStatus` (as_str/parse `"pending_owner_ack"`) + classificação `PendingOwnerAck` no ingest. Head continua sendo só `active` (get_namespace_head inalterado).
2. **Gate owner-first** (vale para todo nó do grupo, resolutions #1): ao armazenar revisão de namespace cujo dono é outro membro do grupo (dono = identity.namespace == ns no diretório/peers conhecidos):
   - NÃO aplica, NÃO marca sync_state daquele namespace como sincronizado;
   - grava a revisão com status `pending_owner_ack`, upsert em `mesh_group_pending`, acorda o dono (`reason=config`, em spawn) e empurra a revisão pra ele;
   - namespace sem dono no grupo ou dono=self → fluxo atual intacto.
   Pontos: `ingest_revision` (api_mesh) e o caminho de pull (mesh_sync). Push continua normal (quem envia é o dono ou um gate que já ackou).
3. **Ack/finalize**: o dono aplica no seu ingest local normal. Quem está com pending confere em background (a cada rodada de sync): `GET {owner}/mesh/namespaces/{ns}/head` (ou revisions) — dono com a revisão ativa → finalize local: limpa pending, promove a revisão local ao ciclo normal (active + supersede anterior) rodando o apply só se a subscription local permitir (`apply_revision_if_allowed` existente). Dono inalcançável → pending persiste (tabela) e segue no status.
4. **Gossip**: heartbeat carrega `pending` (PendingKey de `list_pending`); leader funde no `GET /mesh/group` (`pending_configs:[{namespace,revision_id,owner_node_id,since}]`).
5. **Ingress sob pending**: no `/group/events` do leader, se o dono do tópico tem pending de config, tentar acelerar (wake + push da revisão pendente) e aguardar ack por até 5s (poll 250ms); sem ack → `409 {error:"rules_pending", pending:[...]}`. Nunca executar sob regra velha em silêncio quando o caller pediu o grupo.
6. **Epoch durável**: persistir `save_group_state` **sincronamente** ao assumir liderança (handler heartbeat e caminho de settle-win no background) antes de anunciar — fecha a janela de reuso pós-crash ≤5s apontada no review da Task 1.
7. **UI**: botões Wake/Sleep por membro (endpoints do leader, Task 2) + lista de pending_configs na seção Group; tipos/fns em `front/src/api.ts`; testes de componente (clique → POST certo; pending renderiza). Rebuild do bundle: `pnpm --prefix front build` → `static/dashboard.html` (nunca editar à mão).
8. **Docs**: seção Host groups em `docs/mesh.md` (flags, endpoints, semântica owner-first, exemplo 2 instâncias mesmo host).
9. **Testes** (`tests/mesh_group.rs`):
   - revisão do namespace do membro idle chega ao leader via sync/fanout: leader guarda `pending_owner_ack` (head do ns continua a anterior/nenhum), dono acorda e aplica; após ack o leader marca synced e o head avança;
   - dono morto (server derrubado): pending persiste após restart do gate/leader (mesmo DB) e aparece no status;
   - kill do leader (3 instâncias): próximo por prioridade eleito com epoch+1; wake com epoch velho → 409;
   - evento de grupo durante pending sem ack → 409 `rules_pending`.
   Suíte completa + front (test/typecheck/build) verdes, exceto `run_api` ambiental.

## Constraints
- Sem grupo: fluxo de ingest/sync idêntico ao atual (testes existentes de mesh verdes sem alteração de comportamento).
- Não commitar/pushar. Reportar arquivos + números medidos.
