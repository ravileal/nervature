# Hub Gateway Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development. Steps use checkbox (`- [ ]`) syntax.

**Goal:** validar em topologia de teste que o hub pode ser gateway da media net via rotas `/32` + TPROXY, gerando spans no hub sem tocar no host.

**Architecture:** Compose de teste isolado replica a subnet `172.23.0.0/16` com hub + três serviços; hub recebe `NET_ADMIN` e regras nft/TPROXY; sidecars com `network_mode: service:<alvo>` injetam rotas `/32` via hub; proxy no hub usa `SO_ORIGINAL_DST` e posta span no endpoint de ingestão local. Nenhuma mudança em `/opt/stacks`.

**Tech Stack:** Docker Compose, nftables, iproute2, Python 3 stdlib.

**Spec:** `docs/superpowers/specs/2026-12-10-hub-gateway-design.md`

## Global Constraints

- Nada de produção: não editar `/opt/stacks`, anime2_media_net, containers ativos, hub 8097, plex ou imagem `nervature:local`.
- Nenhuma mudança no host: sem sysctl/iptables/nftables/gateway do Docker no host; tudo dentro de netns de containers de teste.
- `NET_ADMIN` apenas no hub de teste e nos sidecars de injeção de rota.
- Rotas por destino são `/32 via 172.23.0.2`, não default route.
- TPROXY escopado por `ip daddr`, com `ct state invalid` antes do `accept` — sem loop.
- Span é sintético/local, postado no endpoint de ingestão do hub de teste; sem backend externo, push ou deploy.
- Cleanup obrigatório: `docker compose down -v` + remover rede de teste.

## Review Focus

- Rota `/32` realmente desvia o tráfego do par direto para o hub.
- `SO_ORIGINAL_DST` devolve o destino original e o relay entrega payload intacto.
- Regra nft não gera loop e não intercepta a própria resposta.
- Nenhuma alteração no host; `NET_ADMIN` só nos papéis permitidos.
- Rollback por recreate/down; sem resíduo de rede ou rota.

---

### Task 1: Topologia de teste com hub gateway

**Files:** `gateway/docker-compose.yml` (novo), `gateway/hub-proxy.py` (novo), `gateway/nftables.conf` (novo), `gateway/route-init.sh` (novo), `tests/hub_gateway.sh` (novo), `TODO.md`

- [x] **Step 1:** escrever teste que falha: sem rota `/32`, cliente fala direto com o alvo e hub não vê o request; com rota, hub recebe e registra `original_dst`.
- [x] **Step 2:** confirmar RED e registrar no TODO na mesma ação.
- [x] **Step 3:** implementar Compose isolado (`gateway-net`, subnet `172.28.0.0/16`, hub `172.28.0.2`), `NET_ADMIN` no hub e no sidecar `route-init`, nftables TPROXY escopado, `hub-proxy.py` com `SO_ORIGINAL_DST` e POST de span no hub de teste.
- [x] **Step 4:** GREEN no funcional: status 200, SHA do payload idêntico, `original_dst` correto, span com mesmo `trace_id` do cliente, nenhum payload/token em log.
- [x] **Step 5:** `bash -n`, `python3 -m py_compile`, `docker compose config`; commit `feat(gateway): add test topology for hub gateway`.

### Task 2: Medição, riscos e relatório

**Files:** `gateway/run.sh` (novo), `docs/superpowers/reports/2026-12-10-hub-gateway.md` (novo), `TODO.md`

- [x] **Step 1:** medir 200+ requests direto vs via gateway: p50/p99, CPU/RSS do hub, conntrack, contadores nft, drops e erros.
- [x] **Step 2:** asserções negativas: sem rota `/32` não intercepta; sem `NET_ADMIN` falha; sem regra nft não há span; nenhum container de produção tocado; rede removida.
- [x] **Step 3:** relatório separando **medido no teste** de **não extrapolado para anime2**, com seção de riscos (loop, hub down = conectividade down, P2P fora, custo real de mídia não medido).
- [x] **Step 4:** commit `docs(gateway): measure hub gateway cost`; reviewer separado; **sem merge em develop sem aprovação, sem push/deploy**.

### Task 3: Rollout em anime2 com rollback (autorizado pelo operador)

- [x] **Step 1:** escrever `gateway/rollback.sh` e testá-lo na topologia de teste: restaurar backups com timestamp de `docker-compose.hub.yml` e `.env`, remover `NET_ADMIN`/nft/rotas, recriar hub **e todos os alvos** (rotas `/32` vivem no netns do alvo e só desaparecem com recreate), validar health e conectividade direta sem gateway.
- [x] **Step 2:** definir gatilhos de rollback medidos: health != `healthy`, falha de connectivity `hub → nginx/tracker/translator`, erro em `/health`, ou regressão de p99 acima do limite medido no spike. Rollback manual pelo operador ou por script.
- [ ] **Step 3:** só aplicar em anime2 depois de Task 1+2 verdes e rollback testado: backup, editar compose, `up -d --no-deps --force-recreate` nos serviços afetados, verificar health e spans; se gatilho disparar, executar `gateway/rollback.sh`. **Não executado: nenhum rollout autorizado nesta lane.**
- [x] **Step 4:** commit da preparação/validação do rollback com paths explícitos; **merge em develop e push não executados — dependem de autorização explícita**; nenhuma mudança em plex/host 8097.
