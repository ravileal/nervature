# TPROXY Cost Spike Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development. Steps use checkbox (`- [ ]`) syntax.

**Goal:** medir em ambiente isolado o custo de CPU/RSS/latência de interceptar HTTP com nftables TPROXY vs acesso direto.

**Architecture:** Compose isolado com três containers (cliente, alvo, proxy com `NET_ADMIN`); regras nftables `tproxy` + `ip rule` no proxy; proxy Python stdlib com `IP_TRANSPARENT`/`SO_ORIGINAL_DST`; script de carga e medição compara direto vs interceptado, com e sem span sintético.

**Tech Stack:** Docker Compose, nftables, iproute2, Python 3 stdlib.

**Spec:** `docs/superpowers/specs/2026-12-09-tproxy-spike-design.md`

## Global Constraints

- Nada de produção: não tocar em `anime2_media_net`, `anime-sandbox-net`, containers ativos, hub 8097, `/opt/stacks`, imagem `nervature:local`.
- Rede própria `spike-tproxy-net`; `NET_ADMIN` **somente** no proxy do spike.
- Sem push, deploy, dados sensíveis, token real ou integração com o hub Nervature.
- Span sintético = JSON local, sem envio externo; usado só para separar custo de rede de custo de observabilidade.
- Cleanup obrigatório: `docker compose down` + remover rede ao final, com trap no script.

## Review Focus

- Regra TPROXY realmente intercepta (alvo vê payload original; sem regra, proxy não recebe).
- `SO_ORIGINAL_DST` devolve o destino correto, não o IP do proxy.
- Medições direto vs tproxy usam o mesmo número de requests e payload.
- CPU/RSS lidos do PID do proxy, não de outro processo.
- Nenhum artefato de produção alterado; rede isolada removida.

---

### Task 1: Compose e proxy TPROXY

**Files:** `spike/docker-compose.yml` (novo), `spike/proxy.py` (novo), `spike/nftables.conf` (novo), `spike/target.py` (novo), `tests/tproxy_spike.sh` (novo), `TODO.md`

**Interfaces:**
- Consumes: rede Docker isolada, kernel com `nf_tables`/`nf_conntrack`.
- Produces: `spike-proxy` escutando TPROXY, `spike-target` respondendo HTTP.

- [ ] **Step 1:** escrever teste que falha: sem regra nft, cliente não passa pelo proxy; com regra, alvo responde e proxy registra `original_dst`.
- [ ] **Step 2:** confirmar RED e registrar no TODO na mesma ação.
- [ ] **Step 3:** implementar Compose (`cap_add: NET_ADMIN` só no proxy), `nftables.conf` com `tproxy` e `ip rule`, `proxy.py` com `socket.IP_TRANSPARENT`/`SO_ORIGINAL_DST` e relay TCP, `target.py` HTTP simples.
- [ ] **Step 4:** GREEN no teste funcional; `bash -n`, `python3 -m py_compile`; commit `feat(spike): add isolated tproxy environment`.

### Task 2: Medição e relatório

**Files:** `spike/run.sh` (novo), `docs/superpowers/reports/2026-12-09-tproxy-spike.md` (novo), `TODO.md`

- [ ] **Step 1:** script de carga com 200+ requests: direto e tproxy, com e sem span sintético; medir p50/p99 por request, CPU/RSS do proxy, `conntrack -L` count e `nft -s list counters`.
- [ ] **Step 2:** validar asserções negativas: sem regra não intercepta; sem `NET_ADMIN` o proxy falha ao aplicar nft; nenhum container de produção tocado.
- [ ] **Step 3:** escrever relatório com tabela comparativa, separando **medido no spike** de **extrapolação não autorizada** para anime2; `bash -n`; commit `docs(spike): measure tproxy cost`.
- [ ] **Step 4:** reviewer separado, cleanup da rede, merge em `develop` se aprovado, `cargo clean` se houver target. **Sem push/deploy.**
