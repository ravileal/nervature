Leia /home/ravi/AGENTS-DEVELOPMENT.md inteiro antes de comecar.

# Spike isolado: custo de TPROXY transparente — design curto

## Intencao

Medir o custo computacional de interceptar trafego TCP com **nftables TPROXY** num proxy user-space, sem tocar em producao. Responde a pergunta "quanto custa migrar o proxy para transparente a nivel de rede?" com numeros do nosso ambiente.

## Approaches

- **A — nftables TPROXY (aprovada):** cliente envia requisicoes HTTP ao alvo; regras `tproxy` no netns do proxy redirecionam SYN para o proxy; proxy usa `IP_TRANSPARENT`/`SO_ORIGINAL_DST` para descobrir o destino e repassar. Mede o custo real da transparencia.
- **B — iptables REDIRECT:** mais simples, mas exige porta fixa e nao e transparente de verdade. Descartada para o spike principal.
- **C — eBPF sk_lookup:** mais limpo, porem toolchain/privilegio diferentes. Descartada pelo custo de setup.

## Escopo

- Rede isolada `spike-tproxy-net` (nao `anime2_media_net`). Nenhum container de producao e reiniciado.
- Tres containers: `spike-client` (gera carga HTTP), `spike-target` (servidor HTTP simples), `spike-proxy` (`cap_add: NET_ADMIN`, nftables + `ip rule`, proxy Python stdlib com `socket.IP_TRANSPARENT`, `SO_ORIGINAL_DST`).
- Duas medicoes: **direto** (cliente -> alvo) e **tproxy** (cliente -> regra -> proxy -> alvo), mesmo numero de requests, com e sem emissao de span sintetico para separar custo de rede de custo de observabilidade.
- Metrica: p50/p99 de latencia por request, CPU do proxy (`/proc/<pid>/stat` utime+stime), RSS do proxy, entradas conntrack, taxa de erro e packets drop (`nft -s list counters`).
- Resultado em `docs/superpowers/reports/2026-12-09-tproxy-spike.md` com tabela comparativa e explicitacao: numeros medidos no spike, nao extrapolacao automatica para anime2.

## Fora de escopo

Mudanca em `/opt/stacks`, imagem `nervature:local`, hub 8097, chat/stream/pipelines/mesh/config/protocolo, deploy, push, producao e integracao com o hub Nervature. Nenhum dado sensivel, token ou payload real.

## Criterios de aceite

- Ambiente sobe e para com `docker compose up/down` isolado; cleanup por trap.
- Direto vs tproxy medidos com pelo menos 200 requests cada; p50/p99 e CPU/RSS registrados.
- Teste negativo: sem a regra nft, o proxy nao recebe o trafego; com a regra, o alvo recebe o payload original.
- Relatorio diz claramente o que foi medido e o que ainda exigiria integracao real no anime2.
