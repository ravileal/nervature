Leia /home/ravi/AGENTS-DEVELOPMENT.md inteiro antes de começar.

# Hub como gateway da media net — design curto (opção B aprovada)

## Intenção

Fazer o tráfego HTTP da `anime2_media_net` passar pelo `anime2-hub`, para que o proxy do hub gere spans de todos os saltos que ele vê — sem modificar o sistema do host (sysctl/iptables/nftables do host).

## Approaches

- **A — sidecar proxy por container:** cada serviço ganha um proxy local. Mais simples e isolado, mas multiplica processos e não foi escolhida.
- **B — hub como gateway (escolhida):** rotas `/32` dentro de cada container apontando para `172.23.0.2` (hub); hub recebe `NET_ADMIN` e regras nftables TPROXY; proxy no hub emite spans para o próprio backend SQLite.
- **C — eBPF/Cilium:** melhor custo, mas fora de Compose puro e fora do escopo.

## Estado medido (recon)

- Rede: `172.23.0.0/16`, gateway atual **172.23.0.1 (host)**.
- IPs: hub `172.23.0.2`, nginx `172.23.0.3`, translator `172.23.0.6`, transmission `172.23.0.7`, anime-tracker `172.23.0.8`.
- Nenhum container tem `NET_ADMIN` hoje; `nf_tables`, `nf_tproxy_ipv4/6` e `nf_conntrack` estão carregados no kernel.

## Arquitetura

- **Hub (`172.23.0.2`):** `cap_add: NET_ADMIN`; nftables `tproxy` na porta do proxy + `ip rule`/rota no netns do hub; `proxy.py` do spike adaptado para ler `SO_ORIGINAL_DST`, repassar ao destino e postar span no endpoint `/trace/spans/ingest` com `x-mesh-token` do ambiente.
- **Containers observados:** um sidecar de inicialização com `network_mode: service:<alvo>` e `cap_add: NET_ADMIN` aplica `ip route add <ip-destino>/32 via 172.23.0.2 dev eth0` para cada destino de interesse e depois encerra. Nenhum proxy roda nesses sidecars — só injetam rota.
- Alternativa equivalente: `cap_add: NET_ADMIN` direto no serviço + entrypoint que injeta a rota; mais invasivo na imagem, menos containers.
- Rotas são `/32` por destino para sobrepor a rota conectada `/16`; uma rota default via hub sozinha não funciona para tráfego na mesma subnet.

## Fora de escopo

Modificar host (`/etc`, sysctl, iptables/nftables do host, gateway do Docker), P2P do Transmission (TCP/UDP 51413 — pode ser roteado, mas não vira span HTTP), WAF/TLS termination, push, deploy automático, plex, host 8097 e mudança no store/hub além do proxy. Nenhum rollout sem autorização explícita.

## Riscos

- **Datapath:** todo tráfego roteado passa pelo hub; latency/CPU medidos no spike foram ~+0,31 ms p50 e +440 kB RSS para 240 requests HTTP curtos — não representam mídia/P2P.
- **Loop:** rota `/32` mal escopada ou TPROXY sem `bypass` pode redirecionar a própria resposta de volta ao proxy. Regras com `ct state invalid` e escopo `ip daddr` são obrigatórias.
- **Conectividade:** se o hub cair, os destinos ficam inalcançáveis pelas rotas `/32` — rollback precisa remover as rotas (sidecar reversível ou recreate).
- **Token:** `x-mesh-token` vai do hub ao store; nunca em URL/log.

## Critérios de aceite

- Design isolado/testável: subir réplica da topologia em Compose de teste, confirmar que `curl` de `nginx` a `anime-tracker` passa pelo hub (`original_dst` correto) e payload chega intacto.
- Nenhuma mudança no host; apenas Compose e netns dos containers.
- Relatório separa custo medido no teste de extrapolação para produção.
- Aprovação deste doc habilita só o planejamento — não deploy.
