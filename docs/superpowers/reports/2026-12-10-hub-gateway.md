# Hub como gateway: custo medido em topologia isolada

Data: 2026-12-10. Ambiente: Docker 29.10.1, Compose 5.8.1, kernel com `nft_tproxy`/`nf_conntrack`, rede isolada `gateway-net`, projeto `gateway-hub-test`. Comando: `N=240 bash gateway/run.sh` — duas execuções, ambas `RESULT PASS=24 FAIL=0`, EXIT=0. Arquivos JSONL: `/tmp/opencode/gateway-measure/results.jsonl` (segunda execução) e `results-run4.jsonl` (primeira).

**Todos os números abaixo são medidos na topologia de teste. Não são extrapolação para `anime2_media_net`.**

## Método

- Células: **direto** (cliente em `network_mode: service:alvo` → `172.29.0.4:8080`) e **via gateway** (rota `/32` do VIP `10.99.0.100` via hub `172.29.0.2` → TPROXY → proxy → alvo). 240 requests por célula, uma conexão HTTP por request, payload fixo de 31 bytes, `timeout=5 s`.
- Latência medida no cliente com `time.perf_counter()`; p50/p99 por nearest-rank sobre 240 amostras.
- CPU do hub: `utime+stime` de `/proc/1/stat` (PID do `hub-proxy.py`), `CLK_TCK=100`, resolução de 10 ms; RSS de `VmRSS` em `/proc/1/status`. Amostragem ANTES / DURANTE / DEPOIS da carga. O valor inclui **todas as threads do hub**: relay TPROXY, sink de span e escrita do arquivo de spans.
- Conntrack: `/proc/net/nf_conntrack` dentro do netns do hub. Contadores nft: `nft list chain ip hub_gateway prerouting` (stateful), coluna `tproxy` = pacotes na regra de interceptação, `drops` = pacotes na regra `ct state invalid counter drop`.
- Spans: sink local no loopback do hub (`POST /trace/spans/ingest`, `x-mesh-token` em header) escreve `/tmp/hub-gateway-spans.jsonl` sob lock; a contagem é feita pelo arquivo, não por log — `docker logs` perdeu linhas sob concorrência (medido: 240 relays, 235 linhas `span ingest ok` e 239 `span ingest trace_id=` na mesma execução).
- Subnet do spec (`172.28.0.0/16`) está ocupada por `anime-sandbox-net` com containers ativos; o teste detecta a colisão e usa `172.29.0.0/16`. O VIP fica **fora** da subnet (`10.99.0.100`) para que a rota `/32` seja o discriminador real: sem ela o cliente vai ao default gateway e não chega ao hub.

## Tabela comparativa — medido no teste

| Execução | Cenário | Requests | Erros | p50 (ms) | p99 (ms) | Wall (s) | Δ CPU hub (ticks / s) | RSS antes→durante→depois (kB) | Conntrack | nft packets | Drops | Spans |
|---|---|---:|---:|---:|---:|---:|---:|---|---:|---:|---:|---:|
| A | direto | 240 | 0 | 0,492938 | 0,653857 | 0,512 | 0 / 0,00 | 23048 → 23048 → 23048 | 2 | 0 | 0 | 0 |
| A | via gateway | 240 | 0 | 1,092195 | 21,869386 | 1,049 | 747 / 7,47 | 22996 → 26772 → 65988 | 722 | 1688 | 0 | 240 |
| B | direto | 240 | 0 | 0,491298 | 0,608178 | 0,505 | 0 / 0,00 | 22992 → 22992 → 22992 | 2 | 0 | 0 | 0 |
| B | via gateway | 240 | 0 | 1,052095 | 1,460053 | 0,655 | 30 / 0,30 | 23048 → 24844 → 24820 | 722 | 1752 | 0 | 240 |

Leituras:

- Diferença direto → gateway no p50: **+0,599 ms** (A) e **+0,561 ms** (B). Valores consistentes entre execuções.
- p99: **+21,216 ms** em A contra **+0,852 ms** em B. A execução A também teve 7,47 s de CPU do hub em 1,05 s de wall e 55 threads no pico, contra 0,30 s e pico menor em B; a variação é observada, não atribuída a causa confirmada. Por isso a tabela mantém as duas execuções em vez de uma média.
- RSS do hub cresceu **+42.992 kB** em A e **+1.772 kB** em B no "depois". A diferença acompanha a variação de CPU; nenhuma das duas execuções mostrou tendência de queda no "durante".
- Conntrack sobe de 2 (baseline DNS) para 722; contador nft registra 1688–1752 pacotes (~7,0–7,3 por request) — ele conta pacotes da direção original, não conexões.
- Drops na regra `ct state invalid` = **0 nas quatro células**; a policy da cadeia é `accept`, então descartes por política são estruturalmente zero.
- Spans ingeridos = **240/240** nas células via gateway e **0** nas diretas; payload e `x-mesh-token` não aparecem em log nenhum.

## Asserções negativas medidas

`gateway/run.sh` registrou 24 PASS / 0 FAIL em cada execução, incluindo:

- **Sem rota `/32`**: cliente ao VIP expira (`URLError`), hub sem `original_dst`, nenhum span. Antes da correção do VIP (dentro da subnet), o hub respondia ARP pelo VIP e a asserção falhava com STATUS 200 — medido e corrigido.
- **Sem `NET_ADMIN`**: `nft` falha (`setup warn cmd=/usr/sbin/nft`) e a tabela `hub_gateway` não existe no netns do hub.
- **Sem regra nft** (override monta `nftables.conf` vazio, com rota presente): cliente expira, sem `original_dst`, sem span.
- Nenhum container de produção conhecido entrou/saiu do conjunto (comparação `docker ps -a` antes/depois); rede `gateway-net` removida no cleanup por `trap`.
- Regressão da Task 1 re-executada após as correções: `tests/hub_gateway.sh` → 21 PASS / 0 FAIL, EXIT=0.

## Medido no teste ≠ extrapolado para anime2

**Medido:** números acima, em Docker isolado, alvo Python HTTP, proxy Python stdlib, 240 requests curtos sequenciais, um host, subnet fallback, VIP sintético e sink local. Custo de TPROXY + relay + emissão de span nesse desenho.

**Não medido e não extrapolável:**

- **Loop/robustez em produção:** drops = 0 valem só para esta cadeia nft e este kernel; regras existentes, `rp_filter`, policy routing e conntrack do host não foram instrumentados nem tocados.
- **Hub down = conectividade down:** não foi exercitado. As rotas `/32` ficam no netns de cada alvo; se o hub cair, os destinos tornam-se inalcançáveis até recreate/rollback.
- **P2P do Transmission:** tráfego TCP/UDP de longa duração e many-peers não foi gerado; não vira span HTTP e seu custo de conntrack/CPU não está nestes números.
- **Custo real de mídia:** volume, concorrência e tamanho de payload do anime2 não foram reproduzidos; p50/p99/CPU/RSS aqui não prevêm latência de streaming nem cópia de arquivos.
- **Captura de token e spans reais:** o cliente envia `traceparent` sintético e o sink é local; integração com autenticação real, hub 8097 e store de produção não foi feita nem autorizada.
- **Escala:** 240 requests sequenciais não representam picos de conexões, retenção de conntrack em escala nem concorrência de centenas de serviços.

Nenhuma dessas pendências foi implementada, medida ou autorizada. Sem merge em develop, push, deploy, alteração em `/opt/stacks`, `anime2_media_net`, containers ativos, hub 8097, plex ou imagem `nervature:local`.
