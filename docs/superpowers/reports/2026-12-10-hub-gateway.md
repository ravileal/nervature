# Hub como gateway: custo medido em topologia isolada

Data: 2026-12-10. Ambiente: Docker 29.10.1, Compose 5.8.1, kernel com `nft_tproxy`/`nf_conntrack`, rede isolada `gateway-net`, projeto `gateway-hub-test`. Comando: `N=240 bash gateway/run.sh` — execuções A e B com 24 PASS / 0 FAIL; execução C, após instrumentação de threads e asserções de log, com 28 PASS / 0 FAIL (EXIT=0 em todas). JSONL preservados: A em `/tmp/opencode/gateway-measure/results-run4.jsonl` e C em `results-runfix.jsonl`.

**A execução A é inválida para CPU, RSS e p99. O único resultado estável entre execuções é o delta de p50: +0,56–0,60 ms. Todos os números válidos abaixo são medidos na topologia de teste e não são extrapolação para `anime2_media_net`.**

## Método

- Células: **direto** (cliente em `network_mode: service:alvo` → `172.29.0.4:8080`) e **via gateway** (rota `/32` do VIP `10.99.0.100` via hub `172.29.0.2` → TPROXY → proxy → alvo). 240 requests por célula, uma conexão HTTP por request, payload fixo, `timeout=5 s`.
- **Ressalva de desenho:** as duas células mudam **dois** fatores ao mesmo tempo — presença da rota `/32`/TPROXY **e** o IP de destino (`ALVO_IP` vs VIP fora da subnet). O desenho não isola o custo da rota sozinha; o delta medido é do caminho completo direto → gateway. Isolar exigiria o mesmo IP de destino com e sem rota, o que o ARP do hub tornaria inválido neste kernel (medido na correção do VIP).
- Latência medida no cliente com `time.perf_counter()`; p50/p99 por nearest-rank sobre 240 amostras.
- CPU do hub: `utime+stime` de `/proc/1/stat` (PID do `hub-proxy.py`), `CLK_TCK=100`, resolução de 10 ms; RSS de `VmRSS` em `/proc/1/status`. Amostragem ANTES / DURANTE / DEPOIS da carga. O valor inclui **todas as threads do hub**: relay TPROXY, sink de span e escrita do arquivo de spans.
- Contagem de threads: `Threads:` de `/proc/1/status` amostrada nos mesmos três pontos **a partir da execução C**; A e B não instrumentaram threads.
- Conntrack: `/proc/net/nf_conntrack` dentro do netns do hub. Contadores nft: `nft list chain ip hub_gateway prerouting` (stateful), coluna `tproxy` = pacotes na regra de interceptação, `drops` = pacotes na regra `ct state invalid counter drop`.
- Spans: sink local no loopback do hub (`POST /trace/spans/ingest`, `x-mesh-token` em header) escreve `/tmp/hub-gateway-spans.jsonl` sob lock; a contagem é feita pelo arquivo, não por log. A perda de linhas de `docker logs` sob concorrência foi observada em depuração, **fora do harness**.
- Log: a partir da execução C, `run.sh` assere ausência do payload e de `x-mesh-token` em log do hub nas duas células. A e B não tinham essa asserção.
- Subnet do spec (`172.28.0.0/16`) está ocupada por `anime-sandbox-net` com containers ativos; o teste detecta a colisão e usa `172.29.0.0/16`. O VIP fica **fora** da subnet (`10.99.0.100`) para que a rota `/32` seja o discriminador real: sem ela o cliente vai ao default gateway e não chega ao hub.

## Execução A descartada para CPU/RSS/p99

A célula via gateway da execução A registrou 747 ticks (7,47 s de CPU) em 1,05 s de wall (~712% CPU) e RSS de 22996 → 26772 → 65988 kB, com p99 de 21,87 ms. Isso só seria plausível com ~7 cores girando ao mesmo tempo. **Hipótese não confirmada e não instrumentada em A:** thread-leak no proxy (threads de relay não encerrando) **ou** contaminação da medição por carga externa no host. A alegação anterior de "55 threads no pico" vinha de amostragem ad hoc fora do harness e foi removida. Na execução C, com `Threads:` instrumentado, a sequência foi 2 → 3 → 2: não há evidência de vazamento em C, mas a causa de A permanece sem diagnóstico. Por isso A não entra como custo de CPU/RSS/p99; o p50 de A (estável) é mantido.

Na reexecução final da wave de minors (base `15e23dd`), o mesmo padrão reapareceu em duas execuções: ~735–779 ticks de CPU, p99 de 27,0–27,7 ms, RSS final de 64,7–66,5 MB e 18–19 threads no ponto "durante". Isso **reforça** a invalidação já aprovada: nenhum desses números é publicado como custo do gateway e a causa continua sem diagnóstico. O p50 permaneceu estável (1,10–1,13 ms no gateway).

## Tabela comparativa

| Execução | Cenário | Uso | Requests | Erros | p50 (ms) | p99 (ms) | Wall (s) | Δ CPU hub (ticks / s) | RSS antes→durante→depois (kB) | Threads antes→durante→depois | Conntrack | nft packets | Drops | Spans |
|---|---|---|---:|---:|---:|---:|---:|---:|---|---:|---:|---:|---:|---:|
| A | direto | p50 válido | 240 | 0 | 0,492938 | 0,653857 | 0,512 | 0 / 0,00 | 23048 → 23048 → 23048 | não instrumentado | 2 | 0 | 0 | 0 |
| A | via gateway | **CPU/RSS/p99 inválidos** | 240 | 0 | 1,092195 | **descartada** | 1,049 | **descartado** | **descartada** | não instrumentado | 722 | 1688 | 0 | 240 |
| B | direto | válido | 240 | 0 | 0,491298 | 0,608178 | 0,505 | 0 / 0,00 | 22992 → 22992 → 22992 | não instrumentado | 2 | 0 | 0 | 0 |
| B | via gateway | válido* | 240 | 0 | 1,052095 | 1,460053 | 0,655 | 30 / 0,30 | 23048 → 24844 → 24820 | não instrumentado | 722 | 1752 | 0 | 240 |
| C | direto | válido | 240 | 0 | 0,471018 | 0,602687 | 0,516 | 0 / 0,00 | 23048 → 23048 → 23048 | 2 → 2 → 2 | 2 | 0 | 0 | 0 |
| C | via gateway | válido* | 240 | 0 | 1,034015 | 1,397314 | 0,655 | 29 / 0,29 | 22988 → 24828 → 24804 | 2 → 3 → 2 | 722 | 1772 | 0 | 240 |

\* B e C não apresentaram a anomalia de A, mas a causa de A não foi diagnosticada: seus p99/CPU/RSS são observações repetidas, não um custo confirmado para produção.

Leituras:

- **Resultado estável:** diferença direto → gateway no p50 de **+0,599 ms** (A), **+0,561 ms** (B) e **+0,563 ms** (C) — faixa **+0,56–0,60 ms**. É a única métrica publicada como custo consistente do gateway.
- p99 válido: +0,852 ms (B) e +0,795 ms (C). A é descartada; não há causa confirmada para o p99 extremo de A.
- CPU do hub: 0,30 s (B) e 0,29 s (C) em 240 requests; A descartada. RSS: +1.772 kB (B) e +1.816 kB (C) no "depois"; A descartada.
- Threads em C: 2 → 3 → 2; em A não foram instrumentadas. Nenhuma conclusão sobre vazamento de threads é tirada daí.
- Conntrack sobe de 2 (baseline DNS) para 722; contador nft registra 1688–1772 pacotes (~7,0–7,4 por request) — ele conta pacotes da direção original, não conexões.
- Drops na regra `ct state invalid` = 0 em todas as células; a policy da cadeia é `accept`, então descartes por política são estruturalmente zero.
- Spans ingeridos = 240/240 nas células via gateway e 0 nas diretas. Na execução C, payload e `x-mesh-token` foram asseridos ausentes em log (PASS); A e B não fizeram essa asserção.

## Asserções negativas medidas

Execução C: 28 PASS / 0 FAIL, incluindo além do conjunto anterior:

- **Sem rota `/32`**: cliente ao VIP expira (`URLError`), hub sem `original_dst`, nenhum span.
- **Sem `NET_ADMIN`**: `nft` falha (`setup warn cmd=/usr/sbin/nft`) e a tabela `hub_gateway` não existe no netns do hub.
- **Sem regra nft** (override com `nftables.conf` vazio, rota presente): cliente expira, sem `original_dst`, sem span.
- **Log**: payload e `x-mesh-token` ausentes em log do hub nas duas células (medido em C).
- Nenhum container de produção conhecido entrou/saiu do conjunto (`docker ps -a` antes/depois); rede `gateway-net` removida no cleanup por `trap`.
- Regressão da Task 1 re-executada: `tests/hub_gateway.sh` → 21 PASS / 0 FAIL, EXIT=0.

## Medido no teste ≠ extrapolado para anime2

**Medido:** números válidos acima, em Docker isolado, alvo Python HTTP, proxy Python stdlib, 240 requests curtos sequenciais, um host, subnet fallback, VIP sintético e sink local. Custo de TPROXY + relay + emissão de span nesse desenho, com a ressalva explícita sobre a execução A.

**Não medido e não extrapolável:**

- **Anomalia da execução A:** thread-leak no proxy e contaminação por carga externa são hipóteses, não causas diagnosticadas; a variação de CPU/RSS/p99 não é explicada.
- **Loop/robustez em produção:** drops = 0 valem só para esta cadeia nft e este kernel; regras existentes, `rp_filter`, policy routing e conntrack do host não foram instrumentados nem tocados.
- **Hub down = conectividade down:** não foi exercitado. As rotas `/32` ficam no netns de cada alvo; se o hub cair, os destinos tornam-se inalcançáveis até recreate/rollback.
- **P2P do Transmission:** tráfego TCP/UDP de longa duração e many-peers não foi gerado; não vira span HTTP e seu custo de conntrack/CPU não está nestes números.
- **Custo real de mídia:** volume, concorrência e tamanho de payload do anime2 não foram reproduzidos; p50/p99/CPU/RSS aqui não prevêm latência de streaming nem cópia de arquivos.
- **Captura de token e spans reais:** o cliente envia `traceparent` sintético e o sink é local; integração com autenticação real, hub 8097 e store de produção não foi feita nem autorizada.
- **Escala:** 240 requests sequenciais não representam picos de conexões, retenção de conntrack em escala nem concorrência de centenas de serviços.

Nenhuma dessas pendências foi implementada, medida ou autorizada. Sem merge em develop, push, deploy, alteração em `/opt/stacks`, `anime2_media_net`, containers ativos, hub 8097, plex ou imagem `nervature:local`.
