# Spike isolado: custo de TPROXY transparente — números medidos

Data: 2026-12-09. Ambiente: kernel `7.3.5-2-cachyos-eac`, Docker 29.10.1, Compose 5.8.1, rede isolada `spike-tproxy-net` (172.30.7.0/24), três containers (`spike-client`, `spike-target`, `spike-proxy`, `NET_ADMIN` somente no proxy). Comando de medição: `N=240 bash spike/run.sh` — `RESULT PASS=15 FAIL=0`.

**Este relatório contém números medidos no spike. Não são extrapolação automática para o anime2.**

## Método

- Quatro células: **direto** (cliente → alvo em `172.30.7.3:8080`) e **tproxy** (cliente → `172.30.7.100:8080` → regra nft → proxy → alvo), cada uma com e sem span sintético local.
- 240 requests por célula (acima do mínimo de 200), payload fixo de 27 bytes, uma conexão HTTP por request, `timeout=5 s`.
- Latência por request medidas no cliente com `time.perf_counter()`; p50/p99 por nearest-rank sobre as 240 amostras.
- CPU do proxy: `utime+stime` de `/proc/<pid>/stat` (campos 14+15), `CLK_TCK=100` — resolução de 10 ms. RSS: `VmRSS` de `/proc/<pid>/status`. Amostragem ANTES / DURANTE / DEPOIS da carga, sempre no PID do proxy (PID 1).
- `conntrack -L | wc -l` dentro do netns do proxy; contadores de pacotes lidos com `nft list chain ip spike_tproxy prerouting` (stateful — `nft -s` é stateless e omite os valores).
- **Drops**: regra `ip daddr 172.30.7.100 ct state invalid counter drop` na mesma cadeia; a coluna `Drops` abaixo é o contador dessa regra, lido com `nft list chain ...` após a carga. O escopo é "pacotes inválidos para o VIP": a cadeia não tem `policy drop`, então drops por política são estruturalmente zero. Não filtrar por `dport`, `iif` ou `mark`: o pacote redirecionado pelo tproxy reaparece na prerouting com o mesmo `dport`/`iif` e seria descartado por uma regra larga (medido neste kernel).
- Span sintético: um objeto JSON por request (`trace_id`, `span_id`, `name`, `duration_ns`, `status`), serializado e escrito em `/tmp/spike_spans.jsonl` **dentro do cliente**. Nenhum envio ao hub, nenhum token, nenhum dado real.

## Tabela comparativa — medido no spike

| Cenário | Requests | Erros | p50 (ms) | p99 (ms) | Soma latências (ms) | Wall (s) | Δ CPU proxy (ticks / s) | RSS antes→durante→depois (kB) | Conntrack | nft packets | Drops | Spans JSON locais |
|---|---:|---:|---:|---:|---:|---:|---:|---|---:|---:|---:|---:|
| direto, sem span | 240 | 0 | 0,585216 | 0,853274 | 165,990 | 0,701 | 0 / 0,00 | 12948 → 12948 → 12948 | 2 | 0 | 0 | 0 |
| direto, com span | 240 | 0 | 0,563216 | 0,796785 | 156,464 | 0,549 | 0 / 0,00 | 12996 → 12996 → 12996 | 2 | 0 | 0 | 240 |
| tproxy, sem span | 240 | 0 | 0,787104 | 1,250992 | 226,010 | 0,619 | 10 / 0,10 | 12896 → 13512 → 13336 | 482 | 1765 | 0 | 0 |
| tproxy, com span | 240 | 0 | 0,809865 | 1,077872 | 226,296 | 0,614 | 10 / 0,10 | 13000 → 13464 → 13440 | 482 | 1755 | 0 | 240 |

Leituras da tabela:

- Interceptação TPROXY, **diferença medida** direto → tproxy: p50 **+0,201888 ms** sem span e **+0,246649 ms** com span; p99 **+0,397718 ms** e **+0,281087 ms**.
- O proxy consome **0,10 s de CPU** em cada célula tproxy (~0,42 ms por request), contra 0 tick observado no caminho direto (idle). A resolução de 10 ms significa que "0 tick" = menos de 10 ms, não CPU zero absoluta.
- RSS do proxy cresce **+440 kB** nos dois cenários tproxy e estabiliza no "depois"; no direto não há variação observável.
- `conntrack` sobe de 2 (baseline DNS do netns do proxy) para 482 com TPROXY — conexões interceptadas e de relay, inclusive entradas em `TIME_WAIT` ao fim da carga.
- O contador nft registra 1765/1755 **pacotes** na regra de entrada para 240 requests (~7,3 pacotes/request), não 240 eventos: ele conta pacotes da direção original, não conexões.
- **Drops medidos: 0 em todas as células.** Isso cobre descartes explícitos da regra na cadeia do spike; descartes de kernel fora dessa cadeia (por exemplo `rp_filter` em outra interface) não são instrumentados por este contador.
- Span sintético local: as diferenças dentro de cada caminho foram −0,022000 ms (p50 direto), −0,056489 ms (p99 direto), +0,022761 ms (p50 tproxy) e −0,173120 ms (p99 tproxy). Sinais mistos indicam ruído de execução; não há custo de observabilidade mensurável neste desenho e esses números não estimam um pipeline real.

## Asserções negativas medidas

`spike/run.sh` registrou 15 PASS / 0 FAIL, incluindo:

- Sem `NET_ADMIN`: `nft` falha ao aplicar a regra (`setup warn cmd=/usr/sbin/nft`) e a tabela `spike_tproxy` não existe no netns do proxy.
- Sem regra nft: cliente recebe erro de conexão no VIP, proxy não registra `original_dst`, alvo não recebe payload.
- Nenhum container de produção conhecido mudou de nome/status; a rede `spike-tproxy-net` foi removida no cleanup (`trap` + `down -v`).
- Teste funcional da Task 1 permaneceu em 15 PASS / 0 FAIL após a instrumentação de contadores e drops.

## Não é extrapolação para anime2

Os números acima valem **apenas para este spike**: carga sintética, alvo Python HTTP, proxy Python stdlib, um host e uma rede Docker isolada. Eles **não** prevêm o custo no anime2 sem integração real. Ainda exigem trabalho e medição próprios:

- **Regra no datapath**: aplicar TPROXY no caminho real de rede do anime2 (interface/ponto de interceptação, convivência com regras existentes, `rp_filter`, policy routing e conntrack em produção), com janela de rollback e medição de pacotes drop.
- **P2P do Transmission**: o tráfego real inclui conexões P2P de longa duração e many-peers, não apenas HTTP de curta duração; o custo de conntrack, TCP e CPU do proxy pode ser diferente e precisa de carga representativa.
- **Captura de token**: integração real exigiria capturar/injetar autenticação no fluxo interceptado; o spike usa payload fixo sem token e não faz misses de autenticação nem renovação.
- Também fora da medição: proxy em Go nativo em vez do Python do spike, volume/concorrência do anime2, emissão real de spans ao hub, retenção e persistência de conntrack em escala.

Nenhuma dessas pendências foi implementada, medida ou autorizada aqui. Sem merge, deploy, push e sem contato com produção.
