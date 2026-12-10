# Rollback do hub gateway — gatilhos e validação na topologia de teste

Data: 2026-12-10. Escopo: **preparação e validação de rollback apenas**. Nenhum rollout em `anime2_media_net`, nenhuma edição em `/opt/stacks`, nenhum container de produção, hub 8097 ou plex tocado; sem push, deploy ou merge.

## Resultado do teste de rollback

`bash tests/rollback_gateway.sh` executado duas vezes: `RESULT PASS=31 FAIL=0`, EXIT=0 em ambas; nenhum container de teste ou rede residual ao final.

- **ANTES:** rota `/32` para o VIP presente no netns do alvo, `hub_gateway` com regra `tproxy`, `NET_ADMIN` no hub, request ao VIP com 200, `original_dst` registrado e span local gerado.
- **DURANTE:** `gateway/rollback.sh` restaurou o backup timestampado mais recente de `docker-compose.hub.yml` e `.env`, sanitizou `NET_ADMIN` e o sidecar `route-init`, removeu a tabela nft, recriou `hub`, `alvo` e `cliente` com `--force-recreate --remove-orphans` e validou health e conectividade direta.
- **DEPOIS:** hub sem `NET_ADMIN`, tabela `hub_gateway` ausente, rota `/32` ausente no alvo, sidecar órfão removido, request direto ao alvo com 200 e SHA idêntico, nenhum `original_dst` novo, nenhum span novo, token e payload ausentes em log, conjunto de containers de produção inalterado.

O recreate é o mecanismo que remove as rotas `/32`: elas vivem no netns de cada alvo. O script ainda tenta `ip route del` e `nft delete table` explicitamente, tolerando imagem sem `ip`/`nft`.

## Gatilhos de rollback (propostos a partir de medição local)

| Gatilho | Condição de disparo | Baseline medido no teste | Ação |
|---|---|---|---|
| Health != `healthy` | `GET /health` em qualquer alvo retorna status diferente de 200 ou corpo não saudável | Health validado no teste por `GET /echo` → 200 (`/health` não existe na topologia sintética) | rollback manual pelo operador ou `gateway/rollback.sh` |
| Conectividade hub → alvo | falha de conexão/timeouts do hub para `<ip-do-alvo>:<porta>` (no rollout real: nginx, tracker, translator) | ANTES do rollback: hub→alvo via TPROXY respondeu 200; sem regra nft o cliente expirou (medido na Task 2) | rollback imediato |
| Erro em `/health` | exceção, 5xx ou ausência de resposta em `/health` | Nenhum erro observado na topologia de teste; asserção negativa cobre falha de rota/nft | rollback imediato |
| Latência p99 acima do limite medido | p99 > 5 ms sustentado por 50 requests consecutivos | p99 válido: 1,460 ms (B) e 1,397 ms (C); p50 estável: +0,56–0,60 ms sobre o direto. A anomalia A teve p99 21,87 ms e **foi invalidada** | rollback manual ou por script |

O limite de 5 ms é uma proposta derivada do teste (≈3,5× o p99 válido medido), **não** um SLO de produção nem um limite validado em anime2. Deve ser recalibrado com carga real antes de qualquer rollout.

## Risco explícito

**A causa da anomalia A permanece sem diagnóstico.** Task 2 registrou 747 ticks de CPU em 1,05 s e +43 MB RSS em uma execução; as hipóteses — thread-leak no proxy ou contaminação de medição por carga externa — não foram confirmadas. A execução A foi marcada como inválida para CPU/RSS/p99, e o único resultado estável publicado é o delta de p50. Este rollback foi testado com a topologia sintética; não cobre o defeito possível descrito acima, nem P2P do Transmission, mídia real, token real ou escala da anime2.

Nenhuma dessas pendências foi implementada, medida ou autorizada. Rollout em anime2 depende de autorização explícita do operador e de rollback testado — este documento registra apenas a preparação e a validação em ambiente isolado.
