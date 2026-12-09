# Rollout OTel no anime2 — manifesto integrado (A+C)

## Estado

Preparação feita em três frentes e integrada aqui. **Nada foi aplicado em produção:**
`/opt/stacks` intacto, nenhuma imagem buildada/pushada, nenhum container recriado, nenhum deploy.

## Por que não há um override `.yml` único aplicável

O Compose **substitui** `command` por inteiro. As frentes hub e executor cada uma trocou a lista por uma versão curta — o fragmento hub tem **6 flags / 11 tokens** e o do executor **4 flags / 8 tokens** —, o que **perderia** as demais flags reais do service `hub` do anime2 (`--config`, `--config-prune`, `--stream-journal-path`, mesh/rollout, `--executor-env` existentes, etc.). Aplicar os dois overrides em sequência também faria o último `command` vencer, descartando o outro.

Portanto os arquivos `docker/anime2-hub-otel-override.yml` e `docker/anime2-executor-otel-override.yml` são **fragmentos de referência**, não receitas de aplicação. Use a lista abaixo para editar o `command` real em `/opt/stacks/anime2/docker-compose.hub.yml`, preservando todas as flags existentes.

## Alterações exatas no `command` real do `hub` (anime2)

1. Trocar o default de `--executor-image` no compose real — hoje
   `${HUB_EXECUTOR_IMAGE:-hub-executor:local}` em
   `/opt/stacks/anime2/docker-compose.hub.yml:21` — por `hub-executor:local-otel`
   (ou definir `HUB_EXECUTOR_IMAGE` no ambiente do stack).
2. Acrescentar ao final do `command`, sem remover nada:
   - `--otel-enabled`
   - `--otel-endpoint ${OTEL_EXPORTER_OTLP_ENDPOINT}`
   - `--otel-sample 0.01` (ajustar conforme medição de custo)
   - `--executor-env OTEL_EXPORTER_OTLP_ENDPOINT` (somente o **nome**; o hub lê o valor do
     próprio ambiente via `std::env::var(name)`). No contrato genérico `docker run -e`,
     `NOME` e `NOME=valor` são formas equivalentes de passar a variável — o valor precisa
     ser alcançável pelo container do executor (não `127.0.0.1` interno). Neste hub,
     porém, a implementação atual só aceita o nome: `src/main.rs:106` declara
     `value_name = "NAME"` e `src/destinations/command.rs:180` faz `std::env::var(name)`
     sobre a string inteira; `NOME=valor` não é repassado e vira aviso de ausência.
3. Garantir que `OTEL_EXPORTER_OTLP_ENDPOINT` esteja no `environment` do service com o endereço **alcançável pelos containers** (não `127.0.0.1`, que aponta para o próprio container).
4. Manter `--executor-env` já existentes (SONARR_URL, JELLYFIN_URL, PLEX_URL, TRANSMISSION_*, HUB_URL, ANIME_*, DEPLOY_*, PIPELINE_IMAGE, etc.) — o item 2 adiciona um, não substitui a lista.

## Cadeia resultante depois do rollout

- Hub: spans `nervature.get_trace`, `nervature.ingest_event`, `nervature.proxy.client`, `nervature.executor.run`.
- Proxy: `traceparent` W3C com `trace_flags` reais.
- Executor: variável `TRACEPARENT` injetada pelo hub + `OTEL_EXPORTER_OTLP_ENDPOINT` via `--executor-env`; imagem `hub-executor:local-otel` cria `nervature.executor.task`.

## Pendências antes de aplicar

- **Backend B não escolhido:** sem Tempo/Jaeger/Collector persistente os spans não têm destino durável.
- Definir retenção/cardinalidade e validar custo com sampler real (o spike mediu com `1.0`; o padrão é `0.01`).
- Autorização explícita para buildar/pushar `hub-executor:local-otel` e alterar `/opt/stacks/anime2`.

## Verificação feita nesta integração

- PyYAML validou os composes de referência e o manifesto.
- Frentes: hub `e0e6692` (101 inserções, 6 flags preservadas/adicionadas), executor `a84e7f2` (113 inserções, tag antiga ausente, `--executor-env` presente).
- Review separado (id=9) encontrou 1 medium e 3 lows; todos corrigidos: protocolo gRPC em `docs/anime2-otel-hub.md` (`4318` é HTTP), contagem real de flags/tokens, default de `HUB_EXECUTOR_IMAGE` e forma de `--executor-env`.
- Formas `NOME` e `NOME=valor` registradas como equivalentes no contrato `docker run -e`;
  no hub atual somente `NOME` é repassado (`src/destinations/command.rs:180`), pelo que os
  artefatos seguem nome-only e a divergência está documentada acima.
- `git status` limpo nas três lanes antes do merge; nenhum path banido tocado; sem push e sem aplicação em produção.
