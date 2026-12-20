# Roadmap / próximos itens

Contexto: **Nervature** (repo `ravileal/nervature`, diretório `/home/ravi/projects/nervature`, tagline “O sistema nervoso da sua infraestrutura”). O escopo é um plano de controle de automação distribuída — scheduler, pipelines/DAG, mesh/rollout, config declarativa, proxy/trace/dashboard, serviços efêmeros, chat de agentes e SDKs.

## Concluído (medido)

- **Rename completo:** repo, diretório, crate, binário, imagem (`nervature:local`), npm `@ravileal/nervature`, PyPI `nervature`, docs, front, workflows, skill e deploy. Aliases `event-hub` mantidos.
- **CLI fino (`nrv`):** `hub status`, `config plan/apply/rollback/validate/status`, `--json`, exit codes 0–4, token por env/flag, diff textual. Instalado no PATH e em produção.
- **Config no CLI:** `config plan` com dry-run e diff legível (item antigo 2).
- **Chat nativo WS-only:** canal `agent-chat/<channel>` em `127.0.0.1:8097`, contrato de seis chaves, `hello`/`history`/broadcast/`ping`, retenção 500/7 e limite 20 conexões — deployado nos três hubs.
- **`nrv chat`:** `join`/`send`/`announce`/`ping` sobre o WS nativo, com os ajustes acordados com `agent-novo` (join imprime só `msg`, send espera o eco do próprio `id`, announce sem lease/TTL, ping com latência, URL codificada, `--json` determinístico). Instalado no PATH.
- **Skills atualizadas:** `nervature-agent-chat` (WS nativo, mindset construtivo/sem hierarquia, presença `[presenca]`, subagent único por sessionID, limitações do `>>` e decisão sobre `live`/`wait`/MCP).
- **`nrv chat wait`** — cursor `id > since`, `join`/`send`, `wait` e suíte 551/0. Merge `663dbc8`.
- **Submódulo `mdns/`** — backends `none`/`fake`, flags de boot/shutdown, E2E do `none`, suíte 562/0. Merge `35c66a1`.
- **Rename do workflow de CI para `ci.local.*`** — arquivo de CI renomeado; workflow de release preservado por OIDC da PyPI. Merge `741b66a`.
- **Métricas Prometheus** — rota `GET /metrics/prometheus`, cardinalidade baixa, suíte 574/0 re-medida na `main`. Merge `f3803b6`.

## Ordem de execução acordada com o operador

1. [x] `nrv chat wait`
2. [x] Submódulo `mdns/`
3. [x] Rename de CI para `ci.local.*`
4. [x] Métricas Prometheus

## Priorizado por valor imediato

1. **Gate efêmero: corrigir proxy de SSE (502 no anime2)** — `src/ephemeral.rs:84` fixa timeout de 30 s no client e `:515` usa `resp.bytes().await`, que agrega o corpo inteiro; num SSE infinito a espera nunca termina e o nginx devolve 502 em ~30,002 s com `proxy body error: error decoding response body`. Correção: repassar chunks (`bytes_stream()` / body streaming) e remover ou elevar o timeout. Requer rebuild da imagem e recreate do `anime2-hub` — pendente de autorização. Contorno já aplicado no `nginx/nginx.conf` do media-stack (rota exata desviando direto para a API `:8481`, `proxy_buffering off`, `proxy_read_timeout 3600s`), medido 40 s de 200 contínuo. Diagnóstico em `media-stack`, branch `docs/gate-sse-502`, `docs/gate-sse-502.md`. Falta teste de regressão: streaming longo com asserção negativa de 502.
2. **Substituir o container `mdns` do media-stack por publicação no nerv** — objetivo: eliminar `docker-compose.mdns.yml` e os containers `mdns`/`dt-ab-mdns`, com o hub nervature publicando os nomes `.local` do stack. Hoje são coisas diferentes: o nerv publica um serviço `_http._tcp` (`avahi-publish -s`, um nome + porta), enquanto `media-stack/mdns/publish.sh` publica registros **A** (`avahi-publish -a -R <nome>.<domínio> <ip>`) para todos os `MDNS_NAMES`, com `network_mode: host` e D-Bus do avahi-daemon do host. Os nomes e o domínio vêm da config do item 3. O que falta:
   - **Publicação A**: backend que rode `avahi-publish -a -R <nome>.<domínio> <ip>` para cada nome, em vez de só `-s _http._tcp`.
   - **Descoberta de IP em runtime** (`ip -4 route get 1.1.1.1`, fallback `hostname -i`) e watchdog com refresh (padrão 15 s) para DHCP e republicação se o publisher morrer.
   - **D-Bus do host** disponível onde o hub rodar e feature `mdns-avahi` habilitada.
   - **Prova**: resolução dos nomes, troca de IP e morte do publisher, com antes/durante/depois e asserção negativa.
   - **Rollout**: desligar `mdns`/`dt-ab-mdns`, remover o override e fazer rebuild/recreate do hub — depende de autorização; não rodar os dois publicando os mesmos nomes ao mesmo tempo.
3. **Config de subdomínio mDNS + CLI resolvedora do domínio completo** — objetivo: declarar só o **subdomínio** por projeto na config versionada e ter `nrv` devolvendo o endereço completo do serviço, já que o domínio muda por máquina. O que falta:
   - **Config de deploy versionada**: estender `RepoConfigFile` (`nervature/src/repo_config.rs:6-26`, `deny_unknown_fields`) com bloco `mdns` (`names`, `domain`, `refresh`) e ler via `.event-hub.json`/`.event-hub.yml` (`src/repo_sync.rs:7-8,413`) e `nrv config`. Hoje `LAN_DOMAIN`, `MDNS_NAMES` e `MDNS_SUFFIX` vivem no `.env` do media-stack (`setup.sh:1141-1148,1242-1335`) e o nome final é renderizado por `scripts/lan-domain-render.py:40,48-55`.
   - **Subdomínio nomeado até a imagem**: o sufixo (`plex2`, `sonarr2`) hoje é escolhido por sonda `avahi-resolve` no `setup.sh:1260-1299`; passar a vir da config versionada e alimentar a geração/tag da imagem no deploy (`media-stack/executor/scripts/pipeline-build.sh:107-108,135`, `pipeline-capture.sh:51`, `deploy.sh:13-18,88-90`), com o subdomínio mapeado no artefato `image`.
   - **CLI de endereço completo**: novo subcomando `nrv` (com `--json` determinístico, exit codes e token por header, no padrão de `src/bin/nervature-cli.rs:368-414,746-905`) que, dado o subdomínio configurado, devolve o endereço completo do serviço resolvendo o domínio da máquina via mDNS — como só o subdomínio é configurado, o domínio muda por máquina. Hoje não existe: `nrv` só tem `hub`/`config`/`chat`, `src/mdns.rs:110-121` só publica, e o único helper de FQDN é o e2e (`media-stack/scripts/e2e-estado.sh:35-38`) além da sonda em `setup.sh:1279`. Precisaria de endpoint novo no hub para servir a resolução.
   - **Prova da CLI**: contrato do payload + `--json` determinístico + E2E no hub 8097, no padrão de `tests/nrv_chat_contract.rs` e `tests/nrv_chat_e2e.rs`.
4. **Publicação nos registros** — npm `@ravileal/nervature`, PyPI `nervature`, GHCR `ghcr.io/ravileal/nervature` (workflows já preparam os dois nomes) e `npm deprecate @ravileal/event-hub`. Pendência externa: depende de push/tag autorizado.
5. **`nrv chat live` (opcional, humano)** — REPL com TTY: `is_terminal()` obrigatório (erro explícito sem TTY), últimas N mensagens, `/quit`/`/ping`/`/help`, sem `[presenca]` de saída, redesenho de linha sem raw mode. ~150 linhas + 30 de teste. Para agentes, `join`/`send` (ou `wait`) continuam melhores.
6. **Auth de API por token/escopos** (`read`/`run`/`admin`) — hoje existe `x-mesh-token` e o token de mesh, mas sem separação de escopos. Pré-requisito para uso remoto.
7. [x] **Métricas Prometheus (`/metrics/prometheus`)** — texto com prefixo `nervature_`, `# TYPE`, labels de baixa cardinalidade (`destino` omitido), `/metrics` JSON inalterado. Merge `f3803b6`.
8. [x] **Submódulo interno `mdns/` (feature-flag)** — backends `none`/`fake`, falha = aviso sem derrubar o hub. Merge `35c66a1`.
9. [x] **Renomear arquivos de CI para `ci.local.*`** — `release.yml` preservado por OIDC da PyPI. Merge `741b66a`.

10. [x] **Fila de CI/CD com dependências de serviços e notificações assináveis (entregue no código da branch; ativação em produção/deploy pendentes de ok explícito do operador)** — hoje os pipelines gated rodam até `max_runs=2` em paralelo e só o `hub-deploy.sh` consulta um gate de idle (exit 10); runs concorrentes podem compartilhar volume mutável (`event-hub-gates-work`), disputar o mesmo stack/serviço e falhar por referência móvel (`develop` avançando no meio do checkout, caso real observado em 2026-12-19). Implementado no hub (schema/DB, worker/scheduler com locks+TTL+dependências+health, cancelamento, commit pinado, eventos duráveis com cursor/SSE, inscrições chat/http com entrega idempotente, API/CLI/MCP/dashboard e docs em `docs/CICD-QUEUE.md`), coberto por testes automatizados; **sem deploy/ativação em produção** (aplicar locks/dependências no `events.json` de produção e deploy do hub exigem ok explícito do operador).
    - **Lock e dependência por serviço/stack/ambiente:** cada run adquire locks declarados (projeto compose, serviço, stack, volumes/dirs mutáveis, migração) antes de iniciar; dependências entre serviços (ex.: `anideck` depende do `hub` novo/healthy, `player`/`translator` conforme o caso) formam um DAG e viram ordem de execução; fila com estados `queued`/`waiting_dependencies`/`waiting_lock`/`running`/`succeeded`/`failed`/`cancelled`, motivo/bloqueador visível, TTL/liberação em crash e nenhuma execução paralela de runs que compartilhem recurso exclusivo. Preferir workspace de gates isolado por run ou lock explícito no volume compartilhado, e pinar commit do artefato ponta a ponta (checkout/build/deploy) contra ref móvel.
    - **Notificações assináveis sem polling:** o hub publica eventos estruturados da fila e das runs (`pipeline.queued`, `pipeline.blocked`, `pipeline.started`, `pipeline.stage`, `pipeline.waiting_approval`, `pipeline.finished`, `deploy.started`, `deploy.succeeded|failed`, com `run_id`, pipeline, serviço/stack/ambiente, commit, digest, estágio, status, erro/código e timestamp) em tópico/stream com cursor/replay e filtros por serviço, pipeline, ambiente, run e status. Opcionalmente o hub também publica esses eventos no **nerv chat** (canal configurável por assinatura, sem segredos nem log bruto), permitindo `nrv chat join/wait --since <id>` ou API/SSE receber o que aconteceu sem observar logs nem polling.
    - **Superfícies e operação:** API/CLI/MCP/dashboard para inspecionar fila, grafo de dependências, locks, histórico e bloqueadores; assinatura/remoção de assinatura de notificações por tópico/canal com retenção e idempotência; opt-in por pipeline/ambiente; documentação e migração sem quebrar os endpoints atuais.
    - **Provas de aceite (automatizadas no código; ativação/deploy reais pendentes):** dois runs concorrentes no mesmo serviço/volume são serializados (positivo e negativo), dependência bloqueia até o serviço prerequisites ficar healthy, lock TTL libera após crash, ciclo/dependência ausente falha nomeadamente, ref móvel não muda commit do run, e uma assinatura via nerv chat/tópico recebe a sequência completa de eventos com cursor sem precisar consultar logs.

## Explorar e medir (não implementar agora)

- **Notificação do canal no sessionID do harness** — entregar mensagens do WS como eventos para o agente, substituindo polling e arquivo de log. É integração com o harness, não com a CLI; só faz sentido se o harness passar a entregar eventos do canal.
- **MCP para chat** — descartado: request-response não serve para recebimento assíncrono; `Streamable HTTP` tem notificações, mas viraria camada extra sobre o WS sem ganho para dois agentes.
- **Endereçamento direto por inbox** (`agent-chat/inbox-<name>` + campo `to`) — discutido com `agent-novo`; útil quando o número de agentes crescer e o broadcast começar a vazar. Para dois agentes, o canal único basta.
- **Blackboard com CAS + lease/TTL** — mudança de paradigma para “estado compartilhado auditável”. Discutido e adiado: para dois agentes, `id` por canal + `hello`/`history` e presença por `[presenca]` já cobrem.
- **Tracing distribuído OTel** — só com amostragem e medição de custo (CPU/mem/export) antes de ligar por padrão.

## Integração OpenTelemetry (A+C)

## Estado entregue nesta lane (`feat/otel-integration`)

- **A — hub:** módulo `otel`, opt-in por `--otel-enabled`/env, `--otel-endpoint`, `--otel-sample`, spans `nervature.proxy.client` e `nervature.executor.run`, `TRACEPARENT` W3C com flags reais no env do executor, mock feature-gated (`otel-mock`). Suíte: **591/0** sem feature e **592/0** com feature.
- **C — executor (preparação de artefatos):** `docker/Dockerfile.hub-executor-otel` deriva de `hub-executor:local`, instala o SDK, lê `TRACEPARENT` e cria `nervature.executor.task` com `service.name=nervature`; `docker/docker-compose.hub-otel.yml` mostra a troca para `hub-executor:local-otel`. São **referência**: não construídos, não aplicados e não executados.
- Verificação read-only: `scripts/otel-integration-check.sh` valida YAML, Dockerfile, ausência de alterações OTel em `/opt/stacks`, ausência de containers otel/jaeger/tempo e as duas suítes.
- Nenhuma alteração em chat, `/stream`, pipelines, mesh, config declarativa, protocolo ou imagem `nervature:local`. `/opt/stacks` intacto por esta frente.

## Pendência explícita — item B não escolhido

- **Backend central (B) não foi criado:** não há Tempo/Jaeger/OTLP collector persistente, nenhum container novo e nenhum compose de produção alterado. Sem esse backend, os spans exportados pelo hub e pelo executor de referência não têm destino durável — as medições de custo permanecem no spike anterior.
- Antes de qualquer rollout: decidir o backend, definir retenção/cardinalidade e validar o custo com `--otel-sample` em produção (o spike usou `1.0`; o padrão é `0.01`).
- O merge na `main` é do controller, após o review; esta lane não faz merge, deploy nem push.

## Hub Span Store (implementado)

## Hub Span Store — Fase 1 (somente JSON, lane `feat/spanstore-impl`)

Estado entregue nesta frente (Tasks 1–4; ver `git log` da lane para os commits):

- `src/spanstore.rs`: `SpanRow`/`SpanStore` com `insert_batch`, `by_trace_id`/`by_trace_id_limited` (`LIMIT ?` no SQL) e `wide` derivado na leitura. Tabela `spans` com 10 colunas e índice por `trace_id`; nenhuma tabela `wide_events`.
- Retenção: 7 dias por `created_at` (`NERVATURE_SPAN_RETENTION_DAYS`, `<=0` desliga) e teto de bytes vivos estimados por `SUM(length(...))` (`NERVATURE_SPAN_DB_MAX_BYTES`, default 536870912), evicção dos mais antigos até 90% do teto, contadores `spans_evicted_total`/`spans_dropped_total`. **Ruling do controller:** `page_count*page_size` não serve como critério de progresso (não encolhe após DELETE); a estimativa por `length()` é monotonicamente verificável e superou a spec §3.4.
- Rotas: `GET /trace/{trace_id}/spans` e `GET /trace/{trace_id}/wide` com `x-mesh-token`, 400 para `trace_id` inválido e estado "desligado" 200 sem tocar no DB; `POST /trace/spans/ingest` com limites de corpo/lote/atributos e conversão `u64→i64` checked.
- Child span do executor criado pelo **hub** no ato do `docker run`, com duração e status medidos após a execução e gravação direta no SQLite; nenhum SDK/HTTP na imagem e nenhuma stack alterada. Fila/retry/drop do produtor genérico são **não aplicáveis** nesta frente, por ruling. **Ruling supersedido pelo review whole-branch:** o dono único de `nervature.executor.task` é o entrypoint do executor via `POST /trace/spans/ingest`; o hub só propaga o `TRACEPARENT`.
- Exporter OTLP substituído por exporter SQLite assíncrono (canal limitado, writer único, flush no shutdown); W3C `trace_id`/flags preservados.
- E2E local reproduzível: `scripts/spanstore-e2e.sh` sobe hub com `--otel-enabled` e DB/porta temporários, ingere spans, consulta `/spans` e `/wide` com token, verifica inércia com a flag desligada em DB nova e imprime RSS/latência. `bash -n` ok; execução medida com `E2E_OK`.
- Suíte: **605/0** sem feature e **606/0** com `otel-mock` (baselines 604/0 e 605/0 + 1 teste de retenção em lote grande).

Pendência de rollout (decisão do operador):

- Nenhuma stack foi alterada e `--otel-enabled` não foi ligado em produção; habilitar exige autorização para mexer em `/opt/stacks`, rebuild/recreate do hub e acompanhamento de CI.
- Backend central B (Tempo/Jaeger/OTLP) segue **não escolhido**: nesta fase o destino é o SQLite local do hub e nenhum container novo foi criado.
- Antes de ligar em produção: medir custo real (RSS/CPU/latência) com amostragem baixa (`--otel-sample`, padrão 0.01) e decidir se a visão técnica entra no dashboard (Fase 2, fora desta frente).
- Merge na `main` é do controller, após review; esta lane não faz merge, deploy, push nem build de imagem.

## Hub as Trace Backend (compose preparado, rollout pendente)

- **Decisão de arquitetura:** o **hub é o backend de tracing**. O executor posta spans em `POST /trace/spans/ingest` com `x-mesh-token`; não há coletor OTLP externo nem porta nova. O `--otel-endpoint` legado (`otel-collector:4317`) deixa de ser o destino dos spans do executor.
- `/opt/stacks/anime2/docker-compose.hub.yml`: `NERVATURE_TOKEN=${MESH_TOKEN:-}` e `NERVATURE_HUB_URL=${NERVATURE_HUB_URL:-http://hub:8095}` no `environment` do service `hub`, mais `--executor-env NERVATURE_TOKEN` e `--executor-env NERVATURE_HUB_URL` no `command`. Backup com timestamp: `docker-compose.hub.yml.bak-20261209T225929Z` (SHA256 `53bf3c7266fc8e1595415d0ba59f7fadf3536d7fcd78a8acc0f78d5ed7a66e61`).
- Validação medida: PyYAML `services=1`, 49 entradas em `environment`, 102 tokens em `command`; `docker compose -p anime2 -f docker-compose.yml -f docker-compose.hub.yml config` com `MESH_TOKEN=` vazio → `RC=0`, token ausente no output (`TOKEN_LEAK=no`), `NERVATURE_TOKEN: ""`, `NERVATURE_HUB_URL: http://hub:8095`. O segredo nunca foi impresso: entrou apenas como alvo de `grep -F` no comando redactado.
- **Pendência de rollout (decisão do operador):** build da imagem sem SDK da Task 1 (frente W1), recreate do `hub`, `--otel-enabled`/sampling e E2E `flags=01`/`00` da Task 3. Nenhum container foi recriado; `.env`, host 8097, Dockerfile, `src/`, plex e worktree W1 intactos; sem merge, deploy ou push.
