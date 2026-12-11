# Hub as Trace Backend Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development. Steps use checkbox (`- [ ]`) syntax.

**Goal:** fazer o executor postar spans no hub via `POST /trace/spans/ingest`, removendo o SDK OTLP da imagem e sem backend externo.

**Architecture:** `docker/Dockerfile.hub-executor-otel` perde os pacotes OTel e passa a ter um entrypoint Python com `urllib.request` que lê `TRACEPARENT`, mede `/runner.py` e posta um lote no hub com `x-mesh-token`. O entrypoint é o dono único de `nervature.executor.task`: o hub só propaga o `TRACEPARENT` no `docker run` e não cria nem insere o span. O compose do anime2 repassa `NERVATURE_TOKEN` e `NERVATURE_HUB_URL` ao executor. Nenhuma rota nova no hub.

**Tech Stack:** Python 3 stdlib (`urllib`, `time`, `subprocess`, `json`), Docker, YAML, Rust (endpoint existente).

**Spec:** `docs/superpowers/specs/2026-12-09-hub-as-trace-backend-design.md`

## Global Constraints

- Sem backend externo, coletor, container novo, porta nova, push, deploy em plex ou host 8097.
- Token de mesh em `x-mesh-token` header, vindo de `NERVATURE_TOKEN`; nunca em URL/query/stdout/stderr/log.
- `TRACEPARENT` W3C `00-<32hex>-<16hex>-<flags>`; `flags=01` envia span, `flags=00` não envia; malformado só avisa.
- Span `nervature.executor.task`: mesmo `trace_id`, `parent_id` = span id recebido, `span_id` novo de 16 hex, `start_ns`/`duration_ns` reais, `status` e `error.message`. Dono único: o entrypoint; o hub não insere esse span no `/run`.
- `TRACEPARENT` vazio/ausente é no-op silencioso; URL sem scheme, header inválido e qualquer exceção de urllib são drops contados que preservam o exit code do runner.
- Resposta 2xx `{"enabled":false,"accepted":0}` conta como drop; corpo de `HTTPError` é fechado sem ecoar valor sensível.
- Compose: `NERVATURE_TOKEN=${MESH_TOKEN:-}` e `NERVATURE_HUB_URL=${NERVATURE_HUB_URL:-http://hub:8095}` no `environment` do hub, mais `--executor-env` para ambos; não editar `.env`.
- Não alterar schema, rotas de leitura, `/trace` de domínio, `/metrics`, chat, `/stream`, pipelines, mesh ou config declarativa.
- Commits com paths explíticos; execução subagent-driven com reviewer separado.

## Review Focus

- Token ausente ou vazado em log/URL → drop com aviso sem valor; nunca 401 detalhado.
- `flags=00` e `TRACEPARENT` malformado → nenhum span enviado; `flags=01` → linha com parent linkage correto.
- Duração e status reais do runner no span; erro do runner gera `status=error` e `error.message`.
- Imagem menor e sem dependências OTel; entrypoint ainda executa `/runner.py` e preserva `sys.argv`.
- Compose válido e `--executor-env` repassa as variáveis sem expor token.

---

### Task 1: Entrypoint sem SDK e ingestão no hub

**Files:** `docker/Dockerfile.hub-executor-otel` (modificar), `docker/hub-executor-ingest.py` (novo), `tests/hub-backend-entrypoint.sh` (novo), `TODO.md`

**Interfaces:**
- Consumes: `TRACEPARENT`, `NERVATURE_TOKEN`, `NERVATURE_HUB_URL`, `/runner.py`.
- Produces: script `/otel-entrypoint.py` embutido, com funções `parse_traceparent(s) -> dict|None`, `build_span(...) -> dict`, `post_batch(spans) -> bool`.

- [ ] **Step 1:** escrever teste shell/Python que falha: `flags=01` deve gerar POST com `trace_id`/`parent_id` corretos e header `x-mesh-token`; `flags=00` não gera POST; token nunca aparece em stdout/stderr.
- [ ] **Step 2:** confirmar RED e registrar no TODO na mesma ação.
- [ ] **Step 3:** remover `pip install opentelemetry-*` do Dockerfile; escrever entrypoint com stdlib, medindo `time.time_ns()` antes/depois de `subprocess.call(["python3","/runner.py",*sys.argv[1:]])`, montando o span e postando em `${NERVATURE_HUB_URL}/trace/spans/ingest` com `urllib.request` e timeout de 2 s; retry até 3 tentativas com backoff curto; drop contado no stderr sem valores sensíveis.
- [ ] **Step 4:** GREEN no teste focado; `python3 -m py_compile`; `bash -n`; commit `feat(hub-backend): post executor spans to hub ingest`.

### Task 2: Compose e verificação de deploy

**Files:** `/opt/stacks/anime2/docker-compose.hub.yml` (fora do repo, backup obrigatório), `docs/roadmap-next.md`, `TODO.md`

- [ ] **Step 1:** backup do compose com timestamp; acrescentar ao `environment` do service `hub`: `NERVATURE_TOKEN=${MESH_TOKEN:-}` e `NERVATURE_HUB_URL=${NERVATURE_HUB_URL:-http://hub:8095}`; acrescentar à command `--executor-env NERVATURE_TOKEN` e `--executor-env NERVATURE_HUB_URL`.
- [ ] **Step 2:** validar PyYAML e `docker compose -p anime2 -f docker-compose.yml -f docker-compose.hub.yml config`; conferir que o token **não** aparece no output do config (usar redaction no comando de verificação).
- [ ] **Step 3:** documentar no roadmap que o hub é o backend e que o executor parou de depender de `otel-collector:4317`; commit com paths explíticos `docs: record hub as trace backend`.

### Task 3: Build, E2E e fechamento

- [ ] **Step 1:** buildar `hub-executor:local-otel` sem OTel; medir tamanho vs anterior (~641 MiB → menor); verificar entrypoint e imports ausentes.
- [ ] **Step 2:** E2E local: subir hub com `--otel-enabled`, executar runner com `TRACEPARENT flags=01`, consultar `/trace/<id>/spans` e `/wide`; provar `flags=00` sem linha. Acrescentar o caminho real `POST /run` com `--executor-image`: exatamente **um** `nervature.executor.task` por run no DB, em `/spans` e sem soma duplicada em `phases_ms.executor` de `/wide`; cleanup.
- [ ] **Step 3:** review separado, merge na `main`, `cargo clean`, remover worktree. **Sem push/deploy automático.**
