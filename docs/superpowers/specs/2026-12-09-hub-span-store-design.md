Leia /home/ravi/AGENTS-DEVELOPMENT.md inteiro antes de começar.

# Hub Span Store — design integrado

Data: 2026-12-09
Status: **design pré-aprovado pelo operador**; não autoriza implementação. Planejamento e execução
de código dependem de plano e executor próprios, com decisão de rollout do operador.

Integração dos fragmentos `spanstore-hub-fragment.md` (W1, commit `51f00c2`) e
`spanstore-ingest-fragment.md` (W2, commit `146827a`). Onde os fragmentos divergem deste documento,
**este documento prevalece**. Nenhum fragmento foi reaberto.

## 1. Intenção

Armazenar spans técnicos de uma request diretamente no SQLite local do hub, sem Collector, sem
Jaeger/Tempo e sem backend externo. **OTLP/gRPC é substituído pelo exporter SQLite**, mantendo
`trace_id`/flags W3C. Duas visões sobre a mesma fonte:

- **"Spans da request"** — detalhe técnico, waterfall por span.
- **"Linha do tempo do título"** — trace de domínio/negócio, já em produção.

São perguntas diferentes e não competem por rota. O campo **`trace_id` permanece** (padrão W3C,
32 hex minúsculos); ele é identificador, não duplicação de rota. O parâmetro de domínio é **`tvdb`**
(nunca `tvbd`; `src/trace.rs` já usa `tvdb`).

## 2. Rotas canônicas e nomenclatura (decisão final do operador)

| Finalidade | Rota canônica | Rótulo |
|---|---|---|
| Linha do tempo de domínio | `GET /trace/domain?tvdb=<id>` ou `GET /trace/domain?torrent=<hash>` | Linha do tempo do título |
| Alias de compatibilidade | `GET /trace?tvdb=` (temporário) | Linha do tempo do título |
| Waterfall técnico | `GET /trace/<trace_id>/spans` | Spans da request |
| Wide event da request | `GET /trace/<trace_id>/wide` | Spans da request |
| Ingest (produtor genérico opcional) | `POST /trace/spans/ingest` | Spans da request |

- `/trace?tvdb=` **continua funcionando** como alias; não quebrar README, front nem clientes. É
  alias temporário, o caminho canônico é `/trace/domain`.
- **Não** usar `/traces/<trace_id>` nem `/spans/<trace_id>` como leitura. **Não** renomear `/trace`
  para `/timeline`. **Não** criar aliases novos. Os fragmentos W1/W2 usavam
  `/trace/spans/<trace_id>`; a forma correta é `/trace/<trace_id>/spans`. `POST /spans/ingest`
  não é mais proposta: a rota de escrita canônica é `POST /trace/spans/ingest`.
- **Autenticação única:** leitura e escrita usam `x-mesh-token` em header, via
  `require_mesh_token(&state, &headers)` — o helper global **não** é alterado. Token ausente nas
  rotas novas → `401`. Token **nunca** em query, URL, body, stdout, stderr, corpo de erro,
  `Referer`, métrica ou log. Não usar `Authorization: Bearer`.
- Opt-in reaproveita **`--otel-enabled`**. Desligado, o módulo é inerte: sem tabela, canal, task,
  contador ou escrita; as rotas respondem 200 com estado "desligado" (não 404 enganoso). No ingest,
  a resposta é `200 {"enabled":false,"accepted":0}` sem tocar no DB.

## 3. Approach A — storage local no hub

### 3.1 Dono único do mapeamento

`SpanRow` (a criar em `src/spanstore.rs`) é o **único** ponto de decisão sobre como um span vira
linha. `SpanStore::insert_batch(Vec<SpanRow>)` é o único escritor; `SpanStore::by_trace_id(...)`
é o leitor. Nem a rota de ingestão nem o exporter escrevem SQL próprio.

```
SpanRow {
  trace_id: String,        // W3C: 32 hex minúsculos
  span_id: String,         // W3C: 16 hex minúsculos
  parent_span_id: Option<String>, // None = raiz
  name: String,            // ex.: nervature.proxy.client
  start_ns: i64,           // epoch Unix em nanosegundos
  duration_ns: i64,        // >= 0
  status: String,          // "unset" | "ok" | "error"
  attributes_json: String, // JSON object canônico, serializado uma vez
  service: String,         // service.name do Resource (nervature)
  created_at: String,      // ISO 8601 UTC, via db::formatar
}
```

O adaptador de ingestão (W2) chama `TryFrom<IngestSpan> for SpanRow`: é **o mesmo** ponto canônico
do `span_to_row` do exporter (W1), não um segundo mapeamento. `parent_id` do payload vira
`parent_span_id` apenas ali; `duration_ns` já chega na unidade da coluna.

### 3.2 SQLite — tabela `spans`

DDL em `src/db/migration.rs`, junto ao `CREATE TABLE IF NOT EXISTS` atual (sem novo diretório
`migrations/`, sem alterar tabelas existentes):

```sql
CREATE TABLE IF NOT EXISTS spans (
  trace_id       TEXT    NOT NULL,
  span_id        TEXT    NOT NULL,
  parent_span_id TEXT,
  name           TEXT    NOT NULL,
  start_ns       INTEGER NOT NULL,
  duration_ns    INTEGER NOT NULL,
  status         TEXT    NOT NULL,
  attributes_json TEXT  NOT NULL,
  service        TEXT    NOT NULL,
  created_at     TEXT    NOT NULL,
  PRIMARY KEY (trace_id, span_id)
);
CREATE INDEX IF NOT EXISTS idx_spans_trace_id ON spans(trace_id, start_ns, span_id);
```

- PK composta torna retry idempotente: `INSERT ... ON CONFLICT(trace_id, span_id) DO UPDATE`
  ou `INSERT OR IGNORE`.
- Índice começa por `trace_id` e termina em `start_ns`, servindo o `ORDER BY` sem sort extra.
- Ordenação canônica é `start_ns`, nunca `created_at` (segundos/milisegundos não resolvem irmãos).

### 3.3 Exporter — batch assíncrono, fora do hot path

Versões: `opentelemetry 0.33.1`, `opentelemetry_sdk 0.33.1`, `tokio 1`, `sqlx 0.8`. API real:
`export(&self, Vec<SpanData>) -> impl Future<Output = OTelSdkResult> + Send`,
`force_flush(&self)` e `shutdown_with_timeout(&self, Duration)` síncronos, `set_resource(&mut self, &Resource)`.

1. `export` converte `SpanData` em `SpanRow` e faz `try_send` em `tokio::sync::mpsc` limitado a
   1024. **Nenhum I/O de DB, `await` longo, lock ou flush no hot path**; operação O(1).
2. Uma **única task tokio** consome o canal, agrupa até 256 linhas e escreve uma transação
   `sqlx` por lote. Writer único evita contenção; WAL e `busy_timeout` já vêm do pool.
3. `set_resource` guarda `service.name` (default `nervature`).
4. `force_flush`/`shutdown_with_timeout` enviam `Flush{ack}`/`Shutdown{ack}` por
   `std::sync::mpsc`; o writer drena e responde. `recv_timeout` bloqueia **só** no flush/shutdown
   (teto 5 s), nunca na request.

Fila cheia: `TrySendError::Full` → descarta o span chegante, incrementa
`spans_dropped_total` (`AtomicU64`) e emite `warn!` no máximo once/60 s. Sem retry, sem
crescimento ilimitado: telemetria é best-effort e nunca atrasa o hub.

Config do SDK: `BatchSpanProcessor` queue 2048, batch 512, delay 5 s — valores internos, sem
nova flag de CLI. Ordem no `main`: graceful shutdown HTTP → provider/spanstore → demais workers.

### 3.4 Retenção e teto

- Retenção padrão **7 dias** por `created_at` (`NERVATURE_SPAN_RETENTION_DAYS`, default 7;
  `<= 0` desliga limpeza temporal).
- Teto padrão **512 MiB** (`NERVATURE_SPAN_DB_MAX_BYTES`, default `536870912`). Medido por
  `SELECT page_count * page_size FROM pragma_page_count(), pragma_page_size()` após
  `PRAGMA wal_checkpoint(TRUNCATE)` — sem isso o WAL pendente faz o teto ser subestimado.
- Tick na mesma task do writer (ou irmã iniciada junto): 1 h, atraso inicial 5 min, seguindo
  `src/retention.rs`.
- Ordem: (1) `DELETE FROM spans WHERE created_at < <cutoff>`; (2) se acima do teto, remover os
  mais antigos em lotes de 500 via subconsulta `ORDER BY start_ns ASC LIMIT 500` até descer a
  **90%** do limite (histerese). Evitar `DELETE ... LIMIT` (depende de compile option).
- Contadores: `spans_evicted_total`, `spans_dropped_total`. **Não** criar chaves novas no `/metrics`
  JSON (shape é contrato); se exposto, só no texto `/metrics/prometheus` pelo renderizador atual.

## 4. Approach B — ingestão executor → hub

### 4.1 `POST /trace/spans/ingest` (produtor genérico opcional)

Rota de escrita canônica, sob o namespace `/trace`. Não é mais proposta e `POST /spans/ingest`
não existe. Lote de até 256 spans; payload canônico:

```json
{
  "spans": [
    {
      "trace_id": "4bf92f3577b34da6a3ce929d0e0e4736",
      "span_id": "00f067aa0ba902b7",
      "parent_id": "b7ad6b7169203331",
      "name": "nervature.executor.task",
      "start_ns": 1733760000123456789,
      "duration_ns": 42100000,
      "status": "ok",
      "attributes": { "executor.image": "hub-executor:local", "task.id": "42" },
      "service": "nervature-executor"
    }
  ]
}
```

- Autenticação: **`x-mesh-token` em header**, o mesmo `require_mesh_token(&state, &headers)` das
  leituras; helper global inalterado. Token ausente ou inválido → `401`. Nunca em query, URL, body,
  stdout, log ou métrica. **Sem `Authorization: Bearer`.**
- Respostas: `202` com `{"accepted": <n>}`; `400` com `{"error":"invalid_span","index":<i>,"field":"<campo>"}`;
  `401` sem/bad token; `413` acima do limite; `500` em falha de DB, sem detalhe interno.
- Com `--otel-enabled` desligado: `200 {"enabled":false,"accepted":0}`, sem tocar no DB.
- `start_ns`/`duration_ns` chegam como `u64` e viram `i64` no banco por conversão **`checked`**;
  overflow → `400` com `{"error":"invalid_span","index":<i>,"field":"start_ns|duration_ns"}`, sem
  ecoar o valor.
- Validação **antes** de tocar no DB: um span inválido rejeita o lote inteiro em transação única,
  sem gravação parcial.
- Limites: corpo ≤ 512 KiB; ≤ 256 spans/lote; ≤ 32 atributos/span; chave ≤ 128 B; valor ≤ 4 KiB;
  `name` ≤ 256 B; `service` ≤ 128 B; ids em hex minúsculo com comprimentos exatos; `status` ∈
  `{ok, error, unset}`. Rejeição com `413` antes de alocação grande.

### 4.2 Executor: span filho criado pelo hub no `docker run`

> **Ruling supersedido pelo review whole-branch (2026-12-09):** o dono único de
> `nervature.executor.task` é agora o entrypoint do executor, via
> `POST /trace/spans/ingest`. O hub só propaga o `TRACEPARENT` e não cria nem
> insere esse span no `docker run`. O texto abaixo registra a decisão original
> da fase de span store e não descreve mais o comportamento atual.

Ruling do controller: o **hub** cria o span filho **no ato do `docker run`** e o grava **direto no
SQLite** via `SpanStore::insert_batch`. **Não** há SDK nem HTTP dentro da imagem do executor e
**nenhuma stack é alterada**. A imagem não recebe código de instrumentação novo.

- Fonte: env `TRACEPARENT` lido pelo hub, formato W3C `00-<trace_id 32 hex>-<span id 16 hex>-<flags 2 hex>`.
- `flags=01` (amostrado): hub cria `nervature.executor.task` com **mesmo `trace_id`**, `parent_span_id`
  igual ao span id recebido e `span_id` novo (16 hex). Asserção positiva e negativa: `trace_id`
  idêntico, `span_id` diferente do pai. A gravação vai direto ao batch do `SpanStore`.
- `flags=00` (não amostrado): nenhum span é criado nem gravado; incrementa
  `nervature_spans_dropped_unsampled_total`. Contexto mantido para propagação; **não** "corrigir"
  o flag para `01`. Nenhuma linha aparece em `/spans`.
- Malformado: `warn` sem dado sensível, nenhum span, nenhuma exceção. Ausente: sem span filho e
  sem erro.
- O `POST /trace/spans/ingest` continua disponível como **produtor genérico opcional** (outros
  emissores), não como caminho obrigatório do executor.

### 4.3 Batching, retry, flush do produtor opcional

Caminho primário (hub no `docker run`): o span filho entra no mesmo canal/writer de §3.3 —
`try_send` O(1), sem I/O no hot path, flush no shutdown.

Produtor genérico opcional (`POST /trace/spans/ingest`):

- Fila `tokio::sync::mpsc` limitada a 1024; hot path usa `try_send` — nunca `send().await`, nunca
  I/O de rede na tarefa.
- Worker: lotes de até 256 spans ou 1 s, um único client HTTP com pool.
- Retry: até 3 tentativas, backoff `100 ms / 500 ms / 2 s` com jitter. `5xx`, timeout e `429` →
  retry; `4xx` que não seja `429` → descarta e incrementa `nervature_spans_rejected_total`.
- Fila cheia: descarta o **mais antigo** (`try_recv` antes do `try_send`) e incrementa
  `nervature_spans_dropped_total`. Nenhum drop silencioso.
- Shutdown: fecha entrada, drena até 5 s, aguarda `JoinHandle`; pendente após timeout é contado
  como drop. Meta **a medir** (não resultado): p99 do `try_send` < 100 µs com fila pela metade.
- Estágios de drop (SDK 2048 e exporter 1024 no hub; fila 1024 no produtor opcional) têm
  contadores distintos para não confundir "perdido no SDK" com "perdido no DB".

## 5. Approach C — leitura do waterfall

`GET /trace/<trace_id>/spans`:

- `trace_id` validado como 32 hex minúsculos; inválido → `400 {"error":"invalid_trace_id"}`, sem
  ecoar o valor.
- `?limit=` opcional (default 1000, clamp 1..=1000). Parâmetro desconhecido é ignorado e não
  logado com valor.
- SQL: `SELECT ... FROM spans WHERE trace_id = ? ORDER BY start_ns ASC, span_id ASC LIMIT ?`.
- Resposta 200:

```json
{
  "trace_id": "<32 hex>",
  "label": "Spans da request",
  "otel_enabled": true,
  "spans": [
    {
      "span_id": "...", "parent_span_id": null, "name": "nervature.get_trace",
      "start_ns": 1733760000000000000, "duration_ns": 120400000,
      "status": "ok", "attributes": {"http.method": "POST"},
      "service": "nervature", "created_at": "2026-12-09T12:00:00Z"
    }
  ],
  "truncated": false
}
```

- `attributes_json` fica texto canônico no banco e é devolvido como objeto `attributes`; falha de
  parse → `null` + `warn!`, nunca 500. `truncated: true` quando o retorno iguala `limit`.
- Sem `--otel-enabled`: 200 com `otel_enabled:false`, `spans:[]`, `truncated:false` — sem consultar
  DB.
- UX: uma linha por span, ordem por `start_ns`, indentação de `2 espaços × depth` derivada da
  corrente de `parent_span_id` (conjunto de visitados, teto de 32 níveis para quebrar ciclo),
  barra proporcional a `duration_ns` em relação ao span raiz. Rótulo da tela: **"Spans da request"**;
  "Linha do tempo do título" vem de `/trace/domain`.

## 6. Approach D — wide events como projeção derivada

**Fonte única de verdade: a tabela `spans`.** O wide event é uma **projeção derivada na leitura**,
calculada em `GET /trace/<trace_id>/wide`. **Não** criar tabela `wide_events` nem segunda escrita:
isso evitaria divergência entre as duas visões e custo de write no hot path. **Sem materialização
nesta fase** — P4 só será reavaliado com medição real e decisão do operador; se um dia for
materializado, deve ser na mesma transação do batch, nunca por escrita paralela.

Formato (uma linha por request):

```json
{
  "trace_id": "<w3c>",
  "started_at": "<iso8601>",
  "duration_ms": 1.24,
  "status": "ok|error",
  "error": null,
  "span_count": 4,
  "phases_ms": {"hub": 0.54, "proxy": 0.61, "executor": 0.09},
  "attributes": {"topic": "...", "command": "...", "executor.image": "..."},
  "spans": "/trace/<trace_id>/spans"
}
```

Regras de derivação:

- `started_at`: ISO 8601 do menor `start_ns` do trace. `duration_ms`: duração do span raiz
  (`parent_span_id` nulo) em ms; se não houver raiz, intervalo entre o menor `start_ns` e o maior
  `start_ns + duration_ns`.
- `phases_ms`: soma das durações (`duration_ns` → ms) dos spans cujo `name` começa com
  `nervature.get_trace` ou `ingest_event` → `hub`; `nervature.proxy.client` → `proxy`;
  `nervature.executor.*` → `executor`. **É soma de durações, não tempo de parede**: spans
  concorrentes somam mais que o elapsed real. Documentar isso na resposta/UX.
- `status`: `error` se **qualquer** span tiver `status=error`; caso contrário `ok`. `error`: primeira
  mensagem de erro encontrada (ordem por `start_ns`), `null` quando não houver.
- `span_count`: número de linhas do trace. `attributes`: merge dos atributos dos spans, sem
  duplicar chaves; resolução determinística por `start_ns`, prevalecendo o valor do span filho em
  colisão com o pai. Teto: mesmos 32 atributos/span e 4 KiB por valor do ingest; excesso descartado
  com contador, sem erro na leitura.
- `spans`: link relativo para o detalhe. Mesmo `x-mesh-token` dos outros endpoints; sem token em
  query/stdout. Sem `--otel-enabled`: 200 com `trace_id`, `span_count: 0`, `phases_ms: {}`,
  `attributes: {}`, `status: "ok"`, `error: null`, `spans` apontando para o detalhe.

## 7. Não-goals

- Não criar Collector, backend OTLP externo, Jaeger nem Tempo.
- Não criar tabela `wide_events` nem segunda escrita/writer paralelo nesta fase.
- Não renomear `/trace` além do alias de compatibilidade; não criar `/timeline`, `/traces/` de
  leitura ou `/spans/<trace_id>` de leitura.
- Não instrumentar terceiros (dependências, runtime, libs de terceiros).
- Fase 1 entrega **somente JSON**: nenhuma mudança em `static/dashboard.html` nem em stacks.
- Não alterar `/trace/domain` em si, `/metrics` JSON, `/metrics/prometheus`, chat, `/stream`,
  pipelines, mesh, config declarativa, protocolo ou imagem `nervature:local`.
- Nesta frente: nenhum código, build, container, teste executado, deploy, merge ou push. Apenas este
  documento.

## 8. Decisões de dono único

- `SpanRow` é o único ponto de mapeamento span → linha; `SpanStore` é o único escritor.
- `start_ns` é a ordenação canônica; `created_at` só serve para retenção.
- `trace_id` é o identificador W3C único nas três rotas; `/spans` e `/wide` devem devolver o mesmo
  valor recebido na URL.
- Wide event não tem estado próprio: é projeção de `spans`.
- `require_mesh_token` é o único ponto de decisão de autenticação das rotas novas (leitura e escrita).
- O hub é o único ponto que cria o span filho do executor, no `docker run`.

## 9. Plano de testes (para a futura frente de implementação)

RED primeiro: cada teste falha antes da implementação; só depois implementar o mínimo e confirmar
GREEN um a um, então rodar a suíte completa com baseline medido e `cargo fmt --check`. Em cada
transição, medir **ANTES / DURANTE / DEPOIS** com asserção positiva **e** negativa.

- W1 — 10 testes: schema/índice; export fora do hot path; fila cheia descarta e conta; flush drena
  sem duplicata; leitura ordenada e autenticada; nenhum token em resposta/log/URL; `trace_id`
  inválido; otel desligado inerte; compatibilidade `/trace?tvdb=` + `/metrics`; retenção e teto.
- W2 — 12 transições × 3 fases × 2 asserções = **72 asserções**: `TRACEPARENT` `01`/`00`/malformado
  (span filho criado pelo hub no `docker run`, gravado direto no SQLite); `try_send`; fila cheia;
  lote de 256; retry `5xx`; descarta `400`; shutdown; payload inválido; overflow `u64→i64` → `400`;
  token ausente → `401` com `x-mesh-token` (sem `Authorization: Bearer`); ingest desligado →
  `200 {"enabled":false,"accepted":0}`; leitura → waterfall.
- Wide — transições adicionais: `/wide` com 1 span, com erro, com spans concorrentes (soma de
  durações documentada), colisão de atributos (sem chave duplicada), `otel_enabled=false`,
  `trace_id` inválido, token em query rejeitado. Placar a fechar no plano de implementação.

## 10. Critérios de aceite

- `GET /trace/<trace_id>/wide` devolve **exatamente um objeto** por `trace_id`; `/spans` devolve o
  detalhe; ambos com o **mesmo `trace_id`** da URL.
- `GET /trace/domain?tvdb=<id>` e `?torrent=<hash>` intactos; `/trace?tvdb=` responde como alias.
- Tabela `spans` com as 10 colunas e índice por `trace_id`; nenhuma tabela `wide_events`.
- Nenhuma escrita em DB no hot path; fila limitada, descarte com contador, flush no shutdown sem
  duplicata.
- Token ausente de query, URL, body, stdout, corpo, log e métrica em todas as rotas; leitura e
  escrita autenticadas só por `x-mesh-token`, token ausente → `401`, sem `Authorization: Bearer`.
- Sem `--otel-enabled`, tudo inerte provado por asserção negativa; `POST /trace/spans/ingest`
  responde `200 {"enabled":false,"accepted":0}` sem tocar no DB.
- `POST /trace/spans/ingest` é a rota de escrita canônica; `POST /spans/ingest` não existe.
- Overflow `u64→i64` em `start_ns`/`duration_ns` → `400`, sem ecoar o valor.
- Span filho do executor criado pelo hub no `docker run` e gravado direto no SQLite; nenhum
  SDK/HTTP na imagem, nenhuma stack alterada.
- Fase 1 só JSON: `static/dashboard.html` inalterado.
- Wide event derivado na leitura, sem tabela `wide_events` nem materialização nesta fase.
- Nomenclatura aplicada nos três artefatos (fragmentos W1/W2 e este doc): nenhum `/traces/`,
  nenhum `/trace/spans/<trace_id>` de leitura, nenhum `tvbd`, nenhum `/timeline`.
- Entrega somente docs; sem merge, deploy, push ou `git add -A`.

## 11. Riscos e mitigções

- `phases_ms` soma durações de spans concorrentes: pode exceder o tempo de parede. Mitigação:
  documentar no contrato e na UX que é soma de durações por fase, não elapsed.
- `attributes` com cardinalidade alta pode inflar o wide event e o banco. Mitigação: teto de 32
  chaves e 4 KiB por valor, com contador de descarte.
- `SpanExporter` 0.33 tem `force_flush/shutdown` síncronos: ACK por `std::sync::mpsc` com
  `recv_timeout`; bloquear só no shutdown.
- SQLite tem um escritor por vez: writer único, lotes curtos e WAL; medir latência sob carga antes
  de fixar 256. `page_count` ignora WAL: checkpoint antes de medir.
- Dois estágios de drop confundem diagnóstico: contadores separados por estágio.
- Divergência de contrato entre fragmentos resolvida aqui (`parent_id` → `parent_span_id`,
  `duration` → `duration_ns`, `SpanRow` como dono único); se a implementação reimplementar o
  mapeamento na rota, a leitura quebra.
- Criação do span filho no `docker run` depende de `TRACEPARENT` chegar ao hub e virar `SpanRow`
  diretamente; sem isso, a visão "Spans da request" fica vazia mesmo com o ingest opcional ativo.
- Números de volume são **estimativa, não medição** (W2): ~9.000 spans/dia, ~3,2 MB/dia, ~22 MB em
  7 dias, ~1,2 GB/ano sem retenção. Substituir por `count(*)`/dia e `page_count` após habilitar.

## 12. Pendências

Resolvidas pelo operador/controller (não reabrir):

- **P1 — resolvido:** autenticação única por `x-mesh-token` em leitura e escrita, via
  `require_mesh_token(&state, &headers)`; sem `Authorization: Bearer`; token ausente → `401`;
  helper global inalterado.
- **P2 — resolvido:** rota de escrita canônica `POST /trace/spans/ingest`, sob `/trace`.
  `POST /spans/ingest` deixou de ser proposta.
- **P3 — resolvido:** `u64→i64` por conversão `checked`, com `400` em overflow.
- **P4 — resolvido:** wide event continua derivado na leitura, sem materialização agora; só
  reavaliar com medição real e decisão do operador.
- Rulings adicionais já incorporados: OTLP/gRPC substituído pelo exporter SQLite (W3C mantido);
  span filho criado pelo hub no `docker run` e gravado direto no SQLite (sem SDK/HTTP na imagem,
  sem stacks); ingest desligado responde `200 {"enabled":false,"accepted":0}`; fase 1 só JSON, sem
  `static/dashboard.html`.

Em aberto:

- **P5 — rollout e sequencing:** decisão do operador. A aprovação deste doc é pré-requisito para
  **planejar**; não autoriza código, build, deploy, merge, push nem abertura de PR.
