# 43 — Logs centralizados no hub (contrato + API)

Leia `/home/ravi/AGENTS-DEVELOPMENT.md` inteiro antes de começar.

Contrato de produto: `docs/LOGS.md`. O hub é dono único do plano de logs; o AniDeck
consome a mesma API com escopo forçado `service=anideck`. Nada de front neste despacho.

## Modelo e armazenamento (SQLite, tabela `logs`)

- Campos: `id INTEGER PRIMARY KEY AUTOINCREMENT`, `ts TEXT NOT NULL`, `received_at TEXT NOT NULL`,
  `service TEXT NOT NULL`, `module TEXT NOT NULL`, `level TEXT NOT NULL`, `message TEXT NOT NULL`,
  `trace_id TEXT`, `container TEXT`, `attrs_json TEXT NOT NULL DEFAULT '{}'`.
- `level` canônico: `debug | info | warn | error`; ingestão aceita aliases maiúsculos e
  `SUCCESS`/`success` como `info` (nunca grava outro valor). `ts` opcional na entrada
  (default `Utc::now()`), se presente precisa ser RFC3339 e é normalizado UTC.
- Índices por `id`, `(service, id)`, `module`, `level`, `trace_id`. Schema idempotente
  (mesmo padrão do `spanstore`).
- Ordem e cursor usam `id` (sequência do hub), nunca timestamp do cliente como verdade única.
- Retenção: `LogStore::delete_before(cutoff)` e chamada no loop `retention::run` com o
  mesmo corte `retention_days`; contagem logada. Não remover nada no request.

## Redaction (ponto único, antes de persistir e de devolver)

- Redigir `message` e recursivamente `attrs` (chaves sensíveis viram `"[REDACTED]"`).
- Cobrir `token`, `password`, `passwd`, `secret`, `authorization`, `apikey`, `api_key`,
  `cookie`, `credential`, `mesh-token`, `player_token`, `hub_subscriber_secret`.
- Padrões em texto: `Bearer <valor>`, `token=...`/`secret:...` (case-insensitive),
  `://usuario:senha@host`. Teste explícito de que o segredo nunca aparece no body nem no DB.

## Auth e escopo

- `x-mesh-token` (token admin do hub já existente) => escopo `All`.
- `x-log-token` => escopo `Service(service)` por token de serviço. O mapa vem de
  `NERVATURE_LOG_TOKENS` (JSON objeto `{"anideck":"<token>"}`), carregado em `main.rs`
  para um campo novo `logs: LogsAuth` de `AppState` (com `Default`). Nunca logar token nem
  colocá-lo em argv/URL. Primeiro token de cada serviço é comparado em tempo constante
  (`constant_time_eq`). Sem token válido => `401 {"error":"unauthorized"}`.
- Leitura (`GET /logs`, `/logs/stream`, `/logs/export`):
  - escopo `All`: filtra pelo `service` pedido ou todos quando ausente;
  - escopo `Service(s)`: `service` ausente é forçado para `s`; `service` explícito diferente
    de `s` => `403 {"error":"forbidden_service"}`. Nunca vazar outro serviço.
- Ingestão (`POST /logs`): aceita `x-mesh-token` ou `x-log-token`. Para token de serviço,
    cada registro tem `service` forçado/validado igual ao serviço do token (ausente usa o do
    token; divergente => 403). Para admin, `service` é obrigatório (400 `missing_service`).
- Fail-closed: sem admin configurado e sem log token válido => 401.

## Endpoints

### `POST /logs`
- Body JSON: objeto único ou array (ou NDJSON como fallback); limite de corpo 1 MiB
  (`DefaultBodyLimit`, 413); máximo 500 registros por lote (400 `batch_too_large`).
- Registro: `{ts?, service?, module, level, message, trace_id?, container?, attrs?}`.
  Obrigatórios `module`, `level`, `message`; `attrs` objeto (até 32 chaves, JSON <= 8 KiB);
  `message` <= 16 KiB; `module` <= 64; `service` <= 64; `trace_id` <= 64; `container` <= 128.
  Inválido => 400 `{"error":"invalid_log","index":N,"reason":"..."}` sem gravar o lote.
- Resposta `202 {"accepted": N}`. Grava `received_at` do hub. Falha de DB => 500.

### `GET /logs`
- Query: `service`, `module`, `level`, `since`, `until`, `q`, `trace_id`, `container`,
  `limit` (default 100, clamp 1..500), `cursor` (id inteiro), `order` (`desc` default | `asc`).
- `level` exato canônico (400 `invalid_level` se outro). `since`/`until` RFC3339 (400
  `invalid_time` se inválido) comparados sobre `ts`. `q` busca substring case-insensitive em
  `message` (`instr(lower(message), lower(?))`), sem wildcard.
- Cursor: `desc` usa `id < cursor`, `asc` usa `id > cursor`; ordenação estável por `id`.
- Resposta 200:
  ```json
  {"logs":[{"id":1,"ts":"...","received_at":"...","service":"anideck","module":"system",
    "level":"info","message":"...","trace_id":null,"container":null,"attrs":{}}],
   "next_cursor":"1","total":1842,"order":"desc","modules":["system","downloader"]}
  ```
  `total` é o count dos filtros sem cursor/paginação; `modules` são módulos distintos do
  escopo (respeitando `service` do escopo, para alimentar o filtro da UI sem hardcode).
  `next_cursor` é o id do último item quando `len == limit`, senão `null`.

### `GET /logs/export`
- Mesmos filtros/escopo; `limit` clamp 1..10000 (default 1000).
- Resposta 200 `text/plain; charset=utf-8` com `Content-Disposition: attachment; filename="logs.log"`,
  uma linha por registro: `[<ts ISO>] [<MODULE>] <LEVEL> <message>` (módulo e level uppercase).
- Sem deleção/efeito colateral.

### `GET /logs/stream` (SSE)
- Mesmos filtros/escopo; `after` (id) ou header `Last-Event-ID`; sem `after` começa do
  `MAX(id)` atual (tail, sem replay infinito).
- Auth/validação antes de abrir o stream (401/403/400 JSON). Headers SSE padrão
  (`text/event-stream`, `Cache-Control: no-cache`, `X-Accel-Buffering: no`).
- Emite `event: ready` com `{"cursor": N}` ao conectar; novos registros filtrados como
  `event: log` com o JSON do registro; heartbeat/periódico sem poluir logs. Encerra quando o
  cliente desconecta. Erro de DB vira `event: error` e não derruba o processo.

### `GET /health`
- Acrescentar `uptime_s` (segundos desde `state.started`, não negativo) ao JSON existente,
  sem remover campos (`{"ok":true,"version":"...","uptime_s":N}`). Ajustar testes/contratos.

## Owner paths
- `src/logstore.rs` (novo) + `src/lib.rs` (mod)
- `src/api.rs` (rotas/handlers/auth/health), `src/main.rs` (carregar `NERVATURE_LOG_TOKENS`
  e montar `AppState.logs`), `src/retention.rs` (cleanup de logs)
- testes: `tests/logs_api.rs` (novo) e ajustes mecânicos dos literais `AppState { ... }`
  existentes para o novo campo
- `docs/contracts.md` (ou doc de API vivo do repo) + `README.md`/`docs/runbook.md` se citarem
  contrato/rotas; `TODO.md`; este spec.
- BAN-LIST: não tocar `front/`, `docs/LOGS.md` (untracked do operador), `/opt/stacks`,
  segredos, deploy/push/merge, outras worktrees.

## Atomicidade e provas de estado (antes/durante/depois)
- Ingestão/auth/redaction: medir antes (sem tabela/registro), durante (POST), depois (linha
  no DB + resposta); asserção positiva (registro/segredo redigido) e negativa (segredo ausente
  no DB/body; token inválido 401; escopo alheio 403 sem linha criada).
- Leitura/filtros/cursor/ordem: seed com >limit linhas, medir página 1 (durante cursor) e
  página 2 (depois), provar sem sobreposição/perda e `next_cursor` correto; filtros por
  level/module/q/since/until/trace_id/container; total; modules.
- Export/stream: provar headers/body do export e que export não apaga linhas; SSE ready+log
  de novo registro (e que registro antigo não é replayed sem after). Testes devem usar
  timeout curto, sem depender de rede externa.
- Escopo AniDeck: token `x-log-token` de anideck não lê serviço outro (403) e só grava
  `service=anideck`.
- Rodar `cargo fmt --check`, `cargo test --test logs_api`, `cargo test --lib`/suíte relevante
  (ou `cargo test` se viável) e registrar números reais no TODO/spec; `git diff --check`.
- Commit local com caminhos explícitos na branch `feat/logs-centralizados`; sem push/merge/deploy.

## Resultado (medido localmente)

- Implementado: `src/logstore.rs` (schema SQLite `logs` idempotente com índices `id`, `(service, id)`, `module`, `level`, `trace_id`; canonicalização de level/ts; redaction ponto único em texto e `attrs` recursivo; `LogsAuth` com `constant_time_eq` e `Debug` customizado que mascara os tokens com `[REDACTED]`; insert transacional, consulta com filtros/cursor/ordem/total/modules, export, `fetch_after`/`max_id` e `delete_before`), rotas `/logs`, `/logs/export`, `/logs/stream` e `/health` com `uptime_s` em `src/api.rs`, `NERVATURE_LOG_TOKENS` em `src/main.rs`/`AppState.logs`, e retenção de logs no `retention::run`. Literais `AppState` ajustados mecanicamente em 39 arquivos de teste.
- Ajuste de segurança (reviewer): `LogsAuth` não deriva `Debug`; a implementação manual imprime serviço e `[REDACTED]` no lugar de cada token. Teste `logs_auth_debug_masks_tokens_and_keeps_authenticating` prova que `format!("{:?}", auth)` não contém nenhum token e que `authenticate` segue devolvendo o serviço correto.
- Testes medidos:
  - `cargo test --test logs_api`: 10 passed / 0 failed (`tests/logs_api.rs`: auth/escopo, redaction no DB/GET/export, lote atômico e limites, cursor/ordem/filtros/total/modules, export, SSE tail/replay/escopo/erro de DB, 500, retenção e `/health`); reexecutado 10/0 no fix do reviewer.
  - `cargo test --test ready_api`: 1 passed / 0 failed.
  - `cargo test --lib`: 233 passed / 0 failed (7 testes novos em `logstore::tests`, incluindo o `Debug` mascarado de `LogsAuth`; `cargo test --lib logstore` 7/0).
  - `cargo test --no-run`: EXIT=0 (todos os targets compilam).
  - `cargo test --no-fail-fast --quiet`: 1626 passed / 6 failed em 113 targets verdes; falhas alheias às mudanças e não mascaradas: `mcp_integration::embedded_skill_served_and_listed_with_empty_skills_dir` (falta de âncora pré-existente), 4 testes CLI `nrv_config_reload`/`nrv_mdns_address`/`nrv_nginx`/`nrv_update` de "sem token" que herdam token local de loopback do ambiente, e `executor_bootstrap::boot_without_flag_or_env_derives_bootstrap_dir_from_db` (falhou sob carga da suíte; isolado passou 1/0).
  - `rustfmt --edition 2021 --check src/logstore.rs tests/logs_api.rs`: EXIT=0; `git diff --check`: EXIT=0.
  - `cargo fmt --check`: EXIT=1 por 686 diffs preexistentes do repositório (ex.: `src/bin/nervature-cli.rs`, router legado de `src/api.rs`); os blocos novos não têm diff próprio.
- Docs vivos atualizados em `README.md` (endpoints, contrato de `/logs*`, `NERVATURE_LOG_TOKENS`, redaction/retenção e `/health` com `uptime_s`); `docs/LOGS.md`, `front/`, deploy/push/merge intactos.
