# Plano — Atividades agendadas na Nervature

Status: contrato CONGELADO. Cada subagente executa **uma** task (T1…T9) e não altera esta
seção de contrato. Dúvida que exija mudar o contrato = pare e reporte `BLOCKED: <motivo>`.

## 1. Objetivo

Um **agendador nativo** dentro do hub: uma "atividade" publica um evento num tópico nos
horários definidos pela própria atividade. O caminho de entrega (dispatcher, webhook,
`command` em container efêmero, proxy, retry) não muda — o agendador apenas insere o evento
que hoje entra por `POST /events/{topic}`.

Escopo funcional (o que o usuário pediu):
- intervalos de minutos, horas, dias; diário; semanal com dia fixo; mensal com dia fixo; uma vez.
- janela de início/fim, limite de execuções, pausas por período, tags.
- CRUD completo + histórico de execuções + disparar agora + pausar/retomar.
- tipo de ação: só `publish_event` por enquanto (campo já preparado para outros).
- estado no SQLite (reinício do hub não perde agendamento).

## 2. Contrato congelado

### 2.1 Idioma
Código, tabelas, colunas, rotas, campos JSON, logs: **inglês**. (O repo já tem nomes PT
legados; tudo que for novo nasce em inglês.) Comentários de código: inglês.

### 2.2 Schema (SQLite, aditivo — `src/db/migration.rs`)

```sql
CREATE TABLE IF NOT EXISTS activities (
    id INTEGER PRIMARY KEY,
    slug TEXT UNIQUE NOT NULL,
    name TEXT NOT NULL,
    description TEXT,
    action TEXT NOT NULL DEFAULT 'publish_event',
    topic TEXT NOT NULL,
    payload TEXT NOT NULL DEFAULT '{}',
    headers TEXT,
    schedule_kind TEXT NOT NULL,          -- interval | once | daily | weekly | monthly
    interval_minutes INTEGER,             -- interval (passo em minutos)
    interval_seconds INTEGER,             -- interval (passo em segundos, >= 1)
    at_time TEXT,                         -- daily|weekly|monthly, 'HH:MM' UTC
    weekday INTEGER,                      -- weekly: 0=Monday … 6=Sunday
    day_of_month INTEGER,                 -- monthly: 1..31 (clampado no último dia do mês)
    once_at TEXT,                         -- once: RFC3339 UTC
    starts_at TEXT,                       -- janela (opcional)
    ends_at TEXT,                         -- janela (opcional)
    max_runs INTEGER,                     -- teto de execuções (opcional)
    runs_count INTEGER NOT NULL DEFAULT 0,
    status TEXT NOT NULL DEFAULT 'active',-- active | paused | finished
    next_run_at TEXT,
    last_run_at TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_activities_due ON activities(status, next_run_at);

CREATE TABLE IF NOT EXISTS activity_tags (
    activity_id INTEGER NOT NULL REFERENCES activities(id) ON DELETE CASCADE,
    tag TEXT NOT NULL,
    PRIMARY KEY (activity_id, tag)
);
CREATE INDEX IF NOT EXISTS idx_activity_tags_tag ON activity_tags(tag);

CREATE TABLE IF NOT EXISTS activity_pauses (
    id INTEGER PRIMARY KEY,
    activity_id INTEGER NOT NULL REFERENCES activities(id) ON DELETE CASCADE,
    starts_at TEXT NOT NULL,
    ends_at TEXT NOT NULL,
    reason TEXT,
    created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_activity_pauses_activity ON activity_pauses(activity_id, starts_at);

CREATE TABLE IF NOT EXISTS activity_runs (
    id INTEGER PRIMARY KEY,
    activity_id INTEGER NOT NULL REFERENCES activities(id) ON DELETE CASCADE,
    scheduled_for TEXT NOT NULL,
    started_at TEXT NOT NULL,
    finished_at TEXT,
    event_id INTEGER,
    status TEXT NOT NULL,                 -- running | published | error
    detail TEXT,
    UNIQUE (activity_id, scheduled_for)
);
CREATE INDEX IF NOT EXISTS idx_activity_runs_activity ON activity_runs(activity_id, started_at);
```

Regras duras:
- Tabelas novas entram no `SCHEMA` (constante existente) e as colunas de bancos antigos via
  `add_column`, como o resto do arquivo. Banco novo já nasce completo.
- Datas em texto: o formato do repo (`db::formatar`, RFC3339 com micros e `Z`).
- `ON DELETE CASCADE` depende de `PRAGMA foreign_keys` (já ligado em `db::init`).

### 2.3 JSON público (API e arquivo de topologia)

Atividade (resposta):

```json
{
  "id": 7,
  "slug": "anime-episode-scan",
  "name": "Anime episode scan",
  "description": "publica a busca de episódios novos",
  "action": "publish_event",
  "topic": "anime.scan",
  "payload": {"scope": "all"},
  "headers": {"x-source": "scheduler"},
  "schedule": {"kind": "interval", "interval_minutes": 30},
  "tags": ["anime", "scan"],
  "pauses": [{"starts_at": "2026-10-26T02:00:00Z", "ends_at": "2026-10-26T06:00:00Z", "reason": "manutenção"}],
  "starts_at": "2026-10-26T00:00:00Z",
  "ends_at": null,
  "max_runs": 100,
  "runs_count": 3,
  "status": "active",
  "next_run_at": "2026-10-26T12:30:00Z",
  "last_run_at": "2026-10-26T12:00:00Z",
  "created_at": "2026-10-25T18:00:00Z",
  "updated_at": "2026-10-25T18:00:00Z"
}
```

- `payload` e `headers` são JSON (objeto/array/valor) na borda, guardados como texto no banco.
  `headers` aceita objeto de strings.
- `schedule` é um objeto com `kind` + os campos do tipo. Campos irrelevantes ao tipo devem
  ser rejeitados com 400 (`unsupported_schedule_field`) em vez de ignorados silenciosamente.
- `slug`: `^[a-z0-9][a-z0-9-]{0,63}$`. Se ausente no create, deriva de `name`
  (lowercase, não-alfanumérico → `-`, colapsa hífens, trim), e em colisão acrescenta `-2`,
  `-3`, … até caber em 64 chars. Explícito e já usado → 409 `slug_taken`.
- `tags`: normalizadas (trim, lowercase, sem vazios, sem duplicatas).
- `status`: `active|paused|finished`. `finished` é terminal (não volta por resume).

Requisição (create / PATCH) usa o mesmo formato menos os campos derivados
(`id`, `runs_count`, `next_run_at`, `last_run_at`, `created_at`, `updated_at`).
PATCH é parcial: campo ausente = não mexe; `null` em campo anulável = limpa; `tags`/`pauses`
presentes = substituem o conjunto inteiro.

### 2.4 Semântica de horário (UTC — `src/schedule.rs`)

`fn next_run(activity: &Activity, after: DateTime<Utc>) -> Option<DateTime<Utc>>` devolve o
próximo disparo **estritamente maior** que `after`.

1. `status != "active"` → `None`.
2. `max_runs` definido e `runs_count >= max_runs` → `None`.
3. Candidato pelo tipo:
   - `interval`: base = `last_run_at`, senão `starts_at`, senão `created_at`. Primeiro
     candidato `> after` da progressão `base + k*passo`, com passo em minutos
     (`interval_minutes`) ou em segundos (`interval_seconds`).
   - `once`: `runs_count > 0` → `None`; senão `max(once_at, after + 1µs)` → dispara na hora
     se o horário já passou.
   - `daily`: `at_time` no dia de `after`; se `<= after`, dia seguinte.
   - `weekly`: próxima ocorrência de `weekday` (0=Monday) com `at_time`, `> after`.
   - `monthly`: `day_of_month` no mês de `after`, **clampado** ao último dia do mês
     (31 em fevereiro → 28/29); se `<= after`, mês seguinte (com o mesmo clamp).
4. Janela: candidato `< starts_at` → recomputa a partir de `starts_at - 1µs`;
   candidato `> ends_at` → `None`.
5. Pausas: enquanto o candidato cair dentro de `[starts_at, ends_at)` de alguma pausa,
   recomputa a partir de `ends_at` da pausa que o contém. Pausa que cobriria o fim da janela
   → `None`.
6. Teto de laço: 10 000 iterações de recálculo; ao estourar, devolve `None` e loga `warn`.

Validação da agenda (`fn validate(schedule: &ActivitySchedule) -> Result<(), String>`):
- `kind` ∈ {interval, once, daily, weekly, monthly}.
- `interval`: exatamente um de `interval_minutes` (`1..=525_600`) ou `interval_seconds`
  (`1..=31_536_000`); os dois juntos → `conflicting_interval`, nenhum →
  `invalid_interval_minutes`; demais campos ausentes.
- `once`: `once_at` RFC3339 parseável; demais ausentes.
- `daily`: `at_time` `HH:MM` (00..23 / 00..59); demais ausentes.
- `weekly`: + `weekday` 0..=6; `day_of_month`/`interval_minutes`/`once_at` ausentes.
- `monthly`: + `day_of_month` 1..=31; `weekday`/`interval_minutes`/`once_at` ausentes.
- `starts_at`/`ends_at` parseáveis; `starts_at < ends_at` quando ambos.
- `max_runs >= 1` quando presente. `pauses`: `starts_at < ends_at`.
Mensagens de erro são código estável em snake_case (`invalid_kind`, `invalid_at_time`, …) —
o handler devolve `{"error": "<código>"}` com 400.

### 2.5 Endpoints (`src/api_activities.rs`, montado em `src/api.rs`)

| Método | Rota | Semântica |
|---|---|---|
| POST | `/activities` | cria; 201 com a atividade; 400 validação; 404 `topic_not_found`; 409 `slug_taken` |
| GET | `/activities` | lista; filtros `tag` (repetível, AND), `q` (LIKE em name+description), `status`, `limit` (default 50, máx 200), `offset`; resposta `{"activities":[…],"total":N}` (total = count com o mesmo filtro) |
| GET | `/activities/{id_or_slug}` | uma; 404 `activity_not_found` |
| PATCH | `/activities/{id_or_slug}` | parcial; 200 com a atividade; recomputa `next_run_at` |
| DELETE | `/activities/{id_or_slug}` | 204; apaga tags/pausas/runs em cascata |
| GET | `/activities/{id_or_slug}/runs` | histórico; `limit` (default 50, máx 200) e `offset`; `{"runs":[…],"total":N}`; runs em `started_at` DESC |
| POST | `/activities/{id_or_slug}/run` | publica agora; 202 `{"run":{…},"event_id":N,"deliveries_created":N}` |
| POST | `/activities/{id_or_slug}/pause` | `status=paused`, `next_run_at=NULL`; 200 |
| POST | `/activities/{id_or_slug}/resume` | `status=active`, recomputa `next_run_at`; 400 `activity_finished` se terminal; 200 |

`scheduled_for` do run manual = `db::now()`. Todo erro usa `{"error": "<código>"}`; erro
interno 500 com a mensagem, como `error_internal` já faz.

### 2.6 Ciclo de vida de uma execução (`src/scheduler.rs`)

- Tick a cada **1 s** (`TICK`), mais `shutdown` por `watch::Receiver<bool>`.
- `pub async fn tick_once(pool: &SqlitePool) -> anyhow::Result<usize>`: processa o que está
  vencido (`status='active' AND next_run_at IS NOT NULL AND next_run_at <= now`, ordem
  `next_run_at`, máx **20** por tick, `begin immediate` não é necessário). Devolve quantas
  atividades dispararam. `run()` é só o laço que chama `tick_once` — assim o teste não espera 1 s.
- Claim por UPDATE condicional (`... WHERE id=? AND next_run_at=?`) → quem perder a corrida
  não publica duas vezes.
- Insere `activity_runs` com `status='running'`, `scheduled_for=<next_run_at claimed>`,
  `started_at=now`. `UNIQUE(activity_id, scheduled_for)` garante idempotência do slot.
- Publica sem HTTP e sem assinatura, pela função que a entrada já usa:
  `service::ingest_event(pool, &SubscriberCache::new(), None, &topic, payload_bytes, headers_json, Some(&idempotency), "")`
  com `idempotency = format!("activity:{slug}:{scheduled_for}")`.
- `Ok(accepted)`: run → `published`, `event_id`, `finished_at`; `runs_count += 1`;
  `last_run_at = now`; `next_run_at = next_run(...)` (ou `NULL` + `status='finished'` quando
  teto/fim de janela).
- `Err`: run → `error`, `detail` com a causa, `finished_at`; **não** incrementa `runs_count`;
  avança `next_run_at` igual ao caso feliz (senão a atividade travaria para sempre).
- Tópico inexistente = `error` com `detail='topic_not_found'`.

### 2.7 Seção no arquivo de topologia (`src/routes.rs` + `src/provision.rs`)

`events.json` ganha a chave opcional `activities: [ … ]` (lista, cada item no formato de
criação, com `slug` obrigatório). Ausente = comportamento de hoje (nenhum agendamento criado).

`provision::aplicar` reconcilia: cria a que falta, atualiza a que divergiu
(name/description/topic/payload/headers/schedule/janela/max_runs/tags). **Não** toca
`runs_count`, `next_run_at`, `last_run_at`, `status` — histórico e pausa manual são do banco.
`prune=true` aposenta (`status='paused'`) atividade fora do arquivo. `Summary` ganha
`activities_created` e `activities_updated` (e `activities_pruned` no prune), somados em
`mudou()`.

## 3. Ownership (um dono por caminho)

| Task | Dono dos arquivos |
|---|---|
| T1 | `src/db/migration.rs`, `src/db/activities.rs` (novo), `src/db/mod.rs`, `src/models.rs`, `src/lib.rs`, `tests/activities_db.rs` (novo) |
| T2 | `src/schedule.rs` (novo), `tests/schedule_rules.rs` (novo) |
| T3 | `src/scheduler.rs` (novo) |
| T4 | `src/api_activities.rs` (novo) |
| T5 | `src/dashboard.rs`, `static/dashboard.html` |
| T6 | `src/routes.rs`, `src/provision.rs`, `tests/activities_config.rs` (novo) |
| T7 | `README.md`, `docs/ACTIVITIES.md` (novo), `examples/` |
| T8 | `src/api.rs`, `src/main.rs`, `Cargo.toml` (só `version = "1.1.0"`) |
| T9 | `tests/activities_api.rs`, `tests/scheduler_tick.rs` (novos) |

Proibido fora do seu caminho: criar, editar, reverter ou apagar. Nunca `git add -A`,
`git add .`, `git checkout -- .`, `git reset`, `git push`, `git init`.

## 4. Ondas (dependências)

```
W1: T1                       (contrato de dados)
W2: T2, T5, T7               (engine | dashboard | docs)   — paralelo
W3: T3, T4, T6               (worker | API | config)       — paralelo
W4: T8                       (wiring: router + spawn + versão)
W5: T9                       (testes de API e de tick)
GATE: build + test + clippy + docker build + E2E vivo
```

Cada subagente trabalha no próprio `git worktree`, commita na própria branch
(`task/Tn-*`) e **não** faz merge. O pai mergeia na `main` imediatamente ao receber o
relatório de cada task (merge serializado para não haver duas fusões concorrentes), roda o
gate da wave e só então abre a wave seguinte. Resultado final: tudo na `main`.

## 5. Specs por task

### T1 — schema, modelos e camada de banco
Arquivos: `src/db/migration.rs`, `src/db/activities.rs`, `src/db/mod.rs`, `src/models.rs`,
`src/lib.rs`, `tests/activities_db.rs`.

Entregar:
- Tabelas do §2.2 no `SCHEMA` + índices.
- `src/models.rs`: `ActivitySchedule`, `ActivityPause`, `Activity`, `NewActivityRequest`
  (create/PATCH: todos os campos `Option`, `#[serde(default)]`), `ActivityRun`,
  `ActivitySummary` (listagem enxuta é opcional; a resposta usa `Activity`).
  `Activity` **não** deriva `FromRow` — mapeamento manual no `db` (tags e pausas vêm de
  outras tabelas).
- `src/db/activities.rs` (todas `pub async fn`, `anyhow::Result`), reexportado por `db/mod.rs`:
  `create_activity(pool, &NewActivityRequest) -> Result<Activity>`,
  `get_activity(pool, id_or_slug: &str) -> Result<Option<Activity>>`,
  `list_activities(pool, filter: &ActivityFilter) -> Result<(Vec<Activity>, i64)>`,
  `update_activity(pool, id: i64, &NewActivityRequest) -> Result<Activity>`,
  `delete_activity(pool, id: i64) -> Result<bool>`,
  `set_status(pool, id: i64, status: &str, next_run_at: Option<&str>) -> Result<()>`,
  `set_next_run(pool, id: i64, next_run_at: Option<&str>, status: &str) -> Result<()>`,
  `claim_due(pool, id: i64, expected: &str, now: &str) -> Result<bool>`,
  `insert_run(pool, activity_id: i64, scheduled_for: &str, started_at: &str, status: &str) -> Result<i64>`,
  `finish_run(pool, run_id: i64, status: &str, event_id: Option<i64>, detail: Option<&str>, finished_at: &str) -> Result<()>`,
  `bump_run(pool, id: i64, last_run_at: &str) -> Result<()>`,
  `list_runs(pool, id: i64, limit: i64, offset: i64) -> Result<(Vec<ActivityRun>, i64)>`,
  `due_activities(pool, now: &str, limit: i64) -> Result<Vec<Activity>>`,
  `topic_exists(pool, name: &str) -> Result<bool>`.
- `ActivityFilter { tags: Vec<String>, q: Option<String>, status: Option<String>, limit: i64, offset: i64 }`.
- `slug` derivado/normalizado e tags normalizadas vivem aqui (`slugify`, `unique_slug`).
- `src/lib.rs`: `pub mod schedule;` **não** — esse é da T2. Só o que é seu:
  nenhum `pub mod` novo (o `db` já é módulo). Não toque em `lib.rs` além disso.
- `tests/activities_db.rs`: banco temporário (`db::init` em `tempfile::tempdir`), cobrindo
  create/get by slug e by id, update parcial, delete cascata (tags/pausas/runs somem),
  filtro por tag (AND) e por `q`, `claim_due` (true uma vez, false na segunda),
  `insert_run` duplicado devolve erro, `list_runs` paginado.

Aceite: `cargo test --test activities_db` verde e `cargo check --all-targets` sem erro.

### T2 — engine de horário
Arquivos: `src/schedule.rs` (novo), `tests/schedule_rules.rs` (novo). Registrar
`pub mod schedule;` em `src/lib.rs` — **exceção autorizada**: a linha é sua, nada mais.

Entregar: `next_run`, `validate`, `ScheduleError` (enum com `code() -> &'static str`) e
`first_run(activity, now)` = `next_run(activity, now - 1µs)`.

`tests/schedule_rules.rs` com casos determinísticos (datas fixas, UTC):
- interval 30 min a partir de `last_run_at`; primeiro run a partir de `created_at`.
- once no futuro, once no passado (dispara), once já executado (None).
- daily 03:00 antes/depois do horário no dia; virada de dia/mês/ano.
- weekly segunda 09:00 a partir de uma quarta; mesmo dia antes/depois do horário.
- monthly dia 15; dia 31 em fevereiro (clamp 28/29) e em abril (30); virada de ano.
- janela `starts_at` no futuro empurra o primeiro disparo; `ends_at` no passado → None.
- pausa cobrindo o candidato empurra para depois do fim da pausa; pausa até depois de
  `ends_at` → None.
- `max_runs` atingido → None; `status=paused` → None.
- validação: cada `kind` com campo faltando/extra/fora de faixa devolve o código esperado.

Aceite: `cargo test --test schedule_rules` verde.

### T3 — worker do agendador
Arquivo: `src/scheduler.rs` (novo). Registrar `pub mod scheduler;` em `src/lib.rs`
(exceção autorizada: só a sua linha).

`pub const TICK: Duration = Duration::from_secs(1);`
`pub async fn tick_once(pool: &SqlitePool) -> anyhow::Result<usize>` (§2.6).
`pub async fn run(pool: SqlitePool, shutdown: watch::Receiver<bool>)` — laço `tokio::select!`
entre `TICK` e `shutdown.changed()`, logando `info!` por disparo e `warn!` por erro.
Nunca propague erro do tick para fora do laço (loga e segue).
Aceite: `cargo check --all-targets` sem erro e `cargo build` ok (o teste vem na T9).

### T4 — API CRUD
Arquivo: `src/api_activities.rs` (novo). Use `crate::api::AppState` (não edite `api.rs`).
`pub fn router() -> axum::Router<AppState>` com as rotas do §2.5 (use `Path`, `Query`,
`Json`, `State`; axum 0.8 exige `{param}`).
Regras: validação via `schedule::validate` + `topic_exists`; `next_run_at` recalculado com
`schedule::next_run` após create/update/resume; PATCH preserva campos não enviados; resposta
sempre o objeto completo; erros como `{"error": "<código>"}`; 500 com a mensagem interna.
Aceite: `cargo check --all-targets` sem erro e `cargo build` ok (testes na T9).

### T5 — dashboard
Arquivos: `src/dashboard.rs`, `static/dashboard.html`.
`GET /status` ganha `"activities": [{slug,name,status,next_run_at,last_run_at,runs_count,max_runs,last_run:{status,started_at,detail}|null}]`
(até 50, ordenado por `next_run_at` nulo por último). Sem probe de rede.
Na página, uma seção "Agendamentos" (mesmo estilo/cores atuais, legível no celular em
retrato): nome, quando é o próximo disparo em tempo relativo ("em 12 min"), último
resultado com cor (published/error/paused) e contador `runs_count/max_runs`.
Não mexer no grafo existente além de deixá-lo funcionando.
Aceite: `cargo test --test dashboard` verde e `cargo build` ok.

### T6 — reconciliação do arquivo de topologia
Arquivos: `src/routes.rs`, `src/provision.rs`, `tests/activities_config.rs` (novo).
`EventsConfig` ganha `#[serde(default)] pub activities: Vec<ActivityConfig>`; `ActivityConfig`
espelha `NewActivityRequest` com `slug` obrigatório.
`provision::aplicar` reconcilia como no §2.7 e `Summary` ganha os contadores novos
(somados em `mudou()`). `dry_run` continua sem escrever nada.
`tests/activities_config.rs`: aplicar duas vezes = idempotente (0 criadas na segunda),
atividade alterada no arquivo = 1 update, `dry_run` não cria, `prune` pausa a que saiu do
arquivo e não apaga.
Aceite: `cargo test --test activities_config` verde e `cargo test --test provision` verde.

### T7 — documentação
Arquivos: `README.md`, `docs/ACTIVITIES.md` (novo), `examples/` (novos exemplos).
`docs/ACTIVITIES.md`: conceito, o JSON do §2.3, tabela de rotas do §2.5, semântica dos cinco
tipos de horário com dois exemplos cada, janelas/limite/pausas/tags, histórico, como declarar
no `events.json`, exemplo do caso de uso "busca de episódios a cada 30 min → evento de
lançamento → webhook".
`README.md`: seção curta "Scheduled activities" apontando para o doc + a linha do serviço.
`examples/activities.json` (ou `.jsonc` se o dir já tiver padrão) com a atividade de exemplo.
Aceite: nada de comando; conteúdo conferido contra este contrato (não invente campo).

### T8 — wiring
Arquivos: `src/api.rs`, `src/main.rs`, `Cargo.toml` (só `version = "1.1.0"`).
`api::router`: `.merge(crate::api_activities::router())`.
`main.rs`: depois do dispatcher, `tokio::spawn` de `scheduler::run(pool.clone(), encerrar_rx.clone())`,
com log `info!(tick_secs = scheduler::TICK.as_secs(), "scheduler: enabled")`; incluir a task no desligamento que o arquivo
já faz (o `encerrar_tx` manda `true` e o laço sai).
Aceite: `cargo build`, `cargo test` completo verde.

### T9 — testes de integração
Arquivos: `tests/activities_api.rs`, `tests/scheduler_tick.rs` (novos).
`activities_api.rs`: router com `AppState` de banco temporário (copie o helper de
`tests/integration.rs`), cobrindo create (201/400/404/409), get by id e by slug, list com
filtro de tag e `q`, PATCH parcial (inclusive limpar campo e trocar schedule), DELETE 204 +
404 no get, pause/resume, run manual (202 + evento criado no tópico), runs paginado.
`scheduler_tick.rs`: cria atividade `once` com `once_at` no passado, insere um subscriber
webhook apontando para um listener tokio local (`TcpListener` que responde 200), chama
`tick_once` e prova: 1 disparo, `activity_runs.status='published'` com `event_id`, evento na
tabela `events`, delivery `delivered` no listener, e segundo `tick_once` = 0 disparos.
Cobrir também: tópico inexistente → run `error` e `next_run_at` avançado (atividade não trava);
`max_runs` atingido → `status='finished'`.
Aceite: `cargo test --test activities_api --test scheduler_tick` verde.

## 6. Protocolo de git para o subagente

1. Trabalhe só no worktree indicado no seu prompt (`/home/ravi/projects/event-hub-wt-<task>`),
   na branch indicada. `git status -sb` para confirmar.
2. `export PATH=$HOME/.cargo/bin:$PATH` e, se o build esperar lock:
   `CARGO_TARGET_DIR=/home/ravi/projects/event-hub/target` já está exportado — "Blocking
   waiting for file lock" é normal, espere.
3. Edite apenas os arquivos do seu ownership. Nada de `git add -A`.
4. Rode os comandos de aceite **reais** e cole a saída no relatório (últimas linhas).
5. `git add <seus arquivos>` (lista explícita) e um commit: `feat(activities): <task> — <resumo>`
   (ou `test(activities):`, `docs(activities):`).
6. Não faça merge, não faça push, não apague worktree nem branch.
7. Relatório: `TASK: Tn | STATUS: DONE ou BLOCKED`, arquivos tocados, comandos de aceite com
   saída real, decisões fora do contrato (deveria ser nenhuma), e o hash do commit.
