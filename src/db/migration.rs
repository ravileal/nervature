use anyhow::{Context, Result};
use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteSynchronous};
use sqlx::{Acquire, Executor, SqlitePool};
use std::time::Duration;

const SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS topics (
    id INTEGER PRIMARY KEY,
    name TEXT UNIQUE NOT NULL,
    description TEXT,
    created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS subscribers (
    id INTEGER PRIMARY KEY,
    topic_id INTEGER NOT NULL REFERENCES topics(id),
    name TEXT NOT NULL,
    url TEXT,
    active INTEGER NOT NULL DEFAULT 1,
    secret TEXT,
    max_attempts INTEGER NOT NULL DEFAULT 5,
    backoff_ms INTEGER NOT NULL DEFAULT 30000,
    created_at TEXT NOT NULL,
    kind TEXT NOT NULL DEFAULT 'webhook',
    command TEXT,
    timeout_ms INTEGER,
    output_kind TEXT,
    output_topic TEXT,
    outputs TEXT,
    docker INTEGER NOT NULL DEFAULT 0,
    env TEXT NOT NULL DEFAULT '[]',
    data_dir TEXT
);
CREATE TABLE IF NOT EXISTS events (
    id INTEGER PRIMARY KEY,
    topic_id INTEGER NOT NULL REFERENCES topics(id),
    payload TEXT NOT NULL,
    headers TEXT,
    idempotency_key TEXT,
    received_em TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS deliveries (
    id INTEGER PRIMARY KEY,
    event_id INTEGER NOT NULL REFERENCES events(id),
    subscriber_id INTEGER NOT NULL REFERENCES subscribers(id),
    status TEXT NOT NULL,
    attempts INTEGER NOT NULL DEFAULT 0,
    next_attempt_at TEXT,
    last_error TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS attempts (
    id INTEGER PRIMARY KEY,
    delivery_id INTEGER NOT NULL REFERENCES deliveries(id),
    attempt_number INTEGER NOT NULL,
    status_http INTEGER,
    exit_code INTEGER,
    output TEXT,
    error TEXT,
    ms INTEGER,
    created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_deliveries_updated ON deliveries(updated_at);
CREATE INDEX IF NOT EXISTS idx_deliveries_subscriber ON deliveries(subscriber_id);
CREATE INDEX IF NOT EXISTS idx_attempts_delivery ON attempts(delivery_id);
CREATE INDEX IF NOT EXISTS idx_events_key ON events(idempotency_key);

-- E4: proxy transparente. Uma linha por transacao Leste-Oeste interceptada. METADADOS
-- apenas (decisao do usuario): nada de corpo/payload/token aqui. A retencao acompanha a
-- mesma do hub (`--retention-days`), entao a limpeza automatica ja' cobre esta tabela.
CREATE TABLE IF NOT EXISTS proxied_requests (
    id INTEGER PRIMARY KEY,
    source TEXT NOT NULL,               -- de onde veio (nome do servico ou IP do container)
    destination TEXT NOT NULL,          -- para onde foi (host:porta resolvido)
    method TEXT NOT NULL,
    path TEXT NOT NULL,
    status_http INTEGER,                -- status do response do destino
    request_bytes INTEGER NOT NULL DEFAULT 0,
    response_bytes INTEGER NOT NULL DEFAULT 0,
    ms INTEGER,                         -- duracao da transacao
    error TEXT,                         -- falha de conexao/encaminhamento, se houver
    created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_proxied_created ON proxied_requests(created_at);
CREATE INDEX IF NOT EXISTS idx_proxied_destination ON proxied_requests(destination);
CREATE INDEX IF NOT EXISTS idx_proxied_source ON proxied_requests(source);

-- Scheduled activities: a row describes WHEN to publish and WHERE, never HOW. Delivery
-- (dispatcher, webhook, command, proxy, retry) is untouched: an activity only inserts the
-- event that today arrives through `POST /events/{topic}`.
--   schedule_kind: interval | once | daily | weekly | monthly
--   at_time:       'HH:MM' UTC (daily|weekly|monthly)
--   weekday:       0=Monday .. 6=Sunday (weekly)
--   day_of_month:  1..31, clamped to the last day of short months (monthly)
--   status:        active | paused | finished   (finished is terminal)
CREATE TABLE IF NOT EXISTS activities (
    id INTEGER PRIMARY KEY,
    slug TEXT UNIQUE NOT NULL,
    name TEXT NOT NULL,
    description TEXT,
    action TEXT NOT NULL DEFAULT 'publish_event',
    topic TEXT NOT NULL,
    -- Only `run_pipeline` may leave `topic` empty; the slug of the pipeline it triggers.
    pipeline TEXT,
    payload TEXT NOT NULL DEFAULT '{}',
    headers TEXT,
    schedule_kind TEXT NOT NULL,
    interval_minutes INTEGER,
    interval_seconds INTEGER,
    at_time TEXT,
    weekday INTEGER,
    day_of_month INTEGER,
    once_at TEXT,
    starts_at TEXT,
    ends_at TEXT,
    max_runs INTEGER,
    runs_count INTEGER NOT NULL DEFAULT 0,
    status TEXT NOT NULL DEFAULT 'active',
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

-- One row per delivery attempt of a scheduled slot. `UNIQUE (activity_id, scheduled_for)` is
-- what makes a slot idempotent: losing the claim race cannot record the slot twice.
CREATE TABLE IF NOT EXISTS activity_runs (
    id INTEGER PRIMARY KEY,
    activity_id INTEGER NOT NULL REFERENCES activities(id) ON DELETE CASCADE,
    scheduled_for TEXT NOT NULL,
    started_at TEXT NOT NULL,
    finished_at TEXT,
    event_id INTEGER,
    status TEXT NOT NULL,
    detail TEXT,
    UNIQUE (activity_id, scheduled_for)
);
CREATE INDEX IF NOT EXISTS idx_activity_runs_activity ON activity_runs(activity_id, started_at);

-- Mesh (opt-in): node identity, peers, namespace revisions and sync state.
CREATE TABLE IF NOT EXISTS mesh_node (
    node_id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    namespace TEXT NOT NULL,
    public_key TEXT NOT NULL,
    private_key TEXT NOT NULL,
    app_version TEXT NOT NULL,
    schema_version INTEGER NOT NULL,
    created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS mesh_peers (
    node_id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    namespace TEXT NOT NULL,
    base_url TEXT NOT NULL,
    public_key TEXT NOT NULL DEFAULT '',
    app_version TEXT NOT NULL DEFAULT '',
    schema_version INTEGER NOT NULL DEFAULT 0,
    trust TEXT NOT NULL DEFAULT 'pending',
    last_seen_at TEXT,
    last_error TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS mesh_revisions (
    revision_id TEXT PRIMARY KEY,
    namespace TEXT NOT NULL,
    author_node_id TEXT NOT NULL,
    prev_hash TEXT NOT NULL DEFAULT '',
    body_hash TEXT NOT NULL,
    body_json TEXT NOT NULL,
    schema_version INTEGER NOT NULL,
    app_version TEXT NOT NULL DEFAULT '',
    signature TEXT NOT NULL,
    status TEXT NOT NULL,
    created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_mesh_revisions_namespace_created
    ON mesh_revisions(namespace, created_at);
CREATE TABLE IF NOT EXISTS mesh_namespace_subscriptions (
    namespace TEXT PRIMARY KEY,
    mode TEXT NOT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS mesh_sync_state (
    peer_node_id TEXT NOT NULL,
    namespace TEXT NOT NULL,
    last_seen_revision_id TEXT NOT NULL DEFAULT '',
    last_sync_at TEXT,
    status TEXT NOT NULL DEFAULT '',
    detail TEXT,
    PRIMARY KEY(peer_node_id, namespace)
);
-- Host group (opt-in): single-row snapshot of this node's group runtime state
-- (restart consistency/debug; in-memory GroupGate is authoritative at runtime)
-- plus owner-first pending config keys awaiting the owner's ack.
CREATE TABLE IF NOT EXISTS mesh_group_state (
    node_id TEXT PRIMARY KEY,
    group_id TEXT NOT NULL,
    role TEXT NOT NULL,
    leader_node_id TEXT,
    epoch INTEGER NOT NULL DEFAULT 0,
    state TEXT NOT NULL,
    idle_deadline TEXT,
    updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS mesh_group_pending (
    namespace TEXT NOT NULL,
    revision_id TEXT NOT NULL,
    owner_node_id TEXT NOT NULL DEFAULT '',
    since TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY(namespace, revision_id)
);

-- Desired release for mesh/group rollout (single row, LWW by published_at).
CREATE TABLE IF NOT EXISTS mesh_release (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    version TEXT NOT NULL DEFAULT '',
    image TEXT NOT NULL DEFAULT '',
    sha256 TEXT NOT NULL DEFAULT '',
    notes TEXT NOT NULL DEFAULT '',
    url TEXT NOT NULL DEFAULT '',
    published_by TEXT NOT NULL DEFAULT '',
    published_at TEXT NOT NULL DEFAULT ''
);
INSERT OR IGNORE INTO mesh_release (id) VALUES (1);

-- Fase 2: repo-config GitHub sync mapping + run/audit log.
CREATE TABLE IF NOT EXISTS config_repo_mappings (
    id INTEGER PRIMARY KEY,
    provider TEXT NOT NULL DEFAULT 'github',
    repo TEXT NOT NULL,
    namespace TEXT NOT NULL,
    config_path TEXT NOT NULL DEFAULT '.event-hub.yml',
    enabled INTEGER NOT NULL DEFAULT 1,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(provider, repo)
);
CREATE INDEX IF NOT EXISTS idx_config_repo_mappings_repo
    ON config_repo_mappings(provider, repo);

CREATE TABLE IF NOT EXISTS config_sync_runs (
    id INTEGER PRIMARY KEY,
    provider TEXT NOT NULL,
    repo TEXT NOT NULL,
    namespace TEXT NOT NULL,
    ref_name TEXT,
    sha TEXT NOT NULL,
    config_path TEXT,
    status TEXT NOT NULL,
    summary_json TEXT,
    error TEXT,
    config_body TEXT,
    created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_config_sync_runs_dedupe
    ON config_sync_runs(provider, repo, sha, status);

-- M2a pipelines: the declarative definition (`pipelines`, upserted by slug) and the durable
-- execution history. Status vocabulary:
--   run:  queued | running | succeeded | failed | interrupted
--   step: pending | running | succeeded | failed | interrupted
-- A pipeline that leaves the file is disabled (`enabled = 0`), never deleted, so the FK from the
-- runs survives. `trigger_key` is the idempotency key of the trigger (`activity:<slug>:<slot>` or
-- `manual:<uuid>`).
CREATE TABLE IF NOT EXISTS pipelines (
    id INTEGER PRIMARY KEY,
    slug TEXT UNIQUE NOT NULL,
    name TEXT NOT NULL,
    description TEXT,
    stages TEXT NOT NULL DEFAULT '[]',
    executor_source TEXT,
    default_environment TEXT,
    queue TEXT,
    enabled INTEGER NOT NULL DEFAULT 1,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS pipeline_runs (
    id INTEGER PRIMARY KEY,
    pipeline_id INTEGER NOT NULL REFERENCES pipelines(id),
    trigger TEXT NOT NULL,
    trigger_key TEXT UNIQUE NOT NULL,
    status TEXT NOT NULL,
    input TEXT,
    error TEXT,
    created_at TEXT NOT NULL,
    started_at TEXT,
    finished_at TEXT,
    "commit" TEXT,
    environment TEXT,
    waiting_reason TEXT,
    blocked_on TEXT,
    cancel_requested INTEGER NOT NULL DEFAULT 0,
    cancelled_at TEXT
);
CREATE INDEX IF NOT EXISTS idx_pipeline_runs_pipeline ON pipeline_runs(pipeline_id, created_at);
-- At most one `running` run per pipeline: the worker takes the slot, and a second claim fails at
-- the database instead of on a read-then-write race.
CREATE UNIQUE INDEX IF NOT EXISTS idx_pipeline_runs_one_running
    ON pipeline_runs(pipeline_id) WHERE status = 'running';
CREATE TABLE IF NOT EXISTS pipeline_steps (
    id INTEGER PRIMARY KEY,
    run_id INTEGER NOT NULL REFERENCES pipeline_runs(id),
    idx INTEGER NOT NULL,
    name TEXT NOT NULL,
    command TEXT NOT NULL,
    status TEXT NOT NULL,
    attempts INTEGER NOT NULL DEFAULT 0,
    exit_code INTEGER,
    output TEXT,
    error TEXT,
    created_at TEXT NOT NULL,
    started_at TEXT,
    finished_at TEXT,
    UNIQUE (run_id, idx)
);
CREATE INDEX IF NOT EXISTS idx_pipeline_steps_run ON pipeline_steps(run_id, idx);
CREATE TABLE IF NOT EXISTS pipeline_step_attempts (
    id INTEGER PRIMARY KEY,
    step_id INTEGER NOT NULL REFERENCES pipeline_steps(id),
    attempt INTEGER NOT NULL,
    exit_code INTEGER,
    output TEXT,
    error TEXT,
    ms INTEGER,
    created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_pipeline_step_attempts_step
    ON pipeline_step_attempts(step_id, attempt);

-- CI/CD queue: exclusive resource leases, durable event log and opt-in event subscriptions.
-- Additive schema: old databases keep their runs and gain the tables/columns through migrate().
CREATE TABLE IF NOT EXISTS pipeline_run_locks (
    resource TEXT PRIMARY KEY,
    run_id INTEGER NOT NULL,
    acquired_at TEXT NOT NULL,
    renewed_at TEXT NOT NULL,
    expires_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_pipeline_run_locks_run
    ON pipeline_run_locks(run_id);
CREATE TABLE IF NOT EXISTS pipeline_run_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ts TEXT NOT NULL,
    type TEXT NOT NULL,
    run_id INTEGER,
    pipeline TEXT,
    service TEXT,
    stack TEXT,
    environment TEXT,
    "commit" TEXT,
    stage TEXT,
    status TEXT,
    error TEXT,
    code TEXT,
    payload TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_pipeline_run_events_run
    ON pipeline_run_events(run_id);
CREATE INDEX IF NOT EXISTS idx_pipeline_run_events_type
    ON pipeline_run_events(type);
CREATE TABLE IF NOT EXISTS pipeline_event_subscriptions (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    name TEXT,
    channel_kind TEXT NOT NULL CHECK(channel_kind IN ('chat','http')),
    channel TEXT NOT NULL,
    filters TEXT NOT NULL DEFAULT '{}',
    secret TEXT,
    enabled INTEGER NOT NULL DEFAULT 1,
    idempotency_key TEXT UNIQUE,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS pipeline_event_deliveries (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    subscription_id INTEGER NOT NULL,
    event_id INTEGER NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending',
    attempts INTEGER NOT NULL DEFAULT 0,
    last_error TEXT,
    created_at TEXT NOT NULL,
    delivered_at TEXT,
    UNIQUE(subscription_id, event_id)
);

CREATE TABLE IF NOT EXISTS ephemeral_services (
    name TEXT PRIMARY KEY,
    namespace TEXT NOT NULL,
    config_json TEXT NOT NULL,
    state TEXT NOT NULL,
    last_access_at TEXT,
    last_started_at TEXT,
    last_stopped_at TEXT,
    last_error TEXT,
    updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_ephemeral_services_namespace
    ON ephemeral_services(namespace);

-- Chat nativo: historico por canal, com id crescente dentro do canal. O id e
-- atribuido em transacao (ver db::agent_chat::insert_message), nunca pelo cliente.
CREATE TABLE IF NOT EXISTS agent_chat_messages (
    id INTEGER NOT NULL,
    channel TEXT NOT NULL,
    from_name TEXT NOT NULL,
    type TEXT NOT NULL,
    payload TEXT NOT NULL,
    ts TEXT NOT NULL,
    PRIMARY KEY (channel, id)
);
CREATE INDEX IF NOT EXISTS idx_agent_chat_channel_id
    ON agent_chat_messages(channel, id);

-- Proto2: high-water de id por canal. Ids nunca sao reutilizados, nem quando a
-- retencao apaga todas as linhas do canal; o proximo id sai daqui (mesma
-- transacao do INSERT), nunca de MAX(id). A retencao nao toca esta tabela.
CREATE TABLE IF NOT EXISTS agent_chat_seq (
    channel TEXT PRIMARY KEY,
    high_water INTEGER NOT NULL
);
-- Backfill SOMENTE na criacao da linha: um canal pre-existente comeca do maior
-- id ja gravado. `DO NOTHING` garante que rodar o init de novo (inclusive com o
-- canal ja esvaziado pela retencao) nunca regride o high-water.
INSERT INTO agent_chat_seq(channel, high_water)
    SELECT channel, MAX(id) FROM agent_chat_messages GROUP BY channel
    ON CONFLICT(channel) DO NOTHING;

-- Proto2: watermark de ack por (canal, nome). `ack_id` e o maior id confirmado
-- processado pelo consumidor daquele nome; monotonicidade e regra do hub.
CREATE TABLE IF NOT EXISTS agent_chat_cursors (
    channel TEXT NOT NULL,
    name TEXT NOT NULL,
    ack_id INTEGER NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (channel, name)
);

-- Fontes externas de manifesto (`nrv pipeline run --from`/`nrv update`). PK por nome
-- logico; a linha fixa origem, ref, caminho e o SHA-256 do manifesto aplicado.
CREATE TABLE IF NOT EXISTS nerv_sources (
    name TEXT PRIMARY KEY,
    kind TEXT NOT NULL,
    source TEXT NOT NULL,
    git_ref TEXT NOT NULL DEFAULT '',
    manifest_path TEXT NOT NULL DEFAULT '',
    hash TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
"#;

/// E13 etapa 2 — o PAYLOAD das requests.
///
/// Decisao do usuario: salvar o payload. O teto e' obrigatorio, e nao por preciosismo: uma
/// unica chamada medida carregou **44.420 B** (um magnet com CREDENCIAL DE TRACKER). Guardar
/// corpo sem limite incharia o banco e armazenaria segredo de terceiro.
///
/// Desenho (aplicado via `add_column`, o padrao idempotente do arquivo):
///   - `request_body` / `response_body`: o corpo ATE' o teto (`max_body_bytes`), ou NULL se a
///     rota nao esta' na lista de captura.
///   - `request_body_hash` / `response_body_hash`: SHA-256 do corpo **COMPLETO**. Permite provar
///     integridade e comparar duas transacoes sem guardar o conteudo — e e' o que permite dizer
///     "truncado, mas sei exatamente o que era".
///   - `request_truncated` / `response_truncated`: 1 quando o corpo passou do teto.
///   - `body_encoding`: como o corpo foi guardado (`utf8` ou `base64`, para binario).
///
/// A captura e' OPT-IN POR ROTA (`capture_body` na config), no mesmo padrao de
/// LITEFIN_PLUGIN/SABLIER/BUS: o padrao continua sendo "so' metadados".
/// E13 etapa 3/4 — o INDICE da correlacao.
///
/// `correlation_key` guarda o valor que ancora o trace (o `tvdbId`, por exemplo) e
/// `correlation_kind` diz de que TIPO ele e' (`tvdb`, `episode`, `torrent`, `path`). Os dois
/// juntos formam a chave composta: so' o valor nao basta, porque `1` pode ser tvdbId de uma
/// coisa e id interno de outra.
///
/// O indice e' sobre o PAR (kind, key): a pergunta da correlacao e' sempre
/// "todas as transacoes deste titulo", nao "todas com este numero solto".
const INDICE_CORRELACAO: &str = r#"
CREATE INDEX IF NOT EXISTS idx_proxied_correlacao
    ON proxied_requests(correlation_kind, correlation_key);
"#;

/// Recria `subscribers` with `url` opcional, preservando the dados. Necessario
/// because the SQLite not remove NOT NULL via ALTER TABLE.
const RECRIAR_ASSINANTES: &str = r#"
CREATE TABLE subscribers_new (
    id INTEGER PRIMARY KEY,
    topic_id INTEGER NOT NULL REFERENCES topics(id),
    name TEXT NOT NULL,
    url TEXT,
    active INTEGER NOT NULL DEFAULT 1,
    secret TEXT,
    max_attempts INTEGER NOT NULL DEFAULT 5,
    backoff_ms INTEGER NOT NULL DEFAULT 30000,
    created_at TEXT NOT NULL,
    kind TEXT NOT NULL DEFAULT 'webhook',
    command TEXT,
    timeout_ms INTEGER,
    output_kind TEXT,
    output_topic TEXT,
    outputs TEXT,
    docker INTEGER NOT NULL DEFAULT 0,
    env TEXT NOT NULL DEFAULT '[]',
    data_dir TEXT
);
INSERT INTO subscribers_new
    (id, topic_id, name, url, active, secret, max_attempts, backoff_ms, created_at, kind, command, timeout_ms, output_kind, output_topic, outputs, docker, env, data_dir)
    SELECT id, topic_id, name, url, active, secret, max_attempts, backoff_ms, created_at, kind, command, timeout_ms, output_kind, output_topic, outputs,
           COALESCE(docker, 0), COALESCE(env, '[]'), data_dir
    FROM subscribers;
DROP TABLE subscribers;
ALTER TABLE subscribers_new RENAME TO subscribers;
"#;

pub async fn init(path: &str) -> Result<SqlitePool> {
    let opcoes = SqliteConnectOptions::new()
        .filename(path)
        .create_if_missing(true)
        .journal_mode(SqliteJournalMode::Wal)
        .synchronous(SqliteSynchronous::Normal)
        .foreign_keys(true)
        .busy_timeout(Duration::from_secs(5));

    let pool = SqlitePoolOptions::new()
        .max_connections(5)
        .connect_with(opcoes)
        .await
        .with_context(|| format!("abrindo sqlite in {path}"))?;

    sqlx::raw_sql(SCHEMA)
        .execute(&pool)
        .await
        .context("aplicando schema")?;

    migrate(&pool).await?;

    Ok(pool)
}

/// Migracoes aditivas, idempotentes: bancos novos already nascem in the formato final
/// (the schema acima) and bancos antigos ganham the colunas/variacoes abaixo.
async fn migrate(pool: &SqlitePool) -> Result<()> {
    add_column(
        pool,
        "subscribers",
        "kind",
        "TEXT NOT NULL DEFAULT 'webhook'",
    )
    .await?;
    add_column(pool, "subscribers", "command", "TEXT").await?;
    add_column(pool, "subscribers", "timeout_ms", "INTEGER").await?;
    // Ferramenta de output do command (hoje: `stream` + tópico de destino).
    add_column(pool, "subscribers", "output_kind", "TEXT").await?;
    add_column(pool, "subscribers", "output_topic", "TEXT").await?;
    // Outputs declarativos: JSON array `[{"kind":"event"|"stream","topic":"..."}]`. O par acima
    // fica como compatibilidade de leitura para linhas escritas antes desta coluna existir.
    add_column(pool, "subscribers", "outputs", "TEXT").await?;
    add_column(
        pool,
        "pipelines",
        "environments",
        "TEXT NOT NULL DEFAULT '{}'",
    )
    .await?;
    add_column(pool, "pipelines", "executor_source", "TEXT").await?;
    // Queue config persisted alongside the pipeline row (scheduler reads it after boot).
    add_column(pool, "pipelines", "queue", "TEXT").await?;
    add_column(pool, "pipelines", "default_environment", "TEXT").await?;
    // TEL-1: structured container telemetry JSON per step/attempt.
    add_column(pool, "pipeline_steps", "telemetry", "TEXT").await?;
    add_column(pool, "pipeline_step_attempts", "telemetry", "TEXT").await?;
    // FB-1: generic granular progress snapshot JSON per step (nullable: legacy
    // steps and non-builtin commands have none).
    add_column(pool, "pipeline_steps", "progress", "TEXT").await?;
    // CI/CD queue: additive columns on existing pipeline_runs rows.
    add_column(pool, "pipeline_runs", "commit", "TEXT").await?;
    add_column(pool, "pipeline_runs", "environment", "TEXT").await?;
    add_column(pool, "pipeline_runs", "waiting_reason", "TEXT").await?;
    add_column(pool, "pipeline_runs", "blocked_on", "TEXT").await?;
    add_column(
        pool,
        "pipeline_runs",
        "cancel_requested",
        "INTEGER NOT NULL DEFAULT 0",
    )
    .await?;
    add_column(pool, "pipeline_runs", "cancelled_at", "TEXT").await?;
    add_column(pool, "mesh_group_state", "preferred_leader_id", "TEXT").await?;
    add_column(pool, "attempts", "exit_code", "INTEGER").await?;
    add_column(pool, "attempts", "output", "TEXT").await?;
    // E13 etapa 2: o payload das transacoes interceptadas.
    add_column(pool, "proxied_requests", "request_body", "TEXT").await?;
    add_column(pool, "proxied_requests", "response_body", "TEXT").await?;
    add_column(pool, "proxied_requests", "request_body_hash", "TEXT").await?;
    add_column(pool, "proxied_requests", "response_body_hash", "TEXT").await?;
    add_column(
        pool,
        "proxied_requests",
        "request_truncated",
        "INTEGER NOT NULL DEFAULT 0",
    )
    .await?;
    add_column(
        pool,
        "proxied_requests",
        "response_truncated",
        "INTEGER NOT NULL DEFAULT 0",
    )
    .await?;
    add_column(pool, "proxied_requests", "body_encoding", "TEXT").await?;
    // E13 etapa 3/4: os valores extraidos do corpo e a chave de correlacao que eles formam.
    add_column(pool, "proxied_requests", "correlation_key", "TEXT").await?;
    add_column(pool, "proxied_requests", "correlation_kind", "TEXT").await?;
    add_column(pool, "proxied_requests", "extracted", "TEXT").await?;
    // Scheduled activities: the four tables are new, so a fresh database is born complete from
    // SCHEMA above. The columns below are re-asserted here anyway, following the idempotent
    // pattern of this file, so a database that already carries a partial `activities` table
    // converges instead of failing at query time.
    //
    // Only columns that ALTER TABLE can actually add are listed: SQLite refuses a UNIQUE or
    // PRIMARY KEY column and a NOT NULL column without a default. `id`, `slug`, `name`, `topic`,
    // `schedule_kind`, `created_at` and `updated_at` therefore stay schema-only — repairing those
    // would mean rebuilding the table, and no released version created `activities` without them.
    if table_exists(pool, "activities").await? {
        for (column, definicao) in [
            ("description", "TEXT"),
            ("action", "TEXT NOT NULL DEFAULT 'publish_event'"),
            ("pipeline", "TEXT"),
            ("payload", "TEXT NOT NULL DEFAULT '{}'"),
            ("headers", "TEXT"),
            ("interval_minutes", "INTEGER"),
            ("interval_seconds", "INTEGER"),
            ("at_time", "TEXT"),
            ("weekday", "INTEGER"),
            ("day_of_month", "INTEGER"),
            ("once_at", "TEXT"),
            ("starts_at", "TEXT"),
            ("ends_at", "TEXT"),
            ("max_runs", "INTEGER"),
            ("runs_count", "INTEGER NOT NULL DEFAULT 0"),
            ("status", "TEXT NOT NULL DEFAULT 'active'"),
            ("next_run_at", "TEXT"),
            ("last_run_at", "TEXT"),
        ] {
            add_column(pool, "activities", column, definicao).await?;
        }
    }
    // `reason` is the only nullable column that could ever be missing from `activity_pauses`.
    if table_exists(pool, "activity_pauses").await? {
        add_column(pool, "activity_pauses", "reason", "TEXT").await?;
    }
    sqlx::raw_sql(INDICE_CORRELACAO).execute(pool).await?;
    // Ensure docker/env exist BEFORE make_url_optional rebuilds `subscribers`, so the rebuild
    // (which now carries those columns) can copy their values instead of dropping them.
    add_column(pool, "subscribers", "docker", "INTEGER NOT NULL DEFAULT 0").await?;
    add_column(pool, "subscribers", "env", "TEXT NOT NULL DEFAULT '[]'").await?;
    add_column(pool, "subscribers", "data_dir", "TEXT").await?;
    make_url_optional(pool).await?;
    rename_legacy_columns(pool).await?;
    // Subscribers that declare `docker: true` get the socket and the stack dir in the executor.
    // Added after `make_url_optional` (which rebuilds the table on old databases) so the column
    // is not dropped by that rebuild.
    add_column(pool, "subscribers", "docker", "INTEGER NOT NULL DEFAULT 0").await?;
    // Per-subscriber env (M2d): JSON array of hub env var names.
    add_column(pool, "subscribers", "env", "TEXT NOT NULL DEFAULT '[]'").await?;
    // Fase 3: stores applied config body for rollback (only when applied and small enough).
    add_column(pool, "config_sync_runs", "config_body", "TEXT").await?;
    Ok(())
}

/// Renomeia as colunas que nasceram em PT na primeira versao do schema (a nomenclatura do
/// projeto e ingles). Idempotente e restrito a bancos antigos: so age quando a coluna velha
/// ainda existe, entao banco novo (que ja nasce com os nomes novos) nao faz nada.
///
/// O indice `idx_deliveries_status_next` tambem mora aqui, e NAO no schema acima: ele cita
/// `next_attempt_at`, uma coluna renomeada. No schema ele rodaria antes deste rename e um
/// banco antigo (com `proxima_attempt_em`) quebraria o boot com "no such column".
async fn rename_legacy_columns(pool: &SqlitePool) -> Result<()> {
    for (table, old, new) in [
        ("deliveries", "proxima_attempt_em", "next_attempt_at"),
        ("deliveries", "ultimo_error", "last_error"),
    ] {
        if !column_exists(pool, table, old).await? {
            continue;
        }
        let sql = format!("ALTER TABLE {table} RENAME COLUMN {old} TO {new}");
        sqlx::raw_sql(&sql)
            .execute(pool)
            .await
            .with_context(|| format!("renaming {table}.{old} -> {new}"))?;
    }
    // o indice antigo carregava o nome da coluna velha; recria com o nome novo
    sqlx::raw_sql(
        "DROP INDEX IF EXISTS idx_deliveries_status_proxima;
         CREATE INDEX IF NOT EXISTS idx_deliveries_status_next
             ON deliveries(status, next_attempt_at);",
    )
    .execute(pool)
    .await
    .context("recriando o indice idx_deliveries_status_next")?;
    Ok(())
}

async fn add_column(pool: &SqlitePool, table: &str, column: &str, definicao: &str) -> Result<()> {
    if column_exists(pool, table, column).await? {
        return Ok(());
    }
    let sql = format!("ALTER TABLE {table} ADD COLUMN \"{column}\" {definicao}");
    sqlx::raw_sql(&sql)
        .execute(pool)
        .await
        .with_context(|| format!("adicionando column {table}.{column}"))?;
    Ok(())
}

async fn table_exists(pool: &SqlitePool, table: &str) -> Result<bool> {
    let total: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = ?")
            .bind(table)
            .fetch_one(pool)
            .await
            .with_context(|| format!("inspecionando tabela {table}"))?;
    Ok(total > 0)
}

async fn column_exists(pool: &SqlitePool, table: &str, column: &str) -> Result<bool> {
    let total: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM pragma_table_info(?) WHERE name = ?")
        .bind(table)
        .bind(column)
        .fetch_one(pool)
        .await
        .with_context(|| format!("inspecionando colunas of {table}"))?;
    Ok(total > 0)
}

async fn url_e_obrigatoria(pool: &SqlitePool) -> Result<bool> {
    let notnull: i64 = sqlx::query_scalar(
        "SELECT COALESCE(MAX(\"notnull\"), 0) FROM pragma_table_info('subscribers') WHERE name = 'url'",
    )
    .fetch_one(pool)
    .await
    .context("inspecionando subscribers.url")?;
    Ok(notnull != 0)
}

async fn make_url_optional(pool: &SqlitePool) -> Result<()> {
    if !url_e_obrigatoria(pool).await? {
        return Ok(());
    }

    let mut conn = pool.acquire().await?;
    conn.execute("PRAGMA foreign_keys = OFF").await?;

    let result = async {
        let mut tx = conn.begin().await?;
        sqlx::raw_sql(RECRIAR_ASSINANTES)
            .execute(&mut *tx)
            .await
            .context("recriando subscribers")?;
        tx.commit().await?;
        Ok::<(), anyhow::Error>(())
    }
    .await;

    let _ = conn.execute("PRAGMA foreign_keys = ON").await;

    result.context("tornando subscribers.url opcional")
}
