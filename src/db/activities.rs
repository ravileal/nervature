//! Persistence for scheduled activities.
//!
//! An activity row only says WHEN to publish and WHERE. The delivery path
//! (dispatcher/webhook/command/proxy/retry) is not touched: the scheduler inserts the same event
//! that arrives today through `POST /events/{topic}`.
//!
//! Mapping is manual on purpose: `Activity` carries `tags` (from `activity_tags`) and `pauses`
//! (from `activity_pauses`), so it cannot derive `FromRow`. Each read loads the row, then the two
//! child sets in one batched query per table.

use anyhow::{anyhow, bail, Context, Result};
use chrono::Utc;
use sqlx::{QueryBuilder, Sqlite, SqliteConnection, SqlitePool};
use std::collections::{HashMap, HashSet};
use tracing::warn;

use super::{formatar, now};
use crate::models::{
    merge_clearable, Activity, ActivityFilter, ActivityPause, ActivityRun, ActivitySchedule,
    NewActivityRequest,
};

/// Longest slug the contract allows (`^[a-z0-9][a-z0-9-]{0,63}$`).
pub const SLUG_MAX: usize = 64;

/// Attempts when de-duplicating a slug (`-2` … `-N`).
const SLUG_ATTEMPTS: usize = 10_000;

// ---------------------------------------------------------------------------------------------
// Marker errors.
//
// `create_activity`/`update_activity` need to tell the API layer *why* they refused, and the API
// maps each of these to a status code (§2.5): `SlugTaken` → 409 `slug_taken`, `ActivityNotFound`
// → 404 `activity_not_found`. Any other error is internal.
// ---------------------------------------------------------------------------------------------

/// An explicit slug is already used by another activity.
#[derive(Debug, Clone)]
pub struct SlugTaken(pub String);

impl std::fmt::Display for SlugTaken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "slug_taken: {}", self.0)
    }
}

impl std::error::Error for SlugTaken {}

/// No activity with that id or slug.
#[derive(Debug, Clone, Copy)]
pub struct ActivityNotFound;

impl std::fmt::Display for ActivityNotFound {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "activity_not_found")
    }
}

impl std::error::Error for ActivityNotFound {}

/// True when the error chain carries a `SlugTaken` marker.
pub fn is_slug_taken(err: &anyhow::Error) -> bool {
    err.downcast_ref::<SlugTaken>().is_some()
}

/// True when the error chain carries an `ActivityNotFound` marker.
pub fn is_not_found(err: &anyhow::Error) -> bool {
    err.downcast_ref::<ActivityNotFound>().is_some()
}

// ---------------------------------------------------------------------------------------------
// Slug and tag normalization (the API never does this itself: one implementation, here).
// ---------------------------------------------------------------------------------------------

/// Derives a slug from a free-text name: lowercase, every non-alphanumeric run becomes a single
/// `-`, leading/trailing hyphens trimmed, truncated to 64 chars.
///
/// A name with no usable characters at all (e.g. `"???"`) still has to produce something a NOT
/// NULL UNIQUE column accepts, so it falls back to `activity` (de-duplicated later by
/// `unique_slug`).
pub fn slugify(name: &str) -> String {
    let mut out = String::with_capacity(name.len());
    let mut pending_dash = false;
    for ch in name.chars() {
        let lower = ch.to_ascii_lowercase();
        if lower.is_ascii_alphanumeric() {
            if pending_dash && !out.is_empty() {
                out.push('-');
            }
            pending_dash = false;
            out.push(lower);
        } else if !out.is_empty() {
            pending_dash = true;
        }
    }
    let base = truncate_slug(&out, SLUG_MAX);
    if base.is_empty() {
        "activity".to_string()
    } else {
        base
    }
}

/// Truncates at `max` bytes trimming any hyphen left dangling at the cut. ASCII-only input, so
/// byte length and char length agree.
fn truncate_slug(value: &str, max: usize) -> String {
    let mut cut = value;
    if cut.len() > max {
        cut = &cut[..max];
    }
    cut.trim_end_matches('-').to_string()
}

/// True when some activity already owns this slug.
pub async fn slug_exists(pool: &SqlitePool, slug: &str) -> Result<bool> {
    let found: Option<i64> = sqlx::query_scalar("SELECT id FROM activities WHERE slug = ?")
        .bind(slug)
        .fetch_optional(pool)
        .await
        .context("checando slug")?;
    Ok(found.is_some())
}

/// Returns `base` when it is free, otherwise `base-2`, `base-3`, … still fitting in 64 chars.
pub async fn unique_slug(pool: &SqlitePool, base: &str) -> Result<String> {
    let base = truncate_slug(base, SLUG_MAX);
    let base = if base.is_empty() {
        "activity".to_string()
    } else {
        base
    };
    if !slug_exists(pool, &base).await? {
        return Ok(base);
    }
    for n in 2..=SLUG_ATTEMPTS {
        let suffix = format!("-{n}");
        let stem = truncate_slug(&base, SLUG_MAX - suffix.len());
        // A one-char base truncated to nothing would yield "-2", which fails the slug regex.
        let stem = if stem.is_empty() {
            "activity".to_string()
        } else {
            stem
        };
        let candidate = format!("{stem}{suffix}");
        if !slug_exists(pool, &candidate).await? {
            return Ok(candidate);
        }
    }
    bail!("slug_exhausted: {base}")
}

/// Normalizes tags: trim, lowercase, drop empties, drop duplicates, keep first-seen order.
pub fn normalize_tags<I, S>(tags: I) -> Vec<String>
where
    I: IntoIterator<Item = S>,
    S: AsRef<str>,
{
    let mut out: Vec<String> = Vec::new();
    for tag in tags {
        let tag = tag.as_ref().trim().to_lowercase();
        if tag.is_empty() || out.contains(&tag) {
            continue;
        }
        out.push(tag);
    }
    out
}

// ---------------------------------------------------------------------------------------------
// Row mapping.
// ---------------------------------------------------------------------------------------------

#[derive(Debug, sqlx::FromRow)]
struct ActivityRow {
    id: i64,
    slug: String,
    name: String,
    description: Option<String>,
    action: String,
    topic: String,
    pipeline: Option<String>,
    payload: String,
    headers: Option<String>,
    schedule_kind: String,
    interval_minutes: Option<i64>,
    interval_seconds: Option<i64>,
    at_time: Option<String>,
    weekday: Option<i64>,
    day_of_month: Option<i64>,
    once_at: Option<String>,
    starts_at: Option<String>,
    ends_at: Option<String>,
    max_runs: Option<i64>,
    runs_count: i64,
    status: String,
    next_run_at: Option<String>,
    last_run_at: Option<String>,
    created_at: String,
    updated_at: String,
}

const ACTIVITY_COLUMNS: &str = "a.id, a.slug, a.name, a.description, a.action, a.topic, \
     a.pipeline, a.payload, a.headers, a.schedule_kind, a.interval_minutes, a.interval_seconds, \
     a.at_time, a.weekday, a.day_of_month, a.once_at, a.starts_at, a.ends_at, a.max_runs, a.runs_count, a.status, \
     a.next_run_at, a.last_run_at, a.created_at, a.updated_at";

/// `payload` is a JSON value in the API and text in the bank. A row that somehow holds something
/// that is not JSON is kept verbatim as a JSON string rather than silently dropped.
fn payload_value(text: &str) -> serde_json::Value {
    serde_json::from_str(text).unwrap_or_else(|_| serde_json::Value::String(text.to_string()))
}

fn headers_value(text: Option<String>) -> Option<serde_json::Value> {
    let raw = text?;
    match serde_json::from_str::<serde_json::Value>(&raw) {
        Ok(serde_json::Value::Null) => None,
        Ok(value) => Some(value),
        Err(_) => Some(serde_json::Value::String(raw)),
    }
}

/// `None` and `null` both mean "no headers" in the column; anything else is serialized.
fn headers_text(value: Option<&serde_json::Value>) -> Option<String> {
    match value {
        None | Some(serde_json::Value::Null) => None,
        Some(value) => Some(json_text(value)),
    }
}

fn json_text(value: &serde_json::Value) -> String {
    serde_json::to_string(value).unwrap_or_else(|_| "{}".to_string())
}

fn schedule_from(row: &ActivityRow) -> ActivitySchedule {
    ActivitySchedule {
        kind: row.schedule_kind.clone(),
        interval_minutes: row.interval_minutes,
        interval_seconds: row.interval_seconds,
        at_time: row.at_time.clone(),
        weekday: row.weekday,
        day_of_month: row.day_of_month,
        once_at: row.once_at.clone(),
    }
}

fn activity_from(
    row: ActivityRow,
    tags: &mut HashMap<i64, Vec<String>>,
    pauses: &mut HashMap<i64, Vec<ActivityPause>>,
) -> Activity {
    Activity {
        payload: payload_value(&row.payload),
        headers: headers_value(row.headers.clone()),
        schedule: schedule_from(&row),
        tags: tags.remove(&row.id).unwrap_or_default(),
        pauses: pauses.remove(&row.id).unwrap_or_default(),
        id: row.id,
        slug: row.slug,
        name: row.name,
        description: row.description,
        action: row.action,
        topic: row.topic,
        pipeline: row.pipeline,
        starts_at: row.starts_at,
        ends_at: row.ends_at,
        max_runs: row.max_runs,
        runs_count: row.runs_count,
        status: row.status,
        next_run_at: row.next_run_at,
        last_run_at: row.last_run_at,
        created_at: row.created_at,
        updated_at: row.updated_at,
    }
}

/// Loads tags and pauses for `rows` in two batched queries and turns the rows into activities.
async fn decorate(pool: &SqlitePool, rows: Vec<ActivityRow>) -> Result<Vec<Activity>> {
    if rows.is_empty() {
        return Ok(Vec::new());
    }
    let ids: Vec<i64> = rows.iter().map(|row| row.id).collect();

    let mut tag_qb = QueryBuilder::<Sqlite>::new(
        "SELECT activity_id, tag FROM activity_tags WHERE activity_id IN (",
    );
    {
        let mut separated = tag_qb.separated(", ");
        for id in &ids {
            separated.push_bind(*id);
        }
    }
    tag_qb.push(") ORDER BY activity_id, tag");
    let tag_rows = tag_qb
        .build_query_as::<(i64, String)>()
        .fetch_all(pool)
        .await
        .context("carregando tags")?;

    let mut pause_qb = QueryBuilder::<Sqlite>::new(
        "SELECT activity_id, starts_at, ends_at, reason FROM activity_pauses \
         WHERE activity_id IN (",
    );
    {
        let mut separated = pause_qb.separated(", ");
        for id in &ids {
            separated.push_bind(*id);
        }
    }
    pause_qb.push(") ORDER BY activity_id, starts_at, id");
    let pause_rows = pause_qb
        .build_query_as::<(i64, String, String, Option<String>)>()
        .fetch_all(pool)
        .await
        .context("carregando pausas")?;

    let mut tags: HashMap<i64, Vec<String>> = HashMap::new();
    for (activity_id, tag) in tag_rows {
        tags.entry(activity_id).or_default().push(tag);
    }

    let mut pauses: HashMap<i64, Vec<ActivityPause>> = HashMap::new();
    for (activity_id, starts_at, ends_at, reason) in pause_rows {
        pauses.entry(activity_id).or_default().push(ActivityPause {
            starts_at,
            ends_at,
            reason,
        });
    }

    Ok(rows
        .into_iter()
        .map(|row| activity_from(row, &mut tags, &mut pauses))
        .collect())
}

// ---------------------------------------------------------------------------------------------
// Child tables (replaced as a whole whenever the request carries them).
// ---------------------------------------------------------------------------------------------

async fn write_tags(conn: &mut SqliteConnection, activity_id: i64, tags: &[String]) -> Result<()> {
    sqlx::query("DELETE FROM activity_tags WHERE activity_id = ?")
        .bind(activity_id)
        .execute(&mut *conn)
        .await
        .context("limpando tags of the activity")?;
    for tag in tags {
        sqlx::query("INSERT INTO activity_tags (activity_id, tag) VALUES (?, ?)")
            .bind(activity_id)
            .bind(tag)
            .execute(&mut *conn)
            .await
            .context("inserindo tag of the activity")?;
    }
    Ok(())
}

async fn write_pauses(
    conn: &mut SqliteConnection,
    activity_id: i64,
    pauses: &[ActivityPause],
) -> Result<()> {
    let created_at = now();
    sqlx::query("DELETE FROM activity_pauses WHERE activity_id = ?")
        .bind(activity_id)
        .execute(&mut *conn)
        .await
        .context("limpando pausas of the activity")?;
    for pause in pauses {
        sqlx::query(
            "INSERT INTO activity_pauses (activity_id, starts_at, ends_at, reason, created_at) \
             VALUES (?, ?, ?, ?, ?)",
        )
        .bind(activity_id)
        .bind(&pause.starts_at)
        .bind(&pause.ends_at)
        .bind(&pause.reason)
        .bind(&created_at)
        .execute(&mut *conn)
        .await
        .context("inserindo pausa of the activity")?;
    }
    Ok(())
}

// ---------------------------------------------------------------------------------------------
// Reads.
// ---------------------------------------------------------------------------------------------

/// Loads one activity by id or by slug. A numeric string matches the id first, then a slug that
/// happens to look like a number.
pub async fn get_activity(pool: &SqlitePool, id_or_slug: &str) -> Result<Option<Activity>> {
    let as_id: i64 = id_or_slug.trim().parse().unwrap_or(-1);
    let sql = format!(
        "SELECT {ACTIVITY_COLUMNS} FROM activities a \
         WHERE a.id = ? OR a.slug = ? \
         ORDER BY CASE WHEN a.id = ? THEN 0 ELSE 1 END LIMIT 1"
    );
    let row = sqlx::query_as::<_, ActivityRow>(&sql)
        .bind(as_id)
        .bind(id_or_slug)
        .bind(as_id)
        .fetch_optional(pool)
        .await
        .context("buscando activity")?;
    let Some(row) = row else {
        return Ok(None);
    };
    let mut activities = decorate(pool, vec![row]).await?;
    Ok(activities.pop())
}

async fn load_by_id(pool: &SqlitePool, id: i64) -> Result<Option<Activity>> {
    let sql = format!("SELECT {ACTIVITY_COLUMNS} FROM activities a WHERE a.id = ?");
    let row = sqlx::query_as::<_, ActivityRow>(&sql)
        .bind(id)
        .fetch_optional(pool)
        .await
        .context("buscando activity by id")?;
    let Some(row) = row else {
        return Ok(None);
    };
    let mut activities = decorate(pool, vec![row]).await?;
    Ok(activities.pop())
}

fn push_filters(qb: &mut QueryBuilder<'_, Sqlite>, filter: &ActivityFilter) {
    for tag in &filter.tags {
        // AND: every requested tag must be present. Placeholders only, never the value in SQL.
        qb.push(
            " AND EXISTS (SELECT 1 FROM activity_tags t \
             WHERE t.activity_id = a.id AND t.tag = ",
        )
        .push_bind(tag.clone())
        .push(")");
    }
    if let Some(q) = filter.q.as_deref().map(str::trim).filter(|q| !q.is_empty()) {
        let like = format!("%{q}%");
        qb.push(" AND (a.name LIKE ")
            .push_bind(like.clone())
            .push(" OR IFNULL(a.description, '') LIKE ")
            .push_bind(like)
            .push(")");
    }
    if let Some(status) = &filter.status {
        qb.push(" AND a.status = ").push_bind(status.clone());
    }
}

/// Lists activities matching `filter`, plus the total count under the same filters.
pub async fn list_activities(
    pool: &SqlitePool,
    filter: &ActivityFilter,
) -> Result<(Vec<Activity>, i64)> {
    let mut qb = QueryBuilder::<Sqlite>::new(format!(
        "SELECT {ACTIVITY_COLUMNS} FROM activities a WHERE 1 = 1"
    ));
    push_filters(&mut qb, filter);
    qb.push(" ORDER BY a.id LIMIT ")
        .push_bind(filter.limit)
        .push(" OFFSET ")
        .push_bind(filter.offset);

    let rows = qb
        .build_query_as::<ActivityRow>()
        .fetch_all(pool)
        .await
        .context("listando activities")?;

    let mut count_qb = QueryBuilder::<Sqlite>::new("SELECT COUNT(*) FROM activities a WHERE 1 = 1");
    push_filters(&mut count_qb, filter);
    let total: i64 = count_qb
        .build_query_scalar()
        .fetch_one(pool)
        .await
        .context("contando activities")?;

    let activities = decorate(pool, rows).await?;
    Ok((activities, total))
}

/// Activities whose slot is due: `active`, with a `next_run_at` at or before `now`, oldest slot
/// first. The caller claims each one with `claim_due` before publishing.
pub async fn due_activities(pool: &SqlitePool, now: &str, limit: i64) -> Result<Vec<Activity>> {
    let sql = format!(
        "SELECT {ACTIVITY_COLUMNS} FROM activities a \
         WHERE a.status = 'active' AND a.next_run_at IS NOT NULL AND a.next_run_at <= ? \
         ORDER BY a.next_run_at LIMIT ?"
    );
    let rows = sqlx::query_as::<_, ActivityRow>(&sql)
        .bind(now)
        .bind(limit)
        .fetch_all(pool)
        .await
        .context("buscando activities vencidas")?;
    decorate(pool, rows).await
}

/// History of one activity, newest slot first, plus the total number of runs.
pub async fn list_runs(
    pool: &SqlitePool,
    id: i64,
    limit: i64,
    offset: i64,
) -> Result<(Vec<ActivityRun>, i64)> {
    let runs = sqlx::query_as::<_, ActivityRun>(
        "SELECT * FROM activity_runs WHERE activity_id = ? \
         ORDER BY started_at DESC, id DESC LIMIT ? OFFSET ?",
    )
    .bind(id)
    .bind(limit)
    .bind(offset)
    .fetch_all(pool)
    .await
    .context("listando runs")?;

    let total: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM activity_runs WHERE activity_id = ?")
        .bind(id)
        .fetch_one(pool)
        .await
        .context("contando runs")?;

    Ok((runs, total))
}

/// True when a topic with this name exists (an activity whose topic vanished can only fail).
pub async fn topic_exists(pool: &SqlitePool, name: &str) -> Result<bool> {
    let found: Option<i64> = sqlx::query_scalar("SELECT id FROM topics WHERE name = ?")
        .bind(name)
        .fetch_optional(pool)
        .await
        .context("checando topic")?;
    Ok(found.is_some())
}

// ---------------------------------------------------------------------------------------------
// Writes.
// ---------------------------------------------------------------------------------------------

/// Creates the activity plus its tags and pauses in one transaction.
///
/// The slug is taken verbatim when the request brings one (`SlugTaken` if already used) and
/// derived from the name otherwise, de-duplicated with `-2`, `-3`, ….
pub async fn create_activity(pool: &SqlitePool, req: &NewActivityRequest) -> Result<Activity> {
    let name = req
        .name
        .as_deref()
        .map(str::trim)
        .filter(|name| !name.is_empty())
        .ok_or_else(|| anyhow!("missing_field: name"))?;
    let action = req.action.as_deref().unwrap_or("publish_event");
    // `topic` is optional only for `run_pipeline`; the column stays NOT NULL, so a topic-less
    // activity is stored as an empty string rather than forcing a table rebuild.
    let topic = req
        .topic
        .as_deref()
        .map(str::trim)
        .filter(|topic| !topic.is_empty())
        .map(str::to_string)
        .unwrap_or_default();
    if action != "run_pipeline" && topic.is_empty() {
        return Err(anyhow!("missing_field: topic"));
    }
    let pipeline = req
        .pipeline
        .as_deref()
        .map(str::trim)
        .filter(|slug| !slug.is_empty())
        .map(str::to_string);
    if action == "run_pipeline" && pipeline.is_none() {
        return Err(anyhow!("missing_field: pipeline"));
    }
    let schedule = req
        .schedule
        .as_ref()
        .ok_or_else(|| anyhow!("missing_field: schedule"))?;

    let slug = match req.slug.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        Some(explicit) => {
            if slug_exists(pool, explicit).await? {
                return Err(anyhow::Error::new(SlugTaken(explicit.to_string())));
            }
            explicit.to_string()
        }
        None => unique_slug(pool, &slugify(name)).await?,
    };

    // On create, `null` (clear) and an absent key both mean "take the default".
    let payload = req
        .payload
        .as_ref()
        .and_then(|value| value.as_ref())
        .map(json_text)
        .unwrap_or_else(|| "{}".to_string());
    let tags = normalize_tags(req.tags.iter().flatten());
    let pauses = req.pauses.clone().unwrap_or_default();
    let timestamp = now();

    let mut tx = pool.begin().await.context("abrindo transacao of create")?;

    let id: i64 = sqlx::query_scalar(
        "INSERT INTO activities \
             (slug, name, description, action, topic, pipeline, payload, headers, schedule_kind, \
              interval_minutes, interval_seconds, at_time, weekday, day_of_month, once_at, \
              starts_at, ends_at, max_runs, runs_count, status, next_run_at, last_run_at, \
              created_at, updated_at) \
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, 'active', NULL, NULL, ?, ?) \
         RETURNING id",
    )
    .bind(&slug)
    .bind(name)
    .bind(req.description.clone().flatten())
    .bind(action)
    .bind(topic)
    .bind(pipeline)
    .bind(&payload)
    .bind(headers_text(req.headers.as_ref().and_then(|value| value.as_ref())))
    .bind(&schedule.kind)
    .bind(schedule.interval_minutes)
    .bind(schedule.interval_seconds)
    .bind(&schedule.at_time)
    .bind(schedule.weekday)
    .bind(schedule.day_of_month)
    .bind(&schedule.once_at)
    .bind(req.starts_at.clone().flatten())
    .bind(req.ends_at.clone().flatten())
    .bind(req.max_runs.flatten())
    .bind(&timestamp)
    .bind(&timestamp)
    .fetch_one(&mut *tx)
    .await
    .context("inserindo activity")?;

    write_tags(&mut tx, id, &tags).await?;
    write_pauses(&mut tx, id, &pauses).await?;

    tx.commit().await.context("confirmando create")?;

    load_by_id(pool, id)
        .await?
        .ok_or_else(|| anyhow!("activity_not_found after create"))
}

/// Applies a partial update: an absent field keeps the stored value, `null` in a clearable field
/// clears the column, and `tags`/`pauses` present replace the whole set. An explicit empty `topic`
/// also clears the column, but only on a `run_pipeline` activity. Status, counters and next fire
/// time are the scheduler's business and are never touched here.
pub async fn update_activity(
    pool: &SqlitePool,
    id: i64,
    req: &NewActivityRequest,
) -> Result<Activity> {
    let current = load_by_id(pool, id)
        .await?
        .ok_or_else(|| anyhow::Error::new(ActivityNotFound))?;

    let slug = match req.slug.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        Some(explicit) if explicit != current.slug => {
            if slug_exists(pool, explicit).await? {
                return Err(anyhow::Error::new(SlugTaken(explicit.to_string())));
            }
            explicit.to_string()
        }
        _ => current.slug.clone(),
    };

    let name = req.name.clone().unwrap_or_else(|| current.name.clone());
    let description = merge_clearable(&req.description, current.description.clone());
    let action = req.action.clone().unwrap_or_else(|| current.action.clone());
    // An absent topic still means "keep the stored value". An explicit empty topic is a clear,
    // but only `run_pipeline` may hold an empty topic (a stale M1 topic has to be erasable); for
    // `publish_event` the empty value falls through to the stored topic and the guard below still
    // rejects a genuinely topic-less activity.
    let topic = match req.topic.as_deref().map(str::trim) {
        Some("") if action == "run_pipeline" => String::new(),
        Some(topic) if !topic.is_empty() => topic.to_string(),
        _ => current.topic.clone(),
    };
    if action != "run_pipeline" && topic.is_empty() {
        return Err(anyhow!("missing_field: topic"));
    }
    let pipeline = req
        .pipeline
        .as_deref()
        .map(str::trim)
        .filter(|slug| !slug.is_empty())
        .map(str::to_string)
        .or_else(|| current.pipeline.clone());
    if action == "run_pipeline" && pipeline.is_none() {
        return Err(anyhow!("missing_field: pipeline"));
    }
    // `payload` is `NOT NULL DEFAULT '{}'`: a cleared payload is the empty object, not NULL.
    let payload = match req.payload.as_ref() {
        None => json_text(&current.payload),
        Some(None) => "{}".to_string(),
        Some(Some(value)) => json_text(value),
    };
    let headers = match req.headers.as_ref() {
        None => headers_text(current.headers.as_ref()),
        Some(None) => None,
        Some(Some(value)) => headers_text(Some(value)),
    };
    let schedule = req
        .schedule
        .clone()
        .unwrap_or_else(|| current.schedule.clone());
    let starts_at = merge_clearable(&req.starts_at, current.starts_at.clone());
    let ends_at = merge_clearable(&req.ends_at, current.ends_at.clone());
    // `max_runs = NULL` is unlimited, which is exactly what clearing the cap means.
    let max_runs = merge_clearable(&req.max_runs, current.max_runs);

    let mut tx = pool.begin().await.context("abrindo transacao of update")?;

    let updated = sqlx::query(
        "UPDATE activities SET slug = ?, name = ?, description = ?, action = ?, topic = ?, \
             pipeline = ?, payload = ?, headers = ?, schedule_kind = ?, interval_minutes = ?, \
             interval_seconds = ?, at_time = ?, weekday = ?, day_of_month = ?, once_at = ?, \
             starts_at = ?, ends_at = ?, \
             max_runs = ?, updated_at = ? \
         WHERE id = ?",
    )
    .bind(&slug)
    .bind(&name)
    .bind(&description)
    .bind(&action)
    .bind(&topic)
    .bind(pipeline)
    .bind(&payload)
    .bind(&headers)
    .bind(&schedule.kind)
    .bind(schedule.interval_minutes)
    .bind(schedule.interval_seconds)
    .bind(&schedule.at_time)
    .bind(schedule.weekday)
    .bind(schedule.day_of_month)
    .bind(&schedule.once_at)
    .bind(&starts_at)
    .bind(&ends_at)
    .bind(max_runs)
    .bind(now())
    .bind(id)
    .execute(&mut *tx)
    .await
    .context("atualizando activity")?;

    if updated.rows_affected() == 0 {
        return Err(anyhow::Error::new(ActivityNotFound));
    }

    // `None` = the request did not mention tags/pauses; `Some` = replace the whole set.
    if let Some(tags) = req.tags.as_ref() {
        let tags = normalize_tags(tags);
        write_tags(&mut tx, id, &tags).await?;
    }
    if let Some(pauses) = req.pauses.as_ref() {
        write_pauses(&mut tx, id, pauses).await?;
    }

    tx.commit().await.context("confirmando update")?;

    load_by_id(pool, id)
        .await?
        .ok_or_else(|| anyhow::Error::new(ActivityNotFound))
}

/// Deletes the activity; tags, pauses and runs go with it through `ON DELETE CASCADE`.
pub async fn delete_activity(pool: &SqlitePool, id: i64) -> Result<bool> {
    let deleted = sqlx::query("DELETE FROM activities WHERE id = ?")
        .bind(id)
        .execute(pool)
        .await
        .context("apagando activity")?;
    Ok(deleted.rows_affected() > 0)
}

/// Sets status and the next fire time in one shot. `None` in `next_run_at` clears the column,
/// which is exactly what pausing and finishing need.
pub async fn set_status(
    pool: &SqlitePool,
    id: i64,
    status: &str,
    next_run_at: Option<&str>,
) -> Result<()> {
    sqlx::query("UPDATE activities SET status = ?, next_run_at = ?, updated_at = ? WHERE id = ?")
        .bind(status)
        .bind(next_run_at)
        .bind(now())
        .bind(id)
        .execute(pool)
        .await
        .context("atualizando status of the activity")?;
    Ok(())
}

/// Same write as `set_status`, named for the scheduler side where the new slot is the point.
pub async fn set_next_run(
    pool: &SqlitePool,
    id: i64,
    next_run_at: Option<&str>,
    status: &str,
) -> Result<()> {
    set_status(pool, id, status, next_run_at).await
}

/// Takes the slot for this tick: only the process that still sees the same `next_run_at` wins.
///
/// Clearing `next_run_at` is the fence — a second tick (or a second process) finds `NULL` and
/// loses the conditional update, so the slot can never be published twice. The caller must
/// always end with `set_next_run`, success or failure, or the activity stays claimed.
pub async fn claim_due(pool: &SqlitePool, id: i64, expected: &str, now: &str) -> Result<bool> {
    let claimed = sqlx::query(
        "UPDATE activities SET next_run_at = NULL, updated_at = ? \
         WHERE id = ? AND next_run_at = ? AND status = 'active'",
    )
    .bind(now)
    .bind(id)
    .bind(expected)
    .execute(pool)
    .await
    .context("reivindicando activity vencida")?;
    Ok(claimed.rows_affected() > 0)
}

/// Records a slot as `running`. `UNIQUE (activity_id, scheduled_for)` makes a repeated slot an
/// error instead of a second delivery.
pub async fn insert_run(
    pool: &SqlitePool,
    activity_id: i64,
    scheduled_for: &str,
    started_at: &str,
    status: &str,
) -> Result<i64> {
    let id: i64 = sqlx::query_scalar(
        "INSERT INTO activity_runs (activity_id, scheduled_for, started_at, status) \
         VALUES (?, ?, ?, ?) RETURNING id",
    )
    .bind(activity_id)
    .bind(scheduled_for)
    .bind(started_at)
    .bind(status)
    .fetch_one(pool)
    .await
    .context("inserindo run")?;
    Ok(id)
}

/// Closes a run as `published` or `error`, with the event it produced (if any) and the reason.
pub async fn finish_run(
    pool: &SqlitePool,
    run_id: i64,
    status: &str,
    event_id: Option<i64>,
    detail: Option<&str>,
    finished_at: &str,
) -> Result<()> {
    sqlx::query(
        "UPDATE activity_runs SET status = ?, event_id = ?, detail = ?, finished_at = ? WHERE id = ?",
    )
    .bind(status)
    .bind(event_id)
    .bind(detail)
    .bind(finished_at)
    .bind(run_id)
    .execute(pool)
    .await
    .context("finalizando run")?;
    Ok(())
}

/// Counts one successful execution (`runs_count += 1`) and stamps `last_run_at`, which is the
/// base for the next `interval` slot and the input of the `max_runs` check.
pub async fn bump_run(pool: &SqlitePool, id: i64, last_run_at: &str) -> Result<()> {
    sqlx::query(
        "UPDATE activities SET runs_count = runs_count + 1, last_run_at = ?, updated_at = ? \
         WHERE id = ?",
    )
    .bind(last_run_at)
    .bind(now())
    .bind(id)
    .execute(pool)
    .await
    .context("incrementando runs_count")?;
    Ok(())
}

// ---------------------------------------------------------------------------------------------
// Boot recovery.
// ---------------------------------------------------------------------------------------------

/// Boot recovery: every `activity_runs` row still `running` belongs to a hub that died between
/// the claim (`claim_due` clears `next_run_at`) and the finish, so the activity would stay
/// claimed at `next_run_at = NULL` forever. Each orphaned run is closed as `interrupted` with
/// `detail = 'hub restart'` and, when the activity is still `active`, its slot is handed back
/// through the same `schedule::next_run` + store path the scheduler uses on failure: the view
/// fed to the engine carries `runs_count` and `last_run_at` untouched (no `bump_run` — the
/// execution was never confirmed), and an exhausted schedule finishes the activity instead of
/// leaving it `active` with a null slot. A non-`active` activity only gets its run closed; its
/// slot is the owner's decision, not the recovery's. All writes happen in one transaction and
/// the recovery is idempotent (a second call finds nothing `running` and returns 0). Failures
/// are logged and reported as zero, like `recover_running`, so a boot with a locked database
/// still starts; the next boot retries the same idempotent updates.
pub async fn recover_orphaned_activity_runs(pool: &SqlitePool) -> Result<usize> {
    match try_recover_orphaned_activity_runs(pool).await {
        Ok(recovered) => Ok(recovered),
        Err(err) => {
            warn!(error = %err, "recovering orphaned activity runs");
            Ok(0)
        }
    }
}

async fn try_recover_orphaned_activity_runs(pool: &SqlitePool) -> Result<usize> {
    let now = Utc::now();
    let stamp = formatar(now);
    let mut tx = pool
        .begin()
        .await
        .context("opening activity run recovery transaction")?;

    let orphaned: Vec<(i64, i64)> = sqlx::query_as(
        "SELECT id, activity_id FROM activity_runs WHERE status = 'running' ORDER BY id",
    )
    .fetch_all(&mut *tx)
    .await
    .context("loading orphaned activity runs")?;

    let mut recovered = 0usize;
    let mut slot_returned: HashSet<i64> = HashSet::new();
    for (run_id, activity_id) in orphaned {
        let closed = sqlx::query(
            "UPDATE activity_runs SET status = 'interrupted', finished_at = ?, \
             detail = 'hub restart' WHERE id = ? AND status = 'running'",
        )
        .bind(&stamp)
        .bind(run_id)
        .execute(&mut *tx)
        .await
        .context("closing orphaned activity run")?;
        if closed.rows_affected() == 0 {
            continue;
        }
        recovered += 1;
        if !slot_returned.insert(activity_id) {
            continue;
        }

        let sql = format!("SELECT {ACTIVITY_COLUMNS} FROM activities a WHERE a.id = ?");
        let row = sqlx::query_as::<_, ActivityRow>(&sql)
            .bind(activity_id)
            .fetch_optional(&mut *tx)
            .await
            .context("loading activity of orphaned run recovery")?;
        let Some(row) = row else {
            continue;
        };
        let pause_rows: Vec<(String, String, Option<String>)> = sqlx::query_as(
            "SELECT starts_at, ends_at, reason FROM activity_pauses \
             WHERE activity_id = ? ORDER BY starts_at, id",
        )
        .bind(activity_id)
        .fetch_all(&mut *tx)
        .await
        .context("loading pauses of orphaned run recovery")?;
        let mut pauses: HashMap<i64, Vec<ActivityPause>> = HashMap::new();
        pauses.insert(
            activity_id,
            pause_rows
                .into_iter()
                .map(|(starts_at, ends_at, reason)| ActivityPause {
                    starts_at,
                    ends_at,
                    reason,
                })
                .collect(),
        );
        let activity = activity_from(row, &mut HashMap::new(), &mut pauses);
        if activity.status != "active" {
            continue;
        }

        // Same view as the scheduler's failure path (`activity_view(activity, false, ..)`):
        // the claimed slot is gone, but the run was never counted.
        let mut view = activity.clone();
        view.next_run_at = None;
        match crate::schedule::next_run(&view, now) {
            Some(slot) => {
                sqlx::query(
                    "UPDATE activities SET status = 'active', next_run_at = ?, updated_at = ? \
                     WHERE id = ?",
                )
                .bind(formatar(slot))
                .bind(&stamp)
                .bind(activity_id)
                .execute(&mut *tx)
                .await
                .context("returning slot of orphaned activity run")?;
            }
            None => {
                sqlx::query(
                    "UPDATE activities SET status = 'finished', next_run_at = NULL, \
                     updated_at = ? WHERE id = ?",
                )
                .bind(&stamp)
                .bind(activity_id)
                .execute(&mut *tx)
                .await
                .context("finishing activity of orphaned run recovery")?;
            }
        }
    }

    tx.commit()
        .await
        .context("confirming activity run recovery")?;
    Ok(recovered)
}
