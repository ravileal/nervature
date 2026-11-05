//! Time rules for scheduled activities, in UTC.
//!
//! Two pure functions carry the whole contract (§2.4 of `docs/plans/activities-scheduler.md`):
//!
//! - [`next_run`] answers *when does this activity fire next, strictly after `after`?*
//! - [`validate`] rejects a `schedule` object the engine cannot honour, with a stable
//!   snake_case code that the API returns as `{"error": "<code>"}`.
//!
//! Neither touches the clock, the database or the network: the caller passes `Utc::now()` in,
//! which is what makes every rule testable with fixed dates.

use chrono::{DateTime, Datelike, Duration, NaiveDate, TimeZone, Utc, Weekday};

use crate::models::{Activity, ActivitySchedule};

/// Upper bound for `interval_minutes`: one year (365 days).
pub const MAX_INTERVAL_MINUTES: i64 = 525_600;

/// Floor for `interval_seconds`: one sweep, read from [`crate::scheduler::TICK`] itself so the two
/// cannot drift. A slot is claimed before it runs, so anything finer than the sweep would be a
/// cadence the engine cannot honour — it would just look like a lie on the wire.
pub const MIN_INTERVAL_SECONDS: i64 = crate::scheduler::TICK.as_secs() as i64;

/// Upper bound for `interval_seconds`: the same one year as [`MAX_INTERVAL_MINUTES`].
pub const MAX_INTERVAL_SECONDS: i64 = MAX_INTERVAL_MINUTES * 60;

/// How many times a slot may be recomputed while walking over the window and the pauses.
const MAX_RECALC: usize = 10_000;

/// One microsecond, the smallest step between two distinct slots in the repo's date format.
const ONE_MICRO: Duration = Duration::microseconds(1);

/// The five schedule types the engine understands.
pub const KINDS: [&str; 5] = ["interval", "once", "daily", "weekly", "monthly"];

/// Why a schedule was rejected. The [`Display`] output is the wire code itself.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScheduleError {
    InvalidKind,
    InvalidAtTime,
    InvalidWeekday,
    InvalidDayOfMonth,
    InvalidOnceAt,
    InvalidIntervalMinutes,
    InvalidIntervalSeconds,
    /// `interval` arrived with both `interval_minutes` and `interval_seconds`: ambiguous step.
    ConflictingInterval,
    /// A field that does not belong to the chosen `kind` was sent.
    UnsupportedScheduleField,
    InvalidWindow,
    InvalidMaxRuns,
    InvalidPause,
}

impl ScheduleError {
    /// Stable snake_case code returned to the client.
    pub fn code(self) -> &'static str {
        match self {
            ScheduleError::InvalidKind => "invalid_kind",
            ScheduleError::InvalidAtTime => "invalid_at_time",
            ScheduleError::InvalidWeekday => "invalid_weekday",
            ScheduleError::InvalidDayOfMonth => "invalid_day_of_month",
            ScheduleError::InvalidOnceAt => "invalid_once_at",
            ScheduleError::InvalidIntervalMinutes => "invalid_interval_minutes",
            ScheduleError::InvalidIntervalSeconds => "invalid_interval_seconds",
            ScheduleError::ConflictingInterval => "conflicting_interval",
            ScheduleError::UnsupportedScheduleField => "unsupported_schedule_field",
            ScheduleError::InvalidWindow => "invalid_window",
            ScheduleError::InvalidMaxRuns => "invalid_max_runs",
            ScheduleError::InvalidPause => "invalid_pause",
        }
    }
}

impl std::fmt::Display for ScheduleError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.code())
    }
}

impl std::error::Error for ScheduleError {}

/// Fields of [`ActivitySchedule`] other than `kind`, used to detect fields that do not belong
/// to the chosen type.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Field {
    IntervalMinutes,
    IntervalSeconds,
    AtTime,
    Weekday,
    DayOfMonth,
    OnceAt,
}

impl Field {
    fn present(self, schedule: &ActivitySchedule) -> bool {
        match self {
            Field::IntervalMinutes => schedule.interval_minutes.is_some(),
            Field::IntervalSeconds => schedule.interval_seconds.is_some(),
            Field::AtTime => schedule.at_time.is_some(),
            Field::Weekday => schedule.weekday.is_some(),
            Field::DayOfMonth => schedule.day_of_month.is_some(),
            Field::OnceAt => schedule.once_at.is_some(),
        }
    }
}

/// Rejects any field that the chosen `kind` does not use, instead of silently ignoring it.
fn require_absent(schedule: &ActivitySchedule, fields: &[Field]) -> Result<(), ScheduleError> {
    if fields.iter().any(|field| field.present(schedule)) {
        Err(ScheduleError::UnsupportedScheduleField)
    } else {
        Ok(())
    }
}

/// Validates the `schedule` object alone. Window (`starts_at`/`ends_at`), `max_runs` and
/// `pauses` live on the activity, not on the schedule; see [`validate_activity`].
pub fn validate(schedule: &ActivitySchedule) -> Result<(), ScheduleError> {
    match schedule.kind.as_str() {
        "interval" => {
            // One step, never two: `interval_minutes` is the coarse form and `interval_seconds`
            // the fine one, and sending both leaves the engine guessing which one wins.
            match (schedule.interval_minutes, schedule.interval_seconds) {
                (Some(_), Some(_)) => return Err(ScheduleError::ConflictingInterval),
                (None, None) => return Err(ScheduleError::InvalidIntervalMinutes),
                _ => {}
            }
            if let Some(minutes) = schedule.interval_minutes {
                if !(1..=MAX_INTERVAL_MINUTES).contains(&minutes) {
                    return Err(ScheduleError::InvalidIntervalMinutes);
                }
            }
            if let Some(seconds) = schedule.interval_seconds {
                if !(MIN_INTERVAL_SECONDS..=MAX_INTERVAL_SECONDS).contains(&seconds) {
                    return Err(ScheduleError::InvalidIntervalSeconds);
                }
            }
            require_absent(
                schedule,
                &[
                    Field::AtTime,
                    Field::Weekday,
                    Field::DayOfMonth,
                    Field::OnceAt,
                ],
            )
        }
        "once" => {
            let once_at = schedule
                .once_at
                .as_deref()
                .ok_or(ScheduleError::InvalidOnceAt)?;
            if parse_ts(once_at).is_none() {
                return Err(ScheduleError::InvalidOnceAt);
            }
            require_absent(
                schedule,
                &[
                    Field::IntervalMinutes,
                    Field::IntervalSeconds,
                    Field::AtTime,
                    Field::Weekday,
                    Field::DayOfMonth,
                ],
            )
        }
        "daily" => {
            let at_time = schedule
                .at_time
                .as_deref()
                .ok_or(ScheduleError::InvalidAtTime)?;
            if parse_at_time(at_time).is_none() {
                return Err(ScheduleError::InvalidAtTime);
            }
            require_absent(
                schedule,
                &[
                    Field::IntervalMinutes,
                    Field::IntervalSeconds,
                    Field::Weekday,
                    Field::DayOfMonth,
                    Field::OnceAt,
                ],
            )
        }
        "weekly" => {
            let at_time = schedule
                .at_time
                .as_deref()
                .ok_or(ScheduleError::InvalidAtTime)?;
            if parse_at_time(at_time).is_none() {
                return Err(ScheduleError::InvalidAtTime);
            }
            let weekday = schedule.weekday.ok_or(ScheduleError::InvalidWeekday)?;
            if !(0..=6).contains(&weekday) {
                return Err(ScheduleError::InvalidWeekday);
            }
            require_absent(
                schedule,
                &[
                    Field::IntervalMinutes,
                    Field::IntervalSeconds,
                    Field::DayOfMonth,
                    Field::OnceAt,
                ],
            )
        }
        "monthly" => {
            let at_time = schedule
                .at_time
                .as_deref()
                .ok_or(ScheduleError::InvalidAtTime)?;
            if parse_at_time(at_time).is_none() {
                return Err(ScheduleError::InvalidAtTime);
            }
            let day = schedule
                .day_of_month
                .ok_or(ScheduleError::InvalidDayOfMonth)?;
            if !(1..=31).contains(&day) {
                return Err(ScheduleError::InvalidDayOfMonth);
            }
            require_absent(
                schedule,
                &[
                    Field::IntervalMinutes,
                    Field::IntervalSeconds,
                    Field::Weekday,
                    Field::OnceAt,
                ],
            )
        }
        _ => Err(ScheduleError::InvalidKind),
    }
}

/// Validates everything that decides when an activity may fire: the `schedule` object plus the
/// optional window, the run cap and the pauses.
pub fn validate_activity(activity: &Activity) -> Result<(), ScheduleError> {
    validate(&activity.schedule)?;

    let window_start = parse_optional_ts(&activity.starts_at, ScheduleError::InvalidWindow)?;
    let window_end = parse_optional_ts(&activity.ends_at, ScheduleError::InvalidWindow)?;
    if let (Some(start), Some(end)) = (window_start, window_end) {
        if start >= end {
            return Err(ScheduleError::InvalidWindow);
        }
    }

    if let Some(max_runs) = activity.max_runs {
        if max_runs < 1 {
            return Err(ScheduleError::InvalidMaxRuns);
        }
    }

    for pause in &activity.pauses {
        let start = parse_ts(&pause.starts_at).ok_or(ScheduleError::InvalidPause)?;
        let end = parse_ts(&pause.ends_at).ok_or(ScheduleError::InvalidPause)?;
        if start >= end {
            return Err(ScheduleError::InvalidPause);
        }
    }

    Ok(())
}

/// The next slot strictly after `after`, or `None` when the activity is done or never fires
/// again inside its window.
pub fn next_run(activity: &Activity, after: DateTime<Utc>) -> Option<DateTime<Utc>> {
    if activity.status != "active" {
        return None;
    }
    if let Some(max_runs) = activity.max_runs {
        if activity.runs_count >= max_runs {
            return None;
        }
    }

    let constraints = Constraints::from(activity);
    let mut anchor = after;

    for _ in 0..MAX_RECALC {
        let candidate = next_candidate(activity, anchor)?;

        // A slot before the window is pulled to the first slot at or after `starts_at`; a slot
        // after the window means the activity is over.
        if let Some(start) = constraints.starts_at {
            if candidate < start {
                anchor = start.checked_sub_signed(ONE_MICRO)?;
                continue;
            }
        }
        if let Some(end) = constraints.ends_at {
            if candidate > end {
                return None;
            }
        }

        // Inside a pause: jump to the pause end and recompute from there. A pause that runs past
        // the window end falls into the `ends_at` check on the next round and yields `None`.
        match constraints.pause_covering(candidate) {
            Some(pause_end) => {
                anchor = pause_end;
                continue;
            }
            None => return Some(candidate),
        }
    }

    tracing::warn!(
        activity_id = activity.id,
        iterations = MAX_RECALC,
        "schedule: next_run gave up while walking the window and the pauses"
    );
    None
}

/// First slot when the activity is created: "what would fire if we started from `now`?".
/// One microsecond earlier than `now`, so a slot exactly at `now` still counts.
pub fn first_run(activity: &Activity, now: DateTime<Utc>) -> Option<DateTime<Utc>> {
    let after = now.checked_sub_signed(ONE_MICRO)?;
    next_run(activity, after)
}

/// Window and pauses, parsed once per call so the recalculation loop stays cheap.
struct Constraints {
    starts_at: Option<DateTime<Utc>>,
    ends_at: Option<DateTime<Utc>>,
    pauses: Vec<(DateTime<Utc>, DateTime<Utc>)>,
}

impl Constraints {
    fn from(activity: &Activity) -> Self {
        Self {
            starts_at: activity.starts_at.as_deref().and_then(parse_ts),
            ends_at: activity.ends_at.as_deref().and_then(parse_ts),
            pauses: activity
                .pauses
                .iter()
                .filter_map(|pause| Some((parse_ts(&pause.starts_at)?, parse_ts(&pause.ends_at)?)))
                .collect(),
        }
    }

    /// End of the pause whose `[starts_at, ends_at)` contains `at`, if any.
    fn pause_covering(&self, at: DateTime<Utc>) -> Option<DateTime<Utc>> {
        self.pauses
            .iter()
            .find(|(start, end)| at >= *start && at < *end)
            .map(|(_, end)| *end)
    }
}

/// One candidate slot for `anchor`, per schedule type. Every branch returns something strictly
/// greater than `anchor` when it returns `Some`.
fn next_candidate(activity: &Activity, anchor: DateTime<Utc>) -> Option<DateTime<Utc>> {
    let schedule = &activity.schedule;
    match schedule.kind.as_str() {
        "interval" => interval_candidate(activity, anchor),
        "once" => {
            if activity.runs_count > 0 {
                return None;
            }
            let once_at = parse_ts(schedule.once_at.as_deref()?)?;
            // A slot in the past fires as soon as possible, never earlier than "now".
            Some(once_at.max(anchor.checked_add_signed(ONE_MICRO)?))
        }
        "daily" => {
            let (hour, minute) = parse_at_time(schedule.at_time.as_deref()?)?;
            let mut date = anchor.date_naive();
            let mut candidate = at_utc(date, hour, minute)?;
            if candidate <= anchor {
                date = date.checked_add_signed(Duration::days(1))?;
                candidate = at_utc(date, hour, minute)?;
            }
            Some(candidate)
        }
        "weekly" => {
            let (hour, minute) = parse_at_time(schedule.at_time.as_deref()?)?;
            let target = weekday_from_index(schedule.weekday?)?;
            let ahead = i64::from(target.num_days_from_monday())
                - i64::from(anchor.weekday().num_days_from_monday());
            let ahead = ahead.rem_euclid(7);
            let mut date = anchor
                .date_naive()
                .checked_add_signed(Duration::days(ahead))?;
            let mut candidate = at_utc(date, hour, minute)?;
            if candidate <= anchor {
                date = date.checked_add_signed(Duration::days(7))?;
                candidate = at_utc(date, hour, minute)?;
            }
            Some(candidate)
        }
        "monthly" => {
            let (hour, minute) = parse_at_time(schedule.at_time.as_deref()?)?;
            let day = schedule.day_of_month?;
            let mut year = anchor.year();
            let mut month = anchor.month();
            let mut candidate = monthly_at(year, month, day, hour, minute)?;
            if candidate <= anchor {
                let (next_year, next_month) = following_month(year, month)?;
                year = next_year;
                month = next_month;
                candidate = monthly_at(year, month, day, hour, minute)?;
            }
            Some(candidate)
        }
        _ => None,
    }
}

/// Step of an `interval` schedule in seconds: `interval_seconds` when that is the field used, else
/// `interval_minutes` converted. A schedule that carries neither (or both) has no step to honour,
/// so the slot simply does not exist.
fn interval_step_seconds(schedule: &ActivitySchedule) -> Option<i64> {
    match (schedule.interval_minutes, schedule.interval_seconds) {
        (Some(minutes), None) if minutes >= 1 => minutes.checked_mul(60),
        (None, Some(seconds)) if seconds >= MIN_INTERVAL_SECONDS => Some(seconds),
        _ => None,
    }
}

/// `interval`: the first term of `base + k * step` strictly after `anchor`, where the base is the
/// last run, else the window start, else the creation time, and the step is one minute or more
/// (`interval_minutes`) or one second or more (`interval_seconds`).
fn interval_candidate(activity: &Activity, anchor: DateTime<Utc>) -> Option<DateTime<Utc>> {
    let seconds = interval_step_seconds(&activity.schedule)?;
    let base_text = activity
        .last_run_at
        .as_deref()
        .or(activity.starts_at.as_deref())
        .unwrap_or(&activity.created_at);
    let base = parse_ts(base_text)?;

    // The progression starts at the base itself.
    if base > anchor {
        return Some(base);
    }

    let step = Duration::seconds(seconds).num_microseconds()?;
    let elapsed = anchor.signed_duration_since(base).num_microseconds()?;
    let steps = elapsed / step + 1;
    let offset = steps.checked_mul(step)?;
    base.checked_add_signed(Duration::microseconds(offset))
}

fn monthly_at(year: i32, month: u32, day: i64, hour: u32, minute: u32) -> Option<DateTime<Utc>> {
    let last = last_day_of_month(year, month)?;
    // 31 in February becomes 28/29, 31 in April becomes 30.
    let day = u32::try_from(day).ok()?.min(last);
    let date = NaiveDate::from_ymd_opt(year, month, day)?;
    at_utc(date, hour, minute)
}

fn following_month(year: i32, month: u32) -> Option<(i32, u32)> {
    if month == 12 {
        Some((year.checked_add(1)?, 1))
    } else {
        Some((year, month + 1))
    }
}

fn last_day_of_month(year: i32, month: u32) -> Option<u32> {
    let (next_year, next_month) = following_month(year, month)?;
    let first_of_next = NaiveDate::from_ymd_opt(next_year, next_month, 1)?;
    Some(first_of_next.pred_opt()?.day())
}

fn weekday_from_index(index: i64) -> Option<Weekday> {
    Some(match index {
        0 => Weekday::Mon,
        1 => Weekday::Tue,
        2 => Weekday::Wed,
        3 => Weekday::Thu,
        4 => Weekday::Fri,
        5 => Weekday::Sat,
        6 => Weekday::Sun,
        _ => return None,
    })
}

fn at_utc(date: NaiveDate, hour: u32, minute: u32) -> Option<DateTime<Utc>> {
    let naive = date.and_hms_opt(hour, minute, 0)?;
    Some(Utc.from_utc_datetime(&naive))
}

/// Parses the repo's date format (RFC3339, `Z`, optional fractional seconds).
fn parse_ts(value: &str) -> Option<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(value)
        .ok()
        .map(|at| at.with_timezone(&Utc))
}

fn parse_optional_ts(
    value: &Option<String>,
    error: ScheduleError,
) -> Result<Option<DateTime<Utc>>, ScheduleError> {
    match value {
        None => Ok(None),
        Some(text) => parse_ts(text).map(Some).ok_or(error),
    }
}

/// Strict `HH:MM` in UTC: two digits, colon at index 2, `00..=23` / `00..=59`.
fn parse_at_time(value: &str) -> Option<(u32, u32)> {
    if value.len() != 5 || !value.is_ascii() {
        return None;
    }
    let (hours, minutes) = value.split_at(2);
    let minutes = minutes.strip_prefix(':')?;
    if hours.len() != 2 || minutes.len() != 2 {
        return None;
    }
    if !hours.bytes().all(|b| b.is_ascii_digit()) || !minutes.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let hour: u32 = hours.parse().ok()?;
    let minute: u32 = minutes.parse().ok()?;
    if hour > 23 || minute > 59 {
        return None;
    }
    Some((hour, minute))
}
