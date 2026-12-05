//! Deterministic tests for the schedule engine (§2.4). Every date is fixed and UTC.

use chrono::{DateTime, Duration, Utc};
use event_hub::db::formatar;
use event_hub::models::{Activity, ActivityPause, ActivitySchedule};
use event_hub::schedule::{first_run, next_run, validate, validate_activity};

fn ts(text: &str) -> DateTime<Utc> {
    DateTime::parse_from_rfc3339(text)
        .unwrap_or_else(|error| panic!("bad fixture {text}: {error}"))
        .with_timezone(&Utc)
}

fn schedule(kind: &str) -> ActivitySchedule {
    ActivitySchedule {
        kind: kind.to_string(),
        interval_minutes: None,
        interval_seconds: None,
        at_time: None,
        weekday: None,
        day_of_month: None,
        once_at: None,
    }
}

fn interval(minutes: i64) -> ActivitySchedule {
    ActivitySchedule {
        interval_minutes: Some(minutes),
        ..schedule("interval")
    }
}

fn interval_secs(seconds: i64) -> ActivitySchedule {
    ActivitySchedule {
        interval_seconds: Some(seconds),
        ..schedule("interval")
    }
}

fn daily(at_time: &str) -> ActivitySchedule {
    ActivitySchedule {
        at_time: Some(at_time.to_string()),
        ..schedule("daily")
    }
}

fn weekly(weekday: i64, at_time: &str) -> ActivitySchedule {
    ActivitySchedule {
        at_time: Some(at_time.to_string()),
        weekday: Some(weekday),
        ..schedule("weekly")
    }
}

fn monthly(day_of_month: i64, at_time: &str) -> ActivitySchedule {
    ActivitySchedule {
        at_time: Some(at_time.to_string()),
        day_of_month: Some(day_of_month),
        ..schedule("monthly")
    }
}

fn once(once_at: &str) -> ActivitySchedule {
    ActivitySchedule {
        once_at: Some(once_at.to_string()),
        ..schedule("once")
    }
}

/// An active activity created at `2026-01-01T00:00:00Z`, with no window, cap or pause.
fn activity(schedule: ActivitySchedule) -> Activity {
    Activity {
        id: 1,
        slug: "anime-episode-scan".to_string(),
        name: "Anime episode scan".to_string(),
        description: None,
        action: "publish_event".to_string(),
        topic: "anime.scan".to_string(),
        pipeline: None,
        payload: serde_json::json!({}),
        headers: None,
        schedule,
        tags: Vec::new(),
        pauses: Vec::new(),
        starts_at: None,
        ends_at: None,
        max_runs: None,
        runs_count: 0,
        status: "active".to_string(),
        next_run_at: None,
        last_run_at: None,
        created_at: formatar(ts("2026-01-01T00:00:00Z")),
        updated_at: formatar(ts("2026-01-01T00:00:00Z")),
    }
}

fn pause(starts_at: &str, ends_at: &str) -> ActivityPause {
    ActivityPause {
        starts_at: starts_at.to_string(),
        ends_at: ends_at.to_string(),
        reason: None,
    }
}

// --- interval -------------------------------------------------------------------------------

#[test]
fn interval_counts_from_last_run() {
    let mut activity = activity(interval(30));
    activity.last_run_at = Some(formatar(ts("2026-03-01T10:00:00Z")));

    assert_eq!(
        next_run(&activity, ts("2026-03-01T10:10:00Z")),
        Some(ts("2026-03-01T10:30:00Z"))
    );
    // Strictly greater: the slot already used is never returned again.
    assert_eq!(
        next_run(&activity, ts("2026-03-01T10:30:00Z")),
        Some(ts("2026-03-01T11:00:00Z"))
    );
}

#[test]
fn interval_lands_on_the_progression_not_on_now() {
    let mut activity = activity(interval(30));
    activity.last_run_at = Some(formatar(ts("2026-03-01T10:00:00Z")));

    // 12:07 is between slots: the next slot is 12:30, not 12:07.
    assert_eq!(
        next_run(&activity, ts("2026-03-01T12:07:00Z")),
        Some(ts("2026-03-01T12:30:00Z"))
    );
}

#[test]
fn interval_seconds_lands_on_the_progression_not_on_now() {
    // A 15 s cadence is the finest step the 5 s sweep can honour.
    let mut activity = activity(interval_secs(15));
    activity.last_run_at = Some(formatar(ts("2026-03-01T10:00:00Z")));

    assert_eq!(
        next_run(&activity, ts("2026-03-01T10:00:16Z")),
        Some(ts("2026-03-01T10:00:30Z"))
    );
    // Strictly greater: the slot already used is never returned again.
    assert_eq!(
        next_run(&activity, ts("2026-03-01T10:00:30Z")),
        Some(ts("2026-03-01T10:00:45Z"))
    );
}

#[test]
fn interval_seconds_first_run_counts_from_created_at() {
    let activity = activity(interval_secs(15));

    assert_eq!(
        first_run(&activity, ts("2026-01-01T00:00:00Z")),
        Some(ts("2026-01-01T00:00:00Z"))
    );
    assert_eq!(
        first_run(&activity, ts("2026-01-01T00:00:20Z")),
        Some(ts("2026-01-01T00:00:30Z"))
    );
}

#[test]
fn interval_first_run_counts_from_created_at() {
    let activity = activity(interval(30));

    // `first_run` looks one microsecond back, so the creation slot itself still counts.
    assert_eq!(
        first_run(&activity, ts("2026-01-01T00:00:00Z")),
        Some(ts("2026-01-01T00:00:00Z"))
    );
    assert_eq!(
        first_run(&activity, ts("2026-01-01T00:10:00Z")),
        Some(ts("2026-01-01T00:30:00Z"))
    );
}

#[test]
fn interval_base_prefers_last_run_then_starts_at_then_created_at() {
    let mut activity = activity(interval(60));
    activity.starts_at = Some(formatar(ts("2026-01-05T08:00:00Z")));

    // No run yet: the progression starts at the window start.
    assert_eq!(
        next_run(&activity, ts("2026-01-01T00:00:00Z")),
        Some(ts("2026-01-05T08:00:00Z"))
    );

    // Once it has run, the progression restarts from the last run.
    activity.last_run_at = Some(formatar(ts("2026-01-05T09:15:00Z")));
    assert_eq!(
        next_run(&activity, ts("2026-01-05T09:20:00Z")),
        Some(ts("2026-01-05T10:15:00Z"))
    );
}

// --- once -----------------------------------------------------------------------------------

#[test]
fn once_in_the_future_fires_at_its_time() {
    let activity = activity(once("2026-12-25T09:00:00Z"));
    assert_eq!(
        next_run(&activity, ts("2026-01-01T00:00:00Z")),
        Some(ts("2026-12-25T09:00:00Z"))
    );
}

#[test]
fn once_in_the_past_fires_immediately() {
    let activity = activity(once("2026-01-01T00:00:00Z"));
    let now = ts("2026-06-01T12:00:00Z");
    assert_eq!(
        next_run(&activity, now),
        Some(now + Duration::microseconds(1))
    );
}

#[test]
fn once_already_executed_never_fires_again() {
    let mut activity = activity(once("2026-12-25T09:00:00Z"));
    activity.runs_count = 1;
    assert_eq!(next_run(&activity, ts("2026-01-01T00:00:00Z")), None);
}

// --- daily ----------------------------------------------------------------------------------

#[test]
fn daily_before_its_time_fires_today() {
    let activity = activity(daily("03:00"));
    assert_eq!(
        next_run(&activity, ts("2026-05-10T01:00:00Z")),
        Some(ts("2026-05-10T03:00:00Z"))
    );
}

#[test]
fn daily_after_its_time_fires_tomorrow() {
    let activity = activity(daily("03:00"));
    assert_eq!(
        next_run(&activity, ts("2026-05-10T05:00:00Z")),
        Some(ts("2026-05-11T03:00:00Z"))
    );
}

#[test]
fn daily_exactly_at_its_time_waits_for_tomorrow() {
    let activity = activity(daily("03:00"));
    assert_eq!(
        next_run(&activity, ts("2026-05-10T03:00:00Z")),
        Some(ts("2026-05-11T03:00:00Z"))
    );
}

#[test]
fn daily_crosses_month_and_year() {
    let activity = activity(daily("03:00"));
    assert_eq!(
        next_run(&activity, ts("2026-01-31T05:00:00Z")),
        Some(ts("2026-02-01T03:00:00Z"))
    );
    assert_eq!(
        next_run(&activity, ts("2026-12-31T05:00:00Z")),
        Some(ts("2027-01-01T03:00:00Z"))
    );
}

// --- weekly ---------------------------------------------------------------------------------

#[test]
fn weekly_from_wednesday_lands_on_next_monday() {
    let activity = activity(weekly(0, "09:00"));
    assert_eq!(
        next_run(&activity, ts("2026-05-13T12:00:00Z")),
        Some(ts("2026-05-18T09:00:00Z"))
    );
}

#[test]
fn weekly_on_the_same_day_depends_on_the_hour() {
    let activity = activity(weekly(0, "09:00"));
    assert_eq!(
        next_run(&activity, ts("2026-05-18T08:00:00Z")),
        Some(ts("2026-05-18T09:00:00Z"))
    );
    assert_eq!(
        next_run(&activity, ts("2026-05-18T10:00:00Z")),
        Some(ts("2026-05-25T09:00:00Z"))
    );
    assert_eq!(
        next_run(&activity, ts("2026-05-18T09:00:00Z")),
        Some(ts("2026-05-25T09:00:00Z"))
    );
}

// --- monthly --------------------------------------------------------------------------------

#[test]
fn monthly_day_15_fires_in_the_same_month_when_ahead() {
    let activity = activity(monthly(15, "12:00"));
    assert_eq!(
        next_run(&activity, ts("2026-04-10T00:00:00Z")),
        Some(ts("2026-04-15T12:00:00Z"))
    );
}

#[test]
fn monthly_day_31_clamps_to_february() {
    let activity = activity(monthly(31, "12:00"));
    assert_eq!(
        next_run(&activity, ts("2026-02-01T00:00:00Z")),
        Some(ts("2026-02-28T12:00:00Z"))
    );
    // Leap year: 29 instead of 28.
    assert_eq!(
        next_run(&activity, ts("2028-02-01T00:00:00Z")),
        Some(ts("2028-02-29T12:00:00Z"))
    );
    // The clamp is per month: March goes back to the 31st.
    assert_eq!(
        next_run(&activity, ts("2026-02-28T13:00:00Z")),
        Some(ts("2026-03-31T12:00:00Z"))
    );
}

#[test]
fn monthly_day_31_clamps_to_april() {
    let activity = activity(monthly(31, "12:00"));
    assert_eq!(
        next_run(&activity, ts("2026-04-01T00:00:00Z")),
        Some(ts("2026-04-30T12:00:00Z"))
    );
    assert_eq!(
        next_run(&activity, ts("2026-04-30T13:00:00Z")),
        Some(ts("2026-05-31T12:00:00Z"))
    );
}

#[test]
fn monthly_crosses_the_year() {
    let activity = activity(monthly(15, "12:00"));
    assert_eq!(
        next_run(&activity, ts("2026-12-20T00:00:00Z")),
        Some(ts("2027-01-15T12:00:00Z"))
    );
}

// --- window ---------------------------------------------------------------------------------

#[test]
fn window_start_pushes_the_first_run() {
    let mut activity = activity(interval(30));
    activity.last_run_at = Some(formatar(ts("2026-01-01T00:00:00Z")));
    activity.starts_at = Some(formatar(ts("2026-01-01T05:10:00Z")));

    // The grid is 00:00 + k*30; slots up to 05:00 fall before the window, so the first is 05:30.
    assert_eq!(
        next_run(&activity, ts("2026-01-01T00:10:00Z")),
        Some(ts("2026-01-01T05:30:00Z"))
    );
    assert_eq!(
        first_run(&activity, ts("2026-01-01T00:10:00Z")),
        Some(ts("2026-01-01T05:30:00Z"))
    );
}

#[test]
fn window_start_is_itself_a_valid_slot() {
    // With no last run the interval base *is* `starts_at`, so the activity fires there.
    let mut activity = activity(interval(30));
    activity.starts_at = Some(formatar(ts("2026-01-01T05:10:00Z")));

    assert_eq!(
        next_run(&activity, ts("2026-01-01T00:00:00Z")),
        Some(ts("2026-01-01T05:10:00Z"))
    );
}

#[test]
fn daily_window_start_skips_the_slot_before_it() {
    let mut activity = activity(daily("03:00"));
    activity.starts_at = Some(formatar(ts("2026-01-02T05:00:00Z")));

    // 03:00 on Jan 1 and Jan 2 are before the window; the first slot inside is Jan 3.
    assert_eq!(
        next_run(&activity, ts("2026-01-01T00:00:00Z")),
        Some(ts("2026-01-03T03:00:00Z"))
    );
}

#[test]
fn window_end_in_the_past_means_no_more_runs() {
    let mut activity = activity(interval(30));
    activity.ends_at = Some(formatar(ts("2026-01-01T02:00:00Z")));

    assert_eq!(
        next_run(&activity, ts("2026-01-01T01:30:00Z")),
        Some(ts("2026-01-01T02:00:00Z"))
    );
    assert_eq!(next_run(&activity, ts("2026-01-01T03:00:00Z")), None);
}

// --- pauses ---------------------------------------------------------------------------------

#[test]
fn pause_moves_the_slot_to_after_its_end() {
    let mut activity = activity(interval(30));
    activity.pauses = vec![pause("2026-01-01T00:20:00Z", "2026-01-01T00:45:00Z")];

    // 00:30 is inside the pause; the run moves to the first slot after 00:45.
    assert_eq!(
        next_run(&activity, ts("2026-01-01T00:00:00Z")),
        Some(ts("2026-01-01T01:00:00Z"))
    );
}

#[test]
fn pause_past_the_window_end_means_no_more_runs() {
    let mut activity = activity(interval(30));
    activity.ends_at = Some(formatar(ts("2026-01-01T02:00:00Z")));
    activity.pauses = vec![pause("2026-01-01T00:00:00Z", "2026-01-01T03:00:00Z")];

    assert_eq!(next_run(&activity, ts("2026-01-01T00:00:00Z")), None);
}

#[test]
fn two_overlapping_pauses_are_walked_in_order() {
    let mut activity = activity(interval(30));
    activity.pauses = vec![
        pause("2026-01-01T00:20:00Z", "2026-01-01T00:45:00Z"),
        pause("2026-01-01T00:45:00Z", "2026-01-01T02:10:00Z"),
    ];

    // 00:30 → first pause → 00:45 → second pause → 02:10 → next slot is 02:30.
    assert_eq!(
        next_run(&activity, ts("2026-01-01T00:00:00Z")),
        Some(ts("2026-01-01T02:30:00Z"))
    );
}

#[test]
fn pause_is_half_open_at_both_ends() {
    let mut activity = activity(interval(30));
    // `[starts_at, ends_at)`: the end itself is free, so 00:30 fires.
    activity.pauses = vec![pause("2026-01-01T00:00:00Z", "2026-01-01T00:30:00Z")];
    assert_eq!(
        next_run(&activity, ts("2026-01-01T00:00:00Z")),
        Some(ts("2026-01-01T00:30:00Z"))
    );

    // The start is inclusive: a slot exactly at 00:30 is pushed out of the pause.
    activity.pauses = vec![pause("2026-01-01T00:30:00Z", "2026-01-01T01:00:00Z")];
    assert_eq!(
        next_run(&activity, ts("2026-01-01T00:00:00Z")),
        Some(ts("2026-01-01T01:30:00Z"))
    );
}

// --- status and cap -------------------------------------------------------------------------

#[test]
fn paused_or_finished_status_never_fires() {
    let mut activity = activity(interval(30));
    activity.status = "paused".to_string();
    assert_eq!(next_run(&activity, ts("2026-01-01T00:00:00Z")), None);

    activity.status = "finished".to_string();
    assert_eq!(next_run(&activity, ts("2026-01-01T00:00:00Z")), None);
}

#[test]
fn max_runs_reached_means_no_more_runs() {
    let mut activity = activity(interval(30));
    activity.max_runs = Some(5);
    activity.runs_count = 4;
    assert!(next_run(&activity, ts("2026-01-01T00:00:00Z")).is_some());

    activity.runs_count = 5;
    assert_eq!(next_run(&activity, ts("2026-01-01T00:00:00Z")), None);
}

// --- validation: schedule -------------------------------------------------------------------

#[test]
fn validate_accepts_every_kind() {
    assert!(validate(&interval(30)).is_ok());
    assert!(validate(&interval(1)).is_ok());
    assert!(validate(&interval(525_600)).is_ok());
    assert!(validate(&once("2026-12-25T09:00:00Z")).is_ok());
    assert!(validate(&daily("03:00")).is_ok());
    assert!(validate(&weekly(0, "09:00")).is_ok());
    assert!(validate(&weekly(6, "23:59")).is_ok());
    assert!(validate(&monthly(1, "00:00")).is_ok());
    assert!(validate(&monthly(31, "12:00")).is_ok());
}

#[test]
fn validate_rejects_unknown_kind() {
    assert_eq!(
        validate(&schedule("hourly")).unwrap_err().code(),
        "invalid_kind"
    );
    assert_eq!(validate(&schedule("")).unwrap_err().code(), "invalid_kind");
}

#[test]
fn validate_interval_bounds() {
    assert_eq!(
        validate(&schedule("interval")).unwrap_err().code(),
        "invalid_interval_minutes"
    );
    assert_eq!(
        validate(&interval(0)).unwrap_err().code(),
        "invalid_interval_minutes"
    );
    assert_eq!(
        validate(&interval(525_601)).unwrap_err().code(),
        "invalid_interval_minutes"
    );
}

#[test]
fn validate_interval_seconds_bounds() {
    // One sweep (1 s) is the floor: below that the worker cannot honour the cadence.
    assert!(validate(&interval_secs(1)).is_ok());
    assert!(validate(&interval_secs(15)).is_ok());
    assert!(validate(&interval_secs(30)).is_ok());
    assert!(validate(&interval_secs(525_600 * 60)).is_ok());
    for bad in [0, -15] {
        assert_eq!(
            validate(&interval_secs(bad)).unwrap_err().code(),
            "invalid_interval_seconds",
            "interval_seconds {bad} should be rejected"
        );
    }
    assert_eq!(
        validate(&interval_secs(525_600 * 60 + 1))
            .unwrap_err()
            .code(),
        "invalid_interval_seconds"
    );
}

#[test]
fn validate_interval_rejects_two_steps() {
    let mut ambiguous = interval(1);
    ambiguous.interval_seconds = Some(15);
    assert_eq!(
        validate(&ambiguous).unwrap_err().code(),
        "conflicting_interval"
    );
}

#[test]
fn validate_interval_rejects_other_kind_fields() {
    let mut invalid = interval(30);
    invalid.at_time = Some("03:00".to_string());
    assert_eq!(
        validate(&invalid).unwrap_err().code(),
        "unsupported_schedule_field"
    );

    let mut invalid = interval(30);
    invalid.once_at = Some("2026-01-01T00:00:00Z".to_string());
    assert_eq!(
        validate(&invalid).unwrap_err().code(),
        "unsupported_schedule_field"
    );

    // The seconds form belongs to `interval` alone, same as the minutes form.
    let mut invalid = daily("03:00");
    invalid.interval_seconds = Some(30);
    assert_eq!(
        validate(&invalid).unwrap_err().code(),
        "unsupported_schedule_field"
    );
}

#[test]
fn validate_once_requires_a_parseable_time() {
    assert_eq!(
        validate(&schedule("once")).unwrap_err().code(),
        "invalid_once_at"
    );
    assert_eq!(
        validate(&once("2026-13-01T00:00:00Z")).unwrap_err().code(),
        "invalid_once_at"
    );
    // No offset: not RFC3339.
    assert_eq!(
        validate(&once("2026-01-01T00:00:00")).unwrap_err().code(),
        "invalid_once_at"
    );

    let mut invalid = once("2026-01-01T00:00:00Z");
    invalid.weekday = Some(0);
    assert_eq!(
        validate(&invalid).unwrap_err().code(),
        "unsupported_schedule_field"
    );
}

#[test]
fn validate_daily_requires_hh_mm() {
    assert_eq!(
        validate(&schedule("daily")).unwrap_err().code(),
        "invalid_at_time"
    );
    for bad in ["24:00", "03:60", "3:00", "0300", "03:0", "", "ab:cd"] {
        assert_eq!(
            validate(&daily(bad)).unwrap_err().code(),
            "invalid_at_time",
            "at_time {bad:?} should be rejected"
        );
    }

    let mut invalid = daily("03:00");
    invalid.interval_minutes = Some(30);
    assert_eq!(
        validate(&invalid).unwrap_err().code(),
        "unsupported_schedule_field"
    );
}

#[test]
fn validate_weekly_requires_weekday_zero_to_six() {
    assert_eq!(
        validate(&weekly(7, "09:00")).unwrap_err().code(),
        "invalid_weekday"
    );
    assert_eq!(
        validate(&weekly(-1, "09:00")).unwrap_err().code(),
        "invalid_weekday"
    );

    let mut missing = schedule("weekly");
    missing.at_time = Some("09:00".to_string());
    assert_eq!(validate(&missing).unwrap_err().code(), "invalid_weekday");

    let mut extra = weekly(0, "09:00");
    extra.day_of_month = Some(15);
    assert_eq!(
        validate(&extra).unwrap_err().code(),
        "unsupported_schedule_field"
    );

    let mut no_time = schedule("weekly");
    no_time.weekday = Some(0);
    assert_eq!(validate(&no_time).unwrap_err().code(), "invalid_at_time");
}

#[test]
fn validate_monthly_requires_day_one_to_31() {
    assert_eq!(
        validate(&monthly(0, "12:00")).unwrap_err().code(),
        "invalid_day_of_month"
    );
    assert_eq!(
        validate(&monthly(32, "12:00")).unwrap_err().code(),
        "invalid_day_of_month"
    );

    let mut missing = schedule("monthly");
    missing.at_time = Some("12:00".to_string());
    assert_eq!(
        validate(&missing).unwrap_err().code(),
        "invalid_day_of_month"
    );

    let mut extra = monthly(15, "12:00");
    extra.weekday = Some(2);
    assert_eq!(
        validate(&extra).unwrap_err().code(),
        "unsupported_schedule_field"
    );
}

// --- validation: activity (window, cap, pauses) ---------------------------------------------

#[test]
fn validate_activity_checks_the_window() {
    let mut activity = activity(interval(30));
    activity.starts_at = Some(formatar(ts("2026-01-02T00:00:00Z")));
    activity.ends_at = Some(formatar(ts("2026-01-01T00:00:00Z")));
    assert_eq!(
        validate_activity(&activity).unwrap_err().code(),
        "invalid_window"
    );

    // Equal bounds are not a window either.
    activity.ends_at = Some(formatar(ts("2026-01-02T00:00:00Z")));
    assert_eq!(
        validate_activity(&activity).unwrap_err().code(),
        "invalid_window"
    );

    activity.starts_at = Some("2026-01-02T00:00:00".to_string());
    activity.ends_at = Some(formatar(ts("2026-01-03T00:00:00Z")));
    assert_eq!(
        validate_activity(&activity).unwrap_err().code(),
        "invalid_window"
    );
}

#[test]
fn validate_activity_checks_max_runs_and_pauses() {
    let mut activity = activity(interval(30));
    activity.max_runs = Some(0);
    assert_eq!(
        validate_activity(&activity).unwrap_err().code(),
        "invalid_max_runs"
    );

    activity.max_runs = Some(1);
    activity.pauses = vec![pause("2026-01-01T02:00:00Z", "2026-01-01T02:00:00Z")];
    assert_eq!(
        validate_activity(&activity).unwrap_err().code(),
        "invalid_pause"
    );

    activity.pauses = vec![pause("2026-01-01T02:00:00Z", "2026-01-01T01:00:00Z")];
    assert_eq!(
        validate_activity(&activity).unwrap_err().code(),
        "invalid_pause"
    );

    activity.pauses = vec![pause("2026-01-01T01:00:00Z", "2026-01-01T02:00:00Z")];
    activity.starts_at = Some(formatar(ts("2026-01-01T00:00:00Z")));
    activity.ends_at = Some(formatar(ts("2027-01-01T00:00:00Z")));
    assert!(validate_activity(&activity).is_ok());
}

#[test]
fn validate_activity_propagates_the_schedule_error() {
    let mut activity = activity(daily("25:00"));
    activity.max_runs = Some(3);
    assert_eq!(
        validate_activity(&activity).unwrap_err().code(),
        "invalid_at_time"
    );
}
