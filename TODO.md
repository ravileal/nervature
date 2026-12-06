# M2a Task 5 — read-only pipeline API (plan)

- [done] 1. Write `tests/pipelines_api.rs` (RED): empty list, config order + enabled flag, exact pipeline shape, GET 404, runs newest-first/no-steps/default limit 50/limit clamp/invalid limit, detail step idx order + attempt order + 404/invalid id.
- [done] 2. Run `cargo test --test pipelines_api` → fail (4/4 with 404: routes absent).
- [done] 3. Implement: `get_pipeline` + list order by reconcile id in `src/db/pipelines.rs`; four GET handlers in `src/api_pipelines.rs` GET router; stable JSON shapes and snake_case errors.
- [done] 4. GREEN: `cargo test --test pipelines_api` 4/4; `cargo test` 305/305 (31 binaries); clippy shows only the pre-existing proxy warning.
- [done] 5. Write report at `.superpowers/sdd/2026-12-05-pipeline-engine-m2a/task-5-report.md` and commit with explicit paths: `feat(pipeline): expose pipelines and run history`.

## Clear stale M1 topic on `pipeline-poll` (fix/clear-activity-topic)

- [done] 1. Add RED regression in `tests/pipelines_trigger.rs`: pre-existing `run_pipeline` row with `topic='pipeline.requested'`, config without topic → first reconcile clears it, second reports no divergence and leaves `updated_at` untouched; negative case: `publish_event` with empty topic rejected. RED proved: test fails at `stale M1 topic must be cleared` (left `pipeline.requested`, right `""`) while `activities_updated == 1`.
- [done] 2. Fix the layers: `src/provision.rs` sends an explicit empty topic for a topic-less `run_pipeline`; `src/db/activities.rs` update honours an explicit empty topic only for `run_pipeline` (absent still means "keep", `publish_event` still requires a non-empty topic). GREEN on the new test.
- [done] 2b. Harden pre-existing race in `run_pipeline_passes_the_activity_payload_to_the_stage`: the stage writes the trace file before the worker marks the run `succeeded`, so the immediate status assert can see `running` under load (observed once in a full run). Now waits for the terminal status before asserting.
- [done] 3. GREEN: `cargo test --test pipelines_trigger` 8/8, `cargo test --test pipelines_config` 13/13, full `cargo test` 307/307, all with `PATH=/home/ravi/.cargo/bin:/usr/bin:/bin`.
- [done] 4. Commit with explicit paths and update this list to done in the same action.

Status legend: pending → in progress → done / blocked (with reason).
