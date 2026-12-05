# M2a Task 4 — activity trigger + manual API (plan)

- [done] 1. Write `tests/pipelines_trigger.rs` (RED) covering: run_pipeline slot trigger + replay, publish_event unchanged, topic-less accepted only for run_pipeline, manual POST 202/404/400, reconcile stability.
- [done] 2. Run `cargo test --test pipelines_trigger` → fail as expected (8 compile errors: missing module/fields/function).
- [done] 3. Implement: `pipeline` column + ActivityConfig/NewActivityRequest/Activity fields, validation, reconcile compare, scheduler dispatch by action, `src/api_pipelines.rs` POST run, worker handle in AppState/main.
- [done] 4. GREEN: `cargo test --test pipelines_trigger` (6/6) and `cargo test` (all binaries green).
- [done] 5. Commit `be14f14` with explicit paths + report written at `.superpowers/sdd/2026-12-05-pipeline-engine-m2a/task-4-report.md`.
- [done] Review fix 1. Negative test `hostile_payload_trigger_key_cannot_hijack_the_slot_identity` added; RED reproduced (one run instead of two).
- [done] Review fix 2. `pipeline_input` strips `trigger_key`; failure log says `scheduler: activity run failed` with the action. Flaky trace wait changed from file-exists to content-ready.
- [done] Review fix 3. GREEN: `pipelines_trigger` 7/7; `cargo test` 301/301 twice; fix report appended; commit with explicit paths.

Status legend: pending → in progress → done / blocked (with reason).
