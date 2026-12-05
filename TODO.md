# M2a Task 4 — activity trigger + manual API (plan)

- [done] 1. Write `tests/pipelines_trigger.rs` (RED) covering: run_pipeline slot trigger + replay, publish_event unchanged, topic-less accepted only for run_pipeline, manual POST 202/404/400, reconcile stability.
- [done] 2. Run `cargo test --test pipelines_trigger` → fail as expected (8 compile errors: missing module/fields/function).
- [done] 3. Implement: `pipeline` column + ActivityConfig/NewActivityRequest/Activity fields, validation, reconcile compare, scheduler dispatch by action, `src/api_pipelines.rs` POST run, worker handle in AppState/main.
- [done] 4. GREEN: `cargo test --test pipelines_trigger` (6/6) and `cargo test` (all binaries green).
- [done] 5. Commit `28ec741` with explicit paths + report written at `.superpowers/sdd/2026-12-05-pipeline-engine-m2a/task-4-report.md`.

Status legend: pending → in progress → done / blocked (with reason).
