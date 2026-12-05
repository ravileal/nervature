# M2a Task 5 — read-only pipeline API (plan)

- [done] 1. Write `tests/pipelines_api.rs` (RED): empty list, config order + enabled flag, exact pipeline shape, GET 404, runs newest-first/no-steps/default limit 50/limit clamp/invalid limit, detail step idx order + attempt order + 404/invalid id.
- [done] 2. Run `cargo test --test pipelines_api` → fail (4/4 with 404: routes absent).
- [done] 3. Implement: `get_pipeline` + list order by reconcile id in `src/db/pipelines.rs`; four GET handlers in `src/api_pipelines.rs` GET router; stable JSON shapes and snake_case errors.
- [done] 4. GREEN: `cargo test --test pipelines_api` 4/4; `cargo test` 305/305 (31 binaries); clippy shows only the pre-existing proxy warning.
- [done] 5. Write report at `.superpowers/sdd/2026-12-05-pipeline-engine-m2a/task-5-report.md` and commit with explicit paths: `feat(pipeline): expose pipelines and run history`.

Status legend: pending → in progress → done / blocked (with reason).
