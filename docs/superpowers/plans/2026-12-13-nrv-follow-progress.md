# nrv follow progress Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Make `nrv pipeline run` show a real percentage and live, deduplicated stage output even when stage scripts emit no `PROGRESS` markers, including when stderr is a pipe.

**Architecture:** Keep the existing marker-driven `PROGRESS` path (`97f3a01`) as the preferred source. Add a stage-status fallback (`succeeded|failed|skipped` over `steps.len()`) and a per-stage new-line tail in `follow_run`; render the same information on the TTY progress bar and on plain non-TTY stderr lines. No API, hub, or pipeline-script changes.

**Tech Stack:** Rust, `cliclack` 0.5.8, `reqwest`, `serde_json`, `tokio`; tests via `cargo test` and a stub HTTP server in `tests/cli_follow_progress.rs`.

**Spec:** `docs/superpowers/specs/2026-12-13-nrv-follow-progress-design.md`

## Global Constraints

- Change only `src/bin/nervature-cli.rs` and `tests/cli_follow_progress.rs` (plus `TODO.md` and the report artifact). No hub, API, manifest, `.env`, or production stack changes.
- `--json` (compact) must keep stdout as a single final JSON object with no progress/detail lines anywhere.
- Never emit ANSI escapes when stderr is not a TTY.
- Reuse `progress_percent(n, total)`, `redact_text`, and `ProgressTracker`; do not duplicate their decisions.
- Redact token and `redactions` before printing any output line.
- Test state transitions with ANTES / DURANTE / DEPOIS, positive **and** negative assertions.
- Do not remove images `hub-executor:trace-95538a3` or `hub-executor:local`.
- Commit with explicit paths (never `git add -A`); no push, merge, or deploy.
- Clean the worktree's `target/` with `cargo clean` when the task ends.

## Review Focus

- A stage output with **no** `PROGRESS` marker: the CLI must still print a percentage from stage statuses — pinned by the stub-hub integration test with `running` steps whose output is ordinary text.
- `stderr` redirected to a pipe: lines must contain `%` and never `\x1b[` — pinned by capturing the child process output and asserting on the byte string.
- Output that grows between polls: only genuinely new complete lines are printed, never the whole output again — pinned by the dedup unit test with `emitted` carried across calls.
- `--json`: stdout must remain exactly one JSON object; no progress or output detail — pinned by the existing test plus an explicit assertion for the new lines.
- Mixed sources: when a `PROGRESS` marker exists it still wins over the status-derived fallback — pinned by the existing marker test.

---

### Task 1: percentage fallback and live output in `follow_run`

**Files:**
- Modify: `src/bin/nervature-cli.rs` — helpers near `parse_progress`/`progress_percent` (~line 700) and `follow_run` (~lines 780-930)
- Test: `tests/cli_follow_progress.rs`

**Interfaces:**
- Consumes: `progress_percent(n: u64, total: u64) -> u64`, `redact_text(&str) -> String`, `ProgressTracker::observe(&mut self, step: &str, output: &str) -> Option<PipelineProgress>`, `format_progress_message(label, n, total, elapsed_secs) -> String`, `stage_output_tail(step, token, redactions) -> Option<String>`, `request_raw(base, path, None, token)`.
- Produces (internal to this file):
  - `fn stage_progress(steps: &[serde_json::Value]) -> (u64, u64, u64, String)` returning `(done, total, current_idx, current_name)`; `done` counts `succeeded|failed|skipped`; `current_idx = idx+1` of the first `running` step, else `total`; `current_name` is that step's `name`, else empty. `total == 0` yields `(0, 0, 0, String::new())`.
  - `fn fresh_output_lines<'a>(output: &'a str, emitted: &mut usize) -> Vec<&'a str>`: only complete lines (all but a trailing partial line), skipping the first `*emitted`; updates `*emitted` to the count of complete lines; if the output shrank below `*emitted`, reset to 0 and return all complete lines.
  - Rendered non-TTY signature: `[run {run_id}] [{i}/{n}] {stage} · {pct}% · {elapsed}s`.
  - Rendered non-TTY marker line: `[run {run_id}] PROGRESS {n}/{total} {pct}% {label}`.
  - Live detail line: `{stage} │ {line}` on stderr, redacted.
- The TTY bar keeps `set_length/set_position` from markers when present; otherwise `set_length(total)` / `set_position(done)` and message `[{i}/{n}] {stage} · {pct}% · {elapsed}s`.

- [ ] **Step 1: write the failing unit tests**

In `src/bin/nervature-cli.rs`'s `#[cfg(test)] mod tests`, add tests that call `stage_progress` and `fresh_output_lines` directly:
  - `stage_progress` over four steps (`succeeded`, `running` with `idx:1`, `skipped`, queued) returns `(2, 4, 2, "gates")`; zero steps returns `(0,0,0,"")`.
  - `fresh_output_lines("a\nb\npartial", &mut emitted)` returns `["a","b"]` with `emitted == 2`; a second call with `"a\nb\nc\npartial"` returns `["c"]`; a shorter output `"a\n"` returns `["a"]` with `emitted == 1`.

- [ ] **Step 2: run the tests and confirm RED**

Run: `cargo test --bin nervature-cli stage_progress -- --nocapture` and `cargo test --bin nervature-cli fresh_output_lines -- --nocapture`
Expected: compile error — the functions do not exist yet.

- [ ] **Step 3: implement the two helpers**

Add the exact signatures above next to `progress_percent`. No dependency on TTY, network, or tokio. Do not modify `progress_percent`.

- [ ] **Step 4: run the tests and confirm GREEN**

Run: `cargo test --bin nervature-cli stage_progress -- --nocapture && cargo test --bin nervature-cli fresh_output_lines -- --nocapture`
Expected: PASS, all cases above.

- [ ] **Step 5: write the failing integration test**

In `tests/cli_follow_progress.rs`, add a test using `serve_sequence` with `NERV_PIPELINE_POLL_MS` small, serving polls of a `running` step whose `output` is ordinary text with **no** `PROGRESS` marker, followed by a `succeeded` body. Run the built `nervature-cli` with stderr captured (non-TTY). Assert DURANTE: stderr contains `[1/1]` and `0%` or a computed `%` and does **not** contain `PROGRESS` nor `\x1b[` — while the run is still `running`. Assert DEPOIS: final stdout is exactly one JSON object with `status: succeeded`, and stdout contains none of the new progress strings. Also assert the existing marker test still passes unchanged.

- [ ] **Step 6: run the integration test and confirm RED**

Run: `cargo test --test cli_follow_progress -- --nocapture`
Expected: FAIL — new assertions cannot find `[1/1]` / `%` in stderr.

- [ ] **Step 7: integrate into `follow_run`**

Replace the `name=status` signature with the rendered `[{i}/{n}] stage · pct% · elapsed` line; keep emitting only on signature change. Add a `BTreeMap<String, usize>` of emitted-line counts; on every poll, for each `running` step, call `fresh_output_lines` on its `output`, redact each line, and print `{stage} │ {line}` to stderr (max 10 lines per poll, with a truncation warning). Keep `ProgressTracker`/marker rendering and the TTY bar intact; use status-derived `(done,total,i,name)` only when `ProgressTracker::observe` yields nothing. Do not touch `print_json`.

- [ ] **Step 8: run the full focused suite and confirm GREEN**

Run: `cargo test --bin nervature-cli && cargo test --test cli_follow_progress -- --nocapture`
Expected: PASS, including the pre-existing marker and `--json` tests.

- [ ] **Step 9: verify with a real pty smoke**

Run a pty smoke of `nrv pipeline run` against a stub hub (or the existing driver) and confirm the TTY bar shows `%` and detail lines do not corrupt the bar. Record command and output in the report.

- [ ] **Step 10: checks, cleanup, commit**

Run `bash -n` is not applicable (Rust); run `git diff --check`, `cargo clean`, commit with explicit paths:
`git add src/bin/nervature-cli.rs tests/cli_follow_progress.rs TODO.md .superpowers/sdd/<lane>/report.md`
Message: `feat(cli): show fallback percentage and live stage output in follow`.
