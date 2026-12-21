# stage-env-precedence — report

Branch `fix/stage-env-precedence` (base `origin/develop` `ef0b300`).

## Fix
- `src/pipelines.rs` `stage_env`: entries declared in `stage.env` are skipped when the name
  is already present in `env_overrides`, so the selected environment override is not
  shadowed by the hub process value (the executor resolves duplicate names last-wins).
  Declared inputs remain pushed last; no other precedence changed.

## Regression test
- `pipelines::tests::stage_env_keeps_selected_environment_override_over_hub_process_value`
  in `src/pipelines.rs`: unique per-pid env names with an `ENV` mutex and RAII guard that
  restores the previous process value. Asserts the resolved value (map collapse, last wins)
  for an overridden name is the pipeline override, the name appears once, and a name without
  override still comes from the process.
- RED before fix: `cargo test --lib pipelines::tests::stage_env_keeps_... -- --exact` =>
  0 passed, 1 failed (`left: Some("from-hub-process")`, `right: Some("from-selected-environment")`).
- GREEN after fix:
  - `cargo test --lib pipelines::` => 22 passed, 0 failed, 0 ignored (196 filtered).
  - `cargo test --test provision_engine --test provision_spec --test provision_e2e_sim --test run_workspace --test provision`
    => provision 12/0, provision_e2e_sim 10/0, provision_engine 70/0, provision_spec 24/0,
    run_workspace 12/0 (128 passed, 0 failed).
- `git diff --check` clean. `rustfmt --check src/pipelines.rs` shows only pre-existing diffs
  outside the touched regions.

## Concerns
- None blocking. `cargo clean` executed after verification to avoid orphan `target/`.
