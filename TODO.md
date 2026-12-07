# Executor resource limits

- [x] done: Add `executor_memory_mb`/`executor_cpus` to CLI + `ExecutorConfig` + docker spawn (`HostConfig.memory`/`nano_cpus`) with tests proving limits are applied and omitted when unset. Proof: `cargo test destinations::command::tests --lib` (10 passed).
- [x] done: Expose executor limits in `GET /status` and editable UI (`GET/PUT /executor/config` + dashboard panel). Proof: handlers compile, lib tests 88 passed, panel loads/saves via API.
- [x] done: Wire stack compose args (`--executor-memory-mb`/`--executor-cpus` via `HUB_EXECUTOR_MEMORY_MB`/`HUB_EXECUTOR_CPUS`) in `media-stack/docker-compose.hub.yml`. Proof: args present in compose command.
- [x] done: `cargo check` ok; `cargo test --lib` 88 passed. Clippy `-D warnings` fails only on 3 pre-existing unrelated issues (pipelines.rs/mesh.rs), none in touched files.
