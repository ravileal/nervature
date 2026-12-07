# Executor resource limits

- [x] done: Add `executor_memory_mb`/`executor_cpus` to CLI + `ExecutorConfig` + docker spawn (`HostConfig.memory`/`nano_cpus`) with tests proving limits are applied and omitted when unset. Proof: `cargo test destinations::command::tests --lib` (10 passed).
- [x] done (minimal): Expose executor limits in `GET /status` payload and render them in the dashboard (visible config on screen). Proof: status inserts `executor{image,memory_mb,cpus}`; dashboard shows fixed bottom badge from `/status`.
- [x] done: Wire stack compose args (`--executor-memory-mb`/`--executor-cpus` via `HUB_EXECUTOR_MEMORY_MB`/`HUB_EXECUTOR_CPUS`) in `media-stack/docker-compose.hub.yml`. Proof: args present in compose command.
- [ ] pending: Full test suite / clippy clean run (long) and review.
