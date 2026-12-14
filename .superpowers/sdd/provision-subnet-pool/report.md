# Report — provision-subnet-pool (PSP1)

Branch `feat/provision-subnet-pool`, worktree `.worktrees/nervature-provision-subnet-pool`, base `origin/develop` 912ef38.

## Changes
- `apply_media_net_subnet` (`src/provision_engine.rs`): reads `<run_root>/.env` first; if `MEDIA_NET_SUBNET` is present, reuses it and returns without calling `NetworkSubnetSource::existing_subnets` or the allocator. Absent key keeps the old fail-closed allocation path.
- `allocate_media_subnet` (`src/docker_adapter.rs`): after exhausting `172.16.0.0/12` (16 /16s), scans `10.0.0.0/8` for the first free /16 (second octet 0..=255), skipping any candidate overlapping an occupied subnet (including partial /24 overlap). Named error only when both pools are exhausted.
- Whitelist derivation already uses `subnet_whitelist_prefix` (first two octets + `.*`), so a 10.x allocation yields `10.x.*`; pinned by a new test.

## Regression tests
- Seam reuse: `.env` with `MEDIA_NET_SUBNET=172.19.0.0/16` + failing subnet source -> succeeds with reused subnet (allocator/list never called); `.env` without key still allocates.
- Allocator: skips occupied 172.* and falls back to first free 10.* /16; partial /24 overlap marks the /16 occupied; total exhaustion over both pools returns named error containing both pools + exhausted.
- Whitelist: `10.20.0.0/16` -> `127.0.0.1,::1,10.20.*`, no generic `172.*`.

## Measured
Five focused suites (`cargo test --test provision_engine --test provision_spec --test docker_adapter --test run_workspace --test provision_e2e_sim`):
- docker_adapter: 16 passed, 0 failed
- provision_e2e_sim: 10 passed, 0 failed
- provision_engine: 83 passed, 0 failed
- provision_spec: 24 passed, 0 failed
- run_workspace: 12 passed, 0 failed
Total: 145 passed, 0 failed. `git diff --check` clean. Pre-fix runs failed on the new tests as expected.

## Concerns
- `cargo fmt --check` reports pre-existing formatting diffs in untouched files (`src/bin/nervature-cli.rs`) and unrelated lines in `docker_adapter.rs`/`provision_engine.rs`; not reformatted to keep the diff scoped.
- `pipelines.rs` needed no edit: reuse lives inside `apply_media_net_subnet`, which the seam already calls with the run workspace context.
- No push/merge/publish/deploy; no media-stack, `/opt/stacks`, `.env` production, or `hub-executor:*` touched.
