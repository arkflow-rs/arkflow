## 1. Baseline & size-budget gate

- [x] 1.1 Record baseline: on the base commit run `cargo test --workspace --all-targets -- --list | grep -c ': test'` and save the count for the parity check in 3.2
- [x] 1.2 Write `crates/arkflow/tests/file_size_budget.rs`: walk `crates/*/src/**/*.rs` + `crates/*/tests/**/*.rs` from the workspace root, classify per spec (stem `tests`/`*_tests` or `tests` path segment → test file), enforce 2000/3500, fail on stale manifest paths, print ready-to-paste JSON entry on unlisted violations
- [x] 1.3 Generate `crates/arkflow/tests/file_size_budget_manifest.json` from the current tree (every file the gate flags, with a one-line reason) and verify `cargo test -p arkflow --test file_size_budget` passes (baseline count = 3126)

## 2. Inline test extraction (one commit per parent file; body moved verbatim, module names preserved, `#[cfg(test)] mod x_tests;` declared in the parent)

- [x] 2.1 `arkflow-core/src/lib.rs`: `metadata_tests` → `src/metadata_tests.rs`, `process_result_tests` → `src/process_result_tests.rs`
- [x] 2.2 `arkflow-core/src/executor/task.rs`: `routing_tests`, `worker_pool_tests`, `watermark_idle_tests`, `task_dispatch_tests`, `task_loop_tests` → `executor/task/*_tests.rs`
- [x] 2.3 `arkflow-server/src/storage/mod.rs`: `tests` → `storage/tests.rs`, `job_storage_tests` → `storage/job_storage_tests.rs`
- [x] 2.4 `arkflow-plugin/src/wal/s3.rs`: `tests` → `wal/s3/tests.rs`
- [x] 2.5 `arkflow-core/src/executor/job_runner_adapter.rs`: `validation_tests`, `runner_tests`, `metrics_registry_tests` → `executor/job_runner_adapter/*_tests.rs`
- [x] 2.6 `arkflow-core/src/wal/mod.rs`: `tests` → `wal/tests.rs`
- [x] 2.7 `arkflow-plugin/src/input/kafka.rs`: `tests` → `input/kafka/tests.rs`
- [x] 2.8 `arkflow-core/src/executor/event_time_gate.rs`: `tests` → `executor/event_time_gate/tests.rs`, `cut_consistency_tests` → `executor/event_time_gate/cut_consistency_tests.rs`
- [x] 2.9 `arkflow-core/src/runtime.rs`: `durability_tests`, `startup_failure_tests`, `validation_lifecycle_tests`, `race_tests`, `coverage_tests` → `runtime/*_tests.rs`
- [x] 2.10 `arkflow-core/src/job.rs`: `placement_tests` → `job/placement_tests.rs`, `coverage_tests` → `job/coverage_tests.rs`
- [x] 2.11 After each extraction in 2.1–2.10: `cargo test -p <parent crate>` green and `cargo fmt --check` clean on touched files (no docs tasks required — this change has no user-visible surface)

## 3. Closure & parity

- [x] 3.1 Regenerate the manifest from the final tree: delete entries that no longer exceed budget (moved test bulk now sits in separate files), re-run `cargo test -p arkflow --test file_size_budget`
- [ ] 3.2 Assert test-count parity: collected test count equals the baseline from 1.1 (`cargo test --workspace --all-targets -- --list | grep -c ': test'`)
- [x] 3.3 Add one AGENTS.md bullet documenting the budget gate (thresholds, manifest location, self-service exemption flow)
- [ ] 3.4 Full local gates before push: `cargo fmt --all --check`, `cargo clippy --workspace --all-targets`, `cargo test --workspace --all-targets --no-fail-fast`, prettier check on changed `.md`/JSON files
