## Why

Source files in this workspace have grown past navigable size, and the bulk is inline test code living inside production modules. Concretely:

- `crates/arkflow-core/src/executor/task.rs` is 8241 lines: ~5070 lines of production code followed by **five inline test modules** (`task.rs:5071`–`task.rs:8241`, ~3170 lines).
- `crates/arkflow-server/src/storage/mod.rs` is 8427 lines, of which ~4890 lines are two inline test modules (`storage/mod.rs:3540`, `storage/mod.rs:7622`).
- `crates/arkflow-core/src/lib.rs` — the crate root — carries a single `metadata_tests` module of ~3000 lines (`lib.rs:1068`–`lib.rs:4123`); its production content is ~1070 lines.
- `crates/arkflow-core/src/executor/job_runner_adapter.rs` is 4803 lines but only ~1320 lines are production (`job_runner_adapter.rs:1321` onward is tests).
- `crates/arkflow-plugin/src/wal/s3.rs` is 6410 lines, ~4140 of them one inline test module (`wal/s3.rs:2273`).

These are also the hottest files: since 2026-10-01, `storage/mod.rs` was touched by 17 commits and `executor/task.rs` by 15 — large diffs on these files raise review and merge-conflict cost for every engine/control-plane PR (structured-dlq alone added ~1500 lines to `task.rs`). The repo already has the target idiom in place — `arkflow-server/src/api/mod.rs:12-38` declares its tests as separate `*_api_tests` files, and `lib.rs:61` declares `mod message_batch_tests;` — so this change generalizes an established convention rather than inventing one. Nothing stops new files from regrowing past any threshold: there is no size budget anywhere in CI.

## What Changes

- **Extract inline test modules to sibling test files** in the 10 largest offenders (each carries ≥1350 lines of inline tests), as pure moves with zero logic change:
  - `executor/task.rs` (5 modules) → `executor/task/tests.rs`
  - `storage/mod.rs` (2 modules) → `storage/tests.rs`
  - `wal/s3.rs` → `wal/s3/tests.rs`
  - `executor/job_runner_adapter.rs` (3 modules) → `executor/job_runner_adapter/tests.rs`
  - `lib.rs` (`metadata_tests`, `process_result_tests`) → `src/metadata_tests.rs`, `src/process_result_tests.rs`
  - `wal/mod.rs` → `wal/tests.rs`
  - `input/kafka.rs` → `input/kafka/tests.rs`
  - `executor/event_time_gate.rs` → `executor/event_time_gate/tests.rs`
  - `runtime.rs` (5 modules) → `runtime/tests.rs`
  - `job.rs` (2 modules) → `job/tests.rs`
- **Add a file-size budget gate**: a workspace test (same pattern as `crates/arkflow/tests/examples_validate.rs`) that fails CI when a production `.rs` file exceeds 2000 lines or a test `.rs` file exceeds 3500 lines, with a committed grandfather manifest listing current offenders; entries are removed as later refactors shrink the files.
- No production behavior, public API, config schema, or docs-site change.

## Capabilities

### New Capabilities

- `file-size-budget`: CI-enforced size budget over workspace Rust sources (production vs test classification, thresholds, grandfather manifest lifecycle, failure behavior).

### Modified Capabilities

(none — test extraction is a pure code move; no existing spec-level requirement changes)

## Impact

- **Code**: the 10 files above shed their inline test modules into sibling files; module declarations switch to `#[cfg(test)] mod tests;` style pointing at the new files. Visibility of test-only imports/helpers may need `pub(crate)` adjustments — mechanical only.
- **New artifacts**: sibling test files (~28k relocated lines), `crates/arkflow/tests/file_size_budget.rs`, grandfather manifest (committed JSON next to the test).
- **CI**: no workflow YAML change — the gate rides the existing workspace test run (`cargo test --workspace --all-targets`).
- **Downstream work**: this change is the prerequisite for the follow-up refactor that splits `task.rs` / `storage` production monoliths and progressively delists grandfathered entries; it does not perform those splits itself.
