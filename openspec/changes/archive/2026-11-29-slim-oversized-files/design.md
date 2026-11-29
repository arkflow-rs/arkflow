## Context

10 production files each carry ≥1350 lines of inline `#[cfg(test)]` test modules (see proposal Why for the inventory: `executor/task.rs`, `storage/mod.rs`, `wal/s3.rs`, `executor/job_runner_adapter.rs`, `lib.rs`, `wal/mod.rs`, `input/kafka.rs`, `executor/event_time_gate.rs`, `runtime.rs`, `job.rs`). The repo already uses the target idiom elsewhere (`arkflow-server/src/api/mod.rs:12-38` declares separate `*_api_tests` module files; `lib.rs:61` declares `mod message_batch_tests;`), so extraction generalizes an established convention. There is currently no size budget enforced anywhere; CI runs `cargo test --workspace --all-targets`.

Constraints: this is a pure-move refactor — no behavior, API, or schema change; the structured-dlq/iceberg work just landed on these files so conflicts with parallel sessions are the main operational risk; CI additionally gates on rustfmt and prettier formatting.

## Goals / Non-Goals

**Goals:**

- Move every named inline test module in the 10 target files to its own sibling file, byte-for-byte (modulo the removed `mod` wrapper line and indentation).
- Add a CI-enforced size budget (workspace test + grandfather manifest) so the shrunk set cannot silently regrow and new files cannot start oversized.
- Keep `use super::*` import semantics identical so no test logic changes at all.

**Non-Goals:**

- No production-code splitting: `task.rs` domain seams, `storage` trait re-granularity, `job.rs` spec/plan split are follow-up changes (the gate's grandfather manifest is their worklist).
- No test rewrite, deletion, or consolidation across modules.
- No docs-site changes (no user-visible surface).
- Not extracting the smaller inline test blocks (<1350 lines, e.g. `output/kafka.rs`, `processor/llm.rs`) — they already fit under the production budget once their test bulk is disregarded; they can move opportunistically later.

## Decisions

### D1: One file per original module, module names preserved (no umbrella `tests` module)

Each inline `mod x_tests { ... }` becomes file `x_tests.rs` next to (or in the module dir of) its parent, declared in the parent as `#[cfg(test)] mod x_tests;`. The body moves verbatim: the wrapper line and one indent level are removed, nothing else is touched.

- *Why not one merged `tests.rs` per parent*: nesting the original modules one level deeper changes what `super::*` resolves to (the umbrella module, not the production module) and requires re-import chains — exactly the kind of subtle rewrite this change promises not to do. Keeping the original module as a direct child of the production module makes `use super::*` resolve identically.
- *Why not flattening the modules into one file*: module boundaries are test organization; crossing them risks symbol collisions (duplicate fixture names across modules are common) for zero benefit.
- Naming per parent:
  - `executor/task.rs` → `executor/task/{routing,worker_pool,watermark_idle,task_dispatch,task_loop}_tests.rs`
  - `storage/mod.rs` → `storage/{tests,job_storage_tests}.rs` (the module at `storage/mod.rs:3540` is already named `tests`)
  - `wal/s3.rs` → `wal/s3/tests.rs`; `wal/mod.rs` → `wal/tests.rs`; `input/kafka.rs` → `input/kafka/tests.rs`; `executor/event_time_gate.rs` → `executor/event_time_gate/{tests,cut_consistency_tests}.rs`
  - `executor/job_runner_adapter.rs` → `executor/job_runner_adapter/{validation,runner,metrics_registry}_tests.rs`
  - `lib.rs` → `src/{metadata_tests,process_result_tests}.rs` (siblings of the existing `src/message_batch_tests.rs` pattern)
  - `runtime.rs` → `runtime/{durability,startup_failure,validation_lifecycle,race,coverage}_tests.rs`
  - `job.rs` → `job/{placement,coverage}_tests.rs`
- Rust 2018 edition allows `foo.rs` with a `foo/` directory sibling, so no file is renamed.

### D2: Gate lives in `crates/arkflow/tests/file_size_budget.rs` + a committed manifest JSON

Same pattern as `crates/arkflow/tests/examples_validate.rs` (repo-relative checks in the binary crate's integration tests). The test walks `crates/*/src/**/*.rs` and `crates/*/tests/**/*.rs` from the workspace root (resolved via `CARGO_MANIFEST_DIR`), classifies each file, and fails when over budget and not grandfathered.

- Classification rule (deterministic, no config): a file is a **test file** if its stem is `tests` or ends with `_tests`, or any path segment between `src/` and the file is named `tests`; everything else is **production**.
- Thresholds: **production 2000**, **test 3500** lines. Rationale: after extraction the over-2000 production set is exactly the ~10 known monoliths the follow-up refactor targets; 3500 covers all existing dedicated test files except the 7 already-known giants (`executor/tests.rs` 10055, `api/tests.rs` 8433, `agent/tests.rs` 6974, `hub/tests.rs` 6187, `metadata_conformance.rs` 6084, `window/tests.rs` 5280, `remote/tests.rs` 5123).
- Manifest: `crates/arkflow/tests/file_size_budget_manifest.json`, entries `{ "path": "crates/.../foo.rs", "reason": "<one line>" }`, path separators `/`. On failure the test prints the exact JSON entries to paste, so adding a justified entry is self-service.
- Manifest hygiene: the test errors on a manifest entry whose path no longer exists (stale-entry detection) so the list cannot rot silently; deleting an entry after a shrink PR is the visible progress mechanism.

### D3: Grandfathered files are fully exempt (no growth cap inside the exemption)

A grandfathered path bypasses the budget entirely. Capping grandfathered files at their current size would make the manifest carry line counts that churn on every unrelated edit of those files — high friction, low value, and the follow-up refactor PRs will shrink or delist them anyway. Documented limitation, accepted.

### D4: Task order — gate first, extractions second, manifest regenerated last

The gate is built against the current tree (grandfathering everything it flags), then extractions land file-by-file, then the manifest is regenerated from the final tree (several entries drop out automatically because the moved test bulk now lives under separate files at or below 3500). This keeps CI green at every commit.

### D5: Verification = test-count parity + full gates

Invariant for a pure move: `cargo test --workspace --all-targets` green and total collected test count identical before/after (assert via `cargo test -- --list | grep -c ': test'` on the base commit vs the PR head). Plus the standard CI gates (rustfmt, clippy, prettier). No docs tasks: the change has no user-visible surface; the only documentation delta is one AGENTS.md bullet describing the budget gate for future agents (CI-checked docs unaffected).

## Risks / Trade-offs

- [`use super::*` silently resolving differently] → D1 preserves module names and parent-child structure exactly; test-count parity check (D5) catches any module that fails to compile or drops tests; no umbrella nesting anywhere.
- [`#[cfg(test)]` imports/helpers in parent files become "unused" warnings] → they stay in the parent and remain reachable through the child's `use super::*` glob; if any specific import does go unused, the move PR deletes that single line (visible, mechanical).
- [Conflicts with parallel sessions on the hottest files] → single dedicated worktree branch, land promptly as one PR; extraction commits are per-file so a conflict resolution is trivially "ours moved, theirs edited" re-application.
- [Gate flags a legitimate outlier (e.g. a generated registry-style table)] → `reason` field in the manifest records the justification; adding an entry is a one-line self-service JSON paste printed by the failure message.
- [Manifest rots (paths renamed)] → stale-entry error (D2) fails CI and names the offending entry.
- [Threshold debate re-litigated every PR] → thresholds are constants in the test file with a comment pointing at this design doc; changing them is a visible diff.

## Migration Plan

Single PR, no deploy surface (CI-only + code move). Rollback = revert the PR. Order inside the PR (commit-per-file where practical):

1. Gate test + manifest generated from current tree (CI green — everything over budget is grandfathered).
2. Ten extraction commits (one per parent file), each followed by `cargo test -p <crate>` locally.
3. Manifest regeneration + AGENTS.md bullet + final full workspace gates.

## Open Questions

None — thresholds (2000/3500) and the exempt-without-cap policy (D3) are ratified here; revisit only if the follow-up refactor PRs reveal a needed adjustment.
