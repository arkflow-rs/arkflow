# file-size-budget Specification

## Purpose

Keep workspace Rust sources navigable by enforcing a committed per-file line budget as part of the workspace test run. Production files are capped at 2000 lines and test files at 3500 lines; classification is deterministic from the path alone (no per-file configuration), and pre-existing oversized files are exempted through a committed grandfather manifest whose entries carry a one-line reason. The gate fails on stale manifest entries, prints a ready-to-paste manifest entry for new violations, and an exemption disappears as soon as its file shrinks back under budget.

## Requirements

### Requirement: Size budget enforcement over workspace Rust sources

The workspace SHALL run a size-budget test as part of `cargo test --workspace --all-targets` that fails when any Rust source file under `crates/*/src/` or `crates/*/tests/` exceeds its line budget, unless the file is listed in the grandfather manifest. The budget SHALL be 2000 lines for production files and 3500 lines for test files.

#### Scenario: Unlisted production file over budget fails the gate

- **WHEN** a production `.rs` file that is not in the grandfather manifest exceeds 2000 lines
- **THEN** the size-budget test fails and its output names the offending file, its line count, and its budget

#### Scenario: Unlisted test file over budget fails the gate

- **WHEN** a test `.rs` file that is not in the grandfather manifest exceeds 3500 lines
- **THEN** the size-budget test fails and its output names the offending file, its line count, and its budget

#### Scenario: Files within budget pass

- **WHEN** every non-grandfathered `.rs` file is at or under its budget
- **THEN** the size-budget test passes

#### Scenario: Grandfathered file over budget passes

- **WHEN** a `.rs` file listed in the grandfather manifest exceeds its budget
- **THEN** the size-budget test passes for that file (full exemption, no growth cap inside the exemption)

### Requirement: Deterministic test vs production classification

The gate MUST classify each `.rs` file deterministically from its path alone, with no per-file configuration: a file is a **test file** if its stem is `tests` or ends with `_tests`, or if any path segment between `src/` (or the crate root for `crates/*/tests/`) and the file is named `tests`; all other files are **production files**.

#### Scenario: Dedicated test module files classified as test files

- **WHEN** the gate evaluates a file named `tests.rs`, `task_loop_tests.rs`, or `crates/x/tests/foo.rs`
- **THEN** the file is classified as a test file and measured against the 3500-line budget

#### Scenario: All other files classified as production

- **WHEN** the gate evaluates a file whose path matches none of the test-classification rules (e.g. `executor/task.rs`, `storage/sqlite.rs`)
- **THEN** the file is classified as a production file and measured against the 2000-line budget

### Requirement: Grandfather manifest lifecycle

The gate MUST read its exemptions from a committed manifest file (`crates/arkflow/tests/file_size_budget_manifest.json`) whose entries carry a workspace-relative path (with `/` separators) and a one-line `reason`. The gate MUST fail with a stale-entry error when the manifest lists a path that no longer exists. When the gate fails on an unlisted file, its output MUST include the exact JSON entry to paste so adding a justified exemption is self-service.

#### Scenario: Stale manifest entry fails the gate

- **WHEN** the manifest lists a path that no longer exists in the workspace (e.g. the file was renamed or deleted)
- **THEN** the size-budget test fails and names the stale entry

#### Scenario: Failure output is self-service

- **WHEN** the gate fails because an unlisted file exceeds its budget
- **THEN** the failure output contains a ready-to-paste manifest entry for that file containing its path and an empty reason to fill in

#### Scenario: Shrinking a file removes its exemption

- **WHEN** a grandfathered file is brought at or under its budget
- **THEN** its manifest entry is deleted and the size-budget test still passes
