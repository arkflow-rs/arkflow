# python-sdk-packaging Specification

## Purpose
TBD - created by archiving change add-python-embedded-sdk. Update Purpose after archive.
## Requirements
### Requirement: The SDK SHALL be released as an explicitly experimental surface
Until stabilization is announced, the SDK SHALL mark itself experimental in every user-visible surface: the Python package SHALL carry a `0.x` version and an Alpha development-status classifier; `import arkflow` SHALL emit a visible experimental warning (a Python `Warning`, suppressible by standard means) stating that the API may change or break in any release; the Rust crate root and `.pyi` stubs SHALL carry the same notice in their docs; and every SDK documentation page (EN and zh-Hans) SHALL open with an experimental admonition using the site's existing `:::warning` convention. These markers SHALL be removable in one place once the surface stabilizes.

#### Scenario: Version and classifier signal instability
- **WHEN** the built wheel metadata is inspected
- **THEN** the version is `0.x` and the classifier indicates Alpha/experimental development status

#### Scenario: Import warns about instability
- **WHEN** a user runs `import arkflow` in a fresh interpreter
- **THEN** an experimental-API warning mentioning potential breaking changes is emitted (unless suppressed by the user)

#### Scenario: Documentation carries the notice in both languages
- **WHEN** any SDK documentation page (EN or zh-Hans) is opened
- **THEN** an experimental/breaking-changes admonition appears before the page content

### Requirement: The SDK SHALL live in a dedicated maturin-packaged crate
The repository SHALL add `crates/arkflow-py` as a workspace member with `crate-type = ["cdylib", "rlib"]` and a `pyproject.toml` configured for maturin (`python-source = "python"`, `module-name = "arkflow._arkflow"`, the `extension-module` feature enabled only for wheel builds). The native module SHALL be importable after `maturin develop` as `arkflow._arkflow`, with the public surface re-exported from `python/arkflow/__init__.py` and typed by complete `.pyi` stubs.

#### Scenario: maturin develop produces an importable module
- **WHEN** a contributor runs `maturin develop` in `crates/arkflow-py`
- **THEN** `import arkflow` succeeds and `arkflow._arkflow` resolves to the native extension module

#### Scenario: Stubs cover the public surface
- **WHEN** a type checker (mypy/pyright) runs over the documented SDK examples
- **THEN** `Pipeline`, `PipelineHandle`, the error classes, and `run_yaml` resolve through `_arkflow.pyi`/package stubs without missing-stub errors

### Requirement: extension-module SHALL be optional so workspace gates stay green
`arkflow-py` SHALL define `extension-module = ["pyo3/extension-module"]` as an optional feature disabled by default, and the default workspace build SHALL NOT enable it. `cargo test --workspace --all-targets` and `cargo clippy --workspace --all-targets -- -D warnings` SHALL pass on a machine with a normal Python installation without enabling `extension-module`. Enabling `extension-module` SHALL be exercised only by the maturin wheel build (and SDK integration tests that explicitly opt in).

#### Scenario: Workspace gates unaffected by the new crate
- **WHEN** CI runs `cargo test --workspace --all-targets` and `cargo clippy --workspace --all-targets -- -D warnings` on a PR touching only `crates/arkflow-py`
- **THEN** both pass without any pyo3-specific flags and without enabling `extension-module`

#### Scenario: Wheel build enables extension-module
- **WHEN** maturin builds the wheel from `crates/arkflow-py`
- **THEN** the build enables `extension-module` and the produced wheel's extension does not link the host libpython

### Requirement: Wheel builds SHALL pin a lightweight feature set
`arkflow-py` SHALL depend on `arkflow-plugin` with `default-features = false`, enabling only `engine-minimal`, `ai-vector-rustls` (the rustls TLS twin of the `ai-vector` family — the manylinux wheel build has no OpenSSL headers, and dynamic OpenSSL linkage would break wheel portability), `processors-vrl`, and optionally `connectors-kafka` (enabled on Linux/macOS wheel targets). The dependency graph of the wheel build SHALL NOT contain `duckdb`, `ballista`, `hdfs-native-object-store`, `pulsar`, `mongodb`, `rdkafka`, or `openssl-sys` when `connectors-kafka` is disabled. The measured wheel size SHALL be recorded with the implementing PR against a 15–25 MB target; the structural exclusion (dependency graph) SHALL be machine-checked, the size figure recorded as a baseline, not a hard gate.

#### Scenario: ai-vector-rustls avoids OpenSSL in the wheel graph
- **WHEN** `cargo tree -p arkflow-py` is resolved for the default wheel feature set
- **THEN** neither `openssl-sys` nor `native-tls` appears (sqlx TLS resolves through rustls)

#### Scenario: The binary keeps native-tls behavior
- **WHEN** the standalone binary builds with default features
- **THEN** the `ai-vector` family still selects `tls-native-tls` (sqlx prefers native when both TLS features are unified, so binary behavior is unchanged)

#### Scenario: Wheel dependency graph excludes heavy families
- **WHEN** `cargo tree` is resolved for the wheel feature set of `arkflow-py` (without `connectors-kafka`)
- **THEN** none of `duckdb`, `ballista`, `hdfs-native-object-store`, `pulsar`, `mongodb`, or `rdkafka` appears

#### Scenario: Wheel size baseline recorded
- **WHEN** the implementing PR is opened
- **THEN** its description states the measured built wheel size against the 15–25 MB target

### Requirement: SDK-internal components SHALL stay out of the binary registry
Components the SDK registers for its own use (the Python-iterable input and batch-collector output) SHALL be registered only when the SDK's native module is loaded, under names namespaced to the SDK. The standalone binary's `components list`, the generated component inventory, and the registry-consistency/metadata-conformance gates SHALL be unaffected: the SDK crate registers no builders into the binary's registry and adds no rows to generated artifacts.

#### Scenario: Binary inventory unchanged
- **WHEN** the standalone binary is built and `components list` runs after this change
- **THEN** no SDK-internal component names appear and the generated inventory/schema artifacts are byte-identical to before this change

### Requirement: CI SHALL build and attach Python wheels
A dedicated workflow SHALL build wheels with `PyO3/maturin-action` for Linux (manylinux, x86_64, pinned to the test interpreter) on tagged releases and on PRs that touch the SDK. macOS wheels are DEFERRED: this repository's runner policy cancels queued macOS jobs at creation (verified across three consecutive runs), so macOS artifacts are built locally with `maturin build` until runner access is available. PR runs that change `crates/arkflow-py/**` or the workflow itself SHALL build the extension with `extension-module` enabled and SHALL run the full pytest suite on the Linux job — the workspace `cargo test` only compiles this crate, so pytest is the sole behavioral gate for the SDK and MUST NOT be skipped. At least one CI pytest run SHALL execute in an environment without `pyarrow` installed. Tagged releases SHALL attach the built wheels to the GitHub Release. The workflow SHALL NOT run for, nor be required by, PRs that touch neither the SDK crate nor the workflow.

#### Scenario: Tagged release produces wheels
- **WHEN** a version tag is pushed
- **THEN** the workflow publishes manylinux x86_64 wheels to the GitHub Release

#### Scenario: macOS wheels are not silently missing
- **WHEN** the documentation describes installing arkflow on macOS
- **THEN** it documents the local `maturin build` fallback (and the runner-policy reason wheels are not published)
- **WHEN** a PR modifies `crates/arkflow-py/**` or the workflow itself
- **THEN** the workflow compiles the extension module with `extension-module` enabled and runs the pytest suite on Linux, so packaging or behavior breakage fails the PR before release

#### Scenario: Rust-only PRs are unaffected
- **WHEN** a PR modifies no file under `crates/arkflow-py/**` and not the workflow
- **THEN** the workflow does not run and the PR's required checks are unchanged

