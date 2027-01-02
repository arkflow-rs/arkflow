## RENAMED Requirements

- FROM: `### Requirement: The SDK SHALL be released as an explicitly experimental surface`
- TO: `### Requirement: The SDK SHALL be released with a stable surface and graduation markers`
- FROM: `### Requirement: Wheel builds SHALL pin a lightweight feature set`
- TO: `### Requirement: Wheel builds SHALL ship the supported feature set with structural exclusions`
- FROM: `### Requirement: CI SHALL build and attach Python wheels`
- TO: `### Requirement: CI SHALL build multi-platform wheels and prepare PyPI publishing`

## MODIFIED Requirements

### Requirement: The SDK SHALL be released with a stable surface and graduation markers

From release v0.8.0 the SDK SHALL present itself as a stable surface rather than experimental: the Python package version SHALL follow the workspace version; the wheel metadata SHALL carry `Development Status :: 5 - Production/Stable` (no Alpha classifier) and a description without an `(EXPERIMENTAL…)` marker; `import arkflow` SHALL NOT emit an experimental warning; the Rust crate root and `.pyi` stubs SHALL document the stability/versioning policy instead of an experimental notice; every SDK documentation page (EN and zh-Hans) SHALL replace the experimental admonition with a stability/versioning note; `CHANGELOG.md` for the graduation release SHALL announce the stable surface, compatibility policy, structured error codes and wheel platforms. The stable surface and compatibility policy are defined by the `python-embedded-sdk` capability (`稳定 API 面与兼容承诺`).

#### Scenario: Version and classifier signal a stable surface

- **WHEN** the built wheel metadata is inspected
- **THEN** the version matches the workspace version, the classifier list includes `Development Status :: 5 - Production/Stable` and no Alpha classifier, and the description contains no `EXPERIMENTAL` marker

#### Scenario: Import emits no experimental warning

- **WHEN** a user runs `import arkflow` in a fresh interpreter with warnings enabled
- **THEN** no experimental/breaking-changes warning is emitted

#### Scenario: Documentation carries the stability note in both languages

- **WHEN** any SDK documentation page (EN or zh-Hans) is opened
- **THEN** it does not open with an Experimental warning and presents the stability/versioning policy instead

#### Scenario: Changelog announces graduation

- **WHEN** the changelog section for v0.8.0 is read
- **THEN** it announces the Python SDK graduation (stable surface, error codes, wheel platforms)

### Requirement: Wheel builds SHALL ship the supported feature set with structural exclusions

`arkflow-py` SHALL depend on `arkflow-plugin` with `default-features = false`, enabling `engine-minimal`, `ai-vector-rustls` (the rustls TLS twin of the `ai-vector` family — wheel builds have no OpenSSL headers, and dynamic OpenSSL linkage would break wheel portability), `processors-vrl`, and the connector features shipped in the wheel: `connectors-kafka` and `connectors-iceberg`. The wheel build feature set SHALL be pinned as a `wheel` Cargo feature on `arkflow-py` (`extension-module`, `kafka`, `iceberg`, `abi3-py39` — where `kafka = ["arkflow-plugin/connectors-kafka"]`, `iceberg = ["arkflow-plugin/connectors-iceberg"]`, `abi3-py39 = ["pyo3/abi3-py39"]`) and referenced by `pyproject.toml`'s `[tool.maturin] features = ["wheel"]`.

The dependency graph of the wheel build SHALL contain `rdkafka` and the Iceberg crates (`iceberg`, `iceberg-catalog-rest`, `iceberg-storage-opendal`) and SHALL NOT contain `duckdb`, `ballista`, `hdfs-native-object-store`, `pulsar`, `mongodb`, or `openssl-sys`. The default (no-feature) `cargo tree -p arkflow-py --locked` graph SHALL remain slim and exclude `duckdb`, `ballista`, `hdfs-native-object-store`, `pulsar`, `mongodb`, `rdkafka`, and `openssl-sys`. The measured built wheel size per platform SHALL be recorded in the implementing PR as the new baseline (replacing the former 15–25 MB target), with a documented regression ceiling of baseline +20%; the structural exclusion (dependency graph) SHALL be machine-checked and the size figure recorded as a baseline and regression budget.

#### Scenario: ai-vector-rustls avoids OpenSSL in the wheel graph

- **WHEN** `cargo tree -p arkflow-py --features wheel` is resolved
- **THEN** neither `openssl-sys` nor `native-tls` appears (sqlx TLS resolves through rustls)

#### Scenario: Wheel feature graph ships Kafka and Iceberg

- **WHEN** `cargo tree -p arkflow-py --features wheel --locked` is resolved
- **THEN** `rdkafka`, `iceberg`, `iceberg-catalog-rest`, and `iceberg-storage-opendal` appear, and none of `duckdb`, `ballista`, `hdfs-native-object-store`, `pulsar`, `mongodb`, or `openssl-sys` appears

#### Scenario: Default slim graph remains excluded

- **WHEN** `cargo tree -p arkflow-py --locked` (no features) is resolved
- **THEN** none of `duckdb`, `ballista`, `hdfs-native-object-store`, `pulsar`, `mongodb`, `rdkafka`, or `openssl-sys` appears

#### Scenario: Wheel size baseline recorded

- **WHEN** the implementing PR is opened
- **THEN** its description records the measured wheel size per platform as the new baseline and states the baseline +20% regression ceiling

### Requirement: CI SHALL build multi-platform wheels and prepare PyPI publishing

A dedicated reusable workflow (`python-wheel.yml`, invoked via `workflow_call` by the release workflow) SHALL build wheels with `PyO3/maturin-action` for Linux x86_64 (manylinux), Linux aarch64 (manylinux, native arm runner), and macOS arm64 (`macos-15`), producing one `cp39-abi3` wheel per platform that covers CPython 3.9–3.13 (if the abi3-limited-API validation is blocked, the implementation SHALL fall back to a per-interpreter wheel matrix and record the decision in the PR). `requires-python` SHALL remain `>=3.9` and classifiers SHALL cover Python 3.9–3.13. Each platform's wheel build SHALL install the vendored-Kafka build prerequisites (cmake and the Cyrus SASL build dependencies) before compiling.

PR runs that change `crates/arkflow-py/**` or the workflow itself SHALL build the wheel and run the pytest suite against the installed wheel on Python 3.9, 3.12 and 3.13 on Linux x86_64, with at least one run in an environment without `pyarrow` installed (the workspace `cargo test` only compiles this crate; pytest is the sole behavioral gate for the SDK); Linux aarch64 and macOS arm64 SHALL each run an installed-wheel pytest smoke test on at least one interpreter version. The workflow SHALL upload per-platform artifacts (`wheels-linux-x86_64`, `wheels-linux-aarch64`, `wheels-macos-arm64`) so the release workflow's existing merged download attaches all wheels to the GitHub Release; the workflow SHALL NOT be required for, or run on, PRs that touch neither `crates/arkflow-py/**` nor the workflow.

For PyPI, the release workflow SHALL provide (a) a `publish-pypi` job on `v*` tag pushes using PyPI Trusted Publishing (`id-token: write`, `environment: pypi` protection, no long-lived token) that publishes the downloaded wheels after the GitHub Release job, and (b) a `workflow_dispatch` TestPyPI rehearsal that publishes to `https://test.pypi.org/legacy/` and then installs the package from TestPyPI in a clean virtual environment and runs an import + minimal-pipeline smoke without touching the production PyPI index. A metadata check (`twine check` or equivalent) SHALL run before publishing. Publishing SHALL only take effect after the maintainers configure the PyPI trusted publisher and the `pypi` environment for project `arkflow`; the maintenance prerequisite checklist SHALL be documented.

#### Scenario: Tagged release produces multi-platform wheels

- **WHEN** a `v*` version tag is pushed
- **THEN** the release workflow builds the three platform wheels (`cp39-abi3`) and attaches all of them to the GitHub Release alongside the binary archives

#### Scenario: PR wheel gate runs the Python matrix

- **WHEN** a PR modifies `crates/arkflow-py/pipeline.rs`
- **THEN** the workflow builds the wheel, installs it, and runs pytest on Python 3.9, 3.12 and 3.13, including at least one environment without `pyarrow`

#### Scenario: arm64 and macOS smoke

- **WHEN** the wheel workflow runs for `crates/arkflow-py/**`
- **THEN** the Linux aarch64 and macOS arm64 jobs each build their wheel and run an installed-wheel pytest smoke test

#### Scenario: TestPyPI rehearsal stays off production PyPI

- **WHEN** the rehearsal is triggered via `workflow_dispatch`
- **THEN** wheels are published only to TestPyPI, installed from TestPyPI in a clean environment for the smoke, and no production PyPI release or GitHub Release is created

#### Scenario: Trusted publishing contract

- **WHEN** a `v*` tag is pushed after the maintainers configure the PyPI trusted publisher
- **THEN** the `publish-pypi` job authenticates via OIDC (`id-token: write`) in the protected `pypi` environment and publishes the built wheels without any stored token

#### Scenario: Rust-only PRs are unaffected

- **WHEN** a PR modifies no file under `crates/arkflow-py/**` and not the workflow
- **THEN** the wheel workflow does not run and the PR's required checks are unchanged
