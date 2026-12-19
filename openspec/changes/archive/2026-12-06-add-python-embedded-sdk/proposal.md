## Why

ArkFlow today can only be driven as a standalone binary fed by YAML or through the control plane: the engine is constructed and awaited exclusively from the CLI entry point (`crates/arkflow/src/main.rs:22-41`), and the execution kernel's run loop is `pub(crate)` (`crates/arkflow-core/src/executor/task.rs:149`), so there is no in-process embedding API for any host language. Python integration is limited to a stream-internal UDF processor (`crates/arkflow-plugin/src/processor/python.rs`) that only runs inside a deployed YAML pipeline — a Python developer cannot build a pipeline from Python objects, sample results in a notebook, or persist state without writing YAML and launching a process.

An embedded `pip install arkflow` SDK positions ArkFlow as "the DuckDB of stream processing": zero-cluster in-process execution on the same Tokio + Arrow kernel, zero-copy interchange with Polars/DuckDB/PyArrow via the Arrow PyCapsule Interface, optional single-file durable state, and a graduation path (`to_yaml` / `run_yaml`) to `arkflow-server` — without forking the execution kernel or duplicating component behavior.

## What Changes

- **New crate `crates/arkflow-py`** (`crate-type = ["cdylib", "rlib"]`) exposing a native extension module built with maturin (`pyproject.toml`, `module-name = arkflow._arkflow`, `python-source = python`). It consumes `arkflow-plugin` with `default-features = false` plus a selected lightweight feature set (`engine-minimal`, `ai-vector-rustls` (the rustls TLS twin — manylinux has no OpenSSL), `processors-vrl`, optional `connectors-kafka`) to keep the wheel at a 15–25 MB target.
- **Workspace safety**: `extension-module = ["pyo3/extension-module"]` is an optional feature disabled by default, so `cargo test --workspace` / `cargo clippy --workspace --all-targets` keep linking cleanly (only the maturin wheel build enables it).
- **Ergonomic Python API** (`python/arkflow/`): thin wrapper + complete `.pyi` stubs. `Pipeline` builder — sources `from_iter` / `from_kafka` / `from_http`, transforms `sql` / `map_batches` / `embedding` / `llm`, sinks `to_qdrant` / `to_kafka` / `to_stdout`.
- **Four execution primitives**: `run()` (blocking until EOS or Ctrl-C), `take(n)` / `collect(duration=…)` (bounded sampling), `iter_batches()` (zero-copy batch iterator), `start_background()` (non-blocking `PipelineHandle` with `metrics()` / `stop()`).
- **State persistence via `state_path`**: `None` → ephemeral in-memory; local file → the engine's durable `redb` state root; `s3://…` → S3 WAL persistence.
- **Graduation & hybrid modes**: `flow.to_yaml(path=None)` exports standard ArkFlow YAML; `arkflow.run_yaml(path_or_str, python_processors=None)` runs standard YAML in-process with injected Python callables. Export **rejects** (rather than emits un-runnable YAML for) pipelines whose source or sink is an in-memory SDK object (`from_iter`, the implicit sampling sink): such data cannot be serialized, so graduation means swapping in a connector source/sink. A `map_batches` callable exports as a `python` processor placeholder recoverable via `python_processors`.
- **Python-object binding**: iterators and callables cannot live in the JSON-assembled config, so the SDK binds them through a process-local handle registry referenced from the component config; the SDK calls the idempotent `arkflow_plugin::initialize()` once per process.
- **Arrow PyCapsule bridge** (`arrow_bridge.rs`): batches implement **both** `__arrow_c_array__` and `__arrow_c_stream__` (a single-batch stream) so they interop zero-copy with `polars.from_arrow`, `duckdb.sql`, and `pyarrow` without requiring `pyarrow` at runtime. The stream method is the one DuckDB's replacement scan looks for.
- **Two surgical `arkflow-core` enablers** (default behavior unchanged, required for embedding):
  - **EOS-bounded termination**: an opt-in engine mode under which `run_with_cancellation` returns once every registered stream task and local job has completed (success or failure). Today the engine's final select waits only on cancellation or job failure — its daemon semantics never return on natural completion (`crates/arkflow-core/src/engine/mod.rs` final `tokio::select!`), which is correct for the binary but unusable for finite embedded pipelines. Completion is observed through a settlement notification from the stream supervisor, **not** by reusing `RuntimeManager::wait_all` (which removes handles and aborts on a bounded timeout).
  - **Suppressible signal watchers**: the engine currently installs process-global SIGINT/SIGTERM handlers on every run (`spawn_signal_watchers`, `crates/arkflow-core/src/engine/mod.rs:16-30`), which collides with CPython's KeyboardInterrupt machinery in an embedded interpreter. A builder option (default enabled) lets the SDK own signals via Python.
  - Both are **non-serialized `Engine` builder options**, deliberately not `EngineConfig` fields: the config schema's root properties are a generated, gate-compared artifact (`logging`/`health_check`/`streams`/`jobs` in `docs/static/config-schema.json`), so no new YAML-visible key is introduced.
- **Runtime & safety discipline**: shared background multi-threaded Tokio runtime (`OnceLock`), GIL released across all blocking waits, periodic `py.check_signals()` polling mapped to graceful `CancellationToken` shutdown, reentrancy guard (execution primitives inside a UDF raise instead of deadlocking), interpreter-exit lifecycle (best-effort stop of leaked pipelines), and a Python exception hierarchy (`arkflow.ArkFlowError` → `ConfigError` / `ExecutionError` / `ConnectorError`) mapped from the engine's `Error` variants that never lets a Rust panic abort the interpreter.
- **Tests & CI**: pytest suite under `crates/arkflow-py/tests/` (all four execution modes, interop, persistence, round-trips, UDF error propagation, SIGINT) and `.github/workflows/python-wheel.yml` (maturin-action, manylinux x86_64; macOS wheels deferred — this repository's runner policy cancels queued macOS jobs at creation, so macOS users build locally with `maturin build`).
- **Experimental release posture**: the entire SDK ships as an explicitly **experimental** surface — Python package versioned `0.x` with an Alpha development-status classifier, an import-time warning, an "experimental, breaking changes may land in any release" notice in the crate docs and on every documentation page (EN + zh-Hans). No stability or compatibility guarantee is made in V1.

## Capabilities

### New Capabilities

- `python-embedded-sdk`: the Python-facing embedding contract — `Pipeline` builder mapping to engine configuration, `state_path` persistence semantics, the four execution primitives, graduation (`to_yaml` / `run_yaml`), the Python error hierarchy, GIL/signal discipline, and Python UDF error propagation into `Error::Process` (DLQ/on_error integration).
- `python-arrow-interop`: the Arrow PyCapsule contract for SDK-produced batches — zero-copy interchange with Polars/DuckDB/PyArrow, no mandatory `pyarrow` runtime dependency.
- `python-sdk-packaging`: the crate, maturin packaging, wheel feature/size policy (excluded heavy connectors), workspace-safety gating (`extension-module` optional, workspace gates unaffected), and the Python wheel CI workflow.

### Modified Capabilities

- `build-feature-gating`: gains one **ADDED** requirement — the `ai-vector-rustls` TLS twin feature for embedded hosts (default sets unchanged).
- `stream-runtime-control`: gains two **ADDED** requirements with default-preserving behavior — (a) an opt-in EOS-bounded termination mode for `Engine::run_with_cancellation`, and (b) a suppressible engine signal-watcher option. Both are builder-level (no YAML key; the generated config schema is unchanged). Neither changes any existing requirement: with defaults, the binary keeps its daemon semantics and process-global signal handling exactly as today.

Unchanged otherwise: default workspace builds continue to register every component (asserted inside `python-sdk-packaging` as a scenario rather than by modifying `build-feature-gating`), and the registered `python` UDF processor contract (`python-processor-contract`) is untouched; the SDK's `map_batches` is a new in-process path that reuses its conversion and `Error::Process` conventions.

## Impact

- **New code**: `crates/arkflow-py/` (Rust module + `pyproject.toml` + `python/arkflow/` + `tests/`); `.github/workflows/python-wheel.yml`.
- **Workspace**: `Cargo.toml` gains a member; `pyo3 = "0.28"` moves to `[workspace.dependencies]` (currently declared only in `crates/arkflow-plugin/Cargo.toml:114` — centralized per workspace convention). `arkflow-core` gains two small non-serialized `Engine` builder options (EOS-bounded termination mode, suppressible signal watchers — see What Changes); embedding otherwise goes through the existing public `Engine::new` + `Engine::run_with_cancellation` (`crates/arkflow/src/main.rs:41,76`) and the `StateSpec` durable-state surface (`crates/arkflow-core/src/job.rs:161-190`).
- **Dependencies**: reuses workspace `pyo3`, `arrow-pyarrow = "58.4"`, `tokio-util` (`CancellationToken`), `redb`; no new third-party dependencies beyond maturin's build requirements and pytest as a dev tool.
- **Docs**: new user-facing surface → docs tasks covering both `docs/docs/` and the zh-Hans tree (per the documentation gates); no generated artifacts change (the SDK registers no components in the binary's registry).
- **CI**: one new workflow; existing gates (feature matrix, registry consistency, metadata conformance, file-size budget, docs checks) must stay green.

## Non-goals

- Any stability or compatibility guarantee for the SDK surface in V1 — it is experimental and may change or break in any release until explicitly stabilized (marked as such in code and docs).
- Bundling heavy connectors (`duckdb`, `ballista`, `hdfs`, `pulsar`, `mongodb`) into the default PyPI wheel.
- Remote cluster submission (`flow.deploy(...)`) directly from Python.
- Full typed Python wrappers for every niche processor/output (covered via the `run_yaml` escape hatch in V1).
- Any change to the existing `python` UDF processor's YAML contract or to `python-processor-contract` requirements.
- Windows and macOS wheel builds (deferred: Windows needs vendored CMake/OpenSSL cross-compilation; macOS is blocked by this repository's runner policy cancelling queued macOS jobs — local `maturin build` works).
- Making `arkflow-core`'s `pub(crate)` execution internals (`run_graph`) public — embedding uses the public `Engine` API only.
