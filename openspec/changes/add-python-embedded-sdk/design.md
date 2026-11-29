## Context

ArkFlow's execution kernel (`crates/arkflow-core/src/executor/`) is driven today only from the binary (`crates/arkflow/src/main.rs`): `arkflow_plugin::initialize()` registers all components, `Engine::new(EngineConfig)` + `engine.run_with_cancellation(token)` run streams/jobs under daemon-style supervision (the run returns only on cancellation or local-Job failure). The kernel internals (`run_graph`, `crates/arkflow-core/src/executor/task.rs:149`) are `pub(crate)`. Durable state already has a real surface: `StateSpec` on the job side (`stateful`, `durable`, `state_root`, `crates/arkflow-core/src/job.rs:161-190`) with the embedded `RedbStateBackend` (`crates/arkflow-core/src/state.rs:440`) and the S3 WAL path (`s3-wal-pipeline` spec). The feature layer (`build-feature-gating` spec) defines `engine-minimal`, `ai-vector`, `processors-vrl`, `connectors-kafka`, `connectors-python` (`dep:pyo3` 0.28 + `dep:arrow-pyarrow` 58.4) on `arkflow-plugin`. The Python UDF processor (`crates/arkflow-plugin/src/processor/python.rs`) already converts batches across the pyo3/arrow FFI and maps UDF failures to `Error::Process`.

Constraints: workspace gates (feature matrix, registry consistency, metadata conformance, docs inventory, file-size budget ≤2000 lines production) must stay green; `flume` pinned `=0.11`; centralized `[workspace.dependencies]`; the GIL must never be held across engine waits; no new components in the binary's registry.

## Goals / Non-Goals

**Goals:**
- Embed the engine in-process for Python through the existing public `Engine` API — no kernel fork, no per-SDK runtime.
- `pip install arkflow` wheel: maturin-packaged, lightweight feature set, 15–25 MB target.
- Full `Pipeline` builder + four execution primitives + graduation (`to_yaml`/`run_yaml`).
- Zero-copy Arrow PyCapsule interop without mandatory `pyarrow`.
- Workspace gates remain green with `extension-module` disabled by default.

**Non-Goals:** as in the proposal (no heavy connectors in the wheel, no `flow.deploy`, no Windows wheels, no public `run_graph`, no changes to the `python` processor YAML contract).

## Decisions

### D1: Embed via the public `Engine` API; compile pipelines to `serde_json` → `EngineConfig`
`Pipeline` assembles a `serde_json::Value` shaped exactly like stream YAML, deserializes it into `EngineConfig`, and runs `Engine::new(config).run_with_cancellation(token)` on the shared runtime — with two builder-level engine options set for embedded use (D12 EOS-bounded termination, D13 suppressed signal watchers). Each execution primitive constructs a **fresh `Engine`** (running registers streams into the engine's own `RuntimeManager`, so one instance is not re-runnable). The native module calls `arkflow_plugin::initialize()` once per process — idempotent and latched, registering feature hints before the kind registrations (`crates/arkflow-plugin/src/lib.rs:128-139`). Python objects reach components through the handle registry (D16).

- *Why*: the YAML schema stays the single source of truth — validation, feature-hint errors (`build-feature-gating`), and semantics are reused unchanged, and `to_yaml` is then a trivial `serde_yaml` dump of the same value (round-trip by construction).
- *Alternative rejected*: exposing `pub(crate) run_graph` and driving chains directly — violates the single-execution-kernel rule and duplicates Engine's supervision/init semantics.
- *Alternative rejected*: SDK-side polling of `StreamStatus` to detect completion — `StreamState` has no EOS-completed state (`{Created, Starting, Running, Stopping, Stopped, Failed, Restarting}`), so "all streams finished naturally" is indistinguishable from "stopped/failed", and the engine's final select would still never return. Rejected as fragile.
- Consequence: SDK-only components (`py_iter`, `py_collect`, `py_udf`) must exist as *registered component types* so the config path can name them (D2); pipelines bound to in-memory Python data are rejected at export rather than exported as un-runnable YAML (D15).

### D2: SDK-internal components live in `arkflow-py`, registered at native-module init
`arkflow-py` implements two components and registers their builders when the extension module initializes (not from `arkflow-plugin`, not from the binary):
- `py_iter` (input): pulls batches from a Python iterable/callable on the GIL, converts to `MessageBatch`, emits EOS when the iterator exhausts. This powers `from_iter` and gives `run()`/`take()`/`collect()` bounded sources.
- `py_collect` (output): accumulates produced `MessageBatch`es and forwards them to Python via a bounded flume channel (capacity bounded — backpressure rule respected); on limit/deadline/EOS it participates in cancellation.

Names are namespaced (`py_iter`, `py_collect`) and registered only in the cdylib's init, so `components list`, the generated inventory, and registry/metadata gates are untouched (no `CONFIG_TYPES` rows — those gates only see `arkflow-plugin` registrations).
- *Alternative rejected*: reusing the `memory` input — it cannot source from a Python iterator nor provide per-item EOS; and no existing output can hand batches to Python.
- *Alternative rejected*: putting them in `arkflow-plugin` behind `connectors-python` — would drag them into every registry gate and the binary's inventory for components that are meaningless outside a Python process.

### D3: Shared background Tokio runtime via `OnceLock`
`runtime.rs` lazily creates one multi-threaded `tokio::Runtime` per process. **The engine future's error is not `Send`** (documented in the `main.rs` supervision comment), so it cannot be `tokio::spawn`ed: SDK calls drive it with `Runtime::block_on` on a dedicated thread (or the calling thread under `py.allow_threads`), inside the D5 select loop. Auxiliary tasks (deadline/cancel timers, channel pumps) are plain spawns. `start_background()` therefore uses one dedicated OS thread per running background pipeline (bounded by the user's own fan-out; documented). A background thread is never the main thread, so `check_signals()` is a no-op there — Ctrl-C does not stop background pipelines; `stop()` does (documented). The embedding app needs no asyncio loop.
- *Alternative rejected*: driving the engine from asyncio (`pyo3-asyncio`) — couples the SDK to an event loop the user may not have, and the engine is not poll-based.

### D4: Bounded primitives = collector output + cancellation token
- `take(n)`: run the pipeline; when `py_collect` has forwarded `n` batches (or EOS), cancel the token, drain, return.
- `collect(duration)`: same with a deadline task cancelling the token; bounded grace for in-flight batches before return.
- `iter_batches()`: `py_collect` streams into a flume channel; `__next__` does `recv_timeout` in a `py.allow_threads` loop with a 100 ms tick.
- Abandoning the iterator / returning from `take`/`collect` cancels the token; `Drop` on the handle guarantees no orphaned engine tasks.
- *Alternative rejected*: a `LIMIT`-style engine operator — would add kernel surface for an SDK-only concern and cannot express "stop the whole pipeline after n *output* batches" without touching every component's ack contract.

### D5: SIGINT via periodic `py.check_signals()`, not custom signal handlers
Blocking waits (`run`, bounded modes, `__next__`) run under `py.allow_threads` in a loop: `tokio::select!` over {engine/cancel future, 100 ms interval tick}; on tick, re-acquire the GIL briefly and call `py.check_signals()`. `Err` (KeyboardInterrupt) → cancel the token, await graceful drain per the engine's durability contract, then raise. The engine's built-in `spawn_signal_watchers` (process-global SIGINT/SIGTERM handlers, `engine/mod.rs:16-30`) **must be suppressed for embedded runs** (D13) — otherwise tokio's handler competes with CPython's KeyboardInterrupt machinery and hijacks the host process's SIGTERM semantics. SDK docs note: `run()` from a non-main thread cannot observe KeyboardInterrupt (signals are delivered to the main thread); prefer `start_background()` there. Keeps behavior correct inside embedded interpreters and respects Python's own handler chain.
- *Alternative rejected*: installing a C-level SIGINT handler — fights CPython's handler, breaks under embedding.
- *Alternative rejected*: leaving engine watchers enabled — SIGTERM would cancel the engine while the host app expects to handle it; KeyboardInterrupt raising would race the engine's own cancellation.

### D6: GIL discipline
GIL is released across every engine wait (D5's loop, channel recv, engine result await). It is re-acquired only for: pulling items from the Python iterator (`py_iter`), invoking the `map_batches` UDF, converting result batches, and raising errors. UDF invocation reuses the existing python processor's discipline — pyo3 conversion via `arrow-pyarrow`, in-flight semaphore, timeout (`python-processor-contract` conventions), and `Error::Process` mapping with the Python traceback text captured via `traceback.format_exc()`.

### D7: `state_path` maps onto the existing durable-state surface
- `None` → plain stream config, no `StateSpec` (engine already falls back to `InMemoryStateBackend` for stateful operators).
- Local file → a durable state surface rooted at that path, routing to `RedbStateBackend` (`state.rs:440`). **Verified (2026-11-29, task 5.2)**: the runtime honors a stream-level state section — `local_state_backend` (`job_runner_adapter.rs:358-388`) reads `plan.spec.state` on the stream-compiled job and opens `RedbStateBackend::open(configured_state_root(state))` when `durability == durable` (backend must be `embedded_kv`). Field names: `backend` (required, `"embedded_kv"`), `durability` (`"durable"`), `root` (the state root path — `StateSpec.root`, NOT `state_root`). The doc comment's "durable belongs in declarative jobs" is guidance, not enforcement. **Caveat under test**: `job_runner_adapter.rs:92-101` requires a checkpoint artifact before a durable restart; the pytest for resume-across-restart will reveal whether stream-compiled jobs write checkpoint artifacts, and if not, the SDK wires a checkpoint policy (follow-up documented in the tests).
- `s3://bucket/prefix` → the engine's S3 WAL configuration (`s3-wal-pipeline`), with local redb cache under a temp/state dir.
- *Alternative rejected*: a new `PythonStateBackend` — duplicates `keyed-state-backend`/`stateful-recovery-contract` semantics for no gain.

### D8: Feature/wheel policy
`arkflow-py` features: `engine-minimal`, `ai-vector`, `processors-vrl` always; `connectors-kafka` behind an opt-in `kafka` feature enabled by wheel builds on Linux/macOS (excluded on Windows — deferred). `arkflow-plugin` is consumed with `default-features = false`. `pyo3 = "0.28"` moves to `[workspace.dependencies]` (currently only in `crates/arkflow-plugin/Cargo.toml:114`), `arkflow-py` references `workspace = true`. Structural gate: a `cargo tree` assertion (same pattern as `build-feature-gating`'s minimal-tree check) verifies `duckdb`/`ballista`/`hdfs-native-object-store`/`pulsar`/`mongodb`/`rdkafka` absence; wheel size recorded as a baseline (15–25 MB target) in the PR. **Experimental posture**: the Python package is versioned `0.x` with an Alpha classifier, an import-time warning, and a docs admonition (site's `:::warning` convention) on every SDK page — the whole V1 surface is explicitly unstable and may break in any release; all markers live in one place (package `__init__.py` + crate root doc + docs banner) for one-shot removal at stabilization.

### D9: Workspace safety / linking story
`extension-module = ["pyo3/extension-module"]` is opt-in; default workspace builds compile `arkflow-py` as an `rlib` that links the host libpython normally. Consequence: CI machines need Python dev headers/libs (GitHub Ubuntu images ship `python3`; add an explicit `libpython3-dev` apt step only if the first run proves it missing). `arkflow-py` carries no `#[cfg(test)]` cargo test targets of its own — its tests are the pytest suite driving the built cdylib; the workspace gates still compile the lib target and its doctests, keeping drift visible.
- *Alternative rejected*: making `pyo3` optional in `arkflow-py` behind a default-off feature — creates two cfg universes and repeats the feature-gating trap (member crate default-feature forwarding) for marginal benefit.

### D10: Error mapping
`errors.rs` creates the Python exception classes once at module init (`PyErr::new_type`): `ArkFlowError` base. The engine's `Error` enum (`crates/arkflow-core/src/lib.rs:81`) has variants `Io`, `Serialization`, `Config`, `Read`, `Process`, `Connection`, `Disconnection`, `Timeout`, `Unknown`, `Eof`, `Authentication` — mapping: `Config` + `Serialization` → `ConfigError`; `Connection` + `Disconnection` + `Authentication` → `ConnectorError`; all others (`Io`, `Read`, `Process`, `Timeout`, `Eof`, `Unknown`) → `ExecutionError`. pyo3's `PanicException` at the FFI boundary is caught and re-raised as `ExecutionError` (interpreter never aborts). UDF exceptions → `Error::Process` with traceback text (D6), so structured DLQ / `on_error` routing applies unchanged.

### D11: `run_yaml` and Python-processor injection
`run_yaml` parses YAML into `EngineConfig` through the same path as D1. `python_processors` is a `dict[str, callable]`; the SDK rewrites `python` processor entries whose `function` name matches a key into an internal py-UDF **processor** entry (a `py_udf` component in `arkflow-py`, reusing the python processor's conversion/timeout discipline) that holds the callable directly — no YAML syntax change, no change to the registered `python` processor contract. Injection happens **before** registry lookup, so injected UDFs work on wheel builds that do not enable `connectors-python`; non-injected `python`-typed entries then fail with the standard feature-hint error naming `connectors-python` — documented behavior, not a bug.
- *Alternative rejected*: generating temp Python modules to feed the existing `python` processor — fragile path/import semantics; direct callable wiring is simpler and keeps tracebacks local.

### D12: EOS-bounded termination as an opt-in engine mode
The engine's `run_with_cancellation` final select waits only on `token.cancelled()` or a local-job failure (`engine/mod.rs`) — it **never returns on natural completion**, correct for the daemon binary but unusable for finite embedded pipelines (`from_iter` → `run()` would hang forever).

- **Mechanism**: expose a builder option on `Engine` (not a config field — rationale under D13). When enabled, the final select gains a branch awaiting *settlement of every stream task and local job*. Settlement is observed through a **completion notification emitted where the stream supervisor finishes** (`spawn_supervised`, `runtime.rs:855`: on task end it sets `Stopped` (Ok) or `Failed` (Err) and records a control event); the runtime manager exposes a small "all streams settled" signal derived from that point. Once settled, the engine performs its normal `stop_all` + `wait_all` teardown and returns the first `Failed` stream's error, or `Ok`.
- **Trap — do not reuse `RuntimeManager::wait_all` as the completion wait** (verified): it `take()`s each handle out of the registry and awaits it under `await_task`, which aborts the task after `SHUTDOWN_TIMEOUT` (`runtime.rs:1205`, `runtime.rs:1249`). Put in a select arm it would either kill a healthy long pipeline at the timeout or, if the cancellation arm won first, drop the handle from the registry and leak supervision. It stays correct only in its existing role — joining *after* cancellation.
- **No auto-restart hazard** (verified): `RuntimeManager` has no failure-restart loop; `Restarting` is reached only via the explicit `restart()` API. A failed finite pipeline settles as `Failed` and stays there.
- Covered by an ADDED requirement in the `stream-runtime-control` delta.
- *Alternative rejected*: SDK polls `StreamStatus` — no EOS-completed state exists; racy against `stop_all`.
- *Alternative rejected*: SDK spawns, watches child handles itself — engine owns the tasks; duplicating supervision violates single-kernel.

### D13: Suppressible engine signal watchers
`spawn_signal_watchers` installs process-global SIGINT/SIGTERM handlers on every `run_with_cancellation` (`engine/mod.rs:16-30`). In a host Python process this races CPython's KeyboardInterrupt machinery and hijacks SIGTERM semantics from the embedding application. Add a builder option on `Engine` (default: watchers installed) controlling whether they are installed; the binary default stays exactly as today, the SDK always disables them and owns signals via D5.

**Why builder options rather than `EngineConfig` fields (applies to D12 too)**: `EngineConfig` is the serde root of the YAML surface, and the root properties of `docs/static/config-schema.json` (`logging`, `health_check`, `streams`, `jobs`) are a generated artifact compared by a CI gate. A new field would either change that artifact (breaking the "generated artifacts unchanged" claim) or, if left out of the schema, create schema↔type drift forbidden by `component-config-honesty`. Builder options are invisible to YAML, so the binary's configuration surface is provably untouched. Covered by an ADDED requirement in the `stream-runtime-control` delta.
- *Alternative rejected*: serde-skipped `EngineConfig` fields — still public config state that other code paths (`replace_config`, control-plane snapshots) serialize and compare.

### D14: Bounded modes are sampling semantics — ack-on-enqueue, no replay
`py_collect` acks its input when a batch is **enqueued** to the bounded channel (the channel capacity is the delivery window), not when Python consumes it. Consequence, made explicit in the spec: `take`/`collect`/`iter_batches` are exploration/sampling modes — abandoning them (cancel after `take(n)`, iterator dropped, deadline hit) does **not** rewind offsets or state; with `state_path` set, a subsequent durable run resumes *after* what was sampled, not before. Only `run()` (full consumption to sink) carries end-to-end delivery semantics. This keeps the ack contract honest (no cross-`write_batch` buffering, per the iceberg-output lesson) and avoids unbounded buffering for slow Python consumers.
- *Alternative rejected*: ack-on-Python-consume — couples sink ack to GIL scheduling, breaks backpressure, and can stall the pipeline indefinitely on an abandoned iterator.

### D15: Embedding lifecycle: reentrancy, exit, logging
- **Reentrancy guard**: execution primitives called from inside a running pipeline (e.g. `Pipeline.collect()` inside a `map_batches` UDF) would `block_on` inside an async context — panic or deadlock. Guards detect the runtime context (`Handle::try_current().is_ok()` while the SDK is mid-run) and raise `ExecutionError` with an explanatory message.
- **Interpreter-exit safety**: `PipelineHandle` registers a best-effort stop (short bounded timeout) via `__del__`/`atexit`; the shared runtime shuts down with a bounded `shutdown_timeout` so interpreter finalization never waits on engine threads; a UDF mid-call at exit is bounded by the UDF timeout (D6).
- **Logging**: the SDK never calls `arkflow_core::cli::init_logging` (a second global tracing subscriber panics). Engine logs flow to `tracing`'s global subscriber — the host's, if any. The SDK offers an opt-in `arkflow.init_logging()` that installs the engine's subscriber only when no global default is set.
- **Export scoping**: `to_yaml` **rejects** pipelines it cannot express as runnable YAML instead of emitting a file that fails elsewhere: an `from_iter` source or the implicit sampling sink (no explicit `to_*`) raises `ConfigError` explaining that graduation means swapping in a connector source/sink — in-memory Python data is not serializable. A `map_batches` callable exports as a `python` processor placeholder (name taken from the callable) that `run_yaml` restores through `python_processors`. Pipelines composed only of registry components export deployment-ready YAML.

### D16: Python objects enter components through a process-local handle registry
The config the engine sees is JSON (`serde_json::Value` → `EngineConfig`), but `py_iter` needs a Python iterator and `py_udf` a callable — neither serializes. The SDK keeps a process-local table `OnceLock<Mutex<HashMap<u64, Py<PyAny>>>>`; a builder call inserts the object and writes `{"_py_handle": <id>}` into that component's config; the component builder resolves the id under the GIL (`Python::with_gil`) — `Py<T>` is `Send + Sync`, so table entries may be reached from tokio worker threads while the calling thread sits in `allow_threads`. The `Pipeline` object owns its ids and removes them when dropped (or on an explicit `close()`); a running execution keeps the `Pipeline` borrowed so ids cannot vanish mid-run. UDF handles are replaced by `python` placeholders at export, in-memory sources are rejected outright (D15), and `_py_handle` never appears in exported YAML. A missing or closed handle fails the builder with `ConfigError` rather than panicking.
- *Alternative rejected*: serializing callables by `module`/`function` name and importing them — only works for importable module-level functions, breaks for lambdas/closures/notebook locals.
- *Alternative rejected*: thread-locals keyed by pipeline — tokio worker threads do not inherit the caller's thread-local state.

## Risks / Trade-offs

- [Engine core enablers regress daemon behavior] → both are builder options whose defaults reproduce today's behavior (termination mode off, watchers installed); the existing binary path is unchanged, the configuration schema stays byte-identical, and the `stream-runtime-control` delta carries explicit default-unchanged scenarios; workspace gates run the binary suite.
- [EOS-bounded mode misses a hung stream task] → completion requires ALL tasks terminal; a stuck stream keeps the pipeline alive (same as the daemon), which is the honest semantic; `take`/`collect` deadlines remain the escape hatch for notebooks.
- [libpython linkage in CI] → **not a new risk** (verified): `.github/workflows/rust.yml:224-231` already installs `pyarrow` into the system `python3` that pyo3 links against for the python-processor tests, so CI already links libpython; the wheel workflow reuses the same setup and maturin's own manylinux containers.
- [DuckDB/polars consumer quirks] → **verified against the real libraries**: DuckDB's replacement scan requires the stream capsule to be named `arrow_array_stream` (the legacy name pyarrow itself produces, not the spec's `arrow_c_stream`); polars' generic capsule path yields a struct Series, so the DataFrame path is `polars.DataFrame(batch)`. The bridge implements both capsule forms and the tests pin the verified consumer calls.
- [Wheel size overruns 25 MB] → the ai-vector family pulls sqlx/pgvector deps; if measured size exceeds target, drop `ai-vector` from the default wheel feature set (embedding/llm/qdrant degrade to `run_yaml` escape hatch) — decision point recorded in the PR baseline.
- [`connectors-kafka` needs cmake + SASL build deps in maturin-action images (manylinux and macOS arm64)] → verify both images build the vendored rdkafka/sasl2-sys early in the wheel task; if either platform proves unmaintainable, ship wheels without kafka (`from_kafka`/`to_kafka` then fail with the standard feature hint) rather than blocking release.
- [`py_iter` GIL acquisition on every pull can throttle throughput for fast iterators] → pull in chunks (batch the iterator eagerly into the next batch) under one GIL acquisition; keep per-batch work minimal.
- [Bounded-channel backpressure vs. `take(n)` cancellation] → `py_collect` uses the standard bounded flume channel (1024) so producers block instead of buffering unboundedly; cancellation drains in-flight batches before return; sampled-but-unconsumed in-flight batches are dropped (D14 semantics).
- [`pyo3` 0.28 + `arrow-pyarrow` 58 FFI drift when Arrow bumps] → the SDK shares the exact conversion helpers pattern of `processor/python.rs`; the Arrow-bump checklist (AGENTS.md gotcha) must include `arrow_bridge.rs` in its blast radius.
- [File-size budget] → `arrow_bridge.rs`, `runtime.rs`, `errors.rs`, components stay under 2000 lines each by construction (small modules); the budget gate will catch drift.
- [S3 `state_path` error modes (credentials, bucket missing) surface late at runtime] → construction-time validation attempts a lightweight existence/credential check and fails with `ConnectorError` early where cheaply possible; full durability behavior inherited from `s3-wal-pipeline` as-is.

## Migration Plan

Purely additive: new workspace member + new workflow + `pyo3` hoisted to `[workspace.dependencies]` (no semantic change to existing crates). Rollback = remove the member entry and the crate directory. No data/config migration; generated artifacts untouched (verified byte-identical by the existing snapshot gates).

## Open Questions

- PyPI publishing (vs. GitHub Release attachment only) — V1 attaches to the Release; actual `pip install arkflow` availability on PyPI is a separate release-engineering decision to confirm before the first tagged release.
- Minimum supported Python version (proposal assumes ≥3.9; pyo3 0.28 supports 3.8+ but the manylinux image pins the floor) — pin in the wheel workflow during implementation.
- Whether `metrics()` should reuse the engine control-plane query surface or a lighter metrics-hook snapshot — implementer picks the simpler path that satisfies the `PipelineHandle` requirement without new public API in `arkflow-core`.
