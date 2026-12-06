# python-embedded-sdk Specification

## Purpose
TBD - created by archiving change add-python-embedded-sdk. Update Purpose after archive.
## Requirements
### Requirement: The Pipeline builder SHALL construct engine configuration without YAML
The SDK SHALL expose `arkflow.Pipeline` whose builder methods map onto the engine's existing component configuration model: `from_iter` / `from_kafka` / `from_http` produce stream inputs, `sql` / `map_batches` / `embedding` / `llm` append processors, and `to_qdrant` / `to_kafka` / `to_stdout` set the output. Building a `Pipeline` SHALL NOT start execution (no component instance runs before an execution primitive is called); construction only assembles the configuration, though construction-time validation MAY open the configured state store once to fail fast. `from_iter` SHALL accept (a) objects exporting the Arrow PyCapsule Interface (`__arrow_c_stream__` or `__arrow_c_array__`) — `pyarrow.RecordBatch`/`Table` objects are covered by this clause when `pyarrow` is installed, since they export the same interface — and (b) plain Python mappings (`list[dict]`), converting them internally to Arrow batches. Mapping conversion SHALL cover flat mappings with scalar columns (`bool`, `int`, `float`, `str`): nested `dict`/`list` values SHALL be written as JSON text columns, `int`/`float` mixtures in one column SHALL promote to `float`, and an all-`None` column, an incompatible type mixture, or a ragged key set SHALL raise `arkflow.ConfigError` naming the column. A `Pipeline` SHALL be executable more than once: each execution constructs a fresh engine, and `from_iter` re-iterates its argument (re-iterable containers yield their data again; a one-shot iterator is consumed by the first execution that drains it).

#### Scenario: Builder chain assembles a stream
- **WHEN** a Python user constructs `Pipeline().from_iter(rows).sql("SELECT ...").map_batches(fn).to_stdout()` and calls `to_yaml()`
- **THEN** the exported YAML declares a stream with a `py_iter`-backed input, `sql` and python-UDF processors, and a `stdout` output, and the YAML validates against the engine's stream schema

#### Scenario: from_iter accepts PyCapsule objects without pyarrow
- **WHEN** `from_iter` receives an iterable of objects implementing `__arrow_c_array__` in an environment without `pyarrow`
- **THEN** the pipeline accepts them and no `pyarrow` import is attempted

#### Scenario: from_iter accepts dicts
- **WHEN** `from_iter` receives a list of flat dicts with the same keys and scalar values
- **THEN** the SDK converts them to an Arrow `RecordBatch` stream with one typed column per key, inferred from the values

#### Scenario: from_iter rejects untypable mappings
- **WHEN** `from_iter` receives a list in which one column mixes incompatible types (or is entirely `None`)
- **THEN** `arkflow.ConfigError` is raised naming that column before any execution starts

#### Scenario: A pipeline can run more than once
- **WHEN** `take(1)` and then `take(1)` are called on the same `Pipeline` built from a list
- **THEN** both executions produce a batch (the list is re-iterated) and neither observes state from the other

#### Scenario: Building without a source or sink fails fast
- **WHEN** `run()` (or any execution primitive) is called on a Pipeline without a source or without a sink
- **THEN** the SDK raises `arkflow.ConfigError` before any engine resource is created

### Requirement: state_path SHALL select the persistence mode
`Pipeline(state_path=...)` SHALL control durability: `None` (default) runs ephemeral in-memory state with zero disk side effects; a local filesystem path compiles to the engine's durable state surface rooted at that path (embedded `redb` state backend) so offsets and window state survive crash-restart; an `s3://` URI compiles to the S3 WAL persistence path. A local `state_path` MUST NOT be silently ignored: if the containing directory cannot be created or the store cannot be opened, pipeline construction SHALL fail with `arkflow.ConfigError`.

#### Scenario: Ephemeral by default
- **WHEN** a pipeline runs with `state_path=None` and completes
- **THEN** no state files are created and a re-run of the same pipeline starts from scratch

#### Scenario: Local file persists across restarts
- **WHEN** a pipeline with `state_path="./state.db"` consumes a checkpointed source, is stopped, and restarted with the same path
- **THEN** processing resumes from the persisted offsets/window state stored at that path

#### Scenario: Unusable local path fails construction
- **WHEN** `state_path` points to a path that cannot be opened as a state store (e.g. inside a read-only directory)
- **THEN** construction raises `arkflow.ConfigError` naming the path

#### Scenario: S3 URI selects WAL persistence
- **WHEN** `state_path="s3://bucket/prefix"`
- **THEN** the pipeline compiles to the engine's S3 WAL configuration for that bucket/prefix instead of a local state root

### Requirement: run() SHALL block until EOS or interrupt and shut down gracefully on SIGINT
`Pipeline.run()` SHALL execute the compiled pipeline to completion of the stream (EOS) and block the calling Python thread until then, releasing the GIL for the duration of the wait. Embedded runs SHALL run the engine with its built-in signal watchers suppressed (see `stream-runtime-control`) — the SDK owns signal semantics. While blocked, the SDK SHALL poll Python signal state (e.g. every 100 ms) and, on `KeyboardInterrupt` (SIGINT), SHALL trigger graceful cancellation via the engine's cancellation token so in-flight batches complete or roll back per the engine's durability contract before unwinding. `run()` SHALL NOT leave orphaned Tokio tasks or locked state files after returning or raising.

#### Scenario: EOS terminates run()
- **WHEN** `run()` executes a `from_iter` pipeline whose iterator is exhausted and the sink drains
- **THEN** `run()` returns normally

#### Scenario: SIGINT triggers graceful shutdown
- **WHEN** SIGINT arrives while `run()` is blocked on a long-running source
- **THEN** `KeyboardInterrupt` is raised in the calling thread after graceful cancellation, and no subsequent state or WAL corruption is observable on reopen

### Requirement: take() and collect() SHALL provide bounded sampling
`Pipeline.take(n)` SHALL return up to `n` output batches and stop execution promptly once the limit is reached or the stream ends, whichever comes first. `Pipeline.collect(duration=...)` SHALL run for at most the given duration (or until EOS) and return all batches produced in that window. Both SHALL release the GIL while waiting and cancel engine execution on return, leaving no background tasks running.

#### Scenario: take(n) stops at the limit
- **WHEN** `take(3)` runs against a source that produces 1000 batches
- **THEN** exactly 3 batches are returned, engine execution is cancelled, and the call completes without waiting for the remaining source

#### Scenario: collect(duration) bounds the run
- **WHEN** `collect(duration=timedelta(seconds=2))` runs against an unbounded source
- **THEN** the call returns within a bounded grace period after 2 seconds with whatever batches were produced, and no execution continues afterward

### Requirement: iter_batches() SHALL yield batches lazily
`Pipeline.iter_batches()` SHALL return a Python iterator over output batches. Each `__next__` SHALL release the GIL while awaiting the next batch and SHALL honor `KeyboardInterrupt` via the same signal polling as `run()`. Closing or abandoning the iterator SHALL cancel engine execution. Prefetch SHALL be bounded (the standard bounded channel capacity); abandoning the iterator MAY drop buffered in-flight batches but SHALL NOT buffer unboundedly. Batches yielded SHALL expose the Arrow PyCapsule Interface.

#### Scenario: Lazy iteration over a stream
- **WHEN** a Python loop consumes `iter_batches()` from a bounded source and breaks after two batches
- **THEN** engine execution is cancelled on abandonment and prefetch is bounded by the channel capacity (no unbounded pull-ahead)

#### Scenario: KeyboardInterrupt during iteration
- **WHEN** SIGINT arrives while `__next__` is blocked awaiting a batch
- **THEN** `KeyboardInterrupt` is raised and engine execution is gracefully cancelled

### Requirement: Bounded modes SHALL be sampling semantics
`take`, `collect`, and `iter_batches` SHALL be exploration/sampling modes: the collector output acknowledges its input when a batch is enqueued to the bounded channel, so abandoning a bounded run (limit reached, deadline hit, iterator dropped) SHALL NOT rewind offsets or state. With `state_path` set, a subsequent durable run SHALL resume after the sampled point, not replay it. Only `run()` SHALL carry end-to-end delivery semantics (consume to sink under the engine's durability contract). This semantics SHALL be stated in the SDK documentation.

#### Scenario: take(n) does not replay on durable re-run
- **WHEN** a pipeline with `state_path` on a checkpointed source runs `take(5)` and is then re-run with `run()`
- **THEN** the durable run resumes from the offsets already committed during sampling (sampled batches are not re-delivered)

#### Scenario: Sampling is documented as not delivery-guaranteed
- **WHEN** the SDK documentation describes `take`/`collect`/`iter_batches`
- **THEN** it states these modes have no end-to-end delivery guarantee and only `run()` does

### Requirement: start_background() SHALL return a controllable handle
`Pipeline.start_background()` SHALL start execution without blocking the calling thread and return a `PipelineHandle` exposing `metrics()` (component/counters snapshot consistent with the engine's metrics surface) and `stop()` (graceful cancellation). `stop()` SHALL be idempotent, and `metrics()` SHALL NOT raise after `stop()` — it SHALL return the last snapshot.

#### Scenario: Background execution with stop
- **WHEN** `start_background()` runs a pipeline against an unbounded source and `stop()` is called
- **THEN** the calling thread was never blocked, `stop()` returns after graceful cancellation, and a second `stop()` is a no-op

#### Scenario: metrics after stop
- **WHEN** `metrics()` is called after `stop()`
- **THEN** the last metrics snapshot is returned rather than an error

### Requirement: Pipelines SHALL graduate to YAML and standard YAML SHALL run in-process
`Pipeline.to_yaml(path=None)` SHALL export the pipeline as ArkFlow YAML, returning the YAML string when `path` is `None`. Pipelines composed entirely of registry components (e.g. kafka/http sources, sql/vrl transforms, kafka/stdout sinks) SHALL export YAML that is valid input to the standalone binary and `arkflow-server`. Pipelines whose source is in-memory (`from_iter`) or that have no explicit sink (sampling only) SHALL be **rejected** by `to_yaml` with `arkflow.ConfigError` naming what must be replaced: in-memory Python data cannot be serialized, and the SDK SHALL never write YAML that cannot run where it is deployed. A `map_batches` callable SHALL export as a `python` processor placeholder that `run_yaml` restores through `python_processors`. `arkflow.run_yaml(path_or_str, python_processors=None)` SHALL parse and execute a YAML config in the same process, rewriting `python` processor entries whose `function` name matches a key into in-process callables (injected before registry lookup, so injection works without `connectors-python`); non-injected `python` entries fail with the standard feature-hint error. Round-tripping SHALL hold: a pipeline exported with `to_yaml` and re-run via `run_yaml` (with the Python UDF callables passed back in) SHALL produce the same output as the original in-process run.

#### Scenario: Exported YAML is deployment-ready
- **WHEN** `to_yaml("./flow.yaml")` is called on a pipeline composed only of registry components
- **THEN** the written file passes the engine's `--validate` and runs unchanged under the standalone binary

#### Scenario: In-memory source is rejected at export
- **WHEN** `to_yaml()` is called on a pipeline built with `from_iter` (or one with no explicit sink)
- **THEN** `arkflow.ConfigError` is raised naming the in-memory source (or missing sink) and pointing at the connector source/sink to use instead, and no file is written

#### Scenario: A UDF exports as a restorable placeholder
- **WHEN** `to_yaml()` is called on a kafka→stdout pipeline containing `map_batches(fn)`
- **THEN** the YAML contains a `python` processor entry named after `fn`, carrying no handle or serialized object

#### Scenario: Round-trip preserves behavior
- **WHEN** a pipeline with a `map_batches` UDF is exported via `to_yaml()` and re-run via `run_yaml` with the callable injected through `python_processors`
- **THEN** the output batches match the original in-process run

#### Scenario: run_yaml rejects foreign config
- **WHEN** `run_yaml` receives a config that fails engine validation
- **THEN** `arkflow.ConfigError` is raised before any component starts

### Requirement: Python-facing errors SHALL form a typed hierarchy
The SDK SHALL expose `arkflow.ArkFlowError` with subclasses `ConfigError`, `ExecutionError`, and `ConnectorError`. Engine configuration/compilation failures SHALL surface as `ConfigError`, runtime/processing failures as `ExecutionError`, and component connection failures as `ConnectorError`. A Rust panic SHALL NEVER abort the Python interpreter: panics at the FFI boundary SHALL be captured and re-raised as `ExecutionError`. Python UDF exceptions SHALL be captured with their traceback text into the engine's `Error::Process` so they flow through the engine's existing `on_error` / DLQ routing, and the SDK SHALL surface the original traceback text in the raised error.

#### Scenario: Bad component config raises ConfigError
- **WHEN** a builder method receives an invalid connection string that fails component building
- **THEN** `arkflow.ConfigError` is raised with the engine's message

#### Scenario: UDF exception flows into DLQ routing
- **WHEN** a `map_batches` callable raises inside a stream configured with DLQ/on_error routing
- **THEN** the batch is routed per the engine's structured DLQ contract and the recorded error text contains the Python traceback

#### Scenario: Rust panic never crashes the interpreter
- **WHEN** an internal Rust panic occurs during execution
- **THEN** the Python process survives and `arkflow.ExecutionError` is raised with the panic message

### Requirement: Blocking SDK calls SHALL release the GIL
`run()`, `take()`, `collect()`, `start_background()`, and each blocking `iter_batches().__next__` SHALL release the GIL for the entirety of their engine-side wait, re-acquiring it only to convert results or invoke Python callables. Other Python threads and signal handling SHALL make progress while a pipeline blocks.

#### Scenario: Other threads run while a pipeline blocks
- **WHEN** a Python thread runs `Pipeline.run()` on a long stream while another thread executes a periodic loop
- **THEN** the periodic loop keeps executing during the blocking wait (no GIL starvation)

### Requirement: SDK execution SHALL use a shared background Tokio runtime
The SDK SHALL manage a single shared multi-threaded Tokio runtime (created lazily, process-wide) on which engine futures run; Python-facing calls SHALL submit work to it rather than requiring the embedding application to own an asyncio loop. All engine-side cancellation SHALL flow through the engine's cancellation token mechanism. Execution primitives invoked from within a running pipeline (e.g. from inside a `map_batches` UDF) SHALL raise `arkflow.ExecutionError` instead of deadlocking or panicking. Interpreter exit SHALL NOT corrupt state: a pipeline still running at interpreter shutdown SHALL be stopped best-effort with a bounded timeout before finalization.

#### Scenario: SDK works without an asyncio event loop
- **WHEN** `run()` is called from a plain Python script with no asyncio loop running
- **THEN** execution proceeds on the shared runtime and returns normally

#### Scenario: Reentrant execution is rejected cleanly
- **WHEN** a `map_batches` UDF calls `Pipeline.collect()` (or any execution primitive) on a pipeline
- **THEN** `arkflow.ExecutionError` is raised explaining that execution primitives cannot be reentered from within a running pipeline, and the outer pipeline continues or fails deterministically

#### Scenario: Interpreter exit with a leaked background pipeline
- **WHEN** a script calls `start_background()` and exits without calling `stop()`
- **THEN** the SDK's exit hook stops the pipeline with a bounded timeout and the interpreter finalizes without a crash

