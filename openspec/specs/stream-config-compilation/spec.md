# stream-config-compilation Specification

## Purpose
TBD - created by archiving change rebuild-unified-streaming-engine. Update Purpose after archive.
## Requirements
### Requirement: Deterministic compilation

Every `StreamConfig` SHALL compile deterministically to a `JobSpec` via the
stream compiler, deriving operator ids and edges from the stream's input,
processors, and output without user-supplied ids.

#### Scenario: Linear pipeline

- **WHEN** a StreamConfig has one input, three processors, and one output
- **THEN** compilation produces a source operator, three chained Map/Filter operators, and a sink operator with forward edges between them

#### Scenario: Stable ids across runs

- **WHEN** the same StreamConfig is compiled twice
- **THEN** the produced JobSpec is identical (operator ids, edges, and version)

### Requirement: Semantic mapping

The compiler SHALL map stream fields as follows: input→SourceSpec (default
ProcessingTime), pipeline processors→operator chain (same processor configs),
error_output→error edge to a side sink, durability→source WAL passthrough,
temporary tables→processor config passthrough.

Each operator's `on_error` SHALL be carried into the compiled JobSpec: a
processor's or output's policy in that operator's internal `__arkflow_on_error`
key, and the input codec's policy on `SourceSpec.codec.on_error`. The `dlq`
block SHALL be carried in the error-sink operator's internal `__arkflow_dlq`
key together with a `structured` flag that is true when at least one operator
declares `on_error: dlq`. The compiler SHALL add an error edge from the source
operator when the input codec declares `dlq`, and an error edge from the sink
operator when the output declares `dlq`. None of these keys SHALL reach a
component builder.

#### Scenario: Error output routing

- **WHEN** a compiled stream's operator errors on a batch, the StreamConfig declared an error_output, and the operator has no explicit `on_error: fail`
- **THEN** the failed records are routed to the side sink (the raw batch with its siblings outside structured mode, envelope rows inside it) and the pipeline continues

#### Scenario: Codec dlq policy adds a source error edge

- **WHEN** a stream's input codec declares `on_error: dlq` and the stream has an `error_output`
- **THEN** the compiled JobSpec contains an edge from the source operator to the error-sink operator, and that edge is reported as an error side edge by `side_edges()`

#### Scenario: Output dlq policy adds a sink error edge

- **WHEN** a stream's output declares `on_error: dlq` and the stream has an `error_output`
- **THEN** the compiled JobSpec contains an edge from the sink operator to the error-sink operator and passes `JobSpec::validate`

#### Scenario: No error edges without the policies

- **WHEN** a stream has an `error_output` and neither its input codec nor its output declares `dlq`
- **THEN** the compiled JobSpec has error edges only from the processors and window operator, exactly as before

#### Scenario: Policies are kept out of component config

- **WHEN** a processor or output declares `on_error`
- **THEN** the processor builder and the output builder receive a config object without `__arkflow_on_error` or `on_error`

#### Scenario: Structured flag follows explicit dlq policies

- **WHEN** a stream declares `on_error: dlq` on any one operator
- **THEN** the compiled error-sink operator's internal `__arkflow_dlq` key has `structured: true`, and it is `false` when no operator declares `dlq`

#### Scenario: WAL durability preserved

- **WHEN** a compiled StreamConfig declares input durability
- **THEN** the built source attaches the same WAL (ack-gated cursor) behavior as the legacy runtime

### Requirement: Buffer plugin mapping

`memory` buffers SHALL compile to a no-op; window buffers (tumbling/sliding/session)
SHALL compile to window operators in processing-time mode; `join` buffers SHALL
fail compilation with a migration message pointing at the Job DAG join
operator (a real entry point with exactly two inbound edges) instead of any
workaround. A window buffer compiles its chain to single processor parallelism:
an explicitly configured `pipeline.thread_num` above one SHALL fail compilation
with a message naming the stream and the fix, while the DEFAULT thread_num
(CPU count) is not an explicit choice and SHALL compile to single parallelism
exactly as the previous silent clamp behaved. The compiler MUST NOT silently
ignore or clamp an explicitly configured `thread_num` on such a chain.

#### Scenario: Tumbling buffer becomes operator

- **WHEN** a StreamConfig declares `buffer: tumbling_window` with size 1m
- **THEN** the compiled JobSpec contains a window operator (processing-time, size 1m) and instantiates no buffer plugin

#### Scenario: Join buffer rejected

- **WHEN** a StreamConfig declares `buffer: join`
- **THEN** compilation fails with a migration message pointing at the Job DAG join operator and its two-inbound-edge requirement, before any component is built

#### Scenario: Legacy window join field rejected consistently

- **WHEN** a StreamConfig declares a tumbling or session window with a legacy `join` field
- **THEN** compilation fails with the same guidance as a plain `join` buffer rejection

#### Scenario: Explicit thread_num above one on a window stream rejected

- **WHEN** a StreamConfig declares a window buffer and explicitly sets `pipeline.thread_num` to a value above one that differs from the default CPU-count value
- **THEN** compilation fails with a message naming the stream, the configured value, and the fix (set 1 or remove the field) instead of silently clamping

#### Scenario: Default thread_num on a window stream stays valid

- **WHEN** a StreamConfig declares a window buffer and leaves `pipeline.thread_num` at its default (CPU count)
- **THEN** compilation succeeds and the window chain runs single-parallelism, matching the previous clamped behavior

### Requirement: Local jobs field

`EngineConfig` SHALL accept a `jobs` list of JobSpecs (default empty) so local
YAML can declare distributed-form Jobs executed by the same kernel without a Hub.

#### Scenario: YAML-declared job runs locally

- **WHEN** a config contains only a `jobs` entry with a source, map operator, and sink
- **THEN** the local engine executes it through the unified kernel and `--validate` accepts the config

#### Scenario: Validation errors surface

- **WHEN** a `jobs` entry has a duplicate operator id
- **THEN** `--validate` rejects the config with the JobSpec validation error and line-located YAML diagnostics

### Requirement: Legacy behavior equivalence

Compiled streams SHALL preserve the legacy runtime's observable behavior:
at-least-once delivery, per-edge ordering, WAL recovery, error routing, and
processing-time window batching cadence. Duration fields that the legacy runtime
parsed SHALL keep accepting the legacy grammar — microsecond, nanosecond, and
compound forms such as `1h30m` — and a value outside every accepted grammar SHALL
fail compilation with an error that names the accepted grammar.

#### Scenario: Example regression

- **WHEN** every runnable example under `examples/` runs under the unified kernel
- **THEN** sink outputs are equivalent to the legacy Stream runtime for the same inputs

#### Scenario: Legacy duration strings still compile

- **WHEN** a migrated Stream config declares a duration as `500us`, `1h30m`, or another form the legacy `humantime` parser accepted
- **THEN** compilation parses it to the same millisecond value the legacy runtime used instead of rejecting it as unsupported

### Requirement: 最小流宽容编译

流配置编译 SHALL 对省略的空结构字段宽容：`StreamConfig.pipeline` 字段缺省时 SHALL 视为空 pipeline（`#[serde(default)]`），`PipelineConfig.processors` 缺省时 SHALL 视为空算子列表（`#[serde(default)]`）——最小合法流（仅 name + source + sink）SHALL 编译通过，SHALL NOT 要求显式写 `pipeline: {processors: []}`（修体检 P2-2）。既有显式写法的编译行为与语义 SHALL 零变化。

#### Scenario: 最小流直过

- **WHEN** 校验仅含 name/source/sink 三段的流配置（无 pipeline 字段）
- **THEN** 编译与校验通过，等效于空 processors 管道；既有显式 pipeline 写法行为不变

