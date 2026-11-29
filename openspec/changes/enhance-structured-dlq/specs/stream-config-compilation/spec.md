## MODIFIED Requirements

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
