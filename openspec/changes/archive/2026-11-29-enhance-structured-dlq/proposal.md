## Why

`error_output` today is a batch-level side sink with no contract, so it cannot serve as a production dead-letter queue:

- **Whole-batch routing.** One failing row sends the entire batch *and every sibling output* of that delivery to the error sink (`crates/arkflow-core/src/executor/task.rs:2922-2948`, `task.rs:3039-3076`). The valid rows of the batch never reach the main output.
- **No envelope.** The error sink receives the failed batch in its original schema, so a DLQ has a different shape per failing operator and carries no error message, error kind or origin.
- **Codec failures never reach it.** Decoding runs inside each input plugin's `read()` (`crates/arkflow-plugin/src/input/codec_helper.rs:133-158`, `crates/arkflow-plugin/src/input/kafka.rs:401-490`), and a `read()` error that is not `Disconnection` fails the source chain (`task.rs:873-880`). One malformed message stops the job; the only escape is the plugin-level `on_error: skip` that two codecs implement (`crates/arkflow-plugin/src/codec/json.rs:29-33`, `codec/protobuf.rs:43`).
- **Sink failures cannot be dead-lettered.** A sink write error is `Fatal` (`task.rs:2974-2988`), and `JobSpec::validate` rejects every edge leaving a sink operator (`crates/arkflow-core/src/job.rs:739-744`).
- **No bound and no breaker.** Nothing caps a dead-lettered payload, and nothing stops a misconfigured operator from dumping the whole stream into the DLQ unnoticed.

## What Changes

- **Operator-level `on_error` policy.**
  - `pipeline.processors[*].on_error`: `fail` | `dlq` | `drop` | `error_column` (processors only).
  - `input.codec.on_error` and `output.on_error`: `fail` | `dlq` | `drop`.
- **The codec policy becomes engine-level and universal.** The engine owns `codec.on_error` for every codec instead of two plugins. `drop` is the generic form of today's `skip`, and `skip` stays accepted as an alias with identical behavior.
- **Standardized DLQ envelope.** In a stream where at least one operator declares `on_error: dlq`, every batch routed to `error_output` is wrapped into one row per failed record with a fixed Arrow schema: `__dlq_job_id`, `__dlq_operator`, `__dlq_error_kind` (`parse_error` | `transform_error` | `sink_error` | `timeout`), `__dlq_error_msg`, `__dlq_timestamp_ms`, `__dlq_payload`, `__dlq_truncated`. The DLQ sink therefore sees one schema no matter which operator failed.
- **Payload truncation.** New `dlq.max_payload_bytes` (default `65536`) caps `__dlq_payload` and sets `__dlq_truncated = true` when it does.
- **Full-path routing.**
  - Codec: malformed messages are isolated per message; valid messages continue, failed ones go to the DLQ with their raw bytes.
  - Processor: two-layer row isolation — an opt-in row-error protocol (processors that can attribute failures mark the failing rows themselves and are never re-invoked; `llm` is the V1 adopter) and, for every other processor, a kernel-side bisection that finds failing rows without plugin changes.
  - Output: failures are classified by variant. Outage-class errors (`Disconnection`, `Connection`, authentication, the kernel's sink-write timeout) stay fatal — an outage must never be converted into dead letters. Deterministic failures and rate limits, once the connector's own retries are exhausted, go to the DLQ.
- **Dual-barrier acknowledgement.** When one delivery splits into main output plus DLQ, the source acknowledgement is split with the existing `fanout_ack` combinator (`crates/arkflow-core/src/input/mod.rs:109`), so the source cursor and WAL position advance only after both branches confirm. A slow DLQ sink backpressures through the bounded error edge; a failing one is retried and never causes a premature ack.
- **Consecutive-error circuit breaker.** New `dlq.max_consecutive_errors` (default unset = disabled). The streak is folded in row order per delivery — any successfully processed record resets it, failures of any silent disposition (routed, dropped, or legacy-routed in structured mode) extend it; when it would reach the threshold, the operator falls back to `fail` behavior and reports an error log and a counter.
- **Metrics.** Per-chain counters `dlq_routed`, `dlq_dropped` and `circuit_breaker_trips`, exported to Prometheus.
- **Validation.** `on_error: dlq` without `error_output`, a `dlq` block without `error_output`, an `on_error` other than `fail` on `error_output` itself or on an output-side codec, and `max_consecutive_errors: 0` are all rejected at config-validation time.

**Compatibility (no breaking changes).** Omitting `on_error` keeps today's behavior exactly: without `error_output` a failure fails the operator, and with `error_output` a processor failure still routes the raw failed batch and siblings as it does now. The structured envelope, row isolation, truncation and codec/output routing are opt-in. An explicit `on_error: fail` is the way to stop routing a processor's failures to `error_output`.

## Non-goals

- A dedicated `arkflow dlq replay` command. Users replay through a standard YAML pipeline.
- Sliding-window or percentage error-rate circuit breakers. Only the consecutive counter ships.
- Configurable names for the envelope columns or for the `error_column` annotation column.
- An encoding option for `__dlq_payload` (for example base64), and passing `__meta_*` source metadata through the envelope.
- A stream-level default `on_error` that every operator inherits.
- Job-author YAML sugar for declaring an error sink in a hand-written `jobs` entry. The kernel reads the same policy keys, but only streams are documented.
- New external crates.

## Capabilities

### New Capabilities

- `structured-dlq`: the `on_error` policies and their precedence, the DLQ envelope schema and payload truncation, codec/processor/output routing with dual-barrier acknowledgement, the consecutive-error circuit breaker, and the DLQ metrics.

### Modified Capabilities

- `codec-error-isolation`: the `on_error` policy moves from the `json` and `protobuf` codec plugins to the engine and applies to every codec, with `dlq` added and `skip` kept as an alias of `drop`. Under `dlq`, a batch where every message fails is no longer an error.
- `stream-config-compilation`: the `error_output` semantic mapping becomes policy-dependent. The compiler adds error edges from the source (codec `dlq`) and from the sink (output `dlq`), and raw-batch routing happens only when the stream does not use the envelope.
- `streaming-job-api`: pre-window failures route to the error branch only when the failing processor has no explicit policy, or declares `dlq`.
- `connector-recovery-contract`: "every sink error is fatal" gains one scoped exception. Under an explicit output `on_error`, the kernel uses the variant discipline to route or fail — outage-class variants (`Disconnection`, `Connection`, authentication, the kernel sink-write timeout) are never routed; deterministic and rate-limit classes, once the connector's own retries are exhausted, are.
- `data-plane-observability`: the kernel Job metrics export gains three per-chain DLQ counters.
- `llm-processor`: under a non-`fail` `on_error`, per-row failures are marked through the row-error protocol instead of failing the batch; configuration-level failures still fail the batch under every policy.

## Impact

- **Config types** (`crates/arkflow-core/src`): `processor::ProcessorConfig`, `codec::CodecConfig` and `output::OutputConfig` gain `on_error`; `stream::StreamConfig` gains `dlq`.
- **Stream compiler** (`executor/stream_compiler.rs`): carries policies into the JobSpec and adds the source/sink error edges.
- **Kernel** (`executor/task.rs`, `executor/graph.rs`, new `executor/dlq.rs`): per-task policy resolution, codec marker-row split in the source loop, processor row isolation (row-error protocol split + bisection fallback), sink failure classification, DLQ routing in both the serial path and the pooled collector, breaker state.
- **Processor trait** (`processor/mod.rs`): `Processor::set_error_policy` with a no-op default; `crates/arkflow-plugin/src/processor/llm.rs` is the V1 row-error protocol adopter.
- **Job graph rule** (`job.rs` `JobSpec::validate`): an edge from a sink operator to an error-sink operator is accepted; every other sink out-edge is still rejected. New policy checks.
- **Codec plugins** (`crates/arkflow-plugin/src/codec/json.rs`, `protobuf.rs`): the plugin-level `on_error` is removed because the engine owns the key.
- **Dependencies**: `arrow-json = { workspace = true }` added to `crates/arkflow-core/Cargo.toml` for row serialization; no new crate enters `Cargo.lock`.
- **Observability**: `ChainMetrics` and `ChainMetricsSnapshot` (`executor/metrics.rs`), Prometheus families (`crates/arkflow-server/src/metrics.rs`).
- **Config schema** (`component/mod.rs`, hand-maintained) plus the generated `docs/static/config-schema.json` and `docs/reference/component-inventory.json`.
- **Docs**: `docs/docs/` and `docs/i18n/zh-Hans/docusaurus-plugin-content-docs/current/` in lock step (a new DLQ page, streams guide, configuration reference, codec pages), plus an example YAML under `examples/`.
