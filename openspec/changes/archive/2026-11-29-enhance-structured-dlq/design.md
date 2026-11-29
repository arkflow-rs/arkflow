## Context

Every stream compiles to a `JobSpec` and runs on the unified kernel (`crates/arkflow-core/src/executor/`). The parts this change touches:

- **Error routing today.** A processor `Err` becomes a `ProcessorFailure` that carries the failed batch, its source ack and every sibling output (`executor/task.rs:2922-2948`). `dispatch_data` sends all of them through the error edge as verbatim `Envelope::Data(batch, ack)` (`task.rs:2825-2836`, `task.rs:3039-3076`). A pooled chain does the same from its reorder collector (`task.rs:2112-2128`, `task.rs:2449-2481`).
- **Error edges.** `EdgeSpec` has no error flag. An edge is an error edge when its target operator carries `config.__arkflow_error_sink: true` (`executor/graph.rs:460-469`, `graph.rs:1339-1343`, `job.rs:429-447`). The stream compiler creates that operator and wires every processor and window operator to it (`executor/stream_compiler.rs:217-248`). A marker-column side route already exists for late events: a batch carrying `__arkflow_late_event_route` leaves through `late_event_outputs` (`task.rs:2499-2516`) — the row-error protocol reuses this shape.
- **Ack combinators.** `fanout_ack(parent, n)` splits one ack into `n` idempotent children and commits the parent only after the last child succeeds (`crates/arkflow-core/src/input/mod.rs:109-297`). `ConcurrentAck` acks a list of independent acks and compensates on failure (`input/mod.rs:468-544`).
- **Codec decode location.** The codec is handed to the input plugin (`executor/stream_adapter.rs:684-702`) and decoded inside `read()` (`crates/arkflow-plugin/src/input/codec_helper.rs:133-158`). Kafka decodes a whole batch in one call and takes a fast path when the decoded row count equals the record count, so each row maps back to its own record metadata (`input/kafka.rs:401-432`).
- **Sink writes.** The sink chain calls `sink.write_batch(&output_batches)` once per delivery under `sink_write_timeout()`; any error is `Fatal` (`task.rs:2957-2989`). The kernel has no retry loop; five connectors retry internally (`retry_count`, shared implementation in `crates/arkflow-plugin/src/retry.rs`).
- **Error variants.** `Error` has `Io`, `Serialization`, `Config`, `Read`, `Process`, `Connection`, `Disconnection`, `Timeout`, `Unknown`, `EOF`, `Authentication`, `RateLimit`, `InputChannelClosed` (`crates/arkflow-core/src/lib.rs:79-142`). The variant discipline is specified in `connector-recovery-contract`.
- **Config shapes.** `ProcessorConfig`, `OutputConfig` and `CodecConfig` all hold a `#[serde(flatten)] config: Option<serde_json::Value>` next to `type` and `name` (`processor/mod.rs:118-124`, `output/mod.rs:64-72`, `codec/mod.rs:57-66`). The stream object in the emitted JSON Schema is `additionalProperties: false` (`component/mod.rs:620`).
- **Gates.** The snippet test rejects doc YAML keys the Rust structs do not accept (`crates/arkflow/tests/docs_snippets_validate.rs:441-477`). `metadata_conformance` compares each plugin's registered schema with the config struct its builder deserializes. `docs_inventory_snapshot` pins the generated schema and inventory.

Constraints: no breaking change for an existing config, no new external crate, surgical edits to `task.rs`, the serial path and the pooled collector behave the same, and error/late-event side edges never split across nodes so everything here stays co-located.

This design is the **merge of two independent proposals** written for the same request (this one, plus the preserved `enhance-structured-dlq-conservative`). Where they disagreed, the merged choice and the reason are stated inline.

## Goals / Non-Goals

**Goals:**

- Give every operator an explicit error policy, with the current behavior preserved when it is omitted.
- Route failed records from codecs, processors and outputs into one fixed envelope schema.
- Never let a poison pill or a failed DLQ write lose data or advance the source cursor early; never let an outage convert downtime into silent diversion.
- Bound what a single failed record can put into the DLQ, and stop a stream from emptying itself into the DLQ unnoticed.
- Cover the feature with unit and kernel tests, EN and zh-Hans docs, and a runnable example.

**Non-Goals:**

- A replay command, rate-based breakers, configurable column names, payload encodings, `__meta_*` envelope columns, a stream-wide default policy, or documented job-author syntax for error sinks (see the proposal).
- A kernel-level retry budget on the **main** output path: the connector's own retry policy (`retry_count`) remains the only retry before a failure is classified (adopted from the conservative design; see D7).

## Decisions

### D1. An omitted `on_error` is "legacy", not `fail`

Omitted keeps today's behavior: with `error_output` a processor failure routes the raw failed batch and siblings; without one the operator fails. Omitted is `fail` for codecs and outputs (their legacy behavior). `fail` is the explicit way to stop routing to `error_output`.

**Why.** The request asks for a `fail` default *and* 100% backward compatibility; a literal `fail` default would turn every existing `error_output` config into a job failure. Both proposals converged on this independently.

### D2. The envelope is a stream-level mode switched on by any explicit `dlq`

The compiled Job carries `structured: true` when at least one operator declares `on_error: dlq`. In that mode *every* delivery routed to `error_output` uses the envelope, including failures of processors that have no explicit policy. Outside that mode routing stays raw.

**Why.** The point of a fixed schema is that the DLQ sink sees one shape. The trigger is the explicit policy only, so adding a `dlq` block for its breaker or truncation does not silently change what a legacy stream writes.

**Divergence note.** The conservative design also let a bare `dlq` block activate the envelope. Rejected here: coupling "I want the breaker" with "my DLQ schema changes" is surprising; predictability wins.

### D3. The codec policy is engine-level and applies to every codec

`CodecConfig` gains a typed `on_error` (`fail` | `dlq` | `drop`; `skip` deserializes as `drop`). `CodecConfig::build` removes the key from the config it hands to the plugin and wraps the built codec when the policy is not `fail`. The plugin-level `on_error` in `codec/json.rs` and `codec/protobuf.rs` is deleted.

**Why.** The request names `CodecConfig` as the carrier, and `skip` exists only for two plugins because each had to reimplement isolation. The wrapper reproduces the plugin algorithm exactly: classify per message, then decode the survivors in one pass so schema inference is shared with the `fail` path (`codec/json.rs:85-118`). This is the main divergence from the conservative design (which kept the plugin key); the request text decides it.

### D4. Codec failures travel as marker rows; the kernel splits them after `read()`

Under `dlq`, a message that fails to decode becomes a row with every data column null plus `__arkflow_row_payload` (`Binary`, the raw bytes) and `__arkflow_row_error` (`Utf8`, the reason). Good rows get nulls in those columns, so Kafka's row↔message alignment and its metadata fast path stay exact. The source loop detects the column right after `read()`, splits the batch, routes the marker rows to the DLQ and projects the two columns out of the main batch before the event-time gate sees it. The marked batch is what the WAL stores, so a replay reproduces the same split.

**Alternatives.** A shared failure queue (cannot tie a failure to a delivery). A new `Decoder` method (still has to get failures out through `read()`).

### D5. Processor row isolation: an opt-in marker protocol preferred, kernel bisection as the universal fallback

Two layers, merged from the two proposals:

- **Protocol (precise, opt-in).** A processor learns its policy through `Processor::set_error_policy(&mut self, OnError) -> Result<(), Error>` — default accepts `Fail | Dlq | Drop` as a no-op and rejects `ErrorColumn`; the adapter calls it once after build (via `Arc::get_mut`, before the processor is shared; a shared `Arc` is a configuration error). Under a non-`fail` policy a protocol processor stops short-circuiting: it returns success and marks failed rows in `__arkflow_row_error` (result columns null, one row per input row — the protocol is for 1:1 processors). The kernel splits on that column right after the processor returns; the DLQ payload is taken from the input row at the same index. Under `Fail` it keeps returning `Err`, so nothing changes. V1 adopter: `llm`.
- **Bisection (universal fallback).** When a processor without the protocol returns `Err` under `dlq` or `drop`, the kernel re-invokes it on the two halves of the batch, each half carrying a `fanout_ack` child, and recurses until a failing half is one row. Surviving outputs continue downstream; failing rows are collected, not published.

**Why both.** The protocol avoids re-executing side effects (an LLM API call per probe) and respects batch boundaries — the conservative design's strongest argument. Bisection gives every other processor row-level isolation with no plugin change — the engine-layer design's strongest argument. A processor that implements the protocol never reaches bisection, because it returns success with markers instead of `Err`.

**Why not protocol-only.** The request states row-level routing as a general capability; protocol-only would leave every processor except `llm` at batch granularity.

### D6. The dual barrier is the existing `fanout_ack`; DLQ deliveries are published first

Once a delivery's outcome is known, the kernel calls `fanout_ack(ack, 2)`: the main part keeps one child, the DLQ envelope carries the other. Several failed rows in one envelope combine their child acks with `ConcurrentAck`. `process_chain` returns the DLQ deliveries next to the normal outputs (`ChainOutput { outputs, dlq }`), and `dispatch_data` / the pool collector publish the DLQ part **before** the main outputs. If the DLQ route fails, the whole delivery is aborted and the job fails — nothing reached the main sink yet, so the replay is clean; if the main sink fails after the DLQ route succeeded, the replay routes again — the ordinary at-least-once duplicate.

### D7. Output failures: two classes, no kernel retry on the main path, bounded retry on the DLQ path

A failed `write_batch` (including the output codec encode) returns `ProcessChainError::Sink(SinkFailure)` instead of `Fatal`. Under an explicit output `on_error` the kernel classifies it (classification adopted from the conservative design):

| Class | Variants | Disposition under `dlq` / `drop` |
|---|---|---|
| Never routable | `Disconnection`, `Connection`, `InputChannelClosed`, `Config`, `Authentication`, `EOF`, and the kernel's sink-write timeout | never routed or dropped: the operator fails exactly as today (fail → restart → replay) |
| Routable | `Process`, `Serialization`, `Read`, `Unknown`, `Io`, `RateLimit`, and a component-surfaced `Timeout` | routed at once (`dlq`) or discarded (`drop`) — "after retries are exhausted" reads as *after the connector's own retry policy* (`retry_count`), which is where the codebase already standardizes retry |

**Why never-routable is this wide.** A DLQ is for records the pipeline cannot process, not for records it has not had the chance to process: a broker outage or wrong credentials would otherwise convert downtime into permanent diversion — the conservative design's strongest argument, and it retires this design's original "0.7 s kernel retry then dead-letter" risk. The kernel sink-write timeout is an incident, not a poison pill.

**Why no kernel retry on the main path.** The connector's `retry_count` already exists and is configurable per sink; a parallel kernel budget would double-retry the retrying connectors and still be arbitrary for the rest.

**The DLQ path is different.** The chain whose sink is the error sink (`Chain::is_error_sink`) retries a transient write failure (`Disconnection`, `Timeout`, `Connection`, `Io`, `RateLimit`, sink-write timeout) with capped backoff for up to `DLQ_SINK_RETRY_MAX_ATTEMPTS = 30` attempts (about two minutes) and fails the chain afterwards; any other variant fails it at once. This keeps the request's explicit "apply backpressure/retry" for the DLQ sink and stops a DLQ blip from tearing down a healthy main pipeline. Constants follow the `sink_write_timeout` pattern: a const plus a `#[cfg(test)]` override.

Routing uses a new error edge `sink → error-sink`, which needs `JobSpec::validate` to accept an edge that leaves a sink **only when its target is an error sink** (`job.rs:739-744`); every other sink out-edge stays rejected. The sink chain already forwards barriers and EOS on every error edge of its last task (`task.rs:3105-3108`), so the new edge needs no new control plumbing.

### D8. Circuit breaker: guards every silent disposition, folds in row order

`DlqContext` holds one `AtomicUsize` per task that can dead-letter or drop. For each delivery the kernel folds its record outcomes **in row order**: a success resets the streak to zero, a disposed record (dead-lettered, dropped, or — in structured mode — legacy-routed) adds one. Folding in row order makes the semantics deterministic under concurrent processors: a delivery whose failures interleave with successes never builds a streak, while a contiguous run — a schema change affecting every later row, or a fully failing batch — trips immediately. When a fold would reach `max_consecutive_errors`, nothing of that delivery is routed or dropped: its acks are aborted and the operator fails with a dedicated error, an `error` log and a `circuit_breaker_trips` increment (check before routing). The count is in memory and resets on restart.

**Divergence note.** The conservative design defaults the threshold to 100; this design keeps it unset (disabled) — the request allows both, and a protective default would trip streams that legitimately route failures continuously under their existing `error_output`. The knob is independent of the mechanism and trivial to flip later.

### D9. Envelope details

- Schema, in this column order: `__dlq_job_id` `Utf8`, `__dlq_operator` `Utf8`, `__dlq_error_kind` `Utf8`, `__dlq_error_msg` `Utf8`, `__dlq_timestamp_ms` `Int64`, `__dlq_payload` `Binary`, `__dlq_truncated` `Boolean`. All non-null; one row per failed source record.
- `__dlq_operator` is `<kind>:<name or type>`: `codec:json`, `processor:llm-1`, `output:clickhouse`.
- `__dlq_error_kind`: codec decode → `parse_error`; processor → `transform_error` (or `timeout` for a component-surfaced `Error::Timeout`); sink write → `sink_error` (same `timeout` rule).
- `__dlq_payload`: the raw message bytes (`__arkflow_row_payload`) for `parse_error`; the failed input row serialized as line-delimited JSON (all columns, `__meta_*` included) otherwise. `arkflow-core` gains a direct `arrow-json` dependency (already in `[workspace.dependencies]` and the lock file through `arkflow-plugin`; no new crate); a spike task verifies `arrow-json` encodes `Binary` columns before the envelope lands, with base64 fallback as the contingency. Kernel marker columns are stripped before serialization.
- Truncation: `dlq.max_payload_bytes` (default `65536`) bounds **both** `__dlq_payload` and `__dlq_error_msg` — one knob; `__dlq_truncated` is set if either was cut. Text is cut on a UTF-8 boundary, raw on a byte boundary.

**Why `Binary`.** It is the only choice that round-trips a non-UTF-8 payload, so a later replay can re-ingest it byte for byte.

### D10. `error_column` is a kernel rename, only for protocol processors

The protocol processor marks failed rows as usual; the kernel renames `__arkflow_row_error` to `__error` (Utf8, nullable) and passes the whole batch through. Nothing is routed and the breaker does not count these rows — the failures are visible in the data, and the user owns what happens next (a schema-bound sink will reject the extra column; the docs say to filter or strip it downstream). `on_error: error_column` on a processor whose type does not implement the protocol is rejected at validation with an error naming the processor type — the bisection fallback cannot produce a coherent annotated batch across a schema-transforming processor, so no degraded mode exists.

### D11. Policies ride in operator config; validation lives in `JobSpec::validate` and `compile_stream`

The compiler writes the policy to `config["__arkflow_on_error"]` of Map operators and sinks, keeps the codec policy on `SourceSpec.codec.on_error`, and writes `{ structured, max_payload_bytes, max_consecutive_errors }` to `config["__arkflow_dlq"]` of the error-sink operator. `build_processor` and `strip_payload_keys` remove `__arkflow_on_error` before a plugin builder sees the config. `JobSpec::validate` gains the policy rules (an operator with `dlq` needs an error edge), so streams (`stream_compiler.rs:270`), local `jobs:` entries (`config.rs:450`) and Hub-submitted jobs all get the same check; `error_column` support is enforced by `set_error_policy` returning `Err` and surfaced as a build-time configuration error naming the processor type. `compile_stream` adds the checks only a stream can express: a `dlq` block without `error_output`, an `on_error` other than `fail` on `error_output` or on an output-side codec, `max_payload_bytes: 0`, and `max_consecutive_errors: 0`.

### D12. DLQ metrics are per-chain counters

`ChainMetrics` gains `dlq_routed`, `dlq_dropped` and `circuit_breaker_trips` (`executor/metrics.rs:12-27`); `ChainMetricsSnapshot` gains the same fields with `#[serde(default)]`; `kernel_job_families` exports `arkflow_job_chain_dlq_routed_total`, `arkflow_job_chain_dlq_dropped_total` and `arkflow_job_chain_circuit_breaker_trips_total` (`crates/arkflow-server/src/metrics.rs:66-166`), labeled only by Job and chain. A trip additionally logs at `error` level with job, operator, streak, and threshold as structured fields.

### D13. Engine-level keys are documented in the engine-maintained schema only

`component_union` for processors and outputs and `codec_schema()` gain `on_error`; the stream object gains `dlq`. Plugin-registered schemas do not list `on_error`, because plugin config structs no longer have it (`metadata_conformance` R1 would fail otherwise).

## Risks / Trade-offs

- [Bisection re-invokes a processor on parts of a batch that already failed once] → Runs only on the failure path, under an explicit policy, and only for processors that have not adopted the protocol; processors are already required to tolerate replay under at-least-once. Protocol adoption (llm first) removes the cost where it hurts most.
- [Bisection changes batch scope for batch-aware processors (SQL aggregation, `batch`)] → Documented: a failed batch is re-processed in smaller batches. A processor returning `Deferred` for a probe simply holds that half, as it would hold the batch.
- [`Arc::get_mut` fails if a builder returns a shared processor] → The adapter maps it to a configuration error instead of silently skipping policy injection; `llm` returns a fresh `Arc`.
- [Marker columns could leak into user data] → The kernel projects them out at every split and renames `__arkflow_row_error` for `error_column`; tests assert their absence downstream. The WAL contains them for codec-split deliveries — internal, replayed, never user-visible.
- [`arrow-json` may not encode `Binary` columns as expected] → Spike task before the envelope lands; fallback is to base64-encode binary columns in the DLQ serializer.
- [A transient outage on the main sink still fails the job] → That is today's behavior and remains it on purpose: the remedy is restart and replay, not diversion. The DLQ sink, whose failure would otherwise tear down a healthy pipeline, is the path that retries.
- [Relaxing the sink out-edge rule could let a misdirected edge through] → Only a target carrying `__arkflow_error_sink` is accepted; tests cover both sides of the rule.
- [Breaker state is lost on restart] → That is the `fail` behavior the breaker falls back to, and the trip is logged and counted each time.
- [Legacy routing changes shape in a stream that adopts `dlq` anywhere] → Documented as the meaning of the mode (D2).
- [`error_column` plus a schema-bound sink fails the whole batch] → Documented with the filter/strip guidance; the failure is loud, not silent.
- [Rolling back to an older binary] → Older binaries parse the new keys as unknown and ignore them silently, but compiled artifacts differ; rollback means removing the keys; noted in the docs.

## Migration Plan

1. No existing config changes behavior. The feature ships behind explicit keys.
2. Adopt per stream: add `on_error` where records should be isolated or dropped, optionally add a `dlq` block, and point `error_output` at a sink that accepts the envelope schema.
3. Rollback: remove `on_error` and `dlq` from the config before deploying the previous binary.
4. The generated schema and inventory regenerate in the same change as the code, because the docs snippet gate requires the Rust fields to exist first.

## Open Questions

- `__dlq_payload` as `Binary` (lossless, less readable in JSON sinks) or `Utf8` (readable, lossy for binary payloads). This design chooses `Binary`.
- Breaker default stays disabled; flipping the default to 100 is a one-line product decision once a real workload says so.
- Which processors adopt the row protocol next (`embedding`, `vector_search`, `json_to_arrow` are natural 1:1 candidates).
- Codec failures keep only the raw payload; their `__meta_*` position is not in the envelope. A `__dlq_source_position` column can be added with the replay work.
