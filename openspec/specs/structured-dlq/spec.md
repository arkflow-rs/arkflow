# structured-dlq Specification

## Purpose
本能力为 `error_output` 侧信道建立生产级死信队列（DLQ）契约。算子级 `on_error` 策略覆盖 processor（`fail`/`dlq`/`drop`/`error_column`）、input codec 与 output（`fail`/`dlq`/`drop`，`skip` 作为 `drop` 的别名），缺省时行为与既有版本完全一致。被处置的记录以固定列结构的死信信封（job、算子、错误类别、错误消息、时间戳、payload、截断标志）写入死信 sink，payload 与错误消息受 `dlq.max_payload_bytes` 截断保护。主输出与死信两分支通过双屏障结算，仅在两个 sink 均确认后推进 source 游标与 WAL 位置；不可用的死信 sink 经有界错误边对生产链施加背压，并按有界退避重试（至多 30 次）后才失败。output 失败按 `Error` 变体分类：断连/建连/认证类永不转为死信，确定性与限流类在连接器自身重试耗尽后才路由或丢弃。`dlq.max_consecutive_errors` 提供默认关闭的连续错误熔断器，防止误配置把整条流无声倾倒进死信；`dlq_routed`/`dlq_dropped`/`circuit_breaker_trips` 三个 per-chain 计数器随内核 Job 指标导出到 Prometheus，使死信行为可观测。
## Requirements
### Requirement: Operator error policy

`pipeline.processors[*].on_error` SHALL accept `fail`, `dlq`, `drop` or `error_column`. `input.codec.on_error` and `output.on_error` SHALL accept `fail`, `dlq` or `drop`. The codec policy SHALL also accept `skip` as an alias of `drop`. An unknown value, or `error_column` on a codec or output, SHALL be rejected at config-validation time.

When `on_error` is omitted the behavior SHALL be unchanged: with `error_output` configured, a processor failure routes the raw failed batch and its siblings to `error_output`; without `error_output`, the operator fails. An explicit `fail` SHALL never route to `error_output`, even when one is configured, and SHALL fail the operator. `drop` SHALL be valid without `error_output`: validation passes and failed records are acknowledged and discarded.

#### Scenario: Omitted policy keeps legacy routing

- **WHEN** a stream has `error_output` and a processor without `on_error` fails on a delivery
- **THEN** the failed batch and its sibling outputs are routed to `error_output` in their original schema and the pipeline continues

#### Scenario: Explicit fail stops routing

- **WHEN** a stream has `error_output` and a processor with `on_error: fail` fails on a delivery
- **THEN** nothing is routed to `error_output`, the delivery's acknowledgement is aborted, and the operator fails

#### Scenario: Unknown policy value is rejected

- **WHEN** a config sets `on_error: explode` on a processor
- **THEN** validation fails with an error naming the stream, the processor and the accepted values

#### Scenario: error_column is rejected outside processors

- **WHEN** a config sets `on_error: error_column` on an output or on an input codec
- **THEN** validation fails with an error saying `error_column` is only valid on processors

#### Scenario: drop is valid without error output

- **WHEN** a stream has no `error_output` and a processor with `on_error: drop` fails on a delivery
- **THEN** validation passes, the failed delivery is acknowledged and discarded, and the pipeline continues

### Requirement: Dead-letter configuration validation

`on_error: dlq` SHALL be rejected at config-validation time when the stream or Job has no error sink. A `dlq` block without `error_output` SHALL be rejected. An `on_error` other than `fail` on `error_output` itself, or on an output-side codec (`output.codec` or `error_output.codec`), SHALL be rejected. `max_payload_bytes` SHALL be rejected when it is `0`. `max_consecutive_errors` SHALL be rejected when it is `0`. A Job operator carrying `on_error: dlq` without an error edge from that operator SHALL be rejected by Job validation. These rules SHALL apply to compiled streams, local `jobs` entries and Jobs submitted through the Hub alike.

#### Scenario: dlq policy without error output

- **WHEN** a config sets `on_error: dlq` on a processor, codec or output of a stream that has no `error_output`
- **THEN** validation fails with an error naming the stream, the operator and the missing `error_output`

#### Scenario: dlq block without error output

- **WHEN** a config adds a `dlq` block to a stream that has no `error_output`
- **THEN** validation fails with an error saying the `dlq` block requires `error_output`

#### Scenario: Policy on the error output itself

- **WHEN** a config sets `on_error: dlq` or `on_error: drop` on `error_output`
- **THEN** validation fails with an error saying `error_output` only supports `on_error: fail`

#### Scenario: Policy on an output-side codec

- **WHEN** a config sets `on_error: dlq` on `output.codec` or on `error_output.codec`
- **THEN** validation fails with an error saying the codec policy applies to input decoding only

#### Scenario: Zero payload limit

- **WHEN** a config sets `dlq.max_payload_bytes: 0`
- **THEN** validation fails with an error saying the value must be at least `1`

#### Scenario: Zero breaker threshold

- **WHEN** a config sets `dlq.max_consecutive_errors: 0`
- **THEN** validation fails with an error saying the value must be at least `1`

#### Scenario: Job without an error sink

- **WHEN** a Job declares `on_error: dlq` on an operator and has no error-sink operator
- **THEN** `JobSpec` validation rejects the Job before any component is built

### Requirement: Only an error edge may leave a sink operator

Job validation SHALL continue to reject an edge that takes input from a sink operator, except when the edge targets the error-sink operator. Such an error edge SHALL carry only DLQ-routed batches and control envelopes.

#### Scenario: Ordinary sink out-edge is rejected

- **WHEN** a JobSpec declares an edge from a sink operator to an operator that is not the error sink
- **THEN** Job validation rejects it with the existing "has no output port" error

#### Scenario: Sink error edge is accepted

- **WHEN** a JobSpec declares an edge from a sink operator to the operator marked as the error sink
- **THEN** Job validation accepts it and the graph builder registers it as an error output of the sink task

### Requirement: Dead-letter envelope

A stream where at least one operator declares `on_error: dlq` SHALL be in structured mode. In structured mode every delivery routed to `error_output` SHALL be wrapped into the envelope, whichever operator failed and whether or not that operator has an explicit policy. The envelope SHALL have exactly these columns, in this order: `__dlq_job_id` (`Utf8`), `__dlq_operator` (`Utf8`), `__dlq_error_kind` (`Utf8`), `__dlq_error_msg` (`Utf8`), `__dlq_timestamp_ms` (`Int64`), `__dlq_payload` (`Binary`), `__dlq_truncated` (`Boolean`). Every value SHALL be non-null and there SHALL be one row per failed source record. Kernel-internal marker columns MUST NOT appear in `__dlq_payload`.

`__dlq_operator` SHALL be `<kind>:<name or type>` with kind `codec`, `processor` or `output`. `__dlq_error_kind` SHALL be `parse_error` for a codec decode failure, `transform_error` for a processor failure, `sink_error` for a sink write failure, and `timeout` when the failing stage surfaced `Error::Timeout`. `__dlq_payload` SHALL be the raw message bytes for `parse_error` and the failed row serialized as a JSON object (all its columns, `__meta_*` included) otherwise. `__dlq_timestamp_ms` SHALL be the wall-clock time in milliseconds when the envelope is built.

#### Scenario: Codec failure row

- **WHEN** the `json` codec fails to decode a message in a structured-mode stream
- **THEN** `error_output` receives one row with `__dlq_operator = codec:json`, `__dlq_error_kind = parse_error`, the error text in `__dlq_error_msg` and the undecodable bytes in `__dlq_payload`

#### Scenario: Processor failure row carries the failed record

- **WHEN** a processor named `llm-1` with `on_error: dlq` fails on one row
- **THEN** `error_output` receives one row with `__dlq_operator = processor:llm-1`, `__dlq_error_kind = transform_error`, and `__dlq_payload` holding that input row as a JSON object

#### Scenario: Processor timeout is classified as timeout

- **WHEN** a processor with `on_error: dlq` surfaces `Error::Timeout` for a delivery
- **THEN** the envelope rows for that delivery carry `__dlq_error_kind = timeout`

#### Scenario: Sink failure row

- **WHEN** a `clickhouse` output with `on_error: dlq` fails to write a three-row delivery with a routable error
- **THEN** `error_output` receives three rows with `__dlq_operator = output:clickhouse` and `__dlq_error_kind = sink_error`

#### Scenario: Stream without an explicit dlq policy keeps the raw shape

- **WHEN** a stream has `error_output` and no operator with `on_error: dlq`, and a processor fails
- **THEN** `error_output` receives the failed batch in its original schema, with no `__dlq_*` columns

#### Scenario: Legacy-routed failure is wrapped in structured mode

- **WHEN** a structured-mode stream has a processor without `on_error` and that processor fails on a ten-row batch
- **THEN** `error_output` receives ten envelope rows for that batch and none of the raw columns

### Requirement: Payload truncation

`dlq.max_payload_bytes` SHALL default to `65536` and SHALL bound both `__dlq_payload` and `__dlq_error_msg`. A value longer than the limit SHALL be cut to the limit — on a UTF-8 boundary when it is text and on a byte boundary when it is raw — and `__dlq_truncated` SHALL be `true`; otherwise `__dlq_truncated` SHALL be `false`.

#### Scenario: Oversized payload is cut and flagged

- **WHEN** a failed record's payload is 100000 bytes and `max_payload_bytes` is left at its default
- **THEN** `__dlq_payload` is at most 65536 bytes and `__dlq_truncated` is `true`

#### Scenario: Payload at the limit is not flagged

- **WHEN** a failed record's payload is exactly `max_payload_bytes` bytes
- **THEN** `__dlq_payload` holds all of it and `__dlq_truncated` is `false`

#### Scenario: Configured limit is honored

- **WHEN** a stream sets `dlq.max_payload_bytes: 1024` and a failed record's payload is 4096 bytes
- **THEN** `__dlq_payload` is at most 1024 bytes and `__dlq_truncated` is `true`

#### Scenario: A cut inside a multi-byte character does not corrupt the value

- **WHEN** a failed record's JSON payload contains multi-byte characters and is longer than `max_payload_bytes`
- **THEN** `__dlq_payload` is cut without producing invalid UTF-8 and `__dlq_truncated` is `true`

### Requirement: Codec failures are isolated per message

Under `codec.on_error: dlq`, a decode failure SHALL be isolated per message: messages that decode SHALL be decoded together in one pass and continue, and each message that fails SHALL be carried in the decoded batch as a marker row — data columns null, `__arkflow_row_payload` holding the raw bytes, `__arkflow_row_error` holding the reason, the row keeping its own `__meta_*` source metadata — for the kernel to split off and route to `error_output`. When every message in a batch fails, all of them SHALL be carried as marker rows and the delivery SHALL succeed after `error_output` confirms. The happy path SHALL NOT add a codec call. Under `drop`, failed messages SHALL be discarded with a warning that names the message index and the reason, and a batch in which every message fails SHALL return an error as before. Under `fail`, behavior SHALL be unchanged.

#### Scenario: Mixed batch keeps the valid messages

- **WHEN** a batch holds three valid JSON messages and one malformed message under `on_error: dlq`
- **THEN** the main output receives the three decoded rows without any marker column, `error_output` receives one `parse_error` row whose payload is the malformed bytes, and the stream keeps processing

#### Scenario: Marker rows keep their source metadata

- **WHEN** a Kafka input decodes a batch containing one bad record under `on_error: dlq`
- **THEN** every row of the decoded batch, including the marker row, carries the `__meta_partition` and `__meta_offset` of its own message

#### Scenario: All messages fail under dlq

- **WHEN** every message in a batch fails to decode under `on_error: dlq`
- **THEN** `error_output` receives one envelope row per message, nothing reaches the main output, and the source acknowledgement completes only after that write

#### Scenario: All messages fail under drop

- **WHEN** every message in a batch fails to decode under `on_error: drop`
- **THEN** the codec returns the decode error and no empty batch is produced

#### Scenario: Policy applies to codecs that never implemented skip

- **WHEN** the `protobuf` codec and a codec plugin without any isolation logic of its own are configured with `on_error: dlq` and decode a batch with one bad message
- **THEN** both isolate the bad message the same way

#### Scenario: Replay reproduces the same split

- **WHEN** a decoded batch carrying marker rows is persisted by the WAL and replayed after a restart
- **THEN** the replayed delivery splits into the same main rows and the same DLQ rows

#### Scenario: 快路径不增加 codec 调用

- **WHEN** `on_error: dlq` 下整批消息一次解码成功
- **THEN** codec 只被调用一次，返回批次不含内部标记列

### Requirement: Processor failures are isolated per row

Every processor SHALL support the policy at delivery granularity: under `dlq`, when a processor without row support fails, the failed batch (with its sibling outputs) SHALL be located row by row by the kernel's bisection — re-invoking the processor on halves of the batch until every failing part is one row — and the failing rows SHALL be routed to `error_output` as envelope rows while the surviving outputs continue downstream. A single-row batch that fails SHALL be routed as a whole. Under `drop`, failing rows SHALL be discarded with a warning and counted in `dlq_dropped`, and nothing SHALL reach `error_output`.

A processor that implements the row-error protocol SHALL instead mark failed rows itself under `dlq`, `drop` or `error_column`: it returns success with `__arkflow_row_error` set on the failed rows (result columns null, one output row per input row) instead of returning `Err`, and the kernel SHALL split on that column without re-invoking the processor. Under `Fail` the processor SHALL keep returning `Err`, so nothing changes for existing configurations. The serial path and the pooled worker path SHALL produce the same rows.

#### Scenario: Failing rows are split from valid rows

- **WHEN** a five-row batch passes a processor with `on_error: dlq` and one row fails
- **THEN** the main output receives the four successful rows, `error_output` receives one `transform_error` row, and the rows of a half that succeeded are not probed again individually

#### Scenario: Protocol processor marks rows without re-invocation

- **WHEN** a processor implementing the row-error protocol with `on_error: dlq` receives a ten-row batch in which rows 2 and 7 fail
- **THEN** the processor is invoked exactly once, the main output receives the eight successful rows without the marker column, and `error_output` receives two envelope rows whose `__dlq_error_msg` is each row's own reason

#### Scenario: Protocol processor keeps failing the batch under fail

- **WHEN** a protocol processor with `on_error: fail` hits a failing row
- **THEN** the processor returns `Err` and the delivery follows the existing failure path

#### Scenario: Whole batch fails

- **WHEN** every row of a three-row batch fails a processor with `on_error: dlq`
- **THEN** `error_output` receives three envelope rows and nothing reaches the main output

#### Scenario: Dropped rows are not dead-lettered

- **WHEN** one row of a batch fails a processor with `on_error: drop`
- **THEN** the other rows continue, `error_output` receives nothing, and the chain's `dlq_dropped` counter increases by one

#### Scenario: Pooled chain isolates the same rows

- **WHEN** the failing batch of the first scenario runs on a chain with `pipeline.thread_num: 4`
- **THEN** the main output and `error_output` receive the same rows as on a single-worker chain

### Requirement: error_column passes failed rows downstream with an error column

Under `on_error: error_column`, a protocol processor SHALL mark failed rows as usual; the kernel SHALL rename `__arkflow_row_error` to `__error` (`Utf8`, nullable) and pass the whole batch through: failed rows keep their input columns with their computed columns null, successful rows carry the processor's output with `__error` null. Nothing SHALL be routed to `error_output` and the breaker SHALL NOT count these rows. `error_column` on a processor type that does not implement the row-error protocol SHALL be rejected with an error naming the processor type.

#### Scenario: Error column pass-through

- **WHEN** a protocol processor with `on_error: error_column` receives a ten-row batch in which 2 rows fail
- **THEN** downstream receives 10 rows where `__error` is non-null for exactly those 2 rows, and `error_output` receives nothing

#### Scenario: error_column on a processor without the protocol is rejected

- **WHEN** a processor type that has not adopted the row-error protocol is configured with `on_error: error_column`
- **THEN** validation fails with an error naming the processor type

### Requirement: Dual-barrier settlement

When one delivery is split into a main part and a dead-letter part, the source acknowledgement SHALL be split so that the source cursor and the WAL position advance only after both parts are confirmed by their sinks. If the delivery has no dead-letter part, the acknowledgement SHALL NOT be split. A dead-letter part that is not written SHALL leave the source acknowledgement unconfirmed.

#### Scenario: Both branches confirm

- **WHEN** a delivery is split and the main sink and the DLQ sink both confirm their write
- **THEN** the source acknowledgement is committed exactly once, after the later of the two confirmations

#### Scenario: DLQ branch completes first

- **WHEN** the DLQ part is written while the main part is still in flight
- **THEN** the source acknowledgement is not settled until the main sink writes

#### Scenario: DLQ write is not confirmed

- **WHEN** a delivery is split and the DLQ sink does not confirm its write
- **THEN** the source acknowledgement is not committed, regardless of the main sink's result

#### Scenario: Main part is held by a window

- **WHEN** the main part is held by an event-time gate or window while the DLQ part completes
- **THEN** the source acknowledgement stays unsettled, the held branch keeps the existing held-acknowledgement semantics, and barrier draining does not block on it

#### Scenario: One branch aborts

- **WHEN** the main branch fails after the DLQ branch completed
- **THEN** the parent acknowledgement never completes and the delivery is replayed on restart

#### Scenario: No failed rows

- **WHEN** a delivery passes a processor with `on_error: dlq` and no row fails
- **THEN** its acknowledgement is not split and settles exactly as it would without the policy

### Requirement: Unavailable dead-letter sink applies backpressure and retries before failing

A dead-letter delivery SHALL be sent over the bounded error edge, so a slow `error_output` SHALL backpressure the chain that produced it. When the `error_output` write fails with `Disconnection`, `Timeout`, `Connection`, `Io`, `RateLimit` or the kernel's sink-write timeout, the error-sink chain SHALL retry with capped backoff for up to 30 attempts before it fails. When it fails with any other variant, the error-sink chain SHALL fail at once. A dead-letter delivery that was not written SHALL never be acknowledged.

#### Scenario: Transient failure then success

- **WHEN** the `error_output` write returns `Error::Disconnection` once and succeeds on the next attempt
- **THEN** the source acknowledgement completes after the successful write and the job keeps running

#### Scenario: Persistent failure fails the job without acknowledging

- **WHEN** the `error_output` write keeps returning a transient error past the retry budget
- **THEN** the error-sink chain fails, the job fails, and the source acknowledgement of the dead-lettered rows was never committed

#### Scenario: Deterministic failure fails at once

- **WHEN** the `error_output` write returns `Error::Process`
- **THEN** the error-sink chain fails without retrying

#### Scenario: Slow sink stalls the producer

- **WHEN** `error_output` stops reading its input while a stream keeps producing dead-letter rows
- **THEN** the producing chain stops reading new deliveries once the error edge is full and resumes when `error_output` catches up

### Requirement: Output failures are classified

Under `output.on_error: dlq` or `drop`, a sink write error SHALL be classified by its `Error` variant after the connector's own retry policy has been exhausted. `Disconnection`, `Connection`, `InputChannelClosed`, `Config`, `Authentication`, `EOF` and the kernel's sink-write timeout SHALL never be routed or discarded and SHALL fail the operator as before — the remedy is restart and replay, not diversion. `Process`, `Serialization`, `Read`, `Unknown`, `Io`, `RateLimit` and a component-surfaced `Timeout` SHALL be dead-lettered (or, under `drop`, discarded) at once, with `__dlq_error_kind = sink_error`, or `timeout` when the stage surfaced `Error::Timeout`. The whole delivery SHALL be routed, so rows the sink already wrote before failing can appear in both destinations. Without an explicit policy every sink write error SHALL stay fatal.

#### Scenario: Deterministic failure is dead-lettered

- **WHEN** an output with `on_error: dlq` returns `Error::Process` after its configured retries
- **THEN** that delivery's rows reach `error_output` with `__dlq_error_kind = sink_error`, the source acknowledgement completes after the DLQ write, and the job keeps running

#### Scenario: Lost connection stays fatal

- **WHEN** an output with `on_error: dlq` returns `Error::Disconnection`
- **THEN** nothing reaches `error_output`, the acknowledgement stays unsettled, and the job fails through the existing path

#### Scenario: Connect failure stays fatal

- **WHEN** an output with `on_error: dlq` returns `Error::Connection` on every attempt
- **THEN** nothing reaches `error_output`, the acknowledgement is aborted, and the operator fails

#### Scenario: Kernel sink-write timeout stays fatal

- **WHEN** an output with `on_error: dlq` exceeds the kernel's sink-write timeout
- **THEN** the behavior is identical to an output without `on_error`: the job fails and nothing is routed

#### Scenario: Rate limit outlasting the connector retries is dead-lettered

- **WHEN** an output with `on_error: dlq` keeps returning `Error::RateLimit` after its configured retries
- **THEN** the delivery is dead-lettered with `__dlq_error_kind = sink_error`

#### Scenario: Authentication error is never dead-lettered

- **WHEN** an output with `on_error: dlq` returns `Error::Authentication`
- **THEN** nothing reaches `error_output`, the delivery's acknowledgement is aborted, and the operator fails

#### Scenario: Deterministic failure under drop

- **WHEN** an output with `on_error: drop` returns `Error::Process` after its configured retries
- **THEN** the acknowledgement settles, the pipeline continues, `error_output` receives nothing, and the chain's `dlq_dropped` counter increases by the delivery's row count

#### Scenario: Omitted policy stays fatal

- **WHEN** an output without `on_error` fails to write in a stream that has `error_output`
- **THEN** the operator fails and nothing is routed to `error_output`

### Requirement: Consecutive-error circuit breaker

`dlq.max_consecutive_errors` SHALL be unset by default, which disables the breaker. When it is set, the kernel SHALL keep one consecutive count per operator, folded in row order over each delivery's record outcomes: any successful record resets the count to zero, and each disposed record adds one. A record is disposed when it is dead-lettered, dropped, or — in structured mode — routed by the legacy policy; records passed through `error_column` are not disposed. When a fold would reach the threshold, the kernel SHALL NOT route or drop anything from that delivery: it SHALL abort the delivery's acknowledgements and fail the operator with an error that names the operator and the threshold, SHALL log at error level with the job, operator, streak and threshold, and SHALL increment the chain's `circuit_breaker_trips` counter. The count SHALL be kept in memory and reset when the Job restarts.

#### Scenario: Streak reaches the threshold

- **WHEN** the threshold is 100, 90 records have been disposed without an intervening success, and the next delivery would dispose 10 more
- **THEN** that delivery is not routed or dropped, the operator fails with the breaker error, and `circuit_breaker_trips` increases by one

#### Scenario: A success resets the streak

- **WHEN** the threshold is 100 and a delivery with 99 disposed records is followed by a fully successful delivery and then by one with 99 more
- **THEN** both disposing deliveries are routed and the breaker does not trip

#### Scenario: Interleaved failures do not trip

- **WHEN** the threshold is 4 and a single eight-row delivery alternates failed and successful rows
- **THEN** the breaker does not trip and the failed rows are routed as usual

#### Scenario: One fully failing batch trips at once

- **WHEN** the threshold is 100 and a single 250-row batch fails every row
- **THEN** nothing from that batch reaches `error_output` and the operator fails

#### Scenario: drop is guarded as well

- **WHEN** an operator with `on_error: drop` reaches the threshold
- **THEN** that delivery is not dropped, the operator fails with the breaker error, and `circuit_breaker_trips` increases by one

#### Scenario: Disabled by default

- **WHEN** `dlq.max_consecutive_errors` is not set and every delivery is dead-lettered
- **THEN** every delivery is routed and the breaker never trips

### Requirement: Dead-letter metrics

Each chain SHALL count `dlq_routed` (records sent to `error_output` under the policy), `dlq_dropped` (records discarded by `drop`) and `circuit_breaker_trips`. The counters SHALL appear in the chain metrics snapshot and the metrics endpoint SHALL export them as `arkflow_job_chain_dlq_routed_total`, `arkflow_job_chain_dlq_dropped_total` and `arkflow_job_chain_circuit_breaker_trips_total`, labeled only by Job and chain.

#### Scenario: Routed records are counted

- **WHEN** a delivery routes three records to `error_output`
- **THEN** the producing chain's `dlq_routed` counter increases by three

#### Scenario: Counters reach the metrics endpoint

- **WHEN** a kernel Job has dead-lettered records and a scraper requests the metrics endpoint
- **THEN** the exposition contains the three DLQ counter series labeled with the Job and chain identifiers and no other label

### Requirement: DLQ 信封 exotic 类型回退

DLQ 信封构建（`row_to_json`）对 arrow-json 写入器不支持的 Arrow 列类型（Duration/Interval 等）SHALL 降级为该列的 Arrow display 格式字符串（兑现既有源码注释声称的回退，修体检 P1-3）——**行级错误隔离 SHALL NOT 被同批 exotic 列类型击穿为 job 级失败**：包含 exotic 列的批 SHALL 正常进 DLQ 信封（该列值为字符串形式），SHALL NOT 传播为链失败。SHALL 补 Duration 与 Interval 列复现单测（既有九个 DLQ 单测全部保留为回归门槛）。DLQ sink 重试预算（尝试次数与退避封顶）SHALL 可配置（缺省维持现值），重试计数 SHALL 暴露至 metrics（修体检 P2-7）。

#### Scenario: Duration 列批正常进 DLQ

- **WHEN** 失败行所在批含 Duration 列，触发 DLQ 路由
- **THEN** DLQ 信封正常构建（Duration 列为 display 字符串）、七列信封其余字段不变、作业继续运行（SHALL NOT 链失败）

#### Scenario: 重试预算可配

- **WHEN** 配置 DLQ sink 重试预算为 5 次
- **THEN** 连续失败按预算 5 次后进入熔断/丢弃语义，重试计数可见于 metrics

