# Kafka L3: crash the engine on both sides of broker commit

This black-box test complements `kafka_eos.rs` (connector-level Docker tests)
and `kafka_l3_placement.rs` (placement/parallelism validation). It starts a
disposable, single-node Apache Kafka KRaft broker and the actual ArkFlow CLI.
It does **not** connect to a configured cluster or require Docker, credentials,
fixed ports, or a running ArkFlow service. All listeners are IPv4 loopback.
It is an explicit test, not part of `cargo test`; missing prerequisites and
timeouts are failures, not skips.

## Run from the repository root

Use Linux, Python 3.12, a JDK (tested with 21), the verified
[Apache Kafka 4.2.2 binary distribution](https://archive.apache.org/dist/kafka/4.2.2/)
(`kafka_2.13-4.2.2.tgz`), and a Kafka-enabled ArkFlow executable. To test the
checkout, build its executable rather than relying on a mutable image tag.

```sh
cargo build --locked -p arkflow --no-default-features --features engine-minimal,connectors-kafka
python3 -m venv /tmp/arkflow-kafka-venv
. /tmp/arkflow-kafka-venv/bin/activate
python -m pip install 'confluent-kafka==2.11.1'
export KAFKA_HOME=/path/to/kafka_2.13-4.2.2
export ARKFLOW_BIN="$PWD/target/debug/arkflow"
probe() {
  python -u crates/arkflow-plugin/tests/kafka_l3_recovery.py \
    --kafka-home "$KAFKA_HOME" --arkflow "$ARKFLOW_BIN" "$@"
}
probe --control
probe
probe --after-commit
probe --batch
probe --batch --after-commit
probe --processor-control
probe --tombstone-control
probe --shared-writer-control
```

Each command starts with a new broker and validates the generated YAML via
`arkflow --validate`. Allow ~1–2 minutes for the crash case: a replacement
consumer may need to wait for the previous group member to expire. The
runner terminates its child processes and removes its temporary cluster.
Keep stdout/stderr for partition, offset, and transaction evidence.

## What is measured

The source and sink run **in the same ArkFlow process**. One Kafka input
subscribes to one topic with `transactional_offsets: true`, a stable group
and (by default) one-row input batches. The Kafka sink uses `exactly_once: true`, a
stable unique transactional ID and matching `offset_commit_group`. JSON
codecs preserve the metadata; no processor, fan-out, WAL, checkpoint, or
second source participates. One partition per topic keeps order deterministic.
The source producer checks that each JSON ID matches its actual Kafka offset.
The sink offsets are independent and have gaps from transaction control
records. The observed group offset is the **next input offset**, not a count
of output rows. The observer never subscribes to the input group.

1. Publish IDs 0 and 1 one at a time. Require each committed output
   **and** the matching next source offset before publishing another record.
2. Publish ID 2. Only the engine listener is gated. After forwarding
   [TxnOffsetCommit](https://github.com/apache/kafka/blob/4.2.2/clients/src/main/resources/common/message/TxnOffsetCommitRequest.json),
   intercept the matching [EndTxn(commit)](https://github.com/apache/kafka/blob/4.2.2/clients/src/main/resources/common/message/EndTxnRequest.json).
   In the default run withhold the request from Kafka. With
   `--after-commit`, forward it to Kafka but withhold the response from
   ArkFlow. **Before** killing the engine, verify the boundary using the
   direct listener: the pending output must be physical but invisible in
   the first case; in the second, both the committed output and updated
   group offset must be visible. No sleep is used to guess the commit point.
3. SIGKILL only the ArkFlow process, check the same observations again,
   then restart the same YAML with the same group and transactional ID.
   Wait for committed ID 2 and next offset 3, publish ID 3, then compare
   the **entire** ordered output up to EOF (including duplicates) and the
   actual next source offset. The no-crash control sends the same IDs.

| Boundary | read_committed IDs | read_uncommitted IDs | Group next |
| --- | --- | --- | --- |
| First | 0 | 0 | 1 |
| Warm-up | 0, 1 | 0, 1 | 2 |
| Before commit, held and killed | 0, 1 | 0, 1, 2 | 2 |
| Before commit, recovered | 0, 1, 2, 3 | 0, 1, 2, 2, 3 | 4 |
| After commit, held and killed | 0, 1, 2 | 0, 1, 2 | 3 |
| After commit, recovered | 0, 1, 2, 3 | 0, 1, 2, 3 | 4 |
| Control | 0, 1, 2, 3 | 0, 1, 2, 3 | 4 |

The no-fault and both crash modes require these exact results. The former
`--require-exactly-once` flag is still accepted. On the old implementation
the pre-commit run exposed ID 1 twice and finished at next offset 3. On the
direct path the current delivery joins the producer transaction **before**
ArkFlow acknowledges it locally. A crash cannot publish the output while
leaving the group one delivery behind. A physical second copy of ID 2 is
expected only when the first copy was aborted and invisible to
`read_committed`.

### Additional controls

* `--batch` publishes IDs 2 and 3 together, using two-row reads. Both must
  be present in the physical output at the **first** gated commit. The
  pre-commit reader must still see only `[0,1]` with next offset 2; the
  post-commit reader must already see `[0,1,2,3]` with next offset 4.
  After restart, send ID 4 and require `[0,1,2,3,4]` once, next offset 5.
  Only the pre-commit run can have physical duplicates: IDs 2 and 3.
* `--processor-control` is a negative control, **not** an exactly-once
  test. A SQL filter passes both fixture records. The graph is no longer
  direct, so the group offset must still lag at 1 after outputs 0 and 1.
  Offsets are never auto-stored or auto-committed by the Kafka consumer
  with `transactional_offsets`; this applies to both the existing
  conservative path and the direct one. Ordinary Kafka inputs keep
  their original post-ACK store and periodic commit.
* `--tombstone-control` produces data, a keyed null value, and data at
  offsets 0, 1, 2. The two output IDs must commit together at adjacent
  log offsets 0, 1. The deletion marker is settled separately, so this
  batch commits only the preceding frontier (next 0). This is a
  compatibility check, **not** an exactly-once guarantee for the mixed
  batch: its data can replay if the job stops here. The keyed null creates
  no output row and does not independently commit a group offset.
  ID 3 then proves that uninterrupted direct delivery resumes (next 4).
  A clean direct batch waits before beginning its transaction for any
  earlier detached marker ACK on the same assignment and partition. A
  failed settlement, shutdown or rebalance while waiting stops the write;
  it does not switch to a lagging offset commit. Later markers cannot
  hold up this batch. The deterministic unit tests force this ordering;
  the broker control alone does not force the ACK race.
* `--shared-writer-control` keeps a second transactional writer alive
  with the same offset group and a distinct transactional ID. Its input
  topic stays empty. Only one writer sees orders, and after IDs 0, 1 the
  group's next offset must be 1, **not** 2. This checks compatibility,
  not exactly-once. Losing exclusivity after a direct write has started
  still aborts the transaction instead of switching paths mid-flight.

## Limits

This verifies a single local reader and writer, one partition, one JSON
row per input record, one Kafka cluster and an exclusive stable group/producer
identity. Use `read_committed` downstream. This is **not** evidence for
filtering, processors, fan-out, reordered/parallel graphs, skipped input,
cross-node execution, unrelated consumer-group members or a non-Kafka
sink. Other graphs retain the pre-existing acknowledged-frontier clamp:
the most recent committed output can replay there. Broker retention,
manual offset resets, and changing the transactional ID are outside this
test.
