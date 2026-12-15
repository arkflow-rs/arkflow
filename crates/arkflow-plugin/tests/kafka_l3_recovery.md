# Kafka L3: crash the engine before the broker commits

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
```

Each command starts with a new broker and validates the generated YAML via
`arkflow --validate`. Allow ~1–2 minutes for the crash case: a replacement
consumer may need to wait for the previous group member to expire. The
runner terminates its child processes and removes its temporary cluster.
Keep stdout/stderr for partition, offset, and transaction evidence.

## What is measured

The source and sink run **in the same ArkFlow process**. One Kafka input
subscribes to one topic with `transactional_offsets: true`, a stable group
and one-row input batches. The Kafka sink uses `exactly_once: true`, a
stable unique transactional ID and matching `offset_commit_group`. JSON
codecs preserve the metadata; no processor, fan-out, WAL, checkpoint, or
second source participates. One partition per topic keeps order deterministic.
The source producer checks that each JSON ID matches its actual Kafka offset.
The sink offsets are independent and have gaps from transaction control
records. The observed group offset is the **next input offset**, not a count
of output rows. The observer never subscribes to the input group.

1. Publish ordinary IDs 0 and 1. Wait for both to be committed. The current
   input ACK advances only after the sink transaction completes, so that
   transaction commits the previous contiguous frontier, next offset **1**.
2. Publish ID 2. Only the engine listener is gated. After forwarding
   [TxnOffsetCommit](https://github.com/apache/kafka/blob/4.2.2/clients/src/main/resources/common/message/TxnOffsetCommitRequest.json),
   hold the matching [EndTxn(commit)](https://github.com/apache/kafka/blob/4.2.2/clients/src/main/resources/common/message/EndTxnRequest.json)
   **before** it reaches Kafka. Two independent observers use the direct
   listener to read the entire output partition through EOF. Check the
   uncommitted write is present and invisible to a committed reader, then
   SIGKILL only the ArkFlow child. Never forward the held request.
3. Restart the same YAML, wait until ID 2 is committed, then publish ID 3.
   Compare the exact ordered lists, including duplicates, and the group
   offset. The no-crash control performs the same input without the gate or
   restart.

| Run / boundary | read_committed IDs | read_uncommitted IDs | Group next |
| --- | --- | --- | --- |
| Warm-up | 0, 1 | 0, 1 | 1 |
| Held and killed | 0, 1 | 0, 1, 2 | 1 |
| Recovery | 0, 1, 1, 2, 3 | 0, 1, 2, 1, 2, 3 | 3 |
| Control | 0, 1, 2, 3 | 0, 1, 2, 3 | 3 |

The normal probe **characterizes at-least-once behavior**. ID 2's aborted
transaction is invisible, but the previous committed ID 1 replays. Passing
does not establish end-to-end exactly-once. To require that stronger result
for this fixture, run the following separately; it is expected to **exit
nonzero** with today's lagging frontier:

```sh
probe --require-exactly-once
```

The strict target is next offset 2 before the crash and 4 after recovery,
committed IDs `[0,1,2,3]` and physical IDs `[0,1,2,2,3]`. The aborted ID 2
must be physically present but invisible. Do not relax the existing offset
clamp for filtered, reordered, fan-out, or parallel graphs to get this result.
This test makes no claims about those graphs, multiple hosts, independent
transactional IDs, or non-Kafka sinks.
