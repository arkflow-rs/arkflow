---
sidebar_position: 2
description: Bounded channels, window buffering, ordered delivery, and how to diagnose backpressure.
---

# Backpressure & ordered delivery

ArkFlow never reads a source faster than the pipeline can absorb. The mechanism
is a **bounded channel** between the input and the processors, plus buffer
components that hold batches on purpose (windows). Backpressure is the visible
effect: a replayable source simply pauses its fetch, and memory stays bounded.

<ConceptScope concept="backpressure" />

## Backpressure

A stream's input worker reads as fast as the source allows, while processors
and outputs work at their own speed. Without a bound, a slow processor would
let unbounded batches pile up in memory and eventually exhaust it.

ArkFlow bounds this with a **backpressure threshold** on the channel between
the input and the processor workers. When the number of in-flight (pending)
batches in that channel exceeds **1024**, the input worker **blocks** until
the processors drain enough to drop back below the bound. In a compiled Stream
the memory buffer is a pass-through — the bounded channel itself provides the
buffering.

This design has three consequences:

- Memory use stays bounded under sustained overload instead of growing until
  the process is killed.
- Replayable sources pause their fetch; the broker retains the data, so
  backpressure costs latency, not data.
- Unbounded fan-in or an oversized window can turn backpressure into a stall:
  the channel is full because a downstream stage cannot emit, not because the
  source is fast.

## Window buffers and backpressure

| Buffer | Behavior | Backpressure interaction |
| --- | --- | --- |
| [`memory`](../components/1-buffers/memory.md) | Pass-through in compiled streams; the bounded channel does the work. | None beyond the channel. |
| [`tumbling_window`](../components/1-buffers/tumbling_window.md) | Holds batches until a fixed processing-time window closes, then emits one aggregated batch. | A large window holds output back for its whole duration; size it against input rate. |
| [`session_window`](../components/1-buffers/session_window.md) | Holds batches per key until a processing-time inactivity gap closes the session. | A never-quiet key can hold data indefinitely; the inactivity gap is the release bound. |
| [`sliding_window`](../components/1-buffers/sliding_window.md) | Legacy row-count window; rejected by the unified stream compiler with a migration hint. | Migrate to a Job window operator. |

Window buffers change the latency profile: input keeps flowing until the
window's own state or the 1024-batch channel fills. If a window emits a large
batch to a slow sink, the channel drains slowly and the input stalls — the
classic "window size versus sink throughput" mismatch. Size the window so it
does not stall the input.

## Recognizing backpressure

Symptoms:

- Source lag grows while CPU is low; the process is idle because it is blocked,
  not because it has no work.
- Throughput plateaus at a round number and latency rises linearly with input
  rate.
- A window's flush produces a burst, then the source pauses until the sink
  catches up.

Diagnosis:

1. Check whether the bottleneck is the sink: compare sink latency and error
   rate with source lag.
2. Look for a window whose size or session gap is larger than the sink's
   sustainable batch time.
3. Check `thread_num`: a single processor thread can be the bottleneck even
   when the source is fast.
4. For Jobs, check `max_buffered_keys` eviction warnings and join capacity
   warnings — they indicate state bounds, not channel bounds.

If the source is non-replayable, backpressure is still safe (the source pauses)
but a crash can lose in-flight messages; add a WAL if that matters — see
[Delivery semantics](./delivery-semantics.md).

## Ordered output

Processor workers run in parallel (`thread_num > 1`), so batches can finish
out of order. The output worker nonetheless writes them **in the order the
input produced them**, using sequence numbers:

- each batch received from the input gets a monotonically increasing **sequence
  number**;
- the output worker tracks the next expected sequence and waits for any
  out-of-order batch before writing the ones that finished earlier;
- an atomic counter records the next expected sequence, so writes to the sink
  happen strictly in input order.

This is why a slow batch can hold back later batches even when workers are
idle — another form of head-of-line backpressure. It matters for sinks where
order is observable (Kafka partition keys, a SQL table without its own
ordering, append-only files). Source-side acknowledgment (alignment / ack)
happens only after the output confirms the write, which is what makes the
at-least-once contract hold — see
[Delivery semantics](./delivery-semantics.md).

## Related pages

- [Memory buffer](../components/1-buffers/memory.md)
- [Tumbling window](../components/1-buffers/tumbling_window.md)
- [Session window](../components/1-buffers/session_window.md)
- [Distributed Jobs](./distributed-jobs.md) — remote edges use the same
  bounded semantics.
