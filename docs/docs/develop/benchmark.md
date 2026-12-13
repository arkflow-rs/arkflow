---
sidebar_position: 25
title: Benchmarks
description: Run ArkFlow's reproducible benchmark suite — scenarios, methodology, and reports.
---

# Benchmarks

ArkFlow ships a self-contained benchmark suite covering the kernel's main
paths. Anyone can reproduce it after cloning the repository — no network,
no external services, no datasets to download.

## What these numbers are (and are not)

This page documents **how to measure**, and the suite's honesty rules. It
does not publish baseline numbers: the measured-baseline archive (per the
[benchmark disclosure protocol] — full environment annotation, scenario
matrix, archived JSON reports) is pending a dedicated low-priority benchmark
effort and will be published with its complete provenance when it lands. No
estimated, projected, or borrowed numbers appear here — a number without its
environment is noise, and marketing-grade throughput claims are exactly what
this page refuses to be.

Until the archive lands, the numbers that matter are the ones you measure
yourself, on your hardware, with the command below.

## Running

```bash
cargo run -p arkflow --release --example benchmark
```

Release mode is required for meaningful numbers (debug builds measure rustc,
not ArkFlow). Useful flags:

| Flag | Default | Description |
| --- | --- | --- |
| `--count` | `200000` | Stream rows per scenario. The codec and state scenarios scale their operation counts independently so the suite stays bounded. |
| `--runs` | `3` | Measured passes; the report shows the best wall clock per scenario. |
| `--warmup` | `1` | Untimed passes discarded to warm caches. |
| `--json` | off | Emit a machine-readable report instead of markdown. |

A full default run finishes in a few minutes on a laptop (the durable
state-backend scenario dominates the wall time) and prints a markdown
table: one row per scenario with workload, operations, wall time, and
throughput.

## Scenarios

| Scenario | Path exercised | Measured unit |
| --- | --- | --- |
| `linear-sql` | generate → JSON decode → SQL whole-batch aggregation → drop | rows/s |
| `groupby-sql` | generate → JSON decode → SQL keyed aggregation (stateful GROUP BY) → drop | rows/s |
| `filter-project-sql` | generate → JSON decode → SQL filter + projection → drop | rows/s |
| `codec-json` | Arrow batch → NDJSON → Arrow batch round trips (1000-row batches) | batches/s |
| `json-decode` | NDJSON → Arrow batch decode only (1000-row identical buffers; the exact-content schema cache serves every iteration after the first, so this measures the cache-hit decode path) | batches/s |
| `state-backend` | redb state backend durable put + get (per-write commit) | ops/s |
| `avro-decode-w5` / `avro-decode-w25` / `avro-decode-w100` | schema-registry Avro decode (Confluent wire format, 1000-message batches, 5/25/100-field schemas) | rows/s |
| `window-journal-n1` / `window-journal-n100` / `window-journal-n1k` | tumbling window compiled to the journaled window operator (ephemeral redb state), 1/100/1k distinct live keys; the window never fires during the run, so every batch pays keyed assignment + journal persist, and the EOF fire commits one journal transaction per key | rows/s |
| `sql-hot-cache` | SQL processor steady state with the analyzed/optimized/physical plan caches fully warm (two untimed warm-up batches, then same-schema 1000-row batches) | batches/s |
| `json-decode-w200` | NDJSON → Arrow batch decode only, 200-field wide records (1000-row buffers) | batches/s |

Stream scenarios run through the same public entry points the engine itself
uses (`compile_stream` + `run_job`), so the numbers describe the production
execution path, not a special harness. The Avro scenarios likewise decode
through the real `schema_registry` codec with an in-memory schema resolver —
messages are pre-encoded during (untimed) setup and measured iterations hit
the per-id schema cache, the steady-state production path.

## Methodology

- The suite performs one warmup pass and measures `--runs` passes, reporting
  the best wall clock per scenario (best-of is the standard choice for
  throughput on noisy machines).
- The benchmark never asserts performance values — a benchmark that fails on
  slow hardware is useless. Regression tracking is yours: run the same
  command on two commits of the same machine and diff the reports.
- `--json` emits the same scenarios and throughput values as the markdown
  report, so CI systems or dashboards can ingest runs.
- The state-backend scenario measures durable writes (every put commits);
  its operation count is deliberately smaller than the stream row count.

## CI

The suite also runs automatically in CI (`.github/workflows/benchmark.yml`):
on every merge to `main`, on manual dispatch, and for pull requests carrying
the `benchmark` label. Results land in the workflow run's job summary as a
markdown table, and the JSON report is uploaded as an artifact named after
the commit SHA (retained for 90 days) for cross-run comparison. GitHub-hosted
runner hardware varies between runs, so treat cross-run comparisons as
directional — the workflow deliberately makes no pass/fail judgement on
throughput numbers.

## Three benchmarking mistakes (and their fixes)

**1. Debug-build numbers shocked nobody who read the flags — but they got
quoted anyway.**
Release mode is required; a debug build measures rustc, not ArkFlow. Any
quoted run must state the build profile alongside the commit.

**2. "Best-of-3 is cherry-picking."**
Best wall clock over fixed passes is the standard choice for throughput on
noisy machines — it is the *same* rule every scenario applies, so scenarios
stay comparable. What would be cherry-picking is reporting the best scenario
and hiding the rest; the suite always reports all of them.

**3. Comparing your laptop's run against CI's summary.**
GitHub-hosted runner hardware varies between runs and differs from yours —
cross-run comparisons are directional at best. The comparable pair is two
commits on **the same machine**; the protocol forbids cross-environment
number comparisons outright (each environment's method may be cited, not
merged).

## Related

- `crates/arkflow/examples/benchmark.rs` — the CLI wrapper.
- `crates/arkflow-plugin/src/benchmark.rs` — the scenario library.
- `crates/arkflow-plugin/tests/kernel_perf_baseline.rs` — a small throughput
  guard kept as an integration test.
