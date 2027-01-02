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

This page documents **how to measure**, the suite's honesty rules, and the
measured baseline. The baseline archive has landed: it was measured on one
specific machine (Apple M1 Pro laptop, full environment below), per the
[benchmark disclosure protocol] (`docs/research/benchmark-protocol.md`),
and archived with complete provenance in
`docs/research/benchmark-2027-01-02.md` — every number below carries that
environment, and the numbers below are **not comparable** to numbers from
any other machine (CI runners, Linux servers, other laptops). No estimated,
projected, or borrowed numbers appear here — a number without its
environment is noise, and marketing-grade throughput claims are exactly
what this page refuses to be.

The numbers that matter most are still the ones you measure yourself, on
your hardware, with the command below.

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

## Measured baseline (v0.7.0, 2027-01-02, macOS)

Measured per the [benchmark disclosure protocol]: three independent
processes per scale (`--warmup 1 --runs 1` each), median per scenario, full
matrix archived — nothing selected out. Environment:

```
Machine/CPU:      MacBookPro18,3 / Apple M1 Pro (8P+2E cores)
Memory/OS:        32 GB / macOS 27.3.1
Rust:             rustc 1.100.0 (0ef1bc386 2026-11-09)
Build profile:    release (workspace default: lto = true, codegen-units = 1)
ArkFlow commit:   712a2bb4a2e8fd1a3ff1b507ef32c2eb75c42ead (tag v0.7.0)
Date:             2027-01-02
Command:          target/release/examples/benchmark --json --count 1000 --warmup 1 --runs 1
                  (repeat with --count 100000 and --count 1000000; run each scale three times)
```

Median throughput (± spread = (max−min)/median over 3 rounds):

| Scenario | unit | 1,000 | 100,000 | 1,000,000 |
| --- | --- | --- | --- | --- |
| `linear-sql` | rows/s | 841,928 ±4% | 4,811,557 ±2% | 5,241,109 ±2% |
| `groupby-sql` | rows/s | 974,105 ±28% | 2,235,758 ±4% | 2,261,796 ±3% |
| `filter-project-sql` | rows/s | 1,067,994 ±10% | 4,867,048 ±4% | 5,176,544 ±1% |
| `window-journal-n1` | rows/s | 15,823 ±50% | 154,510 ±5% | 21,117 ±0% |
| `window-journal-n100` | rows/s | 860 ±11% | 27,213 ±6% | 6,278 ±1% |
| `window-journal-n1k` | rows/s | 89 ±3% | 3,208 ±2% | 850 ±0% |
| `codec-json` | batches/s | 7,063 ±1% | 7,071 ±2% | 7,076 ±7% |
| `json-decode` | batches/s | 9,721 ±1% | 9,601 ±3% | 9,710 ±1% |
| `json-decode-w200` | batches/s | 72 ±4% | 97 ±5% | 101 ±2% |
| `sql-hot-cache` | batches/s | 4,701 ±9% | 11,603 ±5% | 11,772 ±4% |
| `state-backend` | ops/s | 354 ±5% | 381 ±4% | 382 ±0% |
| `avro-decode-w5` | rows/s | 2,619,743 ±4% | 2,671,623 ±4% | 2,663,760 ±2% |
| `avro-decode-w25` | rows/s | 742,131 ±1% | 739,761 ±3% | 731,597 ±1% |
| `avro-decode-w100` | rows/s | 202,004 ±2% | 196,340 ±4% | 202,024 ±1% |

Reading notes (full detail in the archive report):

- At 1,000 rows the three SQL streams report `wall_ms` of 0–1 ms. They
  are short enough for scheduling noise to matter. Only the displayed wall
  time is truncated to milliseconds: `per_second` uses the full elapsed
  duration. The journaled windows take longer; `window-journal-n1` took
  49–80 ms across the three rounds.
- From 100,000 to 1,000,000 requested rows, `codec-json`, `json-decode`
  and `sql-hot-cache` increase from 1,000 to 2,000 batches (their cap).
  `state-backend` increases from 2,000 to 4,000 keys: one put and one
  get per key, or 4,000 vs. 8,000 timed operations. Only
  `json-decode-w200` among these scenarios runs the same 30 batches at
  both scales. Similar rates do not imply identical amounts of work.
- `window-journal-n1k` at 1M rows took ~19.5 minutes per round (the EOF
  fire commits one journal transaction per live key — a documented
  O(keys) path); it dominates the suite's wall time at that scale.
- The suite has no pipeline-depth (1/3/5 hop) scenarios and reports no
  latency percentiles or memory peaks — those protocol axes are recorded
  as gaps in the archive report, not invented here.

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

[benchmark disclosure protocol]: https://github.com/arkflow-rs/arkflow/blob/main/docs/research/benchmark-protocol.md
