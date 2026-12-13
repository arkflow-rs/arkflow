---
sidebar_position: 3
title: Roadmap
description: Where ArkFlow is heading — shipped recently, in progress, and under consideration, with honest sourcing.
---

# Roadmap

This page states where ArkFlow is heading, with the same honesty rules the
rest of the docs obey: **shipped** means it is in a release you can install;
**in progress** means there is a public, checkable signal (an open issue, a
branch); **under consideration** means a direction is being evaluated and no
commitment is made. No dates are promised — a date without a plan behind it
is fiction. What ships, ships through the
[changelog](https://github.com/arkflow-rs/arkflow/blob/main/CHANGELOG.md) and
the [release notes](/docs/releases/0.7.0).

## Shipped recently — 0.7.0

The [0.7.0 release](/docs/releases/0.7.0) closed the production-readiness
wave. Highlights:

- **Fleet operations**: per-node credentials and mTLS, job pause/resume with
  captured recovery artifacts, label-targeted rollouts, configuration
  approvals with audit, rate limiting.
- **Structured DLQ**: operator-level `on_error` policies, the fixed
  dead-letter envelope, row-level isolation, circuit breaker, DLQ metrics.
- **Durability ladder**: object-store WAL retention with crash-safe
  reclamation; Iceberg output with exactly-once delivery from Kafka source
  positions; transactional Kafka (L2/L3).
- **Right-sized builds**: feature-gated connector families, `engine-minimal`
  for edge and custom images.

## In progress

Signals you can check today — each links its issue:

- **WASM-compiled pipelines** — the in-browser sandbox ([Playground](/playground))
  checks pipeline structure and replays local sources, JSON/CDC transforms,
  batch SQL filters, aggregates and self-joins, batching and ephemeral Stream windows.
  Full SQL plans and external services still need native ArkFlow
  ([#88](https://github.com/arkflow-rs/arkflow/issues/88)).
- **Benchmark disclosure** — the reproducible benchmark suite ships with the
  repository and runs in CI ([#87](https://github.com/arkflow-rs/arkflow/issues/87),
  closed by the suite); publishing measured baseline numbers for the docs
  (with full environment annotation per the disclosure protocol) remains
  open work, and until it lands the docs publish **no** estimated numbers.
- **Community connector proposals** — open enhancement issues, such as
  additional sink targets ([#274](https://github.com/arkflow-rs/arkflow/issues/274)),
  are triaged through the normal issue flow.

## Under consideration

Directions being evaluated, stated as directions — not commitments:

- **Central secret store.** Hub-side secret material with node-local
  resolution (today `${secret:}`/`${env:}` resolve at dispatch on each node);
  tracked in [known limitations](/docs/reference/known-limitations).
- **WAL high availability.** A replicated/consensus WAL across nodes; today
  the alternatives are the object-store WAL or a durable replayable source
  in front.
- **Deeper CDC envelopes.** Avro/Protobuf Debezium envelopes beyond the
  current JSON codec.
- **Processor toolbox growth.** More first-class processors where SQL/VRL/
  Python prove too heavy for a common pattern.

Each of these is also an explicit
[known limitation](/docs/reference/known-limitations) with a documented
alternative — that page is the authoritative "what ArkFlow does not do
today" list, and it changes together with this one.

## How to influence this

- Open or upvote an [issue](https://github.com/arkflow-rs/arkflow/issues) —
  use-case-first descriptions beat feature lists.
- Contribute: the [contribution guide](/docs/contribute) covers the
  component pattern, docs gates, and review flow.
- You can also watch releases for what actually landed — the
  [changelog](https://github.com/arkflow-rs/arkflow/blob/main/CHANGELOG.md)
  is the ground truth; this page is the map, not the territory.
