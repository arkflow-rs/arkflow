---
sidebar_position: 8
description: Version support matrix, introduced/deprecated surfaces, and upgrade paths 0.2 → 0.8.
---

# Compatibility and upgrade matrix

The unversioned documentation describes the current development line. Versioned
documentation is a release snapshot and may not contain components introduced
later. This page is the matrix behind that policy: what each supported version
contains, which surfaces were introduced or deprecated, and the supported
upgrade paths.

## Version support matrix

| Version | Status | Highlights | Upgrade path |
| --- | --- | --- | --- |
| **0.8.x** | Released (current stable) | `arkflow-agent` MCP packages & Agentic Ops, relocatable bundled CPython/PyArrow runtime, Linux DWARF strip, end-of-input watermark advancement, optional `memory` input config | from 0.7.x — see the [0.8.0 release notes](/docs/releases/0.8.0) |
| **0.7.x** | Released | Fleet hardening (per-node credentials, mTLS, labels, approvals, rate limits, HA), feature-gated builds, durable DLQ, Iceberg output, pause/resume, split placement, Python SDK, OpenAPI-generated API reference | from 0.6.x — see the [0.7.0 release notes](/docs/releases/0.7.0) |
| **0.6.x** | Released | Unified execution kernel (streams compile to JobSpec), Job DAG, event-time windows, embedded KV state, checkpoints/savepoints, WAL with local + S3 backends, exactly-once Kafka (L3), control plane (Hub/Agent/console) | from 0.5.x — see [route migration map](/docs/migration/routes) for docs routes |
| **0.5.x** | Released | WAL durability, delivery-semantics hardening, backpressure model | from 0.3.x |
| **0.3.x** | Released (older) | Component catalog expansion, metadata columns | from 0.2.x |
| **0.2.x** | Released (older) | First stable YAML config surface | — |

Snapshots older than 0.7.x are English-first; the current tree, 0.8.x, and 0.7.x
ship with zh-Hans.

## Introduced and deprecated surfaces

The authoritative change list is the repository
[CHANGELOG](https://github.com/arkflow-rs/arkflow/blob/main/CHANGELOG.md); this
table maps the surfaces most likely to affect an upgrade.

| Surface | Introduced | Deprecated / changed | Notes |
| --- | --- | --- | --- |
| `health_check.hub_url` (single) | 0.6.x | renamed to `hub_urls` (list) — old key fails validation with a migration hint | Agent multi-Hub failover |
| Legacy `join` / `sliding_window` buffers | pre-0.6 | rejected at stream compile time with a migration hint | use the Job DAG join operator |
| Legacy executors (`SingleComputeJobRunner`, linear stream executor) | — | removed in 0.6.x (unified kernel) | no config surface |
| Connector cargo features | 0.7.0 | — | default feature set is unchanged from 0.6 |
| `arkflow-server` CLI usage errors | 0.7.0 | unknown flags / bad config now exit `2` instead of silently starting | breaking; see release notes |
| Audit access control | 0.7.0 | `GET /audit` now enforces `ReadAudit` + `audit` scope | operator role gets `403` |
| Vector output batch semantics | 0.7.0 | documented row-level upsert/idempotency contract | see [qdrant atomicity](/docs/components/outputs/qdrant#batch-atomicity-and-idempotency) |
| Python SDK | 0.7.0 | experimental — may break in any release | pin the version |
| `arkflow-agent` MCP server & packages | 0.8.0 | standalone 4-platform archives, `install.sh`, Homebrew tap, `list_approvals`, `--version` | version matches ArkFlow release; see [Agentic Ops](/docs/operate/control-plane/agentic-ops) |
| Native release archives | 0.8.0 | bundled relocatable CPython 3.13 + PyArrow runtime; Linux DWARF debug info stripped | keep `python/` alongside `arkflow` / `arkflow-server` |
| End-of-input watermarks | 0.8.0 | eligible watermarks advance on EOF so open windows close and flush | fixes stalled windows on bounded inputs |
| `memory` input configuration | 0.8.0 | omitted configuration block is now accepted | backward compatible |

## Upgrade paths

### 0.7.x → 0.8.x

No breaking configuration or API changes from 0.7.x. Back up state directories
and the Hub store, validate configs with `arkflow --config <file> --validate`
and `arkflow-server check-config`, and follow the
[0.8.0 release notes](/docs/releases/0.8.0). For native archives, keep the
bundled `python/` directory next to `arkflow` and `arkflow-server`. Match
`arkflow-agent` `0.8.0` to Hub `0.8.0`, and update container images to `v0.8.0`
and Helm chart to `0.3.0`.

### 0.6.x → 0.7.x

Schedule a maintenance window using the [0.7.0 release notes](/docs/releases/0.7.0).
Stop distributed jobs, stop and isolate every 0.6 Agent, fence old Hub writers
and keep a native database backup restorable by 0.6. Start the 0.7 Hub, then
only 0.7 Agents. Verify all expected nodes and a test job's output before resuming.

### 0.5.x → 0.6.x

0.6 rebuilt the engine on the unified kernel. Streams keep their YAML shape;
jobs declared in YAML now compile through the JobSpec pipeline. Check for:

- legacy `join`/`sliding_window` buffers (compile-time rejection with hints) —
  move to Job DAG operators;
- `health_check.hub_url` → `hub_urls`;
- docs routes moved (see the [route migration map](/docs/migration/routes)).

### 0.3.x / 0.2.x → current

Upgrade one minor line at a time and re-run `--validate` at each step; the
configuration schema has grown substantially since 0.2. Read each intervening
changelog's breaking-change sections before moving.

## Reading version-sensitive pages

When a component, configuration key, API endpoint, or delivery guarantee is
version-sensitive, use the version dropdown and confirm the release note for
that version. A feature documented only in the current tree must not be assumed
to exist in an older snapshot.

## Maintaining compatibility notes

Add a compatibility notice when behavior changes, a configuration key is
renamed, or an endpoint is deprecated. Keep the old route or a migration stub
until the route migration is announced; record path changes in the
[route migration map](../migration/routes.md).

## Related pages

- [Release notes](/docs/releases/)
- [Versioning policy](/docs/reference/versioning)
- [Route migration map](/docs/migration/routes)
- [Known limitations](/docs/reference/known-limitations)
