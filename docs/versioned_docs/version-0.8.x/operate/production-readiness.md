---
title: Production readiness checklist
sidebar_position: 9
description: A production readiness checklist for deploying and operating ArkFlow.
---

<TrackMark track="unattended-ops" />

# Production readiness checklist

Use this before the first production rollout and again before each major
upgrade. Every item links to the page that explains how to satisfy it and states
the evidence to record. A checked box without evidence is not readiness.

## Deployment

- [ ] **Topology chosen and documented.** Standalone engine, Agent mode, or
  Hub + Agents with a durable store. Evidence: the deployment diagram and the
  config files for each role. See [Control plane overview](/docs/operate/control-plane/overview).
- [ ] **Configuration validated.** `arkflow --config <file> --validate` passes
  for every deployed config; `arkflow-server` startup exits `0` with the real
  file. Evidence: CI or release log. See [CLI reference](/docs/reference/cli).
- [ ] **Kubernetes probes and resources set.** Liveness/readiness point at the
  configured paths; container ports match; resource requests/limits are sized.
  See [Kubernetes](/docs/operate/kubernetes) and [Helm](/docs/operate/helm).
- [ ] **Rehearse the 0.6 → 0.7 maintenance window.** Stop distributed jobs, stop and isolate old
  Agents, fence old Hub writers and test an old-version restore. Start the new Hub,
  then only upgraded Agents; verify a test job before resuming production. See the [0.7.0 release notes](/docs/releases/0.7.0).

## Security

- [ ] **Fail-closed boundaries verified.** A non-loopback Hub has durable
  storage plus operator and node credentials; a non-loopback standalone API has
  a token or an explicit `insecure_local` acknowledgement. See
  [Startup safety](/docs/reference/configuration#standalone-hub-startup-safety).
- [ ] **TLS/mTLS configured where required.** Hub listener, Agent CA, node SAN
  binding, and data-plane mTLS if using `split`. See
  [Control-plane TLS](/docs/operate/control-plane/deploy#tls).
- [ ] **Secrets are references, not literals.** `${secret:}`, `${env:}`, or
  `${file:}` used for every credential; no secret in Git. See
  [Secrets and approvals](/docs/operate/control-plane/secrets-and-approvals).
- [ ] **Least privilege and rotation.** Roles/scopes assigned; managed
  credentials rotated; node credentials revocable; offboarding revokes tokens.
  See [Users and credentials](/docs/operate/control-plane/users-and-credentials).
- [ ] **Approval gate decision recorded.** `approval_required` on or off with a
  reason; if on, at least two operator identities exist. See
  [Configuration approval](/docs/operate/control-plane/reconciliation#configuration-approval-gate).

## Observability

- [ ] **Health, readiness, liveness, metrics scraped.** `/health`,
  `/readiness`, `/liveness`, `/metrics` monitored; alerts on hub standby,
  rate-limit rejections, audit write failures, and checkpoint failures. See
  [Observability](/docs/operate/observability).
- [ ] **Log level and retention set.** `logging.level`, format, and sink
  configured; logs do not contain secret material. See
  [Configuration: logging](/docs/reference/configuration#logging).
- [ ] **Event stream consumed.** Fleet events (leadership, rollout, operations)
  reach your alerting. See [Control-plane operations](/docs/operate/control-plane/operations).
- [ ] **Tracing decision recorded.** OTLP enabled or explicitly not; endpoint
  and service name set. See [Configuration: observability](/docs/reference/configuration#health_checkobservability).

## Backup and recovery

- [ ] **Backups scheduled and verified.** `arkflow-server backup` runs on a
  schedule; `PRAGMA integrity_check` passes; at least one snapshot predates the
  current upgrade. See
  [Backup and restore](/docs/operate/control-plane/backup-restore-dr).
- [ ] **Restore drill completed.** A snapshot was restored into a scratch store
  and a Hub started and verified against it.
- [ ] **Recovery policy per Job chosen.** `latest_checkpoint`,
  `latest_savepoint`, or `fail`; pause/resume implications understood. See
  [Distributed Jobs](/docs/build/distributed-jobs#paused-jobs-desired-state-convergence-and-replay).
- [ ] **WAL decision per stream recorded.** Replayable source (no WAL) or
  non-replayable source with local/object-store WAL. See
  [Input delivery semantics](/docs/build/delivery-semantics).

## Capacity

- [ ] **Fleet size within limits.** ≤ 256 Agents per Hub; below that, measured
  scaling has headroom. See
  [Operational limits](/docs/build/distributed-jobs#operational-limits).
- [ ] **Job resources and headroom accounted.** Per-task `resources` requests
  fit the nodes; headroom covers one node failure and re-placement. See
  [Rate limits and quotas](/docs/operate/control-plane/rate-limits-and-quotas).
- [ ] **Rate limits sized.** Principal/node RPS cover legitimate bursts; a 429
  has an owner and a runbook. See
  [Rate limits](/docs/operate/control-plane/rate-limits-and-quotas).
- [ ] **Storage growth understood.** WAL retention (count/age/bytes), state
  backend size, and checkpoint retention are bounded. See [WAL](/docs/build/wal).

## Upgrade

- [ ] **Release notes read.** Breaking changes and deprecations for the target
  version reviewed. See [Release notes](/docs/releases/).
- [ ] **Compatibility matrix checked.** Components, config keys, API, and CLI
  surfaces used by the deployment are supported in the target. See
  [Compatibility](/docs/reference/compatibility).
- [ ] **Snapshot taken.** A pre-upgrade backup exists and is verified.
- [ ] **Rollback rehearsed.** Previous binary plus snapshot restore path is
  documented, including Agents. See [0.7.0 upgrade steps](/docs/releases/0.7.0).
- [ ] **Post-upgrade verification.** Health, `/api/v1/system`, a test Job, and
  audit stream checked after rollout.

## Sign-off

Record the checklist in the change ticket with the evidence links, the operator
who verified each group, and the date. Re-run it after any topology change
(HA, storage backend, TLS, approval policy) — not only for version upgrades.

## Related pages

- [Troubleshooting](/docs/operate/troubleshooting)
- [FAQ](/docs/operate/faq)
- [Recovery runbook](/docs/operate/recovery)
- [Known limitations](/docs/reference/known-limitations)
