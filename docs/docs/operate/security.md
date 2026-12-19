---
sidebar_position: 13
title: Security & procurement notes
description: What to verify when evaluating ArkFlow for production — transport security, credentials, authorization, audit, supply chain, and honest boundaries.
---

# Security & procurement notes

For evaluators: the questions a security review or procurement process asks
about a stream-processing engine, answered for ArkFlow with pointers to the
governing pages — and, where something is not supported today, the boundary
stated instead of glossed.

## Transport security

Every network hop has a TLS surface; the complete per-component matrix is
the [TLS support matrix](/docs/operate/tls-matrix). Summary:

- **Data plane to brokers/databases**: Kafka (`security.protocol` +
  SASL/TLS, SCRAM), MQTT (`tls` block, mTLS), NATS/AMQP/Pulsar/Redis
  (TLS URL schemes), SQL outputs (`sslmode`), HTTP(S) endpoints.
- **Control plane**: Hub and Agents run TLS (`ARKFLOW_HUB_TLS_*`), with
  mutual TLS between Hub and Agents; the Agent↔Agent shuffle data plane has
  its own TLS plus per-edge HMAC keys.

## Credentials and secrets

- **No plaintext secrets in YAML by design**: configuration accepts
  [secret references](/docs/reference/configuration#secret-references) —
  `${env:VAR}` and `${file:...}` — resolved at load time. Secret
  *references* documented in the 0.7.0 control plane (`${secret:NAME}`)
  resolve from the Hub/node environment at materialization.
- **Per-node control-plane credentials**: Agents enroll one-time node
  credentials (`arkn_…`), rotatable and revocable; a shared `node_token`
  boots an unenrolled node exactly once, and later shared-token
  registrations fail closed (break-glass flag aside).
- **Kafka**: SCRAM credentials, client certificates for mTLS, and
  `transactional_offsets` pairing validated at startup.

## Authorization and multi-tenancy

The control plane ships role-based access with scoped tokens: operator /
admin / viewer roles, per-credential rate limiting, a two-principal
configuration approval gate (`approval_required`), and job operations bound
to the authenticated principal. The data plane itself is single-tenant per
process — a node runs the jobs assigned to it by the Hub it is enrolled
with, and there is no per-stream multi-tenant isolation *within* one agent.
Where that matters, run separate nodes (or separate fleets).

## Audit and evidence

- **Audit log**: identity, job operations, configuration changes — with
  `ReadAudit` enforcement on the audit API, actor/action/time filters, and
  a structured event log (`GET /events`, SSE stream) recording every
  accepted or rejected mutation and node state transition.
- **Metrics**: Prometheus exposition with bounded label cardinality
  (never message content) — see
  [observability](/docs/operate/observability).

## Supply chain

- **Source-first**: the engine builds from a pinned `Cargo.lock`; connector
  families are [feature-gated](/docs/build/feature-gating), so a minimal
  build compiles only the dependency surface you actually use.
- **Published images**: release-tagged container images for amd64/arm64,
  built by CI from the repository Dockerfile; pin tags or digests.
- **No telemetry by default in the engine**: the data plane makes no
  outbound calls beyond the sources and sinks you configure.

## Honest boundaries (what to note in your review)

- **Client-certificate rotation, OCSP stapling, online revocation** are
  explicit non-goals of the current TLS surface — see the
  [TLS matrix non-goals](/docs/operate/tls-matrix#non-goals).
- **Central secret store** is under consideration, not shipped — today
  `${secret:}` references resolve from each node's environment
  ([roadmap](/docs/about/roadmap)).
- **Malicious-admin self-approval** is not prevented by design when one
  admin holds `ManageUsers`; mitigate with external review/alerting on the
  audit trail ([known limitations](/docs/reference/known-limitations)).
- **WAL HA across nodes** (replicated/consensus WAL) is not supported;
  use the object-store WAL or a durable replayable source in front.
- **NATS mTLS** is server-side TLS only.

For the consolidated list with version boundaries and alternatives, see
[known limitations](/docs/reference/known-limitations) — that page and this
one change together.

## Evaluation checklist

- [ ] Broker/database TLS configured for every hop in your topology (TLS matrix).
- [ ] Secrets delivered via `${env:}`/`${file:}` references; config files access-controlled.
- [ ] Control plane TLS + mTLS between Hub and Agents; per-node credentials enrolled.
- [ ] Roles and approval gates configured (two-principal publishing where required).
- [ ] Audit retention and alerting wired to `/events` and the audit API.
- [ ] Feature-gated build reviewed — dependency surface matches your topology.
- [ ] Known limitations reviewed against your compliance requirements.
