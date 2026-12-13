---
sidebar_position: 12
title: TLS support matrix
description: Encrypted-transport enablement for every ArkFlow network component.
---

# TLS support matrix

Every ArkFlow component that opens a network connection, and how to enable
encrypted transport for it. Components without network capability (memory,
generate, drop, stdout, and pure-compute processors) have no TLS surface.

## How to use this page

Work outward from your trust boundary, one hop at a time: broker
connections first (Kafka `security` block, MQTT `tls` block, URL-scheme
upgrades for NATS/AMQP/Pulsar/Redis), then database URLs (`sslmode`,
`tls=true`), then the control plane (Hub/Agent env vars, data-plane TLS).
Every hop that stays plaintext is a hop an attacker on the network path can
read or tamper with — the matrix is the checklist, the incidents below are
the ways it goes wrong in practice.

| Component | TLS mechanism |
|-----------|--------------|
| control-plane Hub (`arkflow-server`) | `ARKFLOW_HUB_TLS_CERT` + `ARKFLOW_HUB_TLS_KEY`; add `ARKFLOW_HUB_TLS_CA` + `ARKFLOW_HUB_TLS_CLIENT_AUTH` (`agent_required` \| `required` \| `none`) for mTLS with optional `urn:arkflow:node:<id>` SAN binding |
| control-plane Agent (`arkflow`) | `https://` in `health_check.hub_urls`, `ARKFLOW_AGENT_TLS_CA` (`tls_ca`), plus paired `ARKFLOW_AGENT_TLS_CERT` / `ARKFLOW_AGENT_TLS_KEY` (`tls_cert` / `tls_key`) |
| data-plane shuffle (Agent ↔ Agent) | `ARKFLOW_DATA_PLANE_TLS_CA` + `ARKFLOW_DATA_PLANE_TLS_CERT` + `ARKFLOW_DATA_PLANE_TLS_KEY` (`DNS:arkflow-data-plane` + optional `URI:urn:arkflow:node:<id>`); enables `hub_provisioned` per-edge HMAC keys without `ARKFLOW_DATA_PLANE_SECRET` |
| kafka (input/output) | rdkafka `security.protocol` + broker/CA config |
| mqtt (input/output) | `tls` block (`enabled`, `ca`, `client_cert`, `client_key`) |
| nats (input/output) | `tls://` URL scheme (native async-nats negotiation) |
| amqp09 (input/output) | `amqps://` URL scheme (native lapin rustls with system root certificates) |
| pulsar (input/output) | `pulsar+ssl://` URL scheme (native) |
| redis (input/output/temporary) | `rediss://` URL scheme |
| sql (output) | sqlx TLS (Postgres `sslmode`, MySQL `ssl-mode`) |
| mongodb (output) | `mongodb+srv` / `tls=true` connection string |
| http (input/output) | `https://` URL (TLS terminated by reqwest/hyper) |
| websocket (input) | `wss://` URL |
| embedding / llm / vector_search / milvus_search (processors) | `https://` endpoint via reqwest |
| pgvector_search (processor) / pgvector (output) | PostgreSQL connection URL via sqlx (`sslmode`, see the `sql` row) |
| qdrant / milvus (outputs) | `https://` endpoint via reqwest |
| secret references | `${secret:NAME}` resolved from the Hub/node environment at materialization |

## Loopback proxy bypass

All HTTP-based components (embedding, llm, vector_search, milvus_search,
qdrant, milvus) bypass the system proxy when connecting to loopback
endpoints. SQLx-backed components (sql, pgvector) are not HTTP clients and
are unaffected by proxy environment variables. This is never
what a user means when connecting to a local broker or database.

## Three TLS incidents (and their fixes)

**1. "It works in dev" — then the security team scans the rack.**
`tls.insecure_skip_verify: true` (Kafka) landed in the dev config and rode
along to production. The flag exists for throwaway environments only;
production carries a real CA:

```diff
     security:
       protocol: ssl
       tls:
-        insecure_skip_verify: true
+        ca: /etc/arkflow/certs/ca.crt
```

**2. mTLS half-configured — connection fails with a certificate error.**
`client_cert` without `client_key` (or vice versa) is a validation error
for MQTT, but Kafka's `tls.cert`/`tls.key` mismatch surfaces at connect
time. Configure both or neither; `ca` is optional only with a
platform-trusted broker.

**3. Protocol contradicting the blocks — validation rejects the config.**
The `security.protocol` is inferred from which sub-blocks exist, and an
explicit declaration wins. Declaring `plaintext` while a `sasl` block is
present is a configuration error by design — the inference table at the
top of each Kafka page is the reference; delete the stale `protocol:` line
and let inference (or an explicit, consistent declaration) speak.

## Non-goals

- Client-certificate rotation, OCSP stapling, or online revocation checking.
- mTLS for NATS (server-side TLS only; client-certificate authentication
  is not supported by the connection configuration).
