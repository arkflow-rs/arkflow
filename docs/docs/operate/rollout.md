---
sidebar_position: 5
description: Roll a streaming job out to a fleet through the control plane Hub.
---

<TrackMark track="unattended-ops" />

# How to: roll out jobs with the control plane

Check real output locally before managing a job on compute nodes through the Hub.

**Prerequisites**

- ArkFlow [installed](/docs/get-started/install)
- Understand the [job configuration shape](/docs/build/jobs) — start with
  the local job example `examples/jobs_local.yaml`

<ScrollTutorial
  nodes={[
    {type: 'OPERATOR', name: 'you', desc: 'submit desired state'},
    {type: 'HUB', name: 'control plane', desc: 'store · lease · reconcile', accent: true},
    {type: 'AGENT', name: 'agent', desc: 'one per compute node'},
    {type: 'KERNEL', name: 'execution kernel', desc: 'execute assigned tasks'},
  ]}
>

```yaml validate=fragment wrap=engine title=jobs_local.yaml
jobs:
  - id: sensor-window-job
    version: 1
    parallelism: 1
    max_parallelism: 128

    operators:
      - id: source
        kind: source
      - id: sink
        kind: sink
    edges:
      - id: e1
        from: source
        to: sink
        partitioned: true

    sources:
      - operator_id: source
        input_type: generate
        config:
          type: generate
          context: '{ "sensor": "temp_1", "value": 10, "ts": 1757000000000 }'
          interval: 100ms
          batch_size: 10
        codec:
          type: json
        time:
          mode: event_time
          timestamp_field: ts
          watermark:
            strategy: bounded_out_of_orderness
            out_of_orderness_ms: 2000
            idle_timeout_ms: 60000
          allowed_lateness_ms: 5000
          late_event_policy: update

    sinks:
      - operator_id: sink
        output_type: stdout
        config: {}
        codec:
          type: json

    state:
      backend: embedded_kv
      ttl_ms: 3600000
      format_version: 1
    checkpoint:
      interval_ms: 30000
      retention: 3
      object_store_uri: "./data/checkpoints"
    recovery: latest_checkpoint
```

<TutorialStep title="Debug the job locally" focusLines={[1, 2, 3, 4]} litNodes={[0, 3]}>

Expect a stream of JSON lines with `sensor`, `value` and `ts`. Passing
validation does not mean an Agent can run this event-time spec unchanged.

```bash title="terminal"
./target/release/arkflow --config examples/jobs_local.yaml --validate
./target/release/arkflow --config examples/jobs_local.yaml
```

</TutorialStep>

<TutorialStep title="Start the Hub and register agents" focusLines={[24, 25, 26, 27]} litNodes={[1, 2]}>

The Hub is the standalone `arkflow-server` binary. Secure startup refuses to
bind without durable storage (`ARKFLOW_HUB_STORAGE`) plus operator and node
credentials (`ARKFLOW_OPERATOR_TOKEN`, `ARKFLOW_NODE_TOKEN`); the node token
must match the agents' shared `node_token` (see
[deployment](./control-plane/deploy.md)).

```bash title="terminal"
# terminal 1 — the Hub (secure startup: durable storage + operator/node credentials)
ARKFLOW_HUB_ADDRESS=127.0.0.1:8080 \
ARKFLOW_HUB_STORAGE=./arkflow-hub.sqlite \
ARKFLOW_OPERATOR_TOKEN=replace-with-operator-token \
ARKFLOW_NODE_TOKEN=replace-with-node-token ./target/release/arkflow-server

# terminal 2+ — one Agent per compute node
./target/release/arkflow --config examples/control_plane_node.yaml
```

:::tip

For a purely local dev loop, `ARKFLOW_HUB_INSECURE_LOCAL=1` (with the Hub
bound to loopback) relaxes the guard to allow volatile state and omitted
credentials — see
[Hub startup safety](../reference/configuration.md#standalone-hub-startup-safety).

:::

Expected result: each agent appears as a leased node in the Hub's fleet API
(`/api/v1`). A node that goes silent keeps appearing in the fleet but stops
receiving new assignments until its lease is refreshed.

</TutorialStep>

<TutorialStep title="Submit the job and verify" focusLines={[5, 6, 7, 8]} litNodes={[1, 2, 3]}>

Prepare the processing-time variant in the [single-Agent tutorial](../get-started/distributed-job.md)
and add your operator Bearer token to its requests. Check that the node is
online, validate, submit stopped, then start. Compare the Agent's actual output
with the Hub's observations. Multi-host recovery requires checkpoint storage
accessible to every target node, not the demo's local directory.

Operator details — deployment, targeting a specific node, and the full
HTTP API — are in the [control plane overview](./control-plane/overview.md)
and the [operations guide](./control-plane/operations.md).

</TutorialStep>

</ScrollTutorial>

## Limits

- **Rollout and approval target lists** are capped at 256 distinct node ids
  (`MAX_ROLLOUT_TARGETS`, matching the fleet ceiling `MAX_NODES`). A larger
  list is rejected with HTTP 400 `invalid_rollout` (or
  `invalid_approval_request` on the approval path) before any storage write;
  the error names the requested count and the maximum.
- **Hub job inventory** is capped at 1024 distinct jobs (`MAX_HUB_JOBS`).
  Only new job creation is rejected at the cap (HTTP 503 `capacity`);
  updating, upgrading, pausing, or stopping an existing job is never
  capacity-rejected.

## Troubleshooting

- **Job stays pending** — no healthy agent holds a lease; check agent logs
  and the fleet listing.
- **Version conflicts on update** — job versions are monotonic; submit with
  `version` incremented.
