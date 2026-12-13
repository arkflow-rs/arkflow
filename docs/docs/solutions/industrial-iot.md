---
sidebar_position: 1
title: Industrial & IoT edge streaming
description: ArkFlow at the edge — single-binary deployment under resource constraints, outage tolerance, data-quality DLQ, and edge-to-cloud cascades over generic protocols.
---

# Industrial & IoT edge streaming

The edge is where general-purpose stream engines usually give up: no cluster,
flaky networks, devices that speak protocols, hardware with a memory budget.
This page describes how ArkFlow's own capabilities fit that environment —
with generic interfaces (MQTT, HTTP, files) as the device-facing story.

<TrackMark track="iot-windowing" />

## When ArkFlow fits an edge site (and when it doesn't)

ArkFlow's edge story rests on four capabilities, each of which maps to a
concrete constraint:

| Edge constraint | ArkFlow capability | Where it is configured |
| --- | --- | --- |
| Hardware with a memory/CPU budget | Single static binary; `engine-minimal` build strips every connector family you don't use | [Feature gating](/docs/build/feature-gating) |
| Sites that can't keep a broker connection | MQTT/HTTP/file inputs; WAL so ingestion survives a crash | [WAL durability](/docs/build/wal) |
| Dirty telemetry (units, gaps, malformed frames) | SQL filters + structured DLQ: bad records routed, not lost, not fatal | [DLQ](/docs/build/dead-letter-queues) |
| Cloud aggregation without cloud-side reprocessing | Edge pre-processing (window/filter/enrich) → cloud topic → cloud-side aggregation | [Recipes: telemetry windows](/docs/build/recipes/case-telemetry-windows) |

**When it doesn't fit:** if the site needs protocol mediation beyond
MQTT/HTTP/files — fieldbus variants (Modbus is the one field protocol
ArkFlow ships an input for), proprietary PLC drivers, or sub-millisecond
control loops — that is gateway firmware territory, not a stream engine's.
ArkFlow sits behind the gateway, doing the streaming part.

The anti-pattern to avoid: shipping the full-featured binary to an edge box
"because it's simpler than choosing features". A default build links every
connector family — the minimal build exists exactly for this:

```bash
cargo build --release --no-default-features --features engine-minimal,connectors-mqtt
```

## Minimal runnable: an edge pipeline

One file, one process, entirely local — MQTT in, dead letters aside, windowed
aggregates out to stdout:

```yaml validate=full
logging:
  level: info

streams:
  - id: edge-telemetry
    input:
      type: mqtt
      host: localhost
      port: 1883
      client_id: arkflow-edge-01
      topics: ["sensors/+/telemetry"]
      qos: 1
      clean_session: false
    state:
      backend: embedded_kv
      durability: ephemeral
    buffer:
      type: tumbling_window
      interval: 10s
    pipeline:
      processors:
        - type: json_to_arrow
          on_error: dlq
        - type: sql
          query: |
            SELECT
              sensor,
              count(*) AS samples,
              min(value) AS min_value,
              max(value) AS max_value,
              avg(value) AS avg_value
            FROM flow
            GROUP BY sensor
        - type: arrow_to_json
    output:
      type: stdout
    error_output:
      type: stdout
    dlq:
      max_payload_bytes: 65536
```

```bash
./target/release/arkflow --config edge.yaml --validate
./target/release/arkflow --config edge.yaml
```

This is the runnable base of
[`examples/case_telemetry_windows.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/case_telemetry_windows.yaml)
(with MQTT as the source), validated by CI.

## The same reading, four stages: device → cloud

One temperature reading on its way from a sensor to a cloud warehouse:

| Stage | Where | What happens |
| --- | --- | --- |
| 1. Publish | device → broker | The device PUBLISHes at QoS 1 to `sensors/temp_1/telemetry`; the broker acks to the device |
| 2. Ingest | broker → edge ArkFlow | The edge process consumes, decodes (`json_to_arrow`); malformed frames route to the DLQ — telemetry quality is visible, not silent |
| 3. Pre-process | edge pipeline | 10-second window → per-sensor aggregates; the WAN now carries summaries (5 rows) instead of raw samples (thousands) |
| 4. Aggregate | cloud stream | The cloud stream consumes the edge topic and does the site-wide rollup — windows over windows, each tier stateful where it must be |

The load-shaping math is the point of the cascade: a site with 500 sensors at
1 Hz produces 500 msg/s; after a 10-second windowed pre-aggregation the
uplink carries ~50 rows per 10 seconds regardless of sensor count. Edge
processing is a bandwidth decision before it is a compute decision.

## Production edge configuration

The full edge site: TLS to the broker, minimal build, WAL for outage
tolerance, DLQ for data quality, and the uplink to the cloud topic — with
`start_from_latest: false` so an offline edge does not silently skip the
topic backlog on reconnect:

```yaml validate=full
streams:
  - id: edge-site-prod
    input:
      type: mqtt
      host: broker.site.local
      port: 8883
      client_id: arkflow-edge-site-a
      username: "${env:MQTT_USER}"
      password: "${env:MQTT_PASSWORD}"
      topics:
        - "sensors/+/telemetry"
      qos: 1
      clean_session: false
      keep_alive: 30
      tls:
        enabled: true
        ca: /etc/arkflow/certs/ca.pem
    state:
      backend: embedded_kv
      durability: ephemeral
    buffer:
      type: tumbling_window
      interval: 10s
    pipeline:
      processors:
        - type: json_to_arrow
          on_error: dlq
        - type: sql
          query: |
            SELECT sensor, count(*) AS samples, avg(value) AS avg_value
            FROM flow
            WHERE value IS NOT NULL
            GROUP BY sensor
        - type: arrow_to_json
    output:
      type: kafka
      brokers: [cloud-broker.example.com:9094]
      topic:
        type: value
        value: edge.site-a.telemetry
    error_output:
      type: stdout          # journald captures it; ship logs upstream
    dlq:
      max_payload_bytes: 65536
      max_consecutive_errors: 100
    durability:
      enabled: true
      path: /var/lib/arkflow/wal
      sync: group_commit
```

Notes on the edge-specific choices:

- **WAL with `group_commit`**: the site's uplink may be gone; when it
  returns, unacknowledged entries replay — no telemetry silently lost
  during the outage window.
- **`error_output: stdout`**: on a systemd box stdout lands in journald,
  which survives disconnects and rotates for you — a remote DLQ topic is
  useless exactly when the uplink is the thing that broke. Ship the journal
  (or re-run a DLQ consumer locally) when connectivity returns.
- **`clean_session: false` + stable client id**: the broker queues QoS 1
  messages for the offline edge, bridging short gaps without data loss.

## Three edge incidents (and their fixes)

**1. After a long outage, cloud aggregates look complete but totals are
short.**
The edge reconnected and Kafka's `start_from_latest: true` (or a
`clean_session: true` MQTT subscription that lost its queue) skipped the
backlog. Edge sites must resume from where they left off:

```diff
     input:
       type: mqtt
       ...
-      clean_session: true
+      clean_session: false
```

**2. The edge box OOMs every few days.**
Two usual causes, both configuration: (a) the full binary where a
`engine-minimal` build would use a fraction of the RSS; (b) a window sized
for the cloud, not the box — a 1-hour tumbling window on a 512 MB device
holds an hour of raw samples in memory. Window duration is a memory budget:
size it on the device, not on the dashboard.

**3. Devices publish garbage (wrong units, half frames); dashboards show
values that "look fine".**
Without a DLQ, malformed JSON either crashes the stream or (worse, with
`on_error: drop`) disappears silently and the aggregate keeps computing on
the surviving rows. Route, count, and alert:

```diff
     pipeline:
       processors:
         - type: json_to_arrow
+          on_error: dlq
```

then alert on `arkflow_job_chain_dlq_routed_total` — a rising rate is a
fleet-quality signal (firmware rollout regression is the usual cause).

## Related pages

- [MQTT input](/docs/components/inputs/mqtt) — the device-facing door.
- [Tumbling window](/docs/components/buffers/tumbling_window) — the pre-aggregation primitive.
- [WAL durability](/docs/build/wal) — outage tolerance.
- [DLQ](/docs/build/dead-letter-queues) — telemetry data quality.
- [Case: IoT telemetry windows](/docs/build/recipes/case-telemetry-windows) — the runnable base.
