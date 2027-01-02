---
components: [input/mqtt]
sidebar_label: MQTT
---

# MQTT

The MQTT input connects to an MQTT broker, subscribes to one or more topics,
and receives real-time messages. It is ArkFlow's edge-facing door: devices
and gateways that already speak MQTT land here with one config block. As a
channel-based input it follows the engine's cancellation-safety contract:
dropping a pending read never loses an already-decoded message (see
[Input Delivery Semantics](../../build/delivery-semantics.md#cancellation-safety)).

Startup waits for the broker to accept every configured topic filter. If
the broker rejects a filter, ArkFlow reports the rejected filter and does
not start with a partial subscription. The subscription handshake times
out after 10 seconds.

## When to use it (and when not to)

Use MQTT when the producers are constrained devices or an existing broker
mosquito/EMQX fleet is already in place — telemetry, state topics, commands.
It is the input half of the edge story: one lightweight process subscribing
to `sensors/+/temperature` scales from one device to ten thousand without a
config change.

Do not use it as a durability layer. MQTT QoS 1 gives broker-side
at-least-once *between broker and this consumer*, but a publisher that fires
at QoS 0 has already lost the message before ArkFlow sees it. The anti-pattern:

```yaml validate=foreign reason="anti-pattern illustration — QoS 0 telemetry treated as durable ingestion"
input:
  type: mqtt
  host: broker.internal
  port: 1883
  client_id: edge-collector
  topics: [sensors/#]
  qos: 0        # fire-and-forget: loss happens upstream of ArkFlow,
                # no pipeline setting can recover it. Keep 1, fix the publisher.
```

For non-replayable edge payloads that must not be lost, pair the MQTT input
with stream [durability](/docs/build/wal) — the WAL persists at the input
boundary regardless of source replayability.

## Configuration

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| type | string | yes | — | Constant value `"mqtt"` |
| host | string | yes | — | MQTT broker address |
| port | integer | yes | — | MQTT broker port |
| client_id | string | yes | — | Unique client identifier |
| topics | array&lt;string&gt; | yes | — | List of topics to subscribe to (wildcards supported) |
| username | string | no | — | Authentication username |
| password | string | no | — | Authentication password |
| qos | integer | no | `1` | QoS level (0, 1, 2); unset and any out-of-range value both fall back to QoS 1 |
| clean_session | boolean | no | — | Whether to use a clean session |
| keep_alive | integer | no | — | Keep-alive interval (seconds) |

## TLS

Set the `tls` block to connect over TLS (MQTT over port 8883):

```yaml validate=fragment wrap=input
input:
  type: "mqtt"
  host: "localhost"
  port: 8883
  client_id: "tls-client"
  topics: ["demo"]
  tls:
    enabled: true
    ca: "/etc/arkflow/certs/ca.pem"
```

`enabled` defaults to true when the block is present (set `enabled: false` to
keep the block as documentation); `ca` verifies the broker certificate;
`client_cert`/`client_key` enable mTLS and must be configured together. `ca`
is optional with mTLS: without it the broker is verified against the
platform trust store (e.g. public brokers with system-issued certificates).
`client_cert` without `client_key` (or vice versa) is a configuration error.
Omitting the `tls` block keeps plain TCP. The `client_id` must be unique per
connection.

## Minimal runnable example

```yaml validate=fragment wrap=input
input:
  type: "mqtt"
  host: "localhost"
  port: 1883
  client_id: "my_client"
  username: "user"
  password: "pass"
  topics:
    - "sensors/temperature"
    - "sensors/humidity"
  qos: 1
  clean_session: true
  keep_alive: 60
```

```bash
mosquitto_pub -h localhost -t sensors/temperature \
  -m '{"sensor": "temp_1", "value": 21.5}'
```

## The same data, four stages

One telemetry reading from device to console:

| Stage | Position | State of the data |
| --- | --- | --- |
| 1. Publish | device → broker | `PUBLISH sensors/temperature {"sensor":"temp_1","value":21.5}` at QoS 1 — broker acks (PUBACK) to the device |
| 2. Receive | broker → input | The broker forwards to our subscription; the message decodes and enters the stream |
| 3. Transform | pipeline | Standard decode → SQL chain (see [json_to_arrow](/docs/components/processors/json)) |
| 4. Deliver | output | Written to the sink; engine-side, the message is a channel delivery — once handed to the pipeline it cannot be lost to a cancelled read |

The MQTT-specific edge is stage 1→2: QoS 1 gives broker-to-consumer
re-delivery, so a broker restart does not drop in-flight messages for a
`clean_session: false` subscription with a persistent session.

## Production configuration

The edge-shaped production config: TLS to the broker, credentials by secret
reference, JSON codec, dead-letter policy, WAL so a crash cannot lose what
the devices already published:

```yaml validate=full
streams:
  - id: edge-telemetry-prod
    input:
      type: mqtt
      host: broker.example.com
      port: 8883
      client_id: arkflow-edge-01
      username: "arkflow"
      password: "change-me"
      topics:
        - "sensors/+/telemetry"
      qos: 1
      clean_session: false
      keep_alive: 30
      tls:
        enabled: true
        ca: /etc/arkflow/certs/ca.pem
    pipeline:
      processors:
        - type: json_to_arrow
          on_error: dlq
        - type: sql
          query: "SELECT sensor, value FROM flow WHERE value IS NOT NULL"
    output:
      type: kafka
      brokers: [cloud-broker.example.com:9094]
      topic:
        type: value
        value: edge.telemetry
    error_output:
      type: kafka
      brokers: [cloud-broker.example.com:9094]
      topic:
        type: value
        value: edge.dead
    dlq:
      max_payload_bytes: 65536
    durability:
      enabled: true
      path: /var/lib/arkflow/wal
      sync: group_commit
```

`clean_session: false` with a stable `client_id` keeps the broker-side
session (and queued QoS 1 messages) across restarts; the WAL covers the
engine side. This is the edge-to-cloud cascade: preprocess at the edge
(SQL here), aggregate in the cloud.

## Three MQTT incidents (and their fixes)

**1. The connection drops every few minutes, in a loop.**
Another process (a stale deployment, a laptop test) is using the same
`client_id`; MQTT brokers disconnect the older session on id collision, and
both sides reconnect — forever. Client ids are per-connection identity:

```diff
-  client_id: "arkflow-edge"
+  client_id: "arkflow-edge-01"
```

**2. Devices publish, but the dashboard shows gaps.**
Publishers on QoS 0 lose messages on any network hiccup — before ArkFlow
exists in the picture. Raise publisher QoS to 1 (the input's `qos` is only
its own subscription level) and, for persistent sessions, keep
`clean_session: false` so broker-side queuing bridges short disconnects.

**3. After a broker restart, nothing arrives although the engine logs no
error.**
The subscription is gone with the session: `clean_session: true` plus a
broker restart means the broker forgot the subscription while ArkFlow still
thinks it holds one. Use `clean_session: false` with a stable client id, or
verify re-subscription on reconnect in your broker's logs.

## Related

- [MQTT output](/docs/components/outputs/mqtt) — publishing back to the broker.
- [WAL durability](/docs/build/wal) — protecting non-replayable sources.
