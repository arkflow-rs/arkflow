---
components: [output/mqtt]
description: ArkFlow documentation page.
---

# MQTT

The MQTT output publishes each message to an MQTT broker topic. It supports QoS 0/1/2, clean sessions, keep-alive, retained messages, and optional username/password authentication.

With QoS 1, a write waits for the broker's `PUBACK`; with QoS 2, it waits
for `PUBCOMP`. With QoS 0, it waits only for the socket write and has no
broker confirmation. If a confirmation is lost, a retry can redeliver
a previously accepted message; MQTT QoS 2 is not an end-to-end
exactly-once guarantee for the ArkFlow pipeline.

## Configuration

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| type  | string | yes | — | Fixed value `"mqtt"` |
| host | string | yes | — | MQTT broker hostname. |
| port | integer | yes | — | MQTT broker port. |
| client_id | string | yes | — | Client identifier. |
| username | string | no | — | Username for authentication. |
| password | string | no | — | Password for authentication. |
| topic | object | yes | — | Destination topic (expression; see below). |
| qos | integer | no | `1` | Quality of Service: `0`, `1`, or `2`. |
| clean_session | boolean | no | — | Whether to use a clean session. |
| keep_alive | integer | no | — | Keep-alive interval in seconds. |
| retain | boolean | no | — | Whether to retain the message on the broker. |
| value_field | string | no | — | Binary or string column whose per-row value becomes that message's payload (a null value or a missing column is an error). When unset, the codec encoding of the batch applies. |

### topic

`topic` is an `Expr<String>` object with one of these shapes:

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| type | string | yes | `value` (static) or `expr` (SQL expression). |
| value | string | yes (`value`) | Static topic name. |
| expr | string | yes (`expr`) | SQL expression evaluated per message. |

An expression must yield a non-null string for every row: a NULL result for any row fails the batch with the expression and the row named (wrap it in `COALESCE(expr, 'fallback')` or filter such rows upstream).

A per-row destination result must carry one destination per payload row: a shorter result fails the batch with both counts named instead of silently dropping the unmatched rows.

## TLS

Set the `tls` block to connect over TLS (MQTT over port 8883):

```yaml validate=fragment wrap=output
output:
  type: "mqtt"
  host: "localhost"
  port: 8883
  client_id: "tls-publisher"
  topic:
    type: "value"
    value: "demo"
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

## Examples

### Static topic

```yaml validate=fragment wrap=output
output:
  type: "mqtt"
  host: "localhost"
  port: 1883
  client_id: "my-client"
  username: "user"
  password: "pass"
  topic:
    type: "value"
    value: "my-topic"
  qos: 2
  clean_session: true
  keep_alive: 60
  retain: true
  value_field: "message"
```

### Dynamic topic via SQL expression

```yaml validate=fragment wrap=output
output:
  type: "mqtt"
  host: "localhost"
  port: 1883
  client_id: "sensor-client"
  topic:
    type: "expr"
    expr: "concat('sensor/', id)"
  qos: 1
```
