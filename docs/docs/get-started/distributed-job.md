---
title: Distributed job
sidebar_position: 6
description: Tutorial — debug a job locally, then submit it to a Hub fleet.
---

# Tutorial: your first distributed job

Check JSON output from a local event-time Job, then use the same sensor data
to exercise deployment, pause and resume on one Agent. Allow about 20 minutes.

**Prerequisites.** Use the loopback development Hub from the
[fleet tutorial](/docs/get-started/control-plane-fleet) with SQLite storage
and `node-a` online. Run from the repository root with `arkflow`, Python 3,
PyYAML, curl and jq available. Use a separate local test environment. On an
authenticated Hub, add an operator Bearer token to every request.

## 1. Write the job

The Job is a DAG with event time, state, checkpointing, and a recovery policy.
Use the maintained example — [`examples/jobs_local.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/jobs_local.yaml)
(manifest name `jobs-local`): a generate source with event time and a
watermark feeding a stdout sink, with embedded KV state, 30 s checkpoints in a
local object store, and `recovery: latest_checkpoint`.

```bash validate=foreign reason="Shell commands, not an ArkFlow config"
arkflow --config examples/jobs_local.yaml --validate
arkflow --config examples/jobs_local.yaml
```

**Expected result:** records like `{"sensor":"temp_1","value":10,"ts":1757000000000}`
keep appearing. The source decodes JSON to expose the time column; stdout
encodes the columns back to JSON. There is no window operator or aggregate.
Press Ctrl+C after checking the output. Validation alone processes no records.
The shutdown `processed` counter covers Stream inputs only; verify these Job
rows directly.

## 2. Understand the spec you will submit

Key fields (full reference:
[configuration → job](/docs/reference/configuration#job)):

| Field | Meaning |
| --- | --- |
| `parallelism` / `max_parallelism` | Task count and key-group space; keep `max_parallelism` stable across rescales. |
| `edges[].partitioned` | Routes by key-group ownership. |
| `time` | Event-time mode, timestamp field, watermark, late policy. |
| `state` / `checkpoint` / `recovery` | Embedded KV state, checkpoint cadence and retention, and the recovery policy. |

**Do not submit the local example unchanged.** The current Agent Job adapter
does not apply source or sink `codec` settings. Event time can therefore fail
with a missing `ts` column even after validation. The following example passes
raw JSON through in **processing time**, retains stdout's `config: {}` and
uses a separate ID and store. It does not test event-time semantics.

## 3. Submit to the Hub

The Agent needs a writable, absolute checkpoint URI. Generate `file:///…`
on this host, not `file://./data/checkpoints`. Multiple hosts need storage
accessible to all target nodes.

```bash validate=foreign reason="Control-plane API calls, not an ArkFlow config"
H=http://127.0.0.1:8080/api/v1
J=$H/jobs/sensor-hub-demo
BODY=$(python3 - <<'PY'
import json
from pathlib import Path
import yaml

spec = yaml.safe_load(Path("examples/jobs_local.yaml").read_text())["jobs"][0]
spec["id"] = "sensor-hub-demo"
spec["sources"][0].pop("codec")
spec["sources"][0]["time"] = {"mode": "processing_time"}
spec["sinks"][0].pop("codec")
store = Path("data/hub-checkpoints").resolve()
store.mkdir(parents=True, exist_ok=True)
spec["checkpoint"]["object_store_uri"] = store.as_uri()
print(json.dumps({"spec": spec, "node_ids": ["node-a"]}))
PY
)
curl -fsS -H 'Content-Type: application/json' -d "$BODY" "$H/jobs/validate" | jq
```

Check that `valid` is `true` and that `nodes` includes a compatible `node-a`.
An empty node list is not a pass. Use a fresh development Hub to avoid
replacing a job with the same ID, then create the Job stopped:

```bash validate=foreign reason="Control-plane API calls, not an ArkFlow config"
curl -fsS -H 'Content-Type: application/json' \
  -d "$(printf '%s' "$BODY" | jq -c '.desired_state = "stopped"')" "$H/jobs" | jq
```

## 4. Inspect detail, then start

```bash validate=foreign reason="Control-plane API calls, not an ArkFlow config"
curl -fsS "$J/detail" | jq
curl -fsS -X POST "$J/actions/start" | jq
status() {
  curl -fsS "$J" | jq '{generation, desired_state, observed_state, convergence, pause_phase, last_error}'
}
status
```

Repeat `status` until `observed_state` is `running` and `convergence` is
`converged`. Check for a steady stream of `temp_1` rows on the Agent's stdout
before continuing. HTTP 200 or 202 only means the request was accepted.

## 5. Checkpoint, pause, resume

Trigger one manual checkpoint and save its ID in `CP`. This keeps the
result separate from automatic checkpoints.

```bash validate=foreign reason="Control-plane API calls, not an ArkFlow config"
CP=$(curl -fsS -X POST "$J/checkpoints" | jq -er '.checkpoint_id | strings | select(length > 0)')
```

If the POST fails or returns no usable ID, stop here. The Hub may have accepted
the request. Do not submit another checkpoint. Give the operator the Job ID
and request time, skip pause and resume, and hand off cleanup as described in step 6.

With a saved `CP`, use this read-only command to check that exact checkpoint:

```bash validate=foreign reason="Control-plane API calls, not an ArkFlow config"
curl -fsS --max-time 5 "$J/checkpoints" | jq -e --arg id "$CP" '.[] | select(.checkpoint_id == $id) | {checkpoint_id, status}'
```

- `completed`: skip the diagnostics and continue to pause.
- `pending`: repeat **only the GET** every 2 seconds for up to a minute.
  This is a limit for the demo, not a cancellation. Each POST starts a new attempt.
- If the status is `failed`, still `pending` after a minute, or the GET fails or returns
  no matching record, stop polling. Inspect the Agent and this ID's operations:

```bash validate=foreign reason="Control-plane API calls, not an ArkFlow config"
curl -fsS "$J/detail" | jq --arg id "$CP" '{
  agent: [.nodes[] | select(.id == "node-a") | {id, state, last_seen_at_ms}],
  operations: [.operations[]
    | select(.checkpoint_id == $id and .node_id == "node-a")
    | select(.operation == "job_checkpoint" or .operation == "job_checkpoint_commit")
    | {id, node_id, generation, operation, state, error,
       active: (.state == "queued" or .state == "dispatched" or
                .state == "acknowledged" or .state == "running")}]
}'
status
```

**Do not submit another checkpoint.** The Hub marks an expired command
`timed_out` before it can queue a replacement for the same `CP`. Waiting longer,
seeing no active operation, or seeing an empty list does not rule out a replacement.

Read all operations for `CP` on `node-a`. Their states describe individual
commands, not the final outcome of the checkpoint. **Continue to pause only
when the checkpoint GET shows `completed` for the original `CP`.** Otherwise
stop the walkthrough. Give the operator the Job ID, `CP`, the node and
operation IDs (if present), and the relevant Hub and Agent logs. These
diagnostics are not a manual retry procedure. Skip pause and resume and hand off
cleanup as described in step 6.

```bash validate=foreign reason="Control-plane API calls, not an ArkFlow config"
curl -fsS -X POST "$J/actions/pause" | jq
status
```

Repeat `status` until `pause_phase` is `paused` and `observed_state` is
`stopped`. Check that sensor output stops. If the Job returns to `running`
with `pause_savepoint_failed`, the pause failed: check the storage URI and
the Agent's write permissions before proceeding.

```bash validate=foreign reason="Control-plane API calls, not an ArkFlow config"
curl -fsS -X POST "$J/actions/resume" | jq
status
```

Confirm a new generation, convergence to `running` and fresh sensor output.
Stdout is not transactional; repeated samples cannot prove exactly-once delivery.

## 6. Stop the test job

Leaving the walkthrough does not stop the Job. If you stopped in step 5, the
operator should confirm the target is the disposable `sensor-hub-demo` on the
development Hub. When it is safe to stop that Job, use the stop action below
and verify the result. Do not apply this cleanup to a production Job.

```bash validate=foreign reason="Control-plane API calls, not an ArkFlow config"
curl -fsS -X POST "$J/actions/stop" | jq
status
```

Wait for `observed_state: stopped` and `convergence: converged`. Verify that
`temp_1` rows stop. Other streams on this Agent may still print records.

## Next steps

- [Streaming jobs](/docs/build/jobs) — the full field reference
- [Distributed jobs](/docs/build/distributed-jobs) — placement, joins, limits
- [Stream joins concept](/docs/concepts/stream-joins) — add a second stream
