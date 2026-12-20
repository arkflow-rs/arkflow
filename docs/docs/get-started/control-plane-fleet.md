---
title: Manage a fleet
sidebar_position: 5
description: Connect one Agent to a fresh Hub, publish in the console, verify output and roll back.
---

# Your first console publish and rollback

Practice on **one disposable local node**, without Copilot. The same two inputs should produce two rows on A, one on B and two again after rollback. Do **not** use a production node: publishing replaces its stream configuration.

Use the **same repository checkout** for the Hub, Agent and console. You need the [source-build prerequisites](/docs/get-started/install/), Node.js 24.x with its bundled npm, Bash, curl, jq and openssl; keep local ports 8080, 5173 and 18991 free. Except for the console command, use one Bash terminal at the repository root.

## 1. Start one Hub and one Agent

Bind to loopback. The two tokens are random for this lab; never paste them into a candidate configuration, publish them or reuse them.

```bash validate=foreign reason="Local Hub setup"
cargo build --locked -p arkflow -p arkflow-server
BIN="$(cargo metadata --no-deps --format-version 1 | jq -r .target_directory)/debug"
LAB="$(mktemp -d)"
OP="$(openssl rand -hex 24)"
ENROLL="$(openssl rand -hex 24)"
( cd "$LAB" && exec env ARKFLOW_HUB_ADDRESS=127.0.0.1:8080 \
    ARKFLOW_HUB_STORAGE="$LAB/hub.sqlite" ARKFLOW_OPERATOR_TOKEN="$OP" \
    ARKFLOW_NODE_TOKEN="$ENROLL" "$BIN/arkflow-server" ) >"$LAB/hub.log" 2>&1 &
HUB_PID=$!
```

```bash validate=foreign reason="Create and run a local bootstrap config"
cat >"$LAB/node-a.yaml" <<'YAML'
health_check:
  enabled: false
  hub_urls: ["http://127.0.0.1:8080"]
  node_id: node-a
  observability: {enabled: false}
streams:
  - id: bootstrap
    input: {type: generate, context: '{"ready":true}', interval: 1s, batch_size: 1}
    pipeline: {processors: []}
    output: {type: drop}
YAML
( cd "$LAB" && exec env ARKFLOW_NODE_TOKEN="$ENROLL" \
    ARKFLOW_NODE_CREDENTIAL_FILE="$LAB/node-a.credential" \
    "$BIN/arkflow" --config "$LAB/node-a.yaml" ) >"$LAB/agent.log" 2>&1 &
AGENT_PID=$!
```

## 2. Open the console and find your node

In a second terminal at the same checkout, start the development console. Its API proxy points to the local Hub.

```bash validate=foreign reason="Local console"
cd console
npm ci
npm run dev -- --host 127.0.0.1 --port 5173 --strictPort
```

Open `http://127.0.0.1:5173`. If prompted, run `printf '%s\n' "$OP"` in the first terminal and enter that operator token only in the local console. In **Overview**, expand **node-a** and confirm it is online. No node? Check `"$LAB/agent.log"` and `"$LAB/hub.log"`. A 401 calls for the operator token, not the Agent enrollment token.

<ControlPlaneScreenshot step="fleet-online" alt="Overview with the online node-a expanded" />

## 3. Publish version A without Copilot

Open **Configuration**, select online **node-a**, choose **New blank YAML**, and paste the complete candidate below. The diff removes the bootstrap stream intentionally. **Validate**, **Publish**, then confirm the target. See the [step-by-step screenshots](/docs/operate/control-plane/console/#publish-a-node-configuration-without-copilot) for the controls.

```yaml validate=full
streams:
  - id: first-publish
    input: {type: http, address: "127.0.0.1:18991", path: /readings}
    pipeline:
      thread_num: 1
      processors:
        - type: json_to_arrow
        - type: sql
          query: SELECT id, value FROM flow WHERE value >= 20
        - type: arrow_to_json
    output: {type: stdout}
```

Open this release in **Rollouts**. Record its actual **configuration version ID** as A (not the rollout ID). Wait for a converged release and a successful node-a row reporting exactly that version before sending data. An offline node, pending acknowledgement or a mismatched version is not success.

<ControlPlaneScreenshot step="rollout-ack" alt="Converged release with the matching observed configuration version on the target" />

Send the two records below in the first terminal. HTTP success only means the request was received: inspect fresh Agent output. If the last row `[30,30]` is not visible yet, rerun **only `show_rows`**, not the input.

```bash validate=foreign reason="Send synthetic records and inspect stdout"
send_sample() {
  first_line=$(( $(wc -l <"$LAB/agent.log") + 1 ))
  for v in 20 30; do
    curl -fsS -o /dev/null -H 'Content-Type: application/json' \
      -d "{\"id\":$v,\"value\":$v}" http://127.0.0.1:18991/readings || return 1
  done
}
show_rows() {
  tail -n "+$first_line" "$LAB/agent.log" | jq -Rc 'fromjson? | select(type=="object" and has("id") and has("value")) | [.id,.value]'
}
send_sample && show_rows
```

## 4. Compare version B, then roll back

Start a new blank candidate. Paste the same complete configuration and change only `value >= 20` to `value >= 30`. Validate, publish and confirm again. Record the new configuration version as B; it must differ from A. Wait for node-a to report B, then run `send_sample && show_rows`.

In the configuration publication history for node-a, select the **recorded version A** and choose Rollback. Confirm the target, open the newly created rollout and wait for the node to report A again. Run `send_sample && show_rows` once more. See the [illustrated rollback](/docs/operate/control-plane/reconciliation/).

| Stage | Version actually reported by node-a | Fresh `[id,value]` rows |
| --- | --- | --- |
| First publish | A | `[20,20]`, `[30,30]` |
| Changed threshold | B | `[30,30]` |
| Rollback | A | `[20,20]`, `[30,30]` |

**Optional: target by label.** To extend the exercise, add a demo label to node-a in Overview. In Rollouts select the recorded version A and match the same label. Confirm that the preview contains only node-a before choosing whether to create the rollout; nodes joining later do not join an existing rollout. See [node labels and targeting](/docs/operate/control-plane/node-labels-and-targeting/).

<ControlPlaneScreenshot step="rollout-targets" alt="Label targeting with a preview of the matched node before rollout" />

## 5. Stop the demo

Stop the console with Ctrl+C in the second terminal. In the first, run `kill "$AGENT_PID" "$HUB_PID"` to stop this lab’s two processes. Its logs, SQLite store and node credentials remain in `"$LAB"`; do not share that directory. For multi-node selection see [node labels and targeting](/docs/operate/control-plane/node-labels-and-targeting/); for production use the [deployment guide](/docs/operate/control-plane/deploy/).
