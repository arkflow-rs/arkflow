---
sidebar_position: 16
description: Case — a selector-targeted rollout across a Hub-managed fleet.
---

# Fleet rollout case: Hub-managed nodes with a selector-targeted rollout.

Use an already registered fleet to target a rollout by label and verify which
nodes applied it. The registered example
[`examples/case_fleet_rollout.yaml`](https://github.com/arkflow-rs/arkflow/blob/main/examples/case_fleet_rollout.yaml)
(manifest name `case-fleet-rollout`) illustrates a single, disposable Agent with a
local Hub and Kafka broker. You do not need to run that YAML for this recipe:
the local tutorial already gives you a registered node and a saved configuration version.

## Prerequisites

- For a first run on one isolated machine, use the
  [fleet tutorial](/docs/get-started/control-plane-fleet). Its local demo is
  not a template for connecting separate hosts. Return here after step 4 and
  leave the console, Agent, and Hub running. Use the version A recorded there.
  Do step 5 (Stop the demo) only after finishing this recipe.
- For separate hosts, start with a fleet already configured according to the
  deployment guide: [TLS](/docs/operate/control-plane/deploy#tls) and
  [per-node credentials](/docs/operate/control-plane/deploy#node-identity-and-per-node-credentials).
  Each Agent needs its own unique node ID. Confirm the intended Agents are
  registered and reporting, and select a configuration version already validated
  for those targets. This recipe does not set up the network or enroll nodes.

## Steps

1. **Identify the target nodes** in the fleet overview. Record which node IDs
   should receive this rollout and which should remain unchanged.
2. **Check the labels** on those nodes. Use the
   [node-label guide](/docs/operate/control-plane/node-labels-and-targeting)
   to apply `tier=edge` to the intended group. In **Overview → Fleet health → All**,
   expand the nodes on every page. Check that the IDs showing `tier=edge` match
   your target list exactly (only `node-a` in the local tutorial).
3. In **Rollouts**, select the configuration version, choose **Label selector**, and
   enter `tier=edge`. The preview shows a **count**, not node IDs. Compare it with
   the number of IDs you checked (one in the tutorial). If it differs or labels
   have changed, recheck the nodes in **Overview** before creating the rollout.
4. **Verify the targets and watch convergence.** The Hub fixes the target set at
   creation. In the rollout detail, compare the listed node IDs with your target
   list and check that each node reports the target version.
5. **Verify the audit trail**: the label replacement and the rollout creation
   appear as actor-attributed records.

## Expected result

The edge fleet converges to the rolled-out configuration; the fleet overview
shows labelled nodes; the audit stream carries the label and rollout records.

## Verify and roll back

- Verify: `GET /api/v1/rollouts/{id}` shows all nodes converged; a test
  command (pause/resume) executes on one node.
- Roll back: use the rollout action (`rollback`) to a previously applied
  version; relabelling does not retract an in-flight rollout.

## Related pages

- [Fleet tutorial](/docs/get-started/control-plane-fleet)
- [Node labels and selector targeting](/docs/operate/control-plane/node-labels-and-targeting)
- [Hub HA and failover](/docs/operate/control-plane/ha-and-failover)
- [Production readiness](/docs/operate/production-readiness)
