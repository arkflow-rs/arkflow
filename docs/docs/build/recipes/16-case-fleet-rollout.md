---
sidebar_position: 16
description: Case — a selector-targeted rollout across a Hub-managed fleet.
---

# Fleet rollout case: Hub-managed nodes with a selector-targeted rollout.

Try label targeting in an isolated, single-node demo. For an existing fleet,
select exact node IDs instead. The registered example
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
2. **Choose how to target the rollout.** In **Rollouts**, enter the configuration version:
   - **Fresh, isolated demo with only `node-a` ever registered:** use the
     [node-label guide](/docs/operate/control-plane/node-labels-and-targeting)
     to label `node-a` with `tier=edge`. Choose **Label selector** and enter
     `tier=edge`. The preview should show one registered node; stop if it does not.
   - **Existing fleet or reused Hub storage:** choose **Pick nodes** and check
     only the IDs on your target list. If an intended ID is missing, stop and
     check its registration; do not substitute a selector.
3. **Before you submit:** Overview and
   the selector preview show currently registered nodes. The Hub resolves a
   selector against stored labels, including nodes that have not re-registered
   after a restart. A matching preview count does not guarantee the target IDs.
   - If approval is off, select **Create rollout**.
   - If approval is required, select **Submit for approval**. This creates a
     pending request, not a rollout. In **Approvals → Pending**, a different
     authorized approver (not the requester) compares the pinned node IDs with
     your target list. If they differ, do not approve. If they match, select **Approve** and confirm. Once the rollout
     is created, find its ID on the approved request under **All**.
4. **Verify the targets and watch convergence.** In the rollout detail, compare
   the listed IDs with your target list and check that each node reports the target version.
5. **Verify the audit trail:** look for the rollout creation and, if you changed
   labels in the demo, the label replacement.

## Expected result

The selected nodes report the target configuration version. In the single-node
demo, the rollout detail lists only `node-a`.

## Verify and roll back

- Verify: `GET /api/v1/rollouts/{id}` shows all nodes converged; a test
  command (pause/resume) executes on one node.
- After convergence, the rollout detail no longer offers **Rollback**. To restore
  a previous configuration, create a new rollout with its saved version ID. Use
  **Pick nodes** and select the exact IDs from the original rollout detail;
  do not re-evaluate a label selector that may now match different nodes. Follow
  the same approval policy and verify those nodes report the restored version.

## Related pages

- [Fleet tutorial](/docs/get-started/control-plane-fleet)
- [Node labels and selector targeting](/docs/operate/control-plane/node-labels-and-targeting)
- [Hub HA and failover](/docs/operate/control-plane/ha-and-failover)
- [Production readiness](/docs/operate/production-readiness)
