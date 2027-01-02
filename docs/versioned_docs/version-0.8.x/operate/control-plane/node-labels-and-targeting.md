---
sidebar_position: 14
description: Label nodes and target rollouts with selectors.
---

# Node labels and selector targeting

Nodes carry an optional operator-managed label map. Rollouts can target an
explicit node list or a **label selector**, which lets you describe intent
("all production edge nodes") instead of maintaining node ids.

**Use when:** you need to roll out configuration to a changing subset of nodes,
or you want the console and API to describe targets by environment and tier.

## Semantics you must know

- Labels are **durable Hub state**, not agent-local config. Agent
  re-registrations and Hub restarts never change them.
- `PUT /api/v1/nodes/{node_id}/labels` performs a **full replacement**; it does
  not merge. Send the complete map every time.
- At most **16 labels**, each key/value 1–63 characters.
- Every replacement is **audited** with scalar metadata.
- A selector resolves **once, at creation or approval-submission time**. Nodes
  that gain the label afterwards are not picked up; create a new rollout to
  include them. Under the approval policy the pending request pins the resolved
  node set, so approving later cannot swap targets.
- Matching reads durable node records, not the live registration map: a drained
  or stale node that still carries the label stays selected, as does a node that
  has not re-registered after a Hub restart.
- An empty resolution (`no_matching_nodes`) rejects the request outright.

## Prerequisites

- `manage_nodes` for label replacement; `manage_rollouts` for rollout creation.
- The Hub has durable storage (labels and selector resolution are persisted).
- A naming convention agreed with the fleet: for example `env` (`prod`,
  `staging`), `tier` (`edge`, `core`), `region`, `pool`.

## Steps

1. In the signed-in console, open **Overview**, expand the intended node by ID,
   and choose **Labels**. The editor opens with that node's current labels.
2. Keep every label that should remain, and add or update `tier=edge` on its
   own line. Select **Confirm** to replace the complete label map. Reopen
   **Labels** for the same node and check the saved values.
3. In **Rollouts**, choose **Label selector** and enter the label pairs. For API
   requests, supply the selector instead of `node_ids`. If you must specify exact
   IDs before submitting, use **Pick nodes** instead. An empty match is rejected.
4. Submit according to the approval policy:
   - **Approval off:** select **Create rollout**.
   - **Approval required:** select **Submit for approval**. This creates a pending
     request, not a rollout. In **Approvals → Pending**, a different authorized
     approver (not the requester) checks the pinned IDs against the intended
     nodes. Do not approve a mismatch.
     If they match, select **Approve** and confirm. Once the rollout is created,
     the approved request under **All** shows its rollout ID.
5. After creation, open that rollout in **Rollouts** and verify the node IDs and
   convergence in its detail view.

The selector preview counts currently registered nodes; it does not list every
ID that can match the stored labels.

<ControlPlaneScreenshot step="rollout-targets" alt="Rollout form with the staging and edge label selector and matched node" />

## Verification

- `GET /api/v1/rollouts/{id}` lists the resolved nodes and their convergence.
- The audit stream contains the label replacement (`node.labels` or the
  rollout's actor-attributed record).
- A test rollout to a single labelled node converges before you widen the
  selector.

## Rollback

- **Relabel and create a new rollout.** Selectors are evaluated at creation
  time, so a running rollout keeps its pinned set even if you change labels.
- To stop a rollout, use the rollout action (cancel/rollback) rather than
  relabelling nodes — relabelling does not retract an in-flight batch.
- Removing labels is a full replacement with the remaining map (`{}` clears
  all labels); it affects future selectors, not existing rollouts.

## Failure modes

| Symptom | Cause | Fix |
| --- | --- | --- |
| `no_matching_nodes` | Selector matches no durable node | Check label spelling and that nodes are labelled. |
| A target is missing from a created rollout | Its stored labels did not match when the target list was fixed. Re-registration does not clear labels. | Check the node ID and saved labels. For a new rollout, correct the labels or pick the intended nodes by ID. |
| Rollout targets a drained node | Matching reads durable records by design | Drain state does not remove labels; use an explicit list or wait. |
| Label update had no effect on a rollout | Selector resolved earlier | Create a new rollout. |

## Related pages

- [Reconciliation: node labels and selector targeting](/docs/operate/control-plane/reconciliation#node-labels-and-selector-targeting)
- [Secrets and approvals](/docs/operate/control-plane/secrets-and-approvals)
- [Control-plane operations](/docs/operate/control-plane/operations)
- [Console walkthrough](/docs/operate/control-plane/console)
