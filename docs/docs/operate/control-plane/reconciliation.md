---
sidebar_position: 5
title: Reconciliation rollout and recovery
---

# Reconciliation rollout and recovery

Reconciliation should be enabled in stages. The durable Hub state is the
operator source of truth; a node report is observation and must not rewrite a
desired target.

## Rollout stages

1. **Observe-only**: persist reports and compare desired versus observed, but
   do not dispatch new Attempts. Inspect generation mismatches, stale nodes,
   and configuration-version drift.
2. **One node**: enable lifecycle reconciliation for a node with idempotent
   start/stop commands. Confirm that offline desired writes remain durable and
   reconnects converge the current generation.
3. **Configuration**: enable configuration apply/rollback after lifecycle
   convergence is understood. A configuration Intent is terminal only after
   the node reports the target version and every affected Stream satisfies its
   desired generation and state.
4. **Fleet**: expand gradually while watching blocked Intents, retry counts,
   lease expiries, and reconciliation latency.

In Rollouts, open the matching release. Compare the configuration version in its header with the observed version on the target row. If they differ, keep investigating.

<ControlPlaneScreenshot step="rollout-ack" alt="A converged rollout with node-a marked succeeded and an observed configuration version" />

## Failure and restart behavior

Temporary transport/node failures preserve desired state and schedule a
backoff retry. Permanent execution failures become `blocked` and require a
new generation, such as a corrected configuration or rollback. Placement
rejections fail closed the same way: a `split` placement whose target nodes
do not all advertise the `network_shuffle` capability and a data address is
rejected before dispatch, with no partial `job_start` sent. A dispatched
Attempt whose result is lost becomes `ambiguous`; the Hub does not blindly
replay it. A newer full report is required before a divergent Intent receives
another Attempt.

On Hub restart, persisted Intents and outbox rows are recovered. Queued work
may resume. An expired dispatched Attempt remains ambiguous until a fresh
Agent report establishes whether the target already took effect. This avoids
duplicating restart or other one-shot actions.

A newly launched managed Agent waits for its Hub before starting Streams. It
loads the latest durable start/stop targets and the last configuration proven
applied to that node. It does not apply queued or cancelled rollouts on startup
or replay one-shot actions. Update the Hub before restarting an Agent using this
protocol. An already-running Agent does not stop Streams merely because its Hub
connection drops.

After takeover, a Stop request can be confirmed by all current execution
nodes while an earlier execution node remains unavailable. The Job remains
`stopping`. Its Overview shows confirmed stop receipts, nodes still owing a
receipt, and execution nodes that cannot currently receive a stop command.
Expiry of a Hub lease is not proof that a remote process exited: a partitioned
Agent can still be running a kernel. When the earlier Agent is available again,
the Hub retries the existing stop; there is no need to issue another request.
If a node remains unavailable, restore its Hub connection so it can acknowledge
the stop. An Agent still connected during maintenance can receive an explicit
Stop for a Job it already owns; it remains unavailable for new placements.
The console disables Start while waiting. Direct Start and Restart requests
return HTTP 409 with code `job_stop_unconfirmed` and do not change the Job
generation. A repeated Stop while waiting reuses the same generation and receipts.
Replacing an existing Job or restoring a version is also rejected until its
stop is confirmed; these operations cannot erase the pending stop.
A new Job that has never run and a confirmed stopped Job may start
normally; this does not change Pause/Resume.

A rollout may advance one batch at a time, but it is only marked converged after
every target has reported the intended version in its current session. If a
target has not reported after re-registering, completion waits. If it reports a
different version, the rollout pauses and resume retries from the affected
batch. A completed rollout remains a historical record, not a live health check.

When a node's lease expires, the Hub moves its in-flight operations
(`queued`/`dispatched`/`acknowledged`/`running`) to the terminal
`NodeUnavailable` state with a `"Node lease expired"` error, and writes every
transition through to durable storage after releasing the in-memory locks. A
restarted Hub (or HA standby) therefore reloads those operations as
`NodeUnavailable` instead of resurrecting in-flight ghosts.

## Bounded control-plane state

Several control-plane surfaces carry explicit bounds so a misbehaving client
or a long-running fleet cannot grow Hub memory or storage without limit:

- **Rollout and approval targets** (`MAX_ROLLOUT_TARGETS = 256`, matching
  `MAX_NODES`): an oversized target list is rejected with
  `invalid_rollout` / `invalid_approval_request` before any durable write.
- **Hub job inventory** (`MAX_HUB_JOBS = 1024`): creating a new distinct Job
  at the cap fails closed with a capacity error; updating, upgrading,
  pausing, or stopping an existing Job always remains allowed.
- **Operation records**: each compute node keeps a bounded in-memory
  operation table (`MAX_OPERATIONS = 256`) for its lifecycle operations.
  Eviction considers terminal operations only, in oldest-completion order
  (never id order), and never evicts an in-flight (`queued`/`running`)
  operation; if every entry is in flight the table temporarily exceeds the
  bound and reclaims back under it as operations reach terminal states.

:::note

**Upgrading from a release without the target cap.** Target lists were never
length-checked before this bound existed (and never required the targets to
be registered), so pending approval requests and stored rollouts with more
than 256 targets can already exist. After the upgrade, approving such a
request fails repeatedly — it returns to pending with a failure note until it
is rejected or expires — and rolling back an oversized rollout fails the same
way. Find and settle them (reject, let expire, or re-submit with at most 256
targets) before or during the upgrade:

```sql
-- SQLite: pending approval requests over the cap
SELECT request_id, json_array_length(targets_json) AS targets
FROM cp_config_approval_requests
WHERE status = 'pending' AND json_array_length(targets_json) > 256;

-- SQLite: stored rollouts over the cap
SELECT rollout_id, COUNT(*) AS targets
FROM cp_rollout_targets
GROUP BY rollout_id HAVING COUNT(*) > 256;
```

On a PostgreSQL backend, replace `json_array_length(targets_json)` with
`jsonb_array_length(targets_json)`; the rest is identical.

:::

## Node labels and selector targeting

Nodes carry an optional operator-managed label map (`PUT /api/v1/nodes/{id}/labels`,
full replacement, at most 16 labels of 1-63 characters each). Labels are durable
Hub state: Agent re-registrations and Hub restarts never change them, and every
replacement is audited. The console exposes label editing on the fleet overview
and label-based rollout creation.

When you create a rollout (or submit one for approval), the target selection can
be an explicit node list **or** a label selector such as
`{"env": "prod", "tier": "edge"}`. Two operational rules follow from the
resolution semantics:

- The selector resolves **once, at creation or submission time**. Nodes that
  gain the label afterwards are not picked up; to include them, create a new
  rollout. Under the approval policy the pending request pins the resolved node
  set, so approving later cannot swap targets.
- Matching reads the durable node records, not the live registration map: a
  drained or stale node that still carries the label stays selected, and so
  does a node that has not yet re-registered after a Hub restart — exactly as
  if you had listed their ids explicitly. The rollout health gates decide
  whether and when that batch converges.

An empty resolution (`no_matching_nodes`) rejects the request outright.

## Planned node drain

Draining a node changes availability, not operator intent. The Hub should stop
dispatching new work to a draining node while retaining desired Stream state.
When the node returns online, registration/report events resume reconciliation
for the current generation. Operators who want Streams to remain stopped must
write an explicit stopped desired state.

## Configuration approval gate

Setting `control_api.approval_required: true` (with `approval_ttl_ms`,
default 24h) requires a second principal's approval before any configuration
rollout is created. Every creation path is gated — the batch creation route,
node-level apply, and rollback — and direct creation is rejected with an
explicit `approval_required` error pointing at the approval flow:

1. An operator submits `POST /config-approvals` pinning the configuration
   version, target nodes, and batch size. The submission validates the
   version and nodes but creates nothing.
2. A different principal (admin role — the `ApproveRollouts` action is not
   granted to the operator role) approves or rejects the request.
3. Approval creates the rollout with the approver as the recorded actor. A
   crash between the rollout creation and the approval marking is recovered
   by adoption: at most one rollout ever exists per request.

Rollback is exempt only when its target version was previously applied to
the affected nodes: rolling back to a version that was never applied is new
content riding the rollback path and is rejected.

**Segregation threat model:** the gate enforces two-principal four-eyes review
(`approver_id != requester_id`, with `ApproveRollouts` restricted to the
`admin` role) to prevent accidental self-approval and operator self-promotion.
Because the `admin` role holds both `ManageUsers` and `ApproveRollouts` (and
static `ARKFLOW_OPERATOR_TOKEN` is break-glass), the Hub does **not** defend in
software against a malicious admin — whether static, directory-managed, or
OIDC-authenticated — creating a second local user and credential to
self-approve. Detection relies on external review and alerting over the
actor-attributed audit trail (`user.create`, `credential.create`,
`config_approval.submit`, `config_approval.approve`). Any policy restricting
local user/credential issuance must be enforced externally by operators rather
than assumed as a Hub guarantee.

Two operational requirements follow from the design. A single static
operator credential resolves to one principal identity, so it **cannot
approve its own submission** — enabling the policy on a one-identity
deployment freezes publishing (the Hub logs a startup warning when it
detects this). Plan for at least two operator identities (structured
credentials or OIDC) before enabling the gate. Rejected and expired requests
are terminal; republishing submits a new request, which the console can
pre-fill from the rejected one.

## Rollback

Rollback is a new configuration Intent and generation. It does not delete the
failed version or rewrite the previous observed report. The operation remains
visible with its failure class and correlation ID, while the new version is
tracked independently until observed convergence.

In Configuration, use the Hub release history to select the known-good version, rather than the latest timestamp.

<ControlPlaneScreenshot step="config-history" alt="Configuration release history lists version IDs and rollback controls" />

Confirm the version and node, then open the new rollout. Rollback is another change; the old history remains. Replay the same known input to verify the old behavior is back.

<ControlPlaneScreenshot step="rollback-confirm" alt="Rollback confirmation identifies the previous version and target node" />
