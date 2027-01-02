---
title: Control Plane
description: Operate a fleet of ArkFlow nodes with the Hub — deployment, the web console, rollout orchestration, and recovery.
sidebar_position: 5
---

# Control Plane

The control plane turns a set of ArkFlow nodes into an operated fleet: a
**Hub** holds desired state and brokers commands, **Agents** run job slices
and report observations, and a **web console** gives operators one pane of
glass.

**New to the console?** Start with [your first publish and rollback](/docs/get-started/control-plane-fleet/): connect one node, publish manually, and verify rollback against its real output.

1. [Overview](./control-plane/overview.md) — architecture and the desired-state model.
2. [Deployment](./control-plane/deploy.md) — run the Hub, agents, and console.
3. [Web console](./control-plane/console.md) — a tour of every console view.
4. [Operations](./control-plane/operations.md) — day-2 operator workflows.
5. [Reconciliation and rollout](./control-plane/reconciliation.md) — how changes propagate safely.
6. [Agentic Ops](./control-plane/agentic-ops.md) — operate the Hub from external agents via the bounded MCP server.

Every console action is a documented HTTP route — see the
[API reference](../reference/api.md).

**Follow the screenshots:** [find a registered node](/docs/get-started/control-plane-fleet/), [edit, validate and publish a configuration](./control-plane/console.md#publish-a-node-configuration-without-copilot), [verify the node and roll back](./control-plane/reconciliation.md), or [trace an action](./control-plane/operations.md).
