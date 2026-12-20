---
sidebar_position: 3
title: Web console
description: Tour of the ArkFlow web console — fleet overview, job DAG editor, rollouts, and runtime views.
---

# Web console

The console is the graphical front end to the Hub operator API. It ships in
the repository under `console/` as a Vite + React single-page application and
is served from a reverse proxy next to the Hub — see
[deployment](./deploy.md) for build and serving options.

## Views

| View | What it shows |
|------|---------------|
| **Overview** | Fleet health first: node up/down summaries, convergence state, and pointers into problem areas. |
| **Jobs** | The job catalog with desired vs. observed state, versions, pause phase, and lifecycle actions (start/stop, pause/resume, checkpoint, upgrade). |
| **Job editor** | A form-based editor for job specs with spec validation before submit. |
| **Job DAG** | A directed-graph orchestrator view of a job's operator graph — operator boundaries, partition routes, and stateful operators, mirroring `GET /api/v1/jobs/{id}/plan`. |
| **Rollouts** | Per-node rollout progress with pause, resume, cancel, and rollback actions. |
| **Runtime** | Live per-node stream state and convergence, backed by node reports. |
| **Components** | The component registry browser: every registered kind/type with its config schema and example, mirroring `arkflow components show`. |
| **Configuration** | Node configuration history, diffs, apply, and rollback. In Hub mode every action is routed through the selected node; drafts are a local-control-plane feature. |
| **Events** | The fleet event log (`GET /api/v1/events`, with the SSE stream for live updates), filtered and paginated server-side. |
| **Audit** | The fleet audit history (`GET /api/v1/audit`): accepted and rejected mutations with actor, target, node, and outcome, filterable by resource and paginated server-side. |
| **Users** | The managed user directory and credentials page (`/users`): users, roles, scopes, OIDC bindings, one-time credential issuance, rotation, revocation, and token revocation. Visible only in Hub mode to principals holding `manage_users` (admin). |
| **Settings** | Console preferences, connection settings, and the runtime bearer credential panel. |

## Reading the console the way the API works

The console is a thin client over the desired-state API, and its views make
the three resource views explicit:

- **Desired** — what you asked for (the intent you just saved).
- **Observed** — what the node last reported.
- **Convergence** — whether they agree (`in_sync`, `pending`, `applying`,
  `degraded`, `blocked`).

A green badge means converged, not "command succeeded": after you click an
action the console shows the pending operation until the matching node report
arrives. If a node is offline, actions are accepted (the Intent is durable)
and the view shows the operation as blocked until the node reconnects.

The console reports the fleet's High-Availability posture when the Hub
advertises it: the overview card shows the leadership role (leader or
standby) with the lease epoch and transition count. When every request is
rejected because the connected Hub is a standby (503 `hub_standby`), the
console replaces the generic stale banner with an explicit standby notice and
keeps polling, so the notice clears itself when that Hub wins the lease.
Diagnostics stay honest: the job detail view renders only gauges the API
actually measures, and the tasks tab distinguishes observed runtime state
from desired placement that has not been reported yet. The job editor exposes
the distributed-runtime spec fields — the `rescale` opt-in for redistributing
keyed state across a changed parallelism, and per-task `resources` requests
(`cpu_millicores`, `memory_bytes`) that participate in placement accounting —
as form controls, serializing both back to their absent form when cleared.

### Inspect a job and its recovery records

Select the job by ID. Node health and job state are separate: a healthy node can host a stopped job.

<ControlPlaneScreenshot step="jobs-catalog" alt="Jobs list containing sensor-hub-demo and its current state" />

Read both desired and observed state. Use the detail tabs for the plan, tasks, recovery and versions.

<ControlPlaneScreenshot step="jobs-detail" alt="Job detail for sensor-hub-demo with state, placement and detail tabs" />

Open Recovery to inspect the artifact used for pause or resume. An artifact ID is not a substitute for an observed running state.

<ControlPlaneScreenshot step="job-recovery" alt="Recovery tab for sensor-hub-demo with checkpoint and savepoint information" />

## Job pause and resume

The Jobs list and detail panel expose **Pause** on a converged running Job and
**Resume** on a paused one, together with a phase badge that keeps the
transition visible (`capturing`, `stopping`, `paused`, `resuming`) instead of
folding it into "stopped". While a pause or resume transition is in flight the
actions are disabled, and a paused row's task list shows tasks as not observed
rather than reporting a stale running state. The controls require the
`operate` action like start and stop. The confirmation explains that pausing
captures a recovery artifact before stopping and that resume replays events
processed after the artifact, and a rejected transition shows the server's
problem code (`pause_in_progress`, `job_already_paused`, `job_paused`,
`orchestration_in_progress`, …) verbatim. On a paused Job, `start` and
`restart` act as resume, and `stop` settles it as stopped. The Jobs filter
includes a `paused` option. See
[Streaming jobs → Pause and resume](../../build/jobs.md#pause-and-resume) for the
server-side semantics and the replay boundary.

Choose Pause for a running, converged job. Read the recovery and replay warning before confirming.

<ControlPlaneScreenshot step="job-pause-confirm" alt="Pause confirmation explains the recovery artifact and replay boundary" />

Wait for the paused phase. A click or an accepted request is not evidence that state capture and stopping completed.

<ControlPlaneScreenshot step="job-paused" alt="The job list shows the paused job and its Resume control" />

Choose Resume on the paused row. After confirmation, check observed state and convergence again before sending new work.

<ControlPlaneScreenshot step="job-resume-confirm" alt="Resume dialog for sensor-hub-demo describes replay" />

## Node maintenance actions

The overview cards expose three node actions for fleet maintenance. Each one
asks for confirmation before it fires:

- **Drain** (`POST /api/v1/nodes/{id}/drain`) evacuates the node's
  placements to other nodes — use it before taking a node offline.
- **Maintain** (`POST /api/v1/nodes/{id}/maintenance`) marks the node as in
  maintenance so placement stops assigning new work to it.
- **Resume** (`DELETE /api/v1/nodes/{id}/maintenance`) returns the node to
  active duty.

While a node is not `active`, its overview card shows the current state
(`draining` or `maintenance`) as a badge next to the node name.

Choose Maintain on the target node and confirm its ID in the dialog before changing scheduling.

<ControlPlaneScreenshot step="maintenance-confirm" alt="Node maintenance confirmation dialog for node-a" />

After maintenance is active, use Resume on that same record to return the node to scheduling. Maintenance is not the same as draining work.

<ControlPlaneScreenshot step="maintenance-state" alt="Expanded node in maintenance with the Resume action" />

## Navigation and URLs

Every view has its own URL path (`/`, `/runtime`, `/jobs`, `/configuration`,
`/rollouts`, `/approvals`, `/components`, `/events`, `/audit`, `/users`, `/settings`), so views can be
bookmarked, shared, and reached with the browser's back and forward buttons.
The selected compute node is stored as a `node_id` query parameter on the
current path and carries over when you switch views. Legacy links that used
the old `?page=` query parameter (for example `/?page=jobs`) redirect
automatically to the corresponding path and keep the remaining query
parameters.

Navigation reflects what the connected control plane actually serves. The
Jobs, Rollouts, Approvals, Audit, and Users views depend on Hub-only APIs; when
the console is connected to a local engine (`/system` capabilities lack
`fleet_aggregation`) those entries disappear from the navigation, their
direct URLs render an explainer naming the Hub requirement instead of an
error, and Settings hides its webhook management section. The Users entry is
additionally gated on the `manage_users` action, so non-admin principals never
see it. While the system
identity is still loading, the full navigation renders so nothing flashes
away at startup.

On the Events and Audit views, the filter values and page position live in
the URL query (`event_type`, `stream_id`, `correlation_id`, `node_id`,
`resource_id`, `page`, `page_size`): a copied link reproduces the exact
view, filtering and pagination execute on the server, and changing any
filter resets to the first page. The page size selector offers 25 / 50 /
100 rows.

## Identity and role-aware controls

`GET /api/v1/system` echoes the authenticated principal
(`principal: {id, roles, actions}` on both the Hub and the local plane), and
the console uses it directly: the header shows who you are (for example
`ops (operator)`), and every mutating control — stream lifecycle, publish and
rollback, job actions, rollout creation, approval decisions, node
maintenance, webhook management, and identity administration — is gated on the echoed action list. A
principal without the required action sees the control disabled with a
tooltip naming the missing permission, so a viewer session reads everything
but changes nothing. The echo comes from the same predicate the server uses
to authorize mutations; if a mutation is still rejected with 403 (for
example the role changed mid-session), the console shows a permission error,
never retries the mutation, and refreshes the identity. Against an older
control plane that does not echo a principal, the console keeps controls
enabled and marks the session identity as unknown rather than locking
everything.

## Users and credentials {#users-and-credentials}

On a durable-storage Hub the console exposes a standalone **Users** page
(`/users`), listed in the navigation only for principals holding the
`manage_users` action (admin). It is the console-side equivalent of the
[user and credential API](../../reference/api.md#users-and-credentials):

- **Users**: list the directory, create a user (id, display name, role, scopes
  edited item by item, optional OIDC subject), edit it, disable or enable it,
  and delete it. Every mutating action goes through the standard confirmation
  dialog.
- **Credentials**: inspect credential metadata (id, label, created/expiry/
  revocation timestamps) without ever seeing stored hashes. Issuing a
  credential shows the plaintext token exactly once, with a copy action and an
  explicit "shown only once" warning — the console cannot retrieve it again,
  and the only recovery is rotation. Rotation shows the replacement token the
  same way; a `DELETE` revocation is idempotent (the `200` body carries
  `{"revoked": bool}` but is not needed by the UI).
- **Revoke tokens**: invalidates a user's federated JWTs and browser sessions;
  managed credentials stay valid and are revoked or rotated individually.
- Rejected operations display the server's problem code verbatim
  (`last_admin_required`, `credential_limit`, `oidc_subject_conflict`,
  `identity_store_unavailable`, …); a `403` follows the usual
  permission-downgrade path.

The page is gated twice: Hub mode (the local engine has no user directory) and
a `/system` principal echo that includes `manage_users`. Everyone else sees no
navigation entry; a direct visit renders the Hub-requirement explainer, and a
request from a lower-privileged principal fails with the server's
`403 forbidden`.

### Runtime bearer credentials

The console no longer requires a token at build time. When the API answers
`401` and no OIDC login flow is configured, the shell prompts for a bearer
credential; the **Settings** page keeps a runtime credential panel with
**switch credential** / **clear credential** controls. The entered token is
kept in `sessionStorage` — never `localStorage` — so it disappears when the
tab closes and is not shared across tabs. `VITE_API_TOKEN`, when present, only
acts as the initial default; clearing the runtime credential falls back to it.
When OIDC login is enabled the normal redirect-to-login flow takes precedence,
and the runtime prompt is not used.

## Publish a node configuration without Copilot

1. In **Configuration**, select an online node. With the `configure` permission,
   choose **New blank YAML** and paste a complete configuration, or **Import YAML**
   from a local file (up to 1 MiB). The Hub accepts up to 2 MiB for the entire
   UTF-8 JSON request, including escaped quotes and line breaks. A reverse proxy
   may set a lower limit. The active snapshot stays read-only: the console never
   copies its masked values into the candidate.
2. Preview the candidate beside the active snapshot. The candidate is temporary:
   leaving the page or switching nodes discards it. Unlike a standalone draft,
   it is not saved on the Hub.
3. Click **Validate** to check this exact content on the selected node. Correct
   reported errors and replace any redaction markers with the original values
   or secret references. Editing the candidate requires validation again.
4. Choose **Publish** and confirm the target. This replaces the entire node
   configuration; omitted streams may stop. The usual Hub approval policy
   still applies. **Discard candidate** returns to the read-only snapshot without publishing.

Under Configuration, select the node you intend to change. The following screens use node-a.

<ControlPlaneScreenshot step="config-choose-node" alt="The Configuration view lists an online node with a link to read its configuration" />

Choose New blank YAML or import a file. Paste the complete intended configuration, not just the changed field.

<ControlPlaneScreenshot step="config-candidate" alt="Temporary candidate editor with YAML and validation controls" />

Open the difference preview. Read the active snapshot on the left and the proposed content on the right. Check for streams unintentionally omitted.

<ControlPlaneScreenshot step="config-preview" alt="Side-by-side active snapshot and proposed YAML for sensor-readings" />

Validate the exact content you are about to publish. Editing the candidate invalidates that check.

<ControlPlaneScreenshot step="config-validated" alt="Candidate editor after node validation with Publish available" />

Check the target in the confirmation dialog. Accepting the dialog queues a change; it is not an acknowledgement from the node.

<ControlPlaneScreenshot step="publish-confirm" alt="Publish confirmation names node-a and warns that omitted streams may stop" />

After publishing, [inspect the rollout](./reconciliation.md) and its observed node version. Do not stop at the submission toast.

## AI Copilot

When connected to a Hub that advertises `"ai_copilot"` in `/system`
capabilities, the console header shows an **AI Copilot** toggle that opens a
slide-over assistant drawer whose conversation stays in browser
`sessionStorage` across route navigation. In local standalone mode or on Hubs
with AI disabled, the drawer and all page-level AI buttons are hidden.

- **Contextual triggers**: **Configuration**, **Jobs** / **Job editor**, and
  **Events** include context buttons (**AI Generate / Fix**, **AI Build DAG**,
  **AI Assist**, **AI Diagnose**) that open the drawer with the active node,
  job, draft, or error attached. Authoring controls are gated on `Configure`.
- **Proposal-only workflow**: Copilot never executes mutations directly.
  Validated `stream_config` cards load into an editable local candidate on
  **Configuration** (with client-side diff preview against the node snapshot,
  without touching local-only `/configuration/draft`) where node validation
  still gates **Publish**; validated `job_spec` cards import directly into the
  **Job DAG** canvas and require `/jobs/validate` before submit; diagnostic
  cards link to the target view for manual operator confirmation.

## When to use the console vs. the API

- **Console**: day-to-day observation, single job lifecycle changes, rollout
  monitoring, and incident triage (events + runtime + audit in one place).
- **API**: automation, GitOps-style configuration delivery, and anything you
  need to reproduce — every console action is a documented route in the
  [HTTP API reference](../../reference/api.md).

## Theme

The console ships with a dark theme (default) and a light theme built on the
same design tokens. The theme selector in the top bar offers **Dark / Light /
System**; **System** follows your operating system preference. The choice is
persisted in `localStorage` (key `arkflow.console.theme`) and applied before
first paint, so reloading never flashes the wrong theme.

Destructive and lifecycle-changing actions are confirmed with an in-app
dialog (focus is contained, `Esc` cancels, `Enter` confirms), outcomes arrive
as toast notifications, and tables show skeleton rows while data is loading.

## Interface language

The console user interface ships with English and Simplified Chinese
(简体中文) translations. On first load the console picks the language from
your browser (`navigator.language`; any `zh*` locale selects Chinese),
falling back to English. The language selector in the top bar
(**中文 / English**) switches immediately and persists the choice in
`localStorage`, so it survives reloads. Date and number formatting follow
the selected language.

Backend-returned messages (API errors, event payloads) are displayed as
received and are not translated by the console.

## Inspect a component configuration

Open Components to inspect an entry before editing a candidate. The example belongs to that component, not to the active node configuration.

<ControlPlaneScreenshot step="component-detail" alt="Component inspector showing the selected registry entry and its configuration fields" />

## Console walkthrough

The screenshots pair light and dark themes for each workflow. They are
regenerated whenever the console UI changes (see `docs/DOCUMENTATION.md`).

**Fleet overview (workbench)** — control-plane posture, node health, and
aggregate metrics at a glance:

![Console overview in dark theme: fleet health cards, an online node with labels and capabilities, and aggregate kernel metrics](/img/console/overview-dark.png)

![Console overview in light theme: the same fleet health view rendered for light mode](/img/console/overview-light.png)

**Jobs list** — desired-state delivery jobs with per-node convergence:

![Jobs page in dark theme listing delivery jobs with desired state, generation, and convergence badges](/img/console/jobs-list-dark.png)

![Jobs page in light theme listing the same jobs](/img/console/jobs-list-light.png)

**Users (RBAC)** — the managed identity directory with roles, scopes, and
credential actions:

![Users page in dark theme showing managed users, their roles, and credential management actions](/img/console/users-rbac-dark.png)

![Users page in light theme showing the same directory](/img/console/users-rbac-light.png)

**Events** — the live fleet event stream (registrations, rollouts,
operations):

![Events page in dark theme showing a live-tailing fleet event stream with type and actor filters](/img/console/events-dark.png)

![Events page in light theme showing the same stream](/img/console/events-light.png)

**Approvals** — the configuration approval queue:

![Approvals page in dark theme showing the configuration approval queue with decision actions](/img/console/approvals-dark.png)

![Approvals page in light theme showing the same queue](/img/console/approvals-light.png)

## Related pages

- [Control-plane operations](./operations.md) — the workflows this console drives.
- [Node labels and selector targeting](./node-labels-and-targeting.md) — label editing and rollout targeting.
- [Secrets and approvals](./secrets-and-approvals.md) — approval decisions and audit.
- [Troubleshooting](../troubleshooting.md) — symptom-first diagnosis when the console cannot reach the Hub.

## Security notes

The console is a static bundle that holds no secrets beyond what you enter;
it authenticates to the Hub with operator tokens over your reverse proxy. A
bearer token entered at runtime lives in `sessionStorage` for the tab's
lifetime and is never written to `localStorage` or the URL. The one-time
credential reveal renders the plaintext from that single issuance response —
the console cannot fetch it again. Keep both the Hub API and the console behind
an authenticated, protected network boundary — do not expose token-bearing
deployments to the public internet (see [deployment](./deploy.md)).
