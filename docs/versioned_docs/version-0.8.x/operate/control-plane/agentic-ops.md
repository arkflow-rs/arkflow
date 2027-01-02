---
sidebar_position: 17
description: Operate an ArkFlow Hub from external AI agents — install the arkflow-agent, wire it into Claude Code, Cursor or Codex over stdio MCP, and distinguish inspection, queued diagnostics and opt-in approval requests.
---

# Agentic Ops (external agents via MCP)

The local client exposes a **bounded stdio MCP server** so external coding agents — Claude
Code, Cursor, Codex — can inspect a fleet, validate configurations, submit
approval requests, and watch a rollout converge. The entry point is the
`arkflow-agent` binary: a standalone Rust client (JSON CLI + stdio MCP
adapter) with no interpreter, no LLM key and no listening service.

**How this differs from the [AI Copilot](/docs/operate/control-plane/ai-copilot):**
the Copilot lives *inside* the console, drafts proposals for a human to apply,
and shares the operator's session. `arkflow-agent` is the opposite posture: an
*external* agent process with its own credential, a strictly whitelisted tool
catalogue, and **no ability to change deployed configuration at all** — it can
only read, validate, and ask a human to route a change through the normal
[approval gate](/docs/operate/control-plane/reconciliation#configuration-approval-gate).

## Install the agent

Three ways to get the `arkflow-agent` binary. The agent version always
matches the ArkFlow release it ships with (from 0.8.0 on), so an agent 0.8.0
talks to a Hub 0.8.0.

**1. Install script** (Linux/macOS, x86_64/aarch64; no sudo):

```sh
# For a release that ships the agent, download and inspect its installer first.
version=v0.8.0
curl -fL "https://github.com/arkflow-rs/arkflow/releases/download/$version/install.sh" -o install.sh
# After inspecting install.sh, preview the target, then install:
sh install.sh --version "$version" --dir "$HOME/.local/bin" --dry-run
sh install.sh --version "$version" --dir "$HOME/.local/bin"
```

**2. Homebrew tap** (formula published by the release pipeline when the tap
is configured):

```sh
brew install arkflow-rs/tap/arkflow-agent
```

**3. From source** (any platform Cargo supports):

```sh
cd tools/arkflow-agent
cargo build --locked --release
```

## Configure the launcher

The agent reads four environment variables from its launcher (MCP host,
shell, or CI job). Pass the token through your secret store — never on the
command line, never in a config file checked into git.

| Variable | Default | Meaning |
| --- | --- | --- |
| `ARKFLOW_HUB_URL` | — | Hub origin, without `/api/v1`. HTTPS; plain HTTP only for `localhost`/loopback. |
| `ARKFLOW_TOKEN` | — | Operator bearer credential. A least-privileged one is enough: reads need `Read`, validation and approval submission need `Configure`/`manage_rollouts`. |
| `ARKFLOW_TIMEOUT_SECONDS` | `10` | Per-request timeout, 0.1–30 s. Requests are single-attempt: no retry, no redirect following. |
| `ARKFLOW_ALLOW_APPROVAL_REQUESTS` | unset | Opt-in. Only when set to `1` does the `request_config_approval` tool exist at all. |

## Wire up your MCP host

All three hosts run the agent as a newline-delimited **stdio MCP** subprocess
(the [official Rust MCP SDK](https://github.com/modelcontextprotocol/rust-sdk)
handles framing and version negotiation, including `2025-11-25`). Point the
command at the installed binary with the single argument `stdio`. Replace
`/absolute/path/to/arkflow-agent` below with the real path. For the script
install above, run `printf '%s\n' "$HOME/.local/bin/arkflow-agent"` in your
shell and copy its output; do not rely on the host expanding `~` or `$HOME`.

**Claude Code** — project-scoped `.mcp.json`:

```json
{
  "mcpServers": {
    "arkflow": {
      "command": "/absolute/path/to/arkflow-agent",
      "args": ["stdio"],
      "env": {
        "ARKFLOW_HUB_URL": "https://hub.example.com",
        "ARKFLOW_TOKEN": "<from your secret store>"
      }
    }
  }
}
```

**Cursor** — `~/.cursor/mcp.json`, same shape:

```json
{
  "mcpServers": {
    "arkflow": {
      "command": "/absolute/path/to/arkflow-agent",
      "args": ["stdio"],
      "env": {
        "ARKFLOW_HUB_URL": "https://hub.example.com",
        "ARKFLOW_TOKEN": "<from your secret store>"
      }
    }
  }
}
```

**Codex** — `~/.codex/config.toml`, TOML tables instead of JSON:

```toml
[mcp_servers.arkflow]
command = "/absolute/path/to/arkflow-agent"
args = ["stdio"]

[mcp_servers.arkflow.env]
ARKFLOW_HUB_URL = "https://hub.example.com"
ARKFLOW_TOKEN = "from-your-secret-store"
```

Ready-made fixture files for all three shapes (placeholders only, no real
tokens) live in the repository under `tools/arkflow-agent/acceptance/`, and
the Agent CI gate starts a real agent subprocess with each shape. These are
protocol fixtures, not runs inside the named host applications.

## Tool catalogue and permissions

Ten tools exist by default; the opt-in flag adds the eleventh. The catalogue
is a strict whitelist: there is **no** tool that approves, publishes, rolls
back, starts or stops anything, runs shell or arbitrary HTTP, or issues
credentials.

| Tool | Reads/does | Hub permission | Annotations |
| --- | --- | --- | --- |
| `fleet_status` | Hub state, version, stream counters | `Read` on the `node` collection | read-only, idempotent |
| `list_nodes`, `list_jobs` | One page of nodes / desired+observed job state | `Read` on the `node` / `job` collection respectively | read-only, idempotent |
| `list_approvals` | One page of approval-request metadata, filterable by status | `Read` + `config_approval` scope | read-only, idempotent |
| `get_operation` | One operation receipt | `Read` on the operation ID or its owning node | read-only, idempotent |
| `get_approval` | One approval request | `Read` on that `config_approval` | read-only, idempotent |
| `get_rollout` | One rollout with its targets | `Read` on that `rollout` | read-only, idempotent |
| `validate_job` | Validate a Job spec against explicit targets without starting it | `Configure` on the `job` collection | read-only, idempotent |
| `validate_node_config`, `diff_node_config` | Queue a **read-only** diagnostic on one node; fetch the receipt via `get_operation` | `Configure` on that node’s `configuration` | not read-only (queues work), not destructive |
| `request_config_approval` *(opt-in)* | Submit one approval request pinning a stored Hub version, explicit node list and batch size | `manage_rollouts` on the `config_approval` collection + Hub approval policy | not read-only, never decides |

Responses are **projected**: only allowlisted fields (ids, states, counts,
version observations, warning text) are relayed. Raw configuration bodies,
Job specs, plans, error bodies and HTTP headers never cross the boundary, and
any accidental appearance of the operator token in a response is replaced
with `[redacted]`.

## Safety model

- **No deployment or approval submission by default.** Inspections read state;
  node validation and diff may create diagnostic operations, but do not apply
  a configuration. Without `ARKFLOW_ALLOW_APPROVAL_REQUESTS=1` the approval
  request tool is absent from `tools/list`.
- **Request-only, never decision.** Even opt-in, the agent can only submit an
  approval request for a **pre-existing Hub config version**, explicit node
  ids (1–256, deduplicated) and a batch size (1–256). Approval, rejection and
  publication are performed by a *different* principal inside ArkFlow — the
  Hub enforces that the approver differs from the requester.
- **Single attempt, explicit ambiguity.** Every Hub call is one HTTP attempt
  with no retry and no redirects. A timeout or lost receipt returns a
  `transport_error` with a `correlation_id`. The agent (and the bundled
  [skill](https://github.com/arkflow-rs/arkflow/blob/main/tools/arkflow-agent/skills/arkflow/SKILL.md))
  forbids resubmitting an ambiguous submission — the request may already be
  pending or approved Hub-side.
- **Bounded sessions.** stdio sessions run calls serially with a 30-call /
  30-second budget; excess calls get a structured `rate_limited` error, and a
  cancelled queued call is never dispatched.
- **Same-version line.** The agent ships in the engine's release archives as
  a separate tarball (`arkflow-agent-<version>-<target>.tar.gz`) with its own
  checksum, and `ci/release/check-version.py` refuses a release whose agent
  version does not match the tag.

## Observe an approval and its rollout

Approval requests are gates, not outcomes. `get_approval` shows the request
status; only `get_rollout` shows deployment truth, per target:

- Rollout progress: `state`, `batch_size`, `current_batch`, `total_targets`.
- Per-target `state` plus **`observed_config_version`** — the node's own
  report of the version it is running.
- **Convergence** means: `rollout.state == "converged"` **and** every
  requested target reports the pinned version. An `approved` request, a
  created rollout, or the fact that you requested a version is not evidence
  of anything.
- With `batch_size=1` the first target must be observed on the pinned version
  before the rollout advances to the second; targets that are missing or
  mismatched are listed individually, never hidden behind a summary state.

## Reconcile an ambiguous submission

If a submission timed out or the receipt was lost, reconcile read-only:

1. Call `list_approvals` without a status filter, starting with
   `{"page":1,"page_size":25}`. Follow pages (use `total`); the request
   may already have been approved, rejected or expired.
2. Compare the pinned `config_version_id`, exact target set, `batch_size`,
   requester identity (`requester_id`) and submission time (`created_at_ms`).
   The error’s client `correlation_id` is not the Hub’s approval identifier.
3. Only follow a uniquely identified `request_id` with `get_approval`, then
   `get_rollout` if a `rollout_id` appears. If evidence is missing, the
   search is incomplete, or multiple candidates fit, report an unconfirmed
   or ambiguous match. **Do not pick one or resubmit**, even on an empty list.

## Troubleshooting

| Symptom | Likely cause | What to do |
| --- | --- | --- |
| `transport_error` + `correlation_id` | Hub unreachable or request timed out | Check `ARKFLOW_HUB_URL`; reconcile ambiguous submissions read-only. Do not resubmit. |
| `http_status: 401` | Token missing/wrong | Fix the launcher environment; the token never appears in output. |
| `http_status: 403` | Credential lacks the action (e.g. viewer calling a diagnostic) | Issue a least-privileged credential with the right action (see [users and credentials](/docs/operate/control-plane/users-and-credentials)). |
| `unknown_tool` on `request_config_approval` | Launcher did not set the opt-in | Set `ARKFLOW_ALLOW_APPROVAL_REQUESTS=1` in the launcher, not inside the agent session. |
| `rate_limited` | More than 30 stdio calls in 30 seconds | Wait; the budget refills with wall time. |
| `invalid_hub_response` / `response_too_large` | Hub returned something outside the projection or beyond 4 MiB | Report it; the agent never relays raw bodies. |
| `http_status: 400`, e.g. `invalid_approval_request` | The Hub rejected the request (such as a disabled approval policy or an unknown stored version) | Inspect the safe error code and status; the agent does not return the Hub’s raw error message. Ask the operator to check policy and inputs. |

## Host acceptance matrix

Agent CI verifies the stdio protocol and configuration shapes, not the host
applications themselves. The pinned-host release checks below are still pending.

| Host | Mechanism | Last verified version | Required release evidence |
| --- | --- | --- | --- |
| Claude Code | stdio MCP, `.mcp.json` project config | not recorded | fixed-version headless run and transcript |
| Codex | stdio MCP, `config.toml` tables | not recorded | fixed-version headless run and transcript |
| Cursor | stdio MCP, `mcp.json` | not recorded | fixed-version manual checklist (GUI host) |

Each verification walks the same path: tool discovery matches the catalogue
above, a read-only call succeeds, the approval-request tool is absent without
the opt-in, and an opt-in session submits exactly one request that a second
principal decides.

## Runbooks

### Runbook 1: read-only fleet inspection

```sh
arkflow-agent call fleet_status </dev/null
printf '%s\n' '{"page":1,"page_size":25}' | arkflow-agent call list_nodes
arkflow-agent call list_jobs </dev/null
```

Report what came back: fleet state, node states, desired vs observed job
state. Distinguish a partial page (`total` larger than the page) from the
whole fleet.

### Runbook 2: validate a candidate, then request approval

```sh
printf '%s\n' '{"node_id":"node-a","format":"yaml","content":"streams: []"}' \
  | arkflow-agent call validate_node_config
# Poll the receipt: only state=succeeded with a result is a report.
printf '%s\n' '{"operation_id":"op-example"}' | arkflow-agent call get_operation
# Only after a human confirms version, targets and batch size:
printf '%s\n' '{"config_version":"hub-v42","node_ids":["node-a","node-b"],"batch_size":1}' \
  | arkflow-agent call request_config_approval
```

The diagnostic does not apply anything; the validation receipt is not a Hub
version; the request is not an approval.

### Runbook 3: watch a rollout converge and reconcile

```sh
printf '%s\n' '{"rollout_id":"rollout-example"}' | arkflow-agent call get_rollout
# Poll within a deadline. Success requires rollout.state == "converged"
# AND each requested node appears once with the pinned observed_config_version.
# To inspect the ledger of known approved requests (not a lost receipt):
printf '%s\n' '{"status":"approved","page":1,"page_size":25}' \
  | arkflow-agent call list_approvals
```

Report the actual rollout state and list missing or mismatched targets. A
failed/cancelled rollout or a polling deadline is not success, even when some
observations match.

## Limits

- stdio MCP only: no HTTP MCP endpoint, no resources/prompts, no long-running
  tasks, no background polling. Hosts poll `get_rollout` on their own cadence.
- The agent is not in the engine's Cargo workspace and is never published to
  crates.io (`publish = false`); Windows targets are not built.
- Cursor is GUI-only and is not automated in CI; its verification is a fixed
  version manual checklist.
