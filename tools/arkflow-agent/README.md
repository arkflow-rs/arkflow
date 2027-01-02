# ArkFlow Hub client for agents

A standalone Rust client library and the `arkflow-agent` binary. No interpreter,
LLM key or additional listening service is needed. Its Cargo workspace and lockfile
are separate from the engine, console and 0.7.0 release packages. It targets the Hub’s
[operator API](../../docs/docs/reference/api.md), **not** the compute-node Agent protocol.

## Try a read

Set `ARKFLOW_HUB_URL` to the Hub origin, without `/api/v1`, and inject a
least-privileged operator bearer via `ARKFLOW_TOKEN` in the environment. Do
not put the token on the command line or in an MCP conversation. Use HTTPS;
HTTP is accepted only on `localhost`, `127.0.0.1` or `[::1]`.

```sh
export ARKFLOW_HUB_URL=http://127.0.0.1:8080  # replace with your local Hub's origin
# Set ARKFLOW_TOKEN via your secret manager or launcher.
cd tools/arkflow-agent
cargo build --locked
export PATH="$PWD/target/debug:$PATH"
arkflow-agent list
arkflow-agent call fleet_status </dev/null
printf '%s\n' '{"page":1,"page_size":25}' | arkflow-agent call list_nodes
arkflow-agent call list_jobs </dev/null
```

The CLI takes a single JSON object from stdin, prints JSON to stdout and exits
nonzero for argument, transport or API errors. Business flags like `valid:
false` are part of a *successful read*, not an HTTP error. Paged reads fetch one
page only (default 25, maximum 100); inspect `total`, `page` and `page_size`.
Rust callers can use `HubClient::execute(Command)` for a typed `model::Reply`,
or `HubClient::call(name, json)` for the same projected JSON as the CLI.

## Default agent skill

The bundled [ArkFlow skill](skills/arkflow/SKILL.md) teaches a host agent when
to inspect, validate, ask a human, and observe. It uses the same Rust binary
via the JSON CLI above or the stdio MCP setup below; it grants no permissions
and does not automatically connect to a Hub.

To enable it in a project, copy the bundled `skills/arkflow/` directory to
`.claude/skills/arkflow/` for [Claude Code](https://code.claude.com/docs/en/skills)
or `.agents/skills/arkflow/` for [Codex](https://developers.openai.com/codex/skills/),
relative to the target project root. Open the project in the host and ask:
“Show the first three registered ArkFlow nodes without changing anything.”
The binary and its launcher environment still need to be configured.

## MCP host

Configure your host’s stdio command as the absolute path to the compiled
`arkflow-agent` binary with arguments `["stdio"]`. Pass the
origin and token through the host’s environment/secret store. This is
[newline-delimited stdio MCP](https://modelcontextprotocol.io/specification/2025-11-25/basic/transports),
not an HTTP MCP endpoint. The [official Rust MCP SDK (`rmcp`)](https://github.com/modelcontextprotocol/rust-sdk)
handles framing, version negotiation (including `2025-11-25`) and dispatch. The
adapter lists the enabled tools and returns the same JSON in
`structuredContent` and a text content block. Standard output is reserved for
protocol messages. Hub calls run serially with bounded admission; the server does not
offer resources, prompts, long-running MCP tasks, or background polling. A
cancelled queued call is not dispatched; cancellation after dispatch begins
does not undo a Hub operation. Do not retry an ambiguous submission; reconcile it using read-only tools.

## Validate, request approval, observe

| Operation | What the result establishes |
| --- | --- |
| `fleet_status`, `list_nodes`, `list_jobs` | Hub-reported fleet, registered nodes, and desired **and** observed job state. Job specs are omitted. |
| `validate_job(spec,node_ids)` | Checks a Job spec on explicit target IDs. Inspect `valid`, `nodes`, `warnings`, `missing_node_ids`, and `all_requested_compatible`. The Hub may return HTTP 200 and `valid:false`, or `valid:true` with no matching nodes. No Job is created. |
| `validate_node_config(node_id,format,content)` | Submits a diagnostic command to one node; it does not register a config version. A 202/queued receipt is **not** validation success. Use `get_operation(operation_id)` with the returned `id` (not a command ID). |
| `diff_node_config(node_id,from_version,to_version)` | Compares two **node-local** configuration versions. Like node validation, this may initially just return a queued operation. The result reports whether contents differ, not the contents. |
| `get_operation(operation_id)` | For these two diagnostics, only a terminal `succeeded` plus its `result` is a report. A successful validation operation can still have `result.valid:false`; `errors[].path` is shown without raw messages. |
| `request_config_approval(config_version,node_ids,batch_size)` | **Opt-in only**. Creates a request pinned to one preexisting **Hub** version, an explicit list of nodes and batch size. A 201/pending request is not approval, publication or rollout success. |
| `get_approval(request_id)`, `get_rollout(rollout_id)` | Follow the Hub’s request status. If the Hub supplies a rollout ID, read its state and each target’s **observed_config_version**. A requested version, or `approved` on its own, does not confirm the nodes applied it. |
| `list_approvals(status?,page?,page_size?)` | Read one page of approval-request **metadata** (`pending`/`approving`/`approved`/`rejected`/`expired`); omit the status filter when reconciling a lost receipt (see below). Metadata only; never a submission entry point. |

Example: with a synthetic YAML candidate, validate first and read the
diagnostic receipt, then request *separate human approval* for a **known,
previously stored Hub version** only if the operator has established that it
is the intended content. Node-local version IDs/diffs and validation receipts
are **not** Hub publication IDs and do not prove a candidate matches a stored
version. This tool does not stage versions.

```sh
printf '%s\n' '{"node_id":"node-a","format":"yaml","content":"streams: []"}' \
  | arkflow-agent call validate_node_config
# Use the actual id from the receipt instead of op-example.
printf '%s\n' '{"operation_id":"op-example"}' | arkflow-agent call get_operation
# Only after the human confirms version, targets and batch size:
printf '%s\n' '{"config_version":"hub-version-example","node_ids":["node-a"],"batch_size":1}' \
  | ARKFLOW_ALLOW_APPROVAL_REQUESTS=1 arkflow-agent call request_config_approval
# Use the actual request_id, and rollout_id when the Hub supplies it.
printf '%s\n' '{"request_id":"approval-example"}' | arkflow-agent call get_approval
printf '%s\n' '{"rollout_id":"rollout-example"}' | arkflow-agent call get_rollout
```

**Trust boundaries.** By default there is no approval-submission tool. Node
validation/diff can still queue a diagnostic; they and Job validation require
`configure`, even though they do not change deployed configuration. Approval
submission requires `ARKFLOW_ALLOW_APPROVAL_REQUESTS=1` at launcher startup,
Hub `manage_rollouts` on the `config_approval` collection, and the Hub approval policy enabled. Have the MCP host
prompt a human for the exact version, targets and batch before invoking it.
The opt-in enables *requesting*, never *deciding*. A separate authorized
principal must decide in ArkFlow. No execute, direct publish, rollback,
approval decision, arbitrary HTTP, shell, credential issuance or agent
heartbeat tool exists. Hub errors remain errors: there is no fallback if the
policy is off, storage/version is missing, or the caller has insufficient
permissions.

Only allowlisted response fields are relayed. Raw candidate content, specs,
plans, error bodies and HTTP headers are not returned. IDs, node observations
and warning text are still operational data intended for a trusted local
operator. Requests have a 10-second request timeout (configure
`ARKFLOW_TIMEOUT_SECONDS=0.1..30`), a 2 MiB request and 4 MiB response limit,
and exactly one attempt. No redirected requests are followed. If submission
times out or returns an ambiguous failure, **do not resubmit**.
Page through `list_approvals` without `status`. Compare `config_version_id`,
the exact target set, `batch_size`, `requester_id` and submission time
(`created_at_ms`). The transport error’s correlation ID is not a Hub approval
ID. Use `get_approval` only for a uniquely identified request. If evidence is
insufficient or several candidates match, report the ambiguity; do not pick
one or retry.

Run the native entrypoint tests from this directory: `cargo test --locked`.
They start only a loopback HTTP fixture, invoke separate CLI and MCP
subprocesses, and never use a deployment token, real LLM, or production Hub.
