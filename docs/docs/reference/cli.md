---
sidebar_position: 10
title: CLI reference
description: Every `arkflow` command, flag, and exit behavior.
---

# CLI reference

The `arkflow` binary is a single executable that runs streams and jobs from a
YAML configuration and ships discovery, scaffolding, and trial-run commands
for the component registry.

```bash
arkflow [OPTIONS] [COMMAND]
```

CLI commands write results to **stdout** and diagnostics to **stderr**.
To inspect the component list with `jq`, request JSON explicitly:
`arkflow components list --format json | jq .`. The default list is text.
For `arkflow --config stream.yaml --validate`, check the exit status (0 for
success); its success message is plain text, not JSON. On Unix, a write to
a closed pipe terminates the command quietly (status 141). Non-TTY output does not
use ANSI colors.

When running a pipeline with a `stdout` output, do not treat
`arkflow --config stream.yaml > run.out` as a JSONL file sink. Engine logs
share stdout by default. Set [`logging.file_path`](./configuration.md#logging)
to a separate writable file to keep logs apart from records. The graceful
shutdown summary still goes to stdout: even with JSON-encoded records, the
last line of `run.out` is a summary, not a JSON record.

## Run the engine

| Option | Description |
|--------|-------------|
| `-c, --config <FILE>` | Path to the YAML configuration file. `-` reads the profile from stdin (YAML). |
| `-v, --validate` | Validate the configuration and exit without starting the engine. |
| `--dry-run` | Compile only: print the compiled DAG summary (nodes, edges, component types) without running anything. |
| `--version` | Print the version and exit. |

```bash
# Run streams and jobs defined in the config
./target/release/arkflow --config config.yaml

# Deep-validate a config: parsing, stream ids, declared job graphs,
# duplicate ids, operator references, and configuration rules
./target/release/arkflow --config config.yaml --validate

# Compile-only view of the topology
./target/release/arkflow --config config.yaml --dry-run
```

`--validate` goes beyond deserialization: it checks stream id uniqueness,
validates every declared Job spec (graph structure and operator references),
and runs the engine's configuration rule checks. Success prints
`OK: config is valid` to stdout; failures print rustc-style diagnostics to
stderr — the offending line with three lines of context, a `^^^` caret under
the span, and a `did you mean 'kafka'?` suggestion when a component name is a
near miss of a registered type. This makes the flag suitable for CI pipelines
and admission hooks.

## `components list`

List every registered component, grouped by kind.

```bash
arkflow components list [--kind KIND] [--format FORMAT]
```

| Option | Description |
|--------|-------------|
| `-k, --kind <KIND>` | Filter by component kind: `input`, `output`, `processor`, `buffer`, `codec`, `temporary`. |
| `-f, --format <FORMAT>` | `text` (default, aligned columns) or `json` (machine-readable registry export). |

```bash
$ arkflow components list --kind codec
codec:
  json        JSON codec for parsing and serializing message payloads
  protobuf    Protobuf codec using a compiled .proto descriptor
  ...
```

The `json` format is the same registry export that backs the generated
[component inventory](./component-inventory.md), so scripts and the docs can
never disagree with the binary.

## `components show`

Print the configuration schema for one component.

```bash
arkflow components show <KIND> <NAME> [--format FORMAT]
```

| Argument | Description |
|----------|-------------|
| `<KIND>` | Component kind (required). |
| `<NAME>` | Registered component type name (required). |
| `-f, --format <FORMAT>` | `text` (default) or `json`. |

```bash
$ arkflow components show input kafka
kafka: Kafka input component for consuming messages from Kafka topics
kind: input
config_optional: no

Example:
{ ... pretty-printed config example ... }

Config schema:
{ ... JSON Schema for the component config ... }
```

Unknown names fail with the list of valid alternatives, e.g.
`Unknown input type: kafaka. Available input types: file, generate, http, kafka, ...`.

## `init`

Scaffold a runnable, commented config from a built-in template. Templates are
kept byte-identical to their governed [examples](https://github.com/arkflow-rs/arkflow/tree/main/examples),
so what you scaffold is exactly what the documentation describes.

```bash
arkflow init [TEMPLATE] [--dir DIR]
```

| Argument | Description |
|----------|-------------|
| `[TEMPLATE]` | `quickstart`, `cdc`, `iot-window`, or `dlq`. Omit to print the catalog. |
| `--dir <DIR>` | Target directory (default: the current directory). Existing files are never overwritten. |

```bash
$ arkflow init quickstart --dir demo
Created demo/quickstart.yaml
Next steps:
  arkflow --config demo/quickstart.yaml --validate
  arkflow --config demo/quickstart.yaml
```

Templates that need external services say so in the next-steps output (for
example `cdc` requires Kafka + Debezium); `quickstart` and `iot-window` are
zero-dependency and run immediately.

## `test`

Trial-run one stream in memory — no Kafka, no database, no sockets:

```bash
arkflow test -c <CONFIG> [--input <SAMPLE.jsonl>] [--max-rows N] [--format text|json]
```

| Option | Description |
|--------|-------------|
| `-c, --config <FILE>` | Single-stream config to compile and run (`-` reads stdin). |
| `--input <FILE>` | JSONL sample that replaces the stream's source. Without it, a local source component (`generate`, `memory`) drives the flow. |
| `--max-rows <N>` | Cap on captured output rows (default 20). |
| `--format <FORMAT>` | `text` (default) or `json` for one machine-readable trial report. |

For automation, `--format json` writes one document to stdout, with
`schema_version: 1`, `max_rows`, and a `streams` array. For each stream,
`rows_out` counts rows that reached the end of the **trial**; `sampled_rows`
counts the strings in `outputs`. Only a `stdout` sink captures samples. With 25 output
rows and `--max-rows 2`, `stdout` reports 25 and 2 with `truncated: true`;
a `drop` sink instead reports 25 and 0 with `truncated: false`. A successful filter can
return zero rows. A fatal trial sets `partial: true` and `error`, keeps
earlier results, and still exits 1. Errors before a report exists (such as
an invalid config) go to stderr without a JSON document. Always inspect
`skipped`: the report does not confirm external reads or writes.

The runner compiles the stream through the engine's own compiler, feeds rows
through the real processors, and reports captured output rows plus any
dead-lettered rows (the same seven-column DLQ envelope the engine uses).
Components that need external services are **honestly skipped and named**
(`test skipped: requires external service (kafka, source)`) — they are never
fake-executed. A kafka source combined with `--input` runs the pipeline over
the sample while stating the skip.

```bash
$ arkflow test -c trial.yaml --input sample.jsonl
stream trial: 3 row(s) in, 2 out, 0 dead-lettered
  out: {"value":3}
  out: {"value":5}
```

A fatal trial error exits with code `1`. The diagnostic goes to stderr and
identifies the physical line of a failing JSONL record, counting blank lines.
The summary and any output captured before the error stay on stdout; they
are partial results. Filtering a row, dropping it with `on_error: drop`, or
routing it with `on_error: dlq` does not by itself make a trial fail.

A processor without `on_error` fails on error unless `error_output` is
configured. The trial reports the rejected row count and marks the error
route as skipped; it does not emulate the live error sink, which receives
the failed batch in legacy mode or an envelope in structured-DLQ mode.

Without `--input`, local `generate` and `memory` runs keep each batch
delivered by the source. For example, `generate` with `count: 5` and
`batch_size: 2` delivers batches of 2, 2, and 1; a per-batch `COUNT(*)`
produces 2, 2, and 1. The trial never cuts a source batch in half to satisfy
its 10,000-row or 10,000-read limit. A batch that would cross the row limit
is rejected, and captured results from earlier batches remain visible.

With `--input`, the file replaces the source and is processed a row at a
time. The summary marks production batch boundaries as untested:
`COUNT(*)` over two sample rows can return 1 and 1 even if a live source
would deliver both in one batch. Success does not verify skipped stages,
connector delivery, acknowledgement, or checkpoint behavior.

## `completions`

Print a shell completion script covering subcommands and flags:

```bash
# zsh: place in your fpath and let compinit pick it up
arkflow completions zsh > ~/.zfunc/_arkflow

# bash
arkflow completions bash > /etc/bash_completion.d/arkflow

# fish
arkflow completions fish > ~/.config/fish/completions/arkflow.fish
```

Supported shells: `zsh`, `bash`, `fish`.

## `schema`

Print the JSON Schema (draft 2020-12) for the whole engine configuration.
Feed it to your editor for YAML auto-completion and hover docs — see
[IDE auto-completion](./ide-schema.md).

```bash
arkflow schema > arkflow.schema.json
```

## Exit behavior

| Invocation | Behavior |
|------------|----------|
| `components ...`, `schema`, `init ...`, `test ...`, `completions ...` | Prints results and exits immediately; no engine starts. |
| `--validate` | Validates the config, prints `OK: config is valid` on stdout (failures on stderr with source diagnostics), exits without starting the engine. |
| `--dry-run` | Validates and compiles, prints the DAG summary, exits without running. |
| `--config <FILE>` (default) | Validates the config, then starts the engine and blocks until shutdown. Ctrl+C/SIGTERM stops gracefully and prints one summary line of real counters: `summary: processed N messages, dlq M, elapsed Ts`. |
| Missing `--config` without a subcommand | Error on stderr: `missing --config <FILE> (or run a subcommand: components, schema, init, test, completions)`. |

| Exit code | Meaning |
|-----------|---------|
| `0` | Success. |
| `1` | Configuration load/validation failure or a runtime error. |
| `2` | Usage error (unknown flag/argument, clap parsing). |
| `141` | Exit by `SIGPIPE` — a downstream pipe (`\| head`, `\| jq -e`) closed early. Quiet by design; not a panic. |

## `arkflow-server`

The `arkflow-server` binary runs the control-plane Hub. Startup configuration
comes from environment variables plus an optional full configuration file
(`--config <FILE>`); the `migrate`, `backup`, and `restore` subcommands
manage the storage database.

### `--config <FILE>`

`--config` loads the full startup configuration from a YAML, JSON, or TOML
file (selected by file extension). The file covers every startup field,
including ones no environment variable can set (`api_prefix`, health paths,
`cors_origins`, `session_ttl_ms`, `lease_ttl_ms`, logging and observability):

```yaml validate=foreign reason="arkflow-server --config startup file; parsed by the server binary, not the engine parser"
# hub.yaml — full arkflow-server startup configuration
address: 0.0.0.0:8080
tls_cert: /etc/arkflow/hub.crt
tls_key: /etc/arkflow/hub.key
hub_storage: postgres://user:pass@db:5432/arkflow
node_token: ${env:ARKFLOW_NODE_TOKEN}
cors_origins:
  - https://console.example.com
logging:
  level: info
  format: json
observability:
  tracing:
    enabled: true
    endpoint: http://127.0.0.1:4318/v1/traces
    service_name: arkflow-hub
hub:
  operator_token: ${secret:OPERATOR_TOKEN}
ha:
  enabled: true
  lease_ttl_ms: 15000
  advertise_url: https://hub.example.com
ai:
  enabled: true
  api_base: https://api.openai.com/v1
  model: gpt-4o-mini
  api_key: ${secret:OPENAI_API_KEY}
  timeout_ms: 90000
  max_tool_rounds: 8
  requests_per_minute: 20
  burst: 5
```

Rules:

- **Precedence**: an environment variable that is explicitly set overrides
  the file; an unset variable falls back to the file value and then to the
  built-in default. Environment-only deployments behave exactly as before.
- **Secret references**: `${env:VAR}`, `${file:PATH}`, and `${secret:NAME}`
  are resolved while the file loads (same syntax as the engine config). A
  validation error after secret resolution never echoes the resolved value.
- **Unknown keys fail startup**, naming the key — a typo like `adress:` is
  caught instead of silently ignored.
- The `enabled` field is accepted but ignored: the standalone Hub always
  serves when invoked.
- Format syntax errors carry line information; field-level type errors do
  not (the document is validated as a whole after secret resolution).

### Startup environment variables

| Variable | Default | Description |
|----------|---------|-------------|
| `ARKFLOW_HUB_ADDRESS` | `127.0.0.1:8080` | Listen address for the Hub API. |
| `ARKFLOW_OPERATOR_TOKEN` | — | Operator token for human/admin API access. Supports the `role\|token` credential format; see [Hub authentication](../operate/control-plane/overview.md) and [Users and credentials](../operate/control-plane/users-and-credentials.md). |
| `ARKFLOW_NODE_TOKEN` | — | Shared bootstrap/break-glass token accepted on initial node enrollment (and already-enrolled nodes only when `ARKFLOW_ALLOW_SHARED_NODE_TOKEN_BREAK_GLASS=true` or Hub is volatile). |
| `ARKFLOW_HUB_INSECURE_LOCAL` | off | Set to `1`/`true`/`yes` to relax checks for local development only. |
| `ARKFLOW_HUB_STORAGE` | — | Storage backend spec: a SQLite path or a PostgreSQL URL. Required when HA is enabled and by the managed identity and per-node credential APIs. |
| `ARKFLOW_HUB_NODE_BOOTSTRAP_DISABLED` | off | Set to `1`/`true`/`yes` to block shared `node_token` enrollment; nodes must authenticate with pre-provisioned `arkn_` credentials. |
| `ARKFLOW_ALLOW_SHARED_NODE_TOKEN_BREAK_GLASS` | off | Set to `1`/`true`/`yes` to allow already-enrolled nodes to re-register with the shared `node_token` for emergency recovery. |
| `ARKFLOW_HUB_TLS_CERT` / `ARKFLOW_HUB_TLS_KEY` | — | TLS certificate and key paths for the Hub listener. |
| `ARKFLOW_HUB_TLS_CA` | — | PEM CA bundle for client certificate verification on the Hub listener. |
| `ARKFLOW_HUB_TLS_CLIENT_AUTH` | `agent_required` (when CA is set) | Hub client-auth policy: `agent_required` (client cert mandatory on `/api/v1/agent/*`), `required`, or `none`. |
| `ARKFLOW_AGENT_TLS_CA` / `ARKFLOW_AGENT_TLS_CERT` / `ARKFLOW_AGENT_TLS_KEY` | — | Agent HTTP client CA root and paired client cert/key (`cert` and `key` are all-or-none) for connecting to an mTLS Hub. |
| `ARKFLOW_NODE_CREDENTIAL_FILE` | — | Optional file path where an enrolled Agent atomically persists (`0600`) and reloads its Hub-issued `arkn_` per-node credential. |
| `ARKFLOW_HUB_HA_ENABLED` | off | Set to `1`/`true`/`yes` to enable lease-based HA. Requires `ARKFLOW_HUB_STORAGE` to be set; use a PostgreSQL URL for multi-instance HA (a SQLite path only logs a development-only warning). |
| `ARKFLOW_HUB_HA_LEASE_TTL_MS` | `15000` | Lease TTL in milliseconds; values below 1000 are rejected. |
| `ARKFLOW_HUB_HA_HOLDER_ID` | — | Explicit lease holder identity; by default one is generated from hostname, PID, and boot time. |
| `ARKFLOW_HUB_HA_ADVERTISE_URL` | — | Absolute `http(s)://` URL with a host that agents use to reach this Hub instance (multi-Hub discovery). |
| `ARKFLOW_LOG_LEVEL` | `info` | Hub log level (`trace`/`debug`/`info`/`warn`/`error`). |
| `ARKFLOW_OTEL_TRACING_ENABLED` | off | Set to `1`/`true`/`yes` to export Hub spans via OTLP/HTTP-JSON. |
| `ARKFLOW_OTEL_ENDPOINT` | `http://127.0.0.1:4318/v1/traces` | OTLP/HTTP-JSON span export endpoint. |
| `ARKFLOW_OTEL_SERVICE_NAME` | `arkflow` | Resource `service.name` on exported spans. Set it (e.g. `arkflow-hub`) when a collector also receives engine traces. |
| `ARKFLOW_AI_ENABLED` | off | Set to `1`/`true`/`yes` to enable the Hub AI Copilot (`ai_copilot` capability). Requires `ARKFLOW_AI_API_BASE` and `ARKFLOW_AI_MODEL`. |
| `ARKFLOW_AI_API_BASE` | — | OpenAI-compatible `http://` or `https://` base URL (requests target `{api_base}/chat/completions`). |
| `ARKFLOW_AI_MODEL` | — | Chat model name supporting OpenAI tool calling. |
| `ARKFLOW_AI_API_KEY` | — | Optional Bearer API key for the upstream LLM endpoint (omit for unauthenticated local Ollama/vLLM). |
| `ARKFLOW_AI_TIMEOUT_MS` | `90000` | Total orchestration timeout in milliseconds (minimum 1000). |
| `ARKFLOW_AI_MAX_TOOL_ROUNDS` | `8` | Maximum tool-calling loop iterations per request (minimum 1). |
| `ARKFLOW_AI_MAX_TOKENS` | `4096` | Optional `max_tokens` cap forwarded to the upstream model. |
| `ARKFLOW_AI_REQUESTS_PER_MINUTE` | `20` | Per-principal AI Copilot sustained request rate limit. |
| `ARKFLOW_AI_BURST` | `5` | Per-principal AI Copilot burst capacity. |
| `ARKFLOW_RATE_LIMIT_ENABLED` / `_PRINCIPAL_RPS` / `_PRINCIPAL_BURST` / `_NODE_RPS` / `_NODE_BURST` | `true` / `100` / `200` / `500` / `1000` | Per-credential rate limiting for the versioned API; full table in [rate limits](../operate/control-plane/rate-limits-and-quotas.md). |

The `RUST_LOG` environment variable, when set to parseable `EnvFilter`
directives (e.g. `RUST_LOG=info` or `arkflow=debug`), overrides the static
log level in both the engine and the Hub. Precedence:
`RUST_LOG` > `ARKFLOW_LOG_LEVEL` > `logging.level` (file) > default `info`.
An unparsable value warns on stderr and falls back to the static level. See
[Observability](../operate/observability.md#tracing) for the Hub tracing
behavior.

Identity-related variables that are not Hub startup basics — the OIDC
federation block (`ARKFLOW_OIDC_*`, including
`ARKFLOW_OIDC_MANAGED_USERS_ONLY`) — are documented in
[deployment](../operate/control-plane/deploy.md#oidc-jwt-federation).
The managed user directory and its credentials are documented in
[Users and credentials](../operate/control-plane/users-and-credentials.md).

### Usage errors

Unknown flags or stray arguments on the serve path, a missing `--config`
value, and an unreadable/unparseable/unknown-extension config file print a
message to stderr and **exit with code `2`** — an unknown argument never
silently starts the Hub.

### `migrate` subcommand

Migrates the Hub storage database from SQLite to PostgreSQL — the path you
take when moving a single-instance Hub (SQLite) to multi-instance HA
(PostgreSQL).

```bash
arkflow-server migrate --from sqlite:<path> --to postgres://<url>
```

On success it prints a per-table row report (`<table>: <rows> rows` ...
`migration complete: <n> rows total`) and exits `0`.

| Exit code | Behavior |
|-----------|----------|
| `0` | Migration completed. |
| `2` | Usage error: missing `--from`/`--to`, or `--from` not starting with `sqlite:`, or `--to` not starting with `postgres://`/`postgresql://`. |
| non-zero | Migration failed; the error is printed to stderr. |

## Related pages

- [Component inventory](./component-inventory.md) — generated from the same registry the CLI reads.
- [Top-level configuration](./configuration.md) — what `--config` accepts.
- [IDE auto-completion](./ide-schema.md) — use `arkflow schema` in your editor.
