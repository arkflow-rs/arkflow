# arkflow-wasm

Browser WASM sandbox for the ArkFlow engine: config parsing, deep
validation with precise error locations, JobSpec DAG export, and (L2)
the synchronous execute sandbox — by calling the **same** functions the
native binary uses (`configuration::validate_config`,
`stream_compiler::compile_engine_streams`, the real plugin builders via
`StreamJobAdapter`, the kernel's DLQ envelope builder), so there is no
second logic copy that could drift.

`capabilities()` truthfully declares the surface; the execute contract
(`run_pipeline` + the six hard limits + `RunResponse`) lives in
`docs/l2-execute-contract.md`. A build without the execute chunk
declares `execute: false` + a human-readable `degrade_reason` — there is
deliberately no third half-enabled state.

Feasibility findings and measurements: `docs/research/arkflow-wasm-spike.md`.
UI contract: ArkFlow UI SPEC v1.0.1 §4.1 (Live Playground).

## JSON interface (stable contract)

Every export takes/returns JSON strings and never throws: failures arrive
as `{ok: false, ...}` payloads (execution failures as the `RunResponse`
envelope).

### `parse_and_validate(yaml: string) -> string`

Uses the `arkflow --validate` parsing and graph path (syntax, stream/job
identity, spec and topology). Components without a browser builder check
required keys only; this does not establish connection or full query validity:

```json
{
  "ok": false,
  "errors": [
    { "message": "... at line 2 column 1", "line": 2, "column": 1 },
    { "message": "Unknown output type: kafka_missing", "line": null,
      "column": null, "path": "streams[0]" }
  ],
  "summary": { "streams": 1, "jobs": 0 }
}
```

`line`/`column` are precise for syntax errors (editor gutter) and `null`
for semantic errors (which carry the config `path` instead).

### `export_dag(yaml: string) -> string`

Single-stream documents only (the Playground surface). Multi-stream
documents are rejected, not merged:

```json
{
  "ok": true,
  "dag": {
    "id": "playground",
    "nodes": [
      { "id": "source", "kind": "source", "component": "generate",
        "label": "generate", "meta": { "stateful": false } }
    ],
    "edges": [ { "from": "source", "to": "sink" } ]
  }
}
```

`kind` mirrors the compiled `JobSpec` operator kinds; `component` is the
registry type-name (source/sink resolve through the spec's
source/sink declarations); `meta` carries `stateful`, the window
`key_field`, and `error_sink: true` for DLQ sinks.

### `capabilities() -> string`

```json
{ "execute": true, "validate": true, "dag": true, "version": "0.6.0",
  "components": [ { "kind": "input", "name": "generate", "deprecated": false, "support": "execute" } ],
  "execute_caps": {
    "operators": ["generate", "memory", "multiple_inputs", "drop", "stdout",
                   "arrow_to_json", "batch", "json_to_arrow", "sql", "session_window",
                   "tumbling_window", "debezium_json", "json", "__dlq_file", "__dlq_stream"],
    "limits": { "max_input_rows": 10000, "max_input_rows_hard": 100000,
                 "max_payload_bytes": 8388608, "timeout_ms": 5000,
                 "wasm_linear_memory_bytes": 268435456, "capture_rows": 1000 }
  } }
```

### `run_pipeline(config_yaml: string, input_jsonl: string) -> string`

The L2 execute sandbox: replays a single-stream config synchronously over
real engine components, enforcing the six contract limits. Dirty rows
dead-letter into the response's `dlq` array without interrupting the main
flow. See `docs/l2-execute-contract.md` for the full `RunResponse`
envelope and the error-code vocabulary.

## Browser support

`capabilities().components` is keyed by **kind and name**, not name alone.
`build.rs` reads only Stream components and required keys from the generated
inventory. Newly registered native components default to `structure`, never
`execute`. A valid configuration can still include `execution_blocker` in
`parse_and_validate`: it has a graph, not a runnable pipeline. Calling
`run_pipeline` directly in that case returns `UNSUPPORTED_OPERATOR`.

| Kind | Browser replay |
| --- | --- |
| Input | `generate`, `memory`, `multiple_inputs` with local children |
| Processor | `json_to_arrow`, `arrow_to_json`, `batch`, `sql` (limited SELECT, below) |
| Buffer | `memory` (compiler no-op), `tumbling_window` and `session_window` (ephemeral only) |
| Codec | `json`, `debezium_json` |
| Output | `stdout` (capture), `drop` (count only) |

Each replay has fresh state. Multiple inputs use the native child builders
and codecs with cooperative round-robin reads instead of background tasks.
A JSON Lines override replaces **one** source, never a fan-in. Generator
delays are skipped. Count-triggered batches and partial batches drain in
pipeline order. Stream windows use the kernel's processing-time operator
and in-memory state, with a finite source and an end-of-input flush; this
is not simulated event time, live timer pacing or durable processing.
`outputs[id].batches` counts deliveries as well as rows. An in-flight
buffer is bounded to 10,000 rows / 8 MiB of Arrow arrays.

**SQL subset (`processor/sql` only):** `SELECT *` or up to 64 columns
with optional `AS` aliases from `flow` (or `table_name`) and one
optional `WHERE` column comparison (`=`, `<>`, `!=`, `<`, `<=`, `>`, `>=`)
against a compatible numeric, string or boolean literal, or `IS [NOT] NULL`.
Queries are limited to 4096 bytes. The finite plan uses DataFusion's
sqlparser primitives and Arrow comparison, filter and projection kernels.
Host tests compare output with native DataFusion. This is not a full
SessionContext. A schema/type mismatch fails the run rather than
pretending to match no rows.

- **Per-batch aggregates:** `COUNT(*)`, `COUNT(column)`, `SUM`, `AVG`, `MIN`
  and `MAX`, optionally grouped by one Int64, Utf8 or Boolean column.
  Numeric functions accept Int64/Float64 only. Checked Int64 overflow
  fails explicitly. Use `batch` before SQL to combine individual messages;
  this is not a continuous or cross-batch aggregation.
- **Self-join:** qualified columns from two explicit aliases of the same
  current batch, with one inner equality condition (for example
  `FROM flow AS a JOIN flow AS b ON a.parent = b.id`). No host tables or
  other inputs. Keys must have matching supported grouping types; nulls
  never match. Input is limited to 1,024 rows, output to 10,000 pairs and
  8 MiB. Duplicate multiplicity and projected widths are checked before
  materializing pairs. Aggregate and join plans project up to 16 columns.
- **Display:** sample integers outside the JavaScript safe range are
  decimal strings; the Arrow values themselves are unchanged.
- **Native only:** independent tables, outer joins, compound filters,
  expression projections, distinct aggregates and multiple statements.

**Structure only:** native connectors, file/Protobuf descriptors, full SQL,
Python, VRL, schema registries, remote lookup and AI backends require
native dependencies or host services. The browser checks required top-level
keys and the compiled topology, not credentials, native query validity or connectivity.
`sliding_window` stays rejected. Jobs, WAL, temporary resources and durable
state are not replayed. Validation and execution run in a disposable Worker;
input overrides are kept out of share links. YAML itself is in the URL,
so never paste secrets.

## Build & CI

```sh
crates/arkflow-wasm/scripts/build-wasm.sh   # wasm32 build → wasm-bindgen → wasm-opt -Oz → gzip budget → Node smoke
```

This crate is a **standalone nested workspace**: its `Cargo.toml` is a
workspace root carrying its own `Cargo.lock` and the arrow-ipc
`[patch.crates-io]` entry. A `[patch]` cannot be target-conditional, so
keeping it in the main workspace would leak it into docker/cargo-chef
builds whose context lacks the fork's source; here it applies only to
this crate's own builds. `arkflow-core`/`arkflow-plugin` are consumed as
`path` dependencies (zero drift — same source the native binary runs),
and their manifests resolve `workspace = true` entries against the main
workspace, so versions stay in lockstep with mainline.

The module's linear memory is capped at 256 MiB at link time
(`.cargo/config.toml` wasm32 rustflags, `--max-memory`) so a missed
in-executor guard can only trap the Worker, never the tab.

The independent CI gate (`.github/workflows/wasm.yml`) runs the same
script plus the crate's native clippy and host tests (the main
workspace's jobs do not see nested members); it doubles as the mainline
wasm-drift alarm (a new C dependency escaping the feature partition turns
it red) and enforces the base chunk’s 2 MiB gzip budget. Binary output is
never committed. Download the `arkflow-wasm-chunks` artifact for the
bundler glue and optimized modules: `pkg/` contains the base engine and
`pkg-heavy/` contains the optional phase-2 engine.

Native builds are untouched: the per-target dependency tables re-arm the
mainline specs on non-wasm targets, and the `arrow-ipc` fork under
`patches/` only empties the `zstd` feature (the engine never exercises
zstd IPC compression).
