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

Same parse + deep validation as `arkflow --validate` (syntax, stream/job
identity, spec + graph checks, component construction dry-run):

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
  "components": [ { "kind": "input", "name": "generate", "deprecated": false } ],
  "execute_caps": {
    "operators": ["generate", "memory", "json_to_arrow", "arrow_to_json",
                   "stdout", "drop", "__dlq_file", "__dlq_stream"],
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

## Component registry

`src/registry.rs` declares the Playground's component whitelist. The L2
subset (`generate`, `memory`, `stdout`, `drop`, `json_to_arrow`,
`arrow_to_json`, `json` codec) registers the **real plugin builders** —
the plugin's wasm-safe base compiles for wasm32 since its axum/tower
http stack moved behind the native-only target table (see the plugin's
Cargo.toml WASM divergence notes and the spike report §3.2) — so browser
validation constructs real components and execution drives them. The
rest of the whitelist keeps construction stubs: the deep validator
proves component existence and graph integrity only. Deprecated
components (`sliding_window`) register rejecting builders.

`tests/registry_alignment.rs` aligns the whitelist against the generated
`docs/reference/component-inventory.json` (v3) — the drift alarm.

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
it red) and enforces the gzip size budget (≤ 2.0 MB; L2 measured
1.59 MB). Binary output is never committed — CI uploads
`crates/arkflow-wasm/target/arkflow-wasm/pkg/` as the `arkflow-wasm-l1`
artifact for the docs-site build (S2-B).

Native builds are untouched: the per-target dependency tables re-arm the
mainline specs on non-wasm targets, and the `arrow-ipc` fork under
`patches/` only empties the `zstd` feature (the engine never exercises
zstd IPC compression).
