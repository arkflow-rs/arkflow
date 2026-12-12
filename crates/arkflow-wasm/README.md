# arkflow-wasm

Browser WASM sandbox for the ArkFlow engine (L1): config parsing, deep
validation with precise error locations, and JobSpec DAG export — by
calling the **same** `arkflow-core` functions the native binary uses
(`configuration::validate_config`, `stream_compiler::compile_engine_streams`),
so there is no second logic copy that could drift.

L1 **never executes streams**: `run_sample` always rejects, and
`capabilities()` declares `execute: false`. A false execution result is
never produced; L2 (lazy-loaded execution chunk) will take over the
`run_sample` slot.

Feasibility findings and measurements: `docs/research/arkflow-wasm-spike.md`.
UI contract: ArkFlow UI SPEC v1.0.1 §4.1 (Live Playground).

## JSON interface (stable contract)

Every export takes/returns JSON strings and never throws: failures arrive
as `{ok: false, ...}` payloads.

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
{ "execute": false, "validate": true, "dag": true, "version": "0.6.0",
  "components": [ { "kind": "input", "name": "generate", "deprecated": false } ] }
```

### `run_sample(yaml: string, sample_json: string) -> string`

Always `{ "ok": false, "error": "execution is not available in this build (L1): ..." }`.

## Component whitelist

`src/registry.rs` declares the Playground's wasm-safe component subset.
The full plugin crate cannot compile to wasm yet (unconditional axum
base; see the spike report §3.2), so whitelisted components register
**construction stubs**: the deep validator proves component existence and
graph integrity, but component-specific configuration semantics are NOT
checked (that lands with L2's plugin targeting work). Deprecated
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
this crate's own builds. `arkflow-core` is consumed as a `path`
dependency (zero drift — same source the native binary runs), and its
manifest resolves `workspace = true` entries against the main workspace,
so versions stay in lockstep with mainline.

The independent CI gate (`.github/workflows/wasm.yml`) runs the same
script plus the crate's native clippy and host tests (the main
workspace's jobs do not see nested members); it doubles as the mainline
wasm-drift alarm (a new C dependency escaping the feature partition turns
it red) and enforces the gzip size budget (≤ 2.0 MB; measured 1.45 MB).
Binary output is never committed — CI uploads
`crates/arkflow-wasm/target/arkflow-wasm/pkg/` as the `arkflow-wasm-l1`
artifact for the docs-site build (S2-B).

Native builds are untouched: the per-target dependency tables re-arm the
mainline specs on non-wasm targets, and the `arrow-ipc` fork under
`patches/` only empties the `zstd` feature (the engine never exercises
zstd IPC compression).
