## Why

At main 20b64a0, crates/arkflow-wasm/src/registry.rs:165 admits builders
by bare name (so the two memory components collide), and
crates/arkflow-wasm/src/execute.rs:454 rejects even the batch processor.
docs/scripts/validate-playground-presets.mjs:55 stops after DAG export.
Consequently the shipped window example can pass CI but fail Run.

## What changes

- Derive typed browser capabilities and required-key checks from inventory.
- Drive finite local inputs, processing-time Stream windows, batched delivery
  and CDC using engine components. Keep state and data inside each Worker.
- Admit batch SQL projection/filter, aggregates and bounded self-joins and compare with native DataFusion.
- Test each preset at its advertised support level, including its final rows.

## Non-goals

No remote I/O, file descriptors, full SQL/VRL/Python runtime, durable state,
live timer simulation, Job scheduler, deprecated buffer revival, or larger
payload, time, memory or gzip ceilings.

## Capabilities

### New Capabilities

- browser-replay: typed support levels and bounded, local Stream playback.

## Impact

The nested wasm workspace, two browser clock sites, the window replay
constructor, plugin entry points, bilingual docs and the Playground.
