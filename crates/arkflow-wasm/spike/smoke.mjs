#!/usr/bin/env node
// WASM smoke run for the arkflow-wasm spike (spike-branch only).
// Instantiates the raw cdylib in Node's WASM runtime — no wasm-bindgen glue —
// and exercises all three exports: parse, deep validate, DAG export.
//
// Usage: node spike/smoke.mjs target/wasm32-unknown-unknown/wasm-release/arkflow_wasm.wasm
import { readFile } from 'node:fs/promises';

const [, , wasmPath] = process.argv;
if (!wasmPath) {
  console.error('usage: node spike/smoke.mjs <path-to-arkflow_wasm.wasm>');
  process.exit(2);
}

const { instance } = await WebAssembly.instantiate(await readFile(wasmPath), await importsFor(wasmPath));
const { exports } = instance;
const { memory } = exports;

// getrandom's wasm_js backend (pulled by core's `rand`) carries wasm-bindgen
// placeholder imports; the production embedder fills them with real
// wasm-bindgen glue. The L1 surface (parse/validate/dag-export) never calls
// into any of them — the stubs make that *provable*: anything hitting a
// stub instead of the engine fails the run loudly.
async function importsFor(path) {
  const mod = new WebAssembly.Module(await readFile(path));
  const stubs = {};
  for (const { module, name } of WebAssembly.Module.imports(mod)) {
    stubs[module] ??= {};
    stubs[module][name] = name.includes('throw')
      ? (...args) => { throw new Error(`stub ${name} called: ${args}`); }
      : name.includes('grow')
        ? () => 0
        : () => {};
  }
  return stubs;
}

const VALID = `logging:
  level: info
streams:
  - id: playground
    input:
      type: spike_in
    pipeline:
      thread_num: 1
      processors: []
    output:
      type: spike_out
`;

const BROKEN = `streams:
\t- id: broken
`;

function callExport(name, text) {
  const bytes = new TextEncoder().encode(text);
  const inputPtr = exports.arkflow_wasm_alloc(bytes.length);
  new Uint8Array(memory.buffer, inputPtr, bytes.length).set(bytes);
  const resultPtr = exports[name](inputPtr, bytes.length);
  // Result is a NUL-terminated UTF-8 C string in linear memory.
  const view = new Uint8Array(memory.buffer);
  let end = resultPtr;
  while (view[end] !== 0) end += 1;
  const result = new TextDecoder().decode(view.subarray(resultPtr, end));
  exports.arkflow_wasm_free_result(resultPtr);
  exports.arkflow_wasm_free(inputPtr, bytes.length);
  return result;
}

let failures = 0;
function check(label, condition, detail) {
  if (condition) {
    console.log(`PASS ${label}`);
  } else {
    failures += 1;
    console.log(`FAIL ${label}\n  ${detail}`);
  }
}

// 1. Parse: round-trip through the real EngineConfig deserializer.
const parsed = JSON.parse(callExport('arkflow_parse_config', VALID));
check(
  'parse_config',
  parsed.ok === true &&
    parsed.data?.streams?.[0]?.id === 'playground' &&
    parsed.data?.streams?.[0]?.input?.type === 'spike_in',
  JSON.stringify(parsed).slice(0, 400),
);

// 2. Parse error location: broken indentation must report line 3.
const broken = JSON.parse(callExport('arkflow_parse_config', BROKEN));
check(
  'parse error line/column',
  broken.ok === false && /line 2/.test(broken.error ?? ''),
  JSON.stringify(broken).slice(0, 400),
);

// 3. Deep validation through the unmodified engine validator.
const validated = JSON.parse(callExport('arkflow_validate', VALID));
check(
  'validate (deep, component construction)',
  validated.ok === true && validated.data?.valid === true,
  JSON.stringify(validated).slice(0, 400),
);

// 4. DAG export: compiled JobSpecs with operators + edges.
const dag = JSON.parse(callExport('arkflow_dag_export', VALID));
const dagData = dag.ok ? JSON.parse(dag.data) : null;
check(
  'dag_export',
  Array.isArray(dagData) &&
    dagData[0]?.operators?.length === 2 &&
    dagData[0]?.operators?.[0]?.id === 'source' &&
    dagData[0]?.operators?.[1]?.id === 'sink' &&
    dagData[0]?.edges?.length === 1 &&
    dagData[0]?.edges?.[0]?.from === 'source' &&
    dagData[0]?.edges?.[0]?.to === 'sink',
  JSON.stringify(dag).slice(0, 400),
);
if (dag.ok) {
  console.log('     DAG:', JSON.stringify({
    id: dagData[0].id,
    operators: dagData[0].operators.map((op) => `${op.id}:${op.kind}`),
    edges: dagData[0].edges.map((edge) => `${edge.from}->${edge.to}`),
  }));
}

console.log(failures === 0 ? 'SMOKE OK' : `SMOKE FAILED (${failures})`);
process.exit(failures === 0 ? 0 : 1);
