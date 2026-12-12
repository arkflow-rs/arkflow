#!/usr/bin/env node
// Real-WASM runtime smoke for arkflow-wasm (L1 contract).
//
// Loads the wasm-bindgen nodejs glue produced by scripts/build-wasm.sh and
// exercises the five contract states the CI wasm job guards — the same
// states crates/arkflow-wasm/tests/host_contract.rs covers natively:
//   1. valid YAML passes
//   2. syntax errors carry precise line/column
//   3. unknown components are rejected
//   4. deprecated components are rejected
//   5. export_dag matches the UI contract
// plus the capability declaration and the run_sample honesty guard.
//
// Usage: node ci/smoke.mjs target/arkflow-wasm/pkg-node
import { createRequire } from 'node:module';

const require = createRequire(import.meta.url);
const [, , glueDir] = process.argv;
if (!glueDir) {
  console.error('usage: node ci/smoke.mjs <path-to-pkg-node-glue-dir>');
  process.exit(2);
}

const { parse_and_validate, export_dag, capabilities, run_sample } = require(`${glueDir}/arkflow_wasm.js`);

const VALID = `logging:
  level: info
streams:
  - id: playground
    input:
      type: generate
      config:
        kind: text
        format: fixed
        size: 1
    pipeline:
      thread_num: 1
      processors:
        - type: json_to_arrow
    output:
      type: stdout
`;

const BROKEN = 'streams:\n\t- id: broken\n';

const UNKNOWN = `streams:
  - id: s
    input:
      type: kafka_missing
      config:
        topic: t
    pipeline:
      thread_num: 1
      processors: []
    output:
      type: stdout
`;

const DEPRECATED = `streams:
  - id: s
    input:
      type: generate
      config:
        kind: text
        format: fixed
        size: 1
    buffer:
      type: sliding_window
      window_size: 10
      interval: 1s
      slide_size: 5
    pipeline:
      thread_num: 1
      processors: []
    output:
      type: stdout
`;

let failures = 0;
function check(label, condition, detail) {
  if (condition) {
    console.log(`PASS ${label}`);
  } else {
    failures += 1;
    console.log(`FAIL ${label}\n  ${detail}`);
  }
}
const parseJson = (text) => JSON.parse(text);

// 1. Valid YAML passes with a summary.
const valid = parseJson(parse_and_validate(VALID));
check(
  'valid yaml',
  valid.ok === true &&
    valid.errors.length === 0 &&
    valid.summary?.streams === 1,
  JSON.stringify(valid).slice(0, 300),
);

// 2. Syntax errors carry the precise line/column for the editor gutter.
const broken = parseJson(parse_and_validate(BROKEN));
check(
  'syntax error line/column',
  broken.ok === false &&
    broken.errors[0]?.line === 2 &&
    broken.errors[0]?.column === 1,
  JSON.stringify(broken).slice(0, 300),
);

// 3. Unknown components fail deep validation with the config path.
const unknown = parseJson(parse_and_validate(UNKNOWN));
check(
  'unknown component',
  unknown.ok === false &&
    /unknown input/i.test(unknown.errors[0]?.message ?? '') &&
    unknown.errors[0]?.path === 'streams[0]',
  JSON.stringify(unknown).slice(0, 300),
);

// 4. Deprecated components are rejected (migration message from the compiler).
const deprecated = parseJson(parse_and_validate(DEPRECATED));
check(
  'deprecated component rejected',
  deprecated.ok === false &&
    (deprecated.errors ?? []).some((error) => /sliding_window/.test(error.message ?? '')),
  JSON.stringify(deprecated).slice(0, 300),
);

// 5. export_dag returns the UI contract shape.
const dag = parseJson(export_dag(VALID));
const nodes = dag.dag?.nodes ?? [];
const edges = dag.dag?.edges ?? [];
check(
  'dag export',
  dag.ok === true &&
    dag.dag?.id === 'playground' &&
    nodes.length === 3 &&
    nodes[0]?.id === 'source' &&
    nodes[0]?.kind === 'source' &&
    nodes[0]?.component === 'generate' &&
    nodes[1]?.component === 'json_to_arrow' &&
    nodes[2]?.id === 'sink' &&
    nodes.every((node) => ['id', 'kind', 'component', 'label', 'meta'].every((key) => key in node)) &&
    edges.length === 2 &&
    edges[0]?.from === 'source' &&
    edges[1]?.to === 'sink',
  JSON.stringify(dag).slice(0, 400),
);

// 6. Capabilities declare the L1 surface honestly.
const caps = parseJson(capabilities());
check(
  'capabilities',
  caps.execute === false && caps.validate === true && caps.dag === true &&
    Array.isArray(caps.components) && caps.components.length > 0,
  JSON.stringify(caps).slice(0, 300),
);

// 7. run_sample never fakes execution.
const run = parseJson(run_sample(VALID, '[{"a": 1}]'));
check(
  'run_sample rejects (no fake execution)',
  run.ok === false && /not available/.test(run.error ?? ''),
  JSON.stringify(run).slice(0, 300),
);

console.log(failures === 0 ? 'SMOKE OK' : `SMOKE FAILED (${failures})`);
process.exit(failures === 0 ? 0 : 1);
