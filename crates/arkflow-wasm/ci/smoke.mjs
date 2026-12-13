#!/usr/bin/env node
// Real-WASM runtime smoke for arkflow-wasm (L1 contract).
//
// Loads the wasm-bindgen nodejs glue produced by scripts/build-wasm.sh and
// exercises the contract states the CI wasm job guards — the same states
// crates/arkflow-wasm/tests/host_contract.rs and tests/execute.rs cover
// natively:
//   1-5. L1: valid YAML / line-column errors / unknown + deprecated
//        components / DAG export shape
//   6. capabilities: execute:true + execute_caps (l2-execute-contract.md)
//   7-10. L2: real row execution, dead-letter routing, input_jsonl data,
//        INPUT_LIMIT + UNSUPPORTED_OPERATOR structured errors.
//   11. own-source codec dead-letter split (contract §source-codec).
//
// Usage: node ci/smoke.mjs target/arkflow-wasm/pkg-node
import { createRequire } from 'node:module';

const require = createRequire(import.meta.url);
const [, , glueDir] = process.argv;
if (!glueDir) {
  console.error('usage: node ci/smoke.mjs <path-to-pkg-node-glue-dir>');
  process.exit(2);
}

const { parse_and_validate, export_dag, capabilities, run_pipeline } = require(`${glueDir}/arkflow_wasm.js`);

const VALID = `logging:
  level: info
streams:
  - id: playground
    input:
      type: generate
      context: '{ "sensor": "temp_1", "value": 21.5 }'
      interval: 1s
      count: 3
    pipeline:
      processors:
        - type: json_to_arrow
    output:
      type: stdout
`;

// L2 execute fixture: a dirty row dead-letters while clean rows flow.
const DLQ_FIXTURE = `streams:
  - id: dlq-shape
    input:
      type: memory
      messages:
        - '{"sensor": "temp_1", "value": 21.5}'
        - 'definitely-not-json'
        - '{"sensor": "temp_2", "value": 22.0}'
    pipeline:
      processors:
        - type: json_to_arrow
    output:
      type: stdout
    error_output:
      type: drop
`;

// L2 execute fixture: the SOURCE CODEC's dlq policy on the component
// own-source path (the Playground's runPipeline(yaml, '') shape) — bad
// payloads dead-letter via the codec stage and never reach the output.
const CODEC_DLQ_FIXTURE = `streams:
  - id: codec-dlq
    input:
      type: memory
      messages:
        - '{"sensor": "temp_1", "value": 21.5}'
        - 'definitely-not-json'
      codec:
        type: json
        on_error: dlq
    pipeline:
      processors: []
    output:
      type: stdout
    error_output:
      type: drop
    dlq:
      max_payload_bytes: 65536
`;

const BROKEN = 'streams:\n\t- id: broken\n';

const UNKNOWN = `streams:
  - id: s
    input:
      type: kafka_missing
      config:
        topic: t
    pipeline:
      processors: []
    output:
      type: stdout
`;

const DEPRECATED = `streams:
  - id: s
    input:
      type: generate
      context: 'hello'
      interval: 1s
    buffer:
      type: sliding_window
      window_size: 10
      interval: 1s
      slide_size: 5
    pipeline:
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

// 6. Capabilities declare the L2 surface: execute:true REQUIRES
// execute_caps (l2-execute-contract.md §1 — the frontend treats the pair
// as a drift signal).
const caps = parseJson(capabilities());
const limits = caps.execute_caps?.limits ?? {};
check(
  'capabilities (execute:true + execute_caps)',
  caps.execute === true && caps.validate === true && caps.dag === true &&
    caps.execute_caps != null &&
    limits.max_input_rows === 10000 &&
    limits.max_input_rows_hard === 100000 &&
    limits.max_payload_bytes === 8 * 1024 * 1024 &&
    limits.timeout_ms === 5000 &&
    limits.wasm_linear_memory_bytes === 256 * 1024 * 1024 &&
    limits.capture_rows === 1000 &&
    Array.isArray(caps.components) && caps.components.length > 0,
  JSON.stringify(caps).slice(0, 400),
);

// 7. run_pipeline: the hello flow executes real rows through the real
// json_to_arrow component and captures the sample.
const run = parseJson(run_pipeline(VALID, ''));
check(
  'run_pipeline executes rows',
  run.status === 'ok' &&
    run.outputs?.playground?.rows === 3 &&
    run.outputs?.playground?.sample?.[0]?.sensor === 'temp_1' &&
    run.error == null,
  JSON.stringify(run).slice(0, 300),
);

// 8. Dirty rows dead-letter without interrupting the main flow.
const dlqRun = parseJson(run_pipeline(DLQ_FIXTURE, ''));
check(
  'run_pipeline dead-letters dirty rows',
  dlqRun.status === 'ok' &&
    dlqRun.outputs?.['dlq-shape']?.rows === 2 &&
    Array.isArray(dlqRun.dlq) && dlqRun.dlq.length === 1 &&
    /json_to_arrow/.test(dlqRun.dlq[0]?.stage ?? '') &&
    dlqRun.dlq[0]?.code === 'transform_error' &&
    dlqRun.dlq[0]?.row_ref === 2 &&
    (dlqRun.dlq[0]?.ts ?? 0) > 0,
  JSON.stringify(dlqRun).slice(0, 400),
);

// 8b. Own-source codec route (contract §source-codec, v1.1): the input
// component's isolating decoder emits marker rows for bad payloads; the
// executor dead-letters them (on_error: dlq) before the graph — they
// never leak into the output as __arkflow_row_* columns.
const codecDlqRun = parseJson(run_pipeline(CODEC_DLQ_FIXTURE, ''));
check(
  'run_pipeline own-source codec dlq splits marker rows',
  codecDlqRun.status === 'ok' &&
    codecDlqRun.outputs?.['codec-dlq']?.rows === 1 &&
    codecDlqRun.outputs?.['codec-dlq']?.sample?.[0]?.sensor === 'temp_1' &&
    !JSON.stringify(codecDlqRun.outputs).includes('__arkflow_row_') &&
    Array.isArray(codecDlqRun.dlq) && codecDlqRun.dlq.length === 1 &&
    /codec:/.test(codecDlqRun.dlq[0]?.stage ?? '') &&
    codecDlqRun.dlq[0]?.code === 'parse_error' &&
    codecDlqRun.dlq[0]?.row_ref === 2 &&
    (codecDlqRun.dlq[0]?.ts ?? 0) > 0,
  JSON.stringify(codecDlqRun).slice(0, 400),
);

// 9. User data through run_pipeline's input_jsonl + hard input limit.
const jsonlRun = parseJson(run_pipeline(VALID, '{"v": 10}\n{"v": 20}'));
check(
  'run_pipeline takes input_jsonl',
  jsonlRun.status === 'ok' && jsonlRun.outputs?.playground?.rows === 2,
  JSON.stringify(jsonlRun).slice(0, 300),
);
const manyLines = Array.from({length: 100001}, (_, i) => `{"v": ${i}}`).join('\n');
const limitRun = parseJson(run_pipeline(VALID, manyLines));
check(
  'run_pipeline rejects beyond the hard input bound (INPUT_LIMIT)',
  limitRun.status === 'error' &&
    limitRun.error?.code === 'INPUT_LIMIT' &&
    limitRun.outputs == null,
  JSON.stringify(limitRun).slice(0, 300),
);

// 10. Out-of-phase-1 shapes fail with structured UNSUPPORTED_OPERATOR.
const windowRun = parseJson(run_pipeline(DEPRECATED, ''));
// (sliding_window is deprecated → validation rejects it first; use the
// window fixture through the L2 preflight instead)
const WINDOW_FIXTURE = `streams:
  - id: win
    input:
      type: generate
      context: 'x'
      interval: 1s
    buffer:
      type: tumbling_window
      interval: 10s
    state:
      backend: embedded_kv
      durability: ephemeral
    pipeline:
      processors: []
    output:
      type: stdout
`;
const windowShapeRun = parseJson(run_pipeline(WINDOW_FIXTURE, ''));
check(
  'an unbounded window needs a finite input',
  windowShapeRun.status === 'error' &&
    windowShapeRun.error?.code === 'UNSUPPORTED_OPERATOR' &&
    windowShapeRun.outputs == null,
  JSON.stringify(windowShapeRun).slice(0, 300),
);
check('sliding_window stays rejected', windowRun.status === 'error');

for (const [type, duration] of [['tumbling_window', 'interval'], ['session_window', 'gap']]) {
  const yaml = WINDOW_FIXTURE.replace('interval: 1s', 'interval: 1s\n      count: 3')
    .replace('tumbling_window', type).replace('interval: 10s', duration + ': 10s');
  const replay = parseJson(run_pipeline(yaml, ''));
  check(type + ' drains the real kernel at EOF', replay.status === 'ok' &&
    replay.outputs.win.rows === 3 && replay.outputs.win.batches === 1, JSON.stringify(replay));
}

const LOCAL = `streams:
  - id: local
    input:
      type: multiple_inputs
      inputs:
        - type: memory
          name: inserts
          messages: ['{"op":"c","after":{"id":1}}', '{"op":"c","after":{"id":3}}']
          codec: {type: debezium_json}
        - type: memory
          name: deletes
          messages: ['{"op":"d","before":{"id":2},"after":null}']
          codec: {type: debezium_json}
    pipeline:
      processors:
        - {type: batch, count: 2, timeout_ms: 1000}
        - type: arrow_to_json
    output: {type: stdout}
`;
const replay = parseJson(run_pipeline(LOCAL, ''));
check('multiple_inputs + Debezium + partial batch', replay.status === 'ok' &&
  replay.outputs.local.rows === 3 && replay.outputs.local.batches === 2 &&
  replay.outputs.local.sample[1].id === 2 && replay.outputs.local.sample[1].op === 'd' &&
  replay.outputs.local.sample[2].id === 3, JSON.stringify(replay));

const selected = LOCAL.replace('type: batch, count: 2, timeout_ms: 1000', 'type: sql, query: SELECT id AS event FROM flow WHERE id >= 2');
const filtered = parseJson(run_pipeline(selected, ''));
check('bounded SQL filters and projects real Arrow columns', filtered.status === 'ok' &&
  !filtered.dlq?.length && filtered.outputs.local.rows === 2 &&
  JSON.stringify(filtered.outputs.local.sample) === '[{"event":2},{"event":3}]', JSON.stringify(filtered));
const sqlStream = (query, count = 5, size = 2) => `streams:
  - id: sql_check
    input:
      type: generate
      interval: 1s
      count: ${count}
      batch_size: ${size}
      context: '{"k":1,"n":4503599627370497}'
    pipeline:
      processors:
        - type: json_to_arrow
        - type: sql
          query: ${query}
    output: {type: stdout, codec: {type: json}}
`;
const grouped = parseJson(run_pipeline(sqlStream('SELECT k, COUNT(*) AS events, SUM(n) AS total FROM flow GROUP BY k'), ''));
const totals = grouped.outputs?.sql_check?.sample ?? [];
check('SQL groups honor batch boundaries and preserve wide integers', grouped.status === 'ok' &&
  totals.map(row => row.events).join(',') === '2,2,1' &&
  totals[0].total === '9007199254740994' && totals[2].total === 4503599627370497, JSON.stringify(grouped));
const join = 'SELECT a.k AS lhs, b.k AS rhs FROM flow AS a INNER JOIN flow AS b ON a.k = b.k';
const joined = parseJson(run_pipeline(sqlStream(join, 3, 3), ''));
check('batch self-join preserves duplicate matches', joined.status === 'ok' &&
  joined.outputs.sql_check.rows === 9 && joined.outputs.sql_check.sample.every(row => row.lhs === 1 && row.rhs === 1),
  JSON.stringify(joined));
const expanded = parseJson(run_pipeline(sqlStream(join, 101, 101), ''));
check('reject join pair expansion before materialization', expanded.status === 'error' &&
  expanded.error?.code === 'PROCESSOR_ERROR' && /10000 result pairs/.test(expanded.error.message) &&
  expanded.outputs == null, JSON.stringify(expanded));

const remote = LOCAL.replace('type: batch, count: 2, timeout_ms: 1000', 'type: sql, query: SELECT count(DISTINCT id) FROM flow');
const validation = parseJson(parse_and_validate(remote));
const refusal = parseJson(run_pipeline(remote, ''));
check('native-only stage validates structure, does not run', validation.ok &&
  /sql/.test(validation.execution_blocker) && refusal.error?.code === 'UNSUPPORTED_OPERATOR' &&
  refusal.outputs == null, JSON.stringify({validation, refusal}));


console.log(failures === 0 ? 'SMOKE OK' : `SMOKE FAILED (${failures})`);
process.exit(failures === 0 ? 0 : 1);
