#!/usr/bin/env node
// Real-WASM runtime smoke for arkflow-wasm (L1 contract + L2 execute).
//
// Loads the wasm-bindgen nodejs glue produced by scripts/build-wasm.sh and
// exercises the contract states the CI wasm job guards — the same states
// crates/arkflow-wasm/tests/host_contract.rs and tests/execute.rs cover
// natively:
//   1-5. L1: valid YAML / line-column errors / unknown + deprecated
//        components / DAG export shape
//   6. capabilities: execute:true + execute_caps (l2-execute-contract.md)
//   7-10. L2 base: real row execution, dead-letter routing, input_jsonl
//        data, INPUT_LIMIT + UNSUPPORTED_OPERATOR structured errors.
//   11-16. L2 phase 2 (--heavy): Quickstart SQL, event-time windows,
//        multiple_inputs fan-in, protobuf inline-schema round trip, the
//        protobuf codec, debezium_json, batch — the heavy chunk surface.
//
// Usage: node ci/smoke.mjs <pkg-node-dir> [--heavy]
import { createRequire } from 'node:module';

const require = createRequire(import.meta.url);
const [, , glueDir, flag] = process.argv;
const HEAVY = flag === '--heavy';
if (!glueDir) {
  console.error('usage: node ci/smoke.mjs <path-to-pkg-node-glue-dir> [--heavy]');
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
// as a drift signal). operators: 8 names on the base build, 17 on heavy.
const caps = parseJson(capabilities());
const limits = caps.execute_caps?.limits ?? {};
const expectedOperators = HEAVY ? 17 : 8;
check(
  'capabilities (execute:true + execute_caps)',
  caps.execute === true && caps.validate === true && caps.dag === true &&
    caps.execute_caps != null &&
    caps.execute_caps.operators.length === expectedOperators &&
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
if (HEAVY) {
  // The heavy chunk EXECUTES the window fixture; the base build rejects it.
  check(
    'heavy build executes window buffers (not UNSUPPORTED_OPERATOR)',
    windowShapeRun.status === 'ok',
    JSON.stringify(windowShapeRun).slice(0, 300),
  );
} else {
  check(
    'run_pipeline rejects out-of-phase-1 shapes (UNSUPPORTED_OPERATOR)',
    windowShapeRun.status === 'error' &&
      windowShapeRun.error?.code === 'UNSUPPORTED_OPERATOR' &&
      windowShapeRun.outputs == null,
    JSON.stringify(windowShapeRun).slice(0, 300),
  );
}
void windowRun;

// 11-16. Phase 2 heavy-chunk states (l2-execute-contract.md §6).
if (HEAVY) {
  // 11. The official Quickstart default config: generate → json_to_arrow →
  //     sql WHERE → stdout (+ error_output stdout).
  const QUICKSTART = `logging:
  level: info
streams:
  - id: quickstart
    input:
      type: generate
      context: '{ "timestamp": 1625000000000, "value": 10, "sensor": "temp_1" }'
      interval: 1s
      batch_size: 10
      count: 25
    pipeline:
      thread_num: 4
      processors:
        - type: json_to_arrow
        - type: sql
          query: "SELECT * FROM flow WHERE value >= 10"
    output:
      type: stdout
    error_output:
      type: stdout
`;
  const sqlRun = parseJson(run_pipeline(QUICKSTART, ''));
  check(
    'quickstart sql pipeline executes in the browser sandbox',
    sqlRun.status === 'ok' &&
      sqlRun.outputs?.quickstart?.rows === 25 &&
      sqlRun.outputs?.quickstart?.sample?.[0]?.sensor === 'temp_1' &&
      sqlRun.error == null,
    JSON.stringify(sqlRun).slice(0, 300),
  );

  // 12. Event-time tumbling window: three aligned aggregates fire without
  //     any wall clock.
  const TUMBLING = `streams:
  - id: win
    input:
      type: memory
      messages:
        - '{"ts": 1000, "sensor": "s1", "value": 1}'
        - '{"ts": 2000, "sensor": "s1", "value": 2}'
        - '{"ts": 3000, "sensor": "s1", "value": 3}'
        - '{"ts": 4000, "sensor": "s1", "value": 4}'
        - '{"ts": 5000, "sensor": "s1", "value": 5}'
        - '{"ts": 6000, "sensor": "s1", "value": 6}'
        - '{"ts": 7000, "sensor": "s1", "value": 7}'
        - '{"ts": 8000, "sensor": "s1", "value": 8}'
        - '{"ts": 9000, "sensor": "s1", "value": 9}'
        - '{"ts": 10000, "sensor": "s1", "value": 10}'
      codec:
        type: json
    buffer:
      type: tumbling_window
      interval: 5s
      time_field: ts
      aggregate_fields:
        - value
    state:
      backend: embedded_kv
      durability: ephemeral
    pipeline:
      processors: []
    output:
      type: stdout
`;
  const tumblingRun = parseJson(run_pipeline(TUMBLING, ''));
  const tumblingSample = tumblingRun.outputs?.win?.sample ?? [];
  check(
    'tumbling window fires aligned event-time aggregates',
    tumblingRun.status === 'ok' &&
      tumblingSample.length === 3 &&
      tumblingSample[0]?.window_start === 0 &&
      tumblingSample[0]?.count === 4 &&
      tumblingSample[0]?.sum === 10 &&
      tumblingSample[1]?.window_start === 5000 &&
      tumblingSample[1]?.count === 5 &&
      tumblingSample[2]?.window_start === 10000 &&
      tumblingSample[2]?.count === 1,
    JSON.stringify(tumblingRun).slice(0, 400),
  );

  // 13. Session window: the gap closes the first session deterministically.
  const SESSION = `streams:
  - id: sess
    input:
      type: memory
      messages:
        - '{"ts": 1000, "sensor": "s1", "value": 1}'
        - '{"ts": 2000, "sensor": "s1", "value": 2}'
        - '{"ts": 9000, "sensor": "s1", "value": 3}'
      codec:
        type: json
    buffer:
      type: session_window
      gap: 3s
      time_field: ts
    state:
      backend: embedded_kv
      durability: ephemeral
    pipeline:
      processors: []
    output:
      type: stdout
`;
  const sessionRun = parseJson(run_pipeline(SESSION, ''));
  const sessionSample = sessionRun.outputs?.sess?.sample ?? [];
  check(
    'session window closes on the event-time gap',
    sessionRun.status === 'ok' &&
      sessionSample.length === 2 &&
      sessionSample[0]?.window_start === 1000 &&
      sessionSample[0]?.window_end === 5000 &&
      sessionSample[0]?.count === 2 &&
      sessionSample[1]?.count === 1,
    JSON.stringify(sessionRun).slice(0, 400),
  );

  // 14. multiple_inputs fan-in of generate + memory children.
  const MULTI = `streams:
  - id: multi
    input:
      type: multiple_inputs
      inputs:
        - type: generate
          context: '{ "src": "gen", "v": 1 }'
          interval: 1s
          count: 2
        - type: memory
          messages:
            - '{"src": "mem", "v": 10}'
            - '{"src": "mem", "v": 20}'
    pipeline:
      processors:
        - type: json_to_arrow
    output:
      type: stdout
`;
  const multiRun = parseJson(run_pipeline(MULTI, ''));
  const multiSample = multiRun.outputs?.multi?.sample ?? [];
  check(
    'multiple_inputs fans in generate and memory children',
    multiRun.status === 'ok' &&
      multiRun.outputs?.multi?.rows === 4 &&
      multiSample.filter((row) => row.src === 'gen').length === 2 &&
      multiSample.filter((row) => row.src === 'mem').length === 2,
    JSON.stringify(multiRun).slice(0, 400),
  );

  // 15. protobuf processors round trip with an INLINE schema (no file
  //     paths — the browser's only possible schema entry point).
  const SCHEMA =
    'syntax = "proto3"; package demo; message Sensor { int64 ts = 1; string sensor = 2; double value = 3; }';
  const PB = `streams:
  - id: pb
    input:
      type: memory
      messages:
        - '{"ts": 1625000000000, "sensor": "temp_1", "value": 21.5}'
        - '{"ts": 1625000001000, "sensor": "temp_2", "value": 19.8}'
      codec:
        type: json
    pipeline:
      processors:
        - type: arrow_to_protobuf
          schema_text: '${SCHEMA}'
          message_type: demo.Sensor
        - type: protobuf_to_arrow
          schema_text: '${SCHEMA}'
          message_type: demo.Sensor
        - type: arrow_to_json
    output:
      type: stdout
`;
  const pbRun = parseJson(run_pipeline(PB, ''));
  check(
    'protobuf processors round trip with inline schema',
    pbRun.status === 'ok' &&
      pbRun.outputs?.pb?.rows === 2 &&
      pbRun.outputs?.pb?.sample?.[0]?.sensor === 'temp_1' &&
      pbRun.outputs?.pb?.sample?.[0]?.value === 21.5,
    JSON.stringify(pbRun).slice(0, 400),
  );

  // 16. The protobuf CODEC decodes real wire bytes; debezium_json flattens
  //     CDC envelopes; batch flushes by count and drains at EOS.
  const PBC = `streams:
  - id: pbc
    input:
      type: memory
      messages:
        - "\\u0008\\u0001\\u0012\\u0002ab"
      codec:
        type: protobuf
        schema_text: 'syntax = "proto3"; package demo; message Sensor { int64 ts = 1; string sensor = 2; }'
        message_type: demo.Sensor
    pipeline:
      processors: []
    output:
      type: stdout
`;
  const pbcRun = parseJson(run_pipeline(PBC, ''));
  check(
    'protobuf codec decodes wire bytes',
    pbcRun.status === 'ok' &&
      pbcRun.outputs?.pbc?.sample?.[0]?.ts === 1 &&
      pbcRun.outputs?.pbc?.sample?.[0]?.sensor === 'ab',
    JSON.stringify(pbcRun).slice(0, 400),
  );

  const CDC = `streams:
  - id: cdc
    input:
      type: memory
      messages:
        - '{"before": null, "after": {"id": 1, "name": "ada"}, "op": "c", "ts_ms": 1700000000000, "source": {"db": "shop", "table": "users"}}'
      codec:
        type: debezium_json
    pipeline:
      processors: []
    output:
      type: stdout
`;
  const cdcRun = parseJson(run_pipeline(CDC, ''));
  check(
    'debezium_json codec flattens envelopes',
    cdcRun.status === 'ok' &&
      cdcRun.outputs?.cdc?.sample?.[0]?.id === 1 &&
      cdcRun.outputs?.cdc?.sample?.[0]?.op === 'c',
    JSON.stringify(cdcRun).slice(0, 400),
  );

  const BATCH = `streams:
  - id: batched
    input:
      type: memory
      messages:
        - '{"v": 1}'
        - '{"v": 2}'
        - '{"v": 3}'
        - '{"v": 4}'
        - '{"v": 5}'
      codec:
        type: json
    pipeline:
      processors:
        - type: batch
          count: 3
          timeout_ms: 60000
    output:
      type: stdout
`;
  const batchRun = parseJson(run_pipeline(BATCH, ''));
  const batchSample = batchRun.outputs?.batched?.sample ?? [];
  check(
    'batch processor flushes by count and drains at EOS',
    batchRun.status === 'ok' &&
      batchRun.outputs?.batched?.rows === 5 &&
      batchSample.length === 5 &&
      batchSample[0]?.v === 1 &&
      batchSample[4]?.v === 5,
    JSON.stringify(batchRun).slice(0, 400),
  );
}

console.log(failures === 0 ? 'SMOKE OK' : `SMOKE FAILED (${failures})`);
process.exit(failures === 0 ? 0 : 1);
