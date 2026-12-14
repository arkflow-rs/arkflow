#!/usr/bin/env node
/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

// Validate the Playground sample presets against the real wasm engine
// (contract from PR #1456 + L2 execute from PR #1464/#1471 + phase-2 heavy
// chunk): every preset must parse_and_validate ok, export_dag ok, and
// EXECUTE ok — with exact expected row/batch/sample outcomes — through the
// chunk that owns its surface. Routing mirrors the Playground's rule:
// configs referencing only base operators run on the base chunk; configs
// with heavy-surface components (real-DataFusion SQL presets, protobuf,
// event-time windows) run on the heavy chunk. Samples are engine-true or
// the docs build fails — the Playground never ships (or fakes) a sample
// the engine rejects.
//
// Usage:
//   node validate-playground-presets.mjs <pkgNodeDir> <presets.json> [--web]
//
//   <pkgNodeDir>  directory with nodejs-target glue for BOTH chunks
//                 (arkflow_wasm.js + arkflow_wasm_heavy.js); with --web,
//                 a web-target glue + module pair for the base chunk
//                 (arkflow_wasm.mjs + arkflow_wasm_bg.wasm).

import {createRequire} from 'node:module';
import {readFileSync} from 'node:fs';
import {join, resolve} from 'node:path';
import {pathToFileURL} from 'node:url';
import {isDeepStrictEqual} from 'node:util';

const require = createRequire(import.meta.url);
const [, , glueDir, presetsFile, flag] = process.argv;
const web = flag === '--web';
if (!glueDir || !presetsFile) {
  console.error('usage: node validate-playground-presets.mjs <pkgNodeDir> <presets.json> [--web]');
  process.exit(2);
}

// The heavy engine always loads through node glue; the base engine honors
// --web (the docs site's own module, exercised exactly as browsers load it).
const heavyEngine = require(join(glueDir, 'arkflow_wasm_heavy.js'));
const baseEngine = web
  ? await (async () => {
      const engine = await import(pathToFileURL(resolve(glueDir, 'arkflow_wasm.mjs')).href);
      await engine.default({module_or_path: readFileSync(resolve(glueDir, 'arkflow_wasm_bg.wasm'))});
      return engine;
    })()
  : require(join(glueDir, 'arkflow_wasm.js'));

const presets = JSON.parse(readFileSync(presetsFile, 'utf8'));

// Components the BASE chunk can execute — straight from its own
// capabilities(), so the routing cannot drift from the artifact.
const baseOps = new Set(
  JSON.parse(baseEngine.capabilities()).execute_caps?.operators ?? [],
);

// A successful graph alone is not proof of execution. In particular a
// missing EOS drain will lose the final row of the batch demo. Base-chunk
// expectations were calibrated by #1471; heavy-chunk expectations exercise
// the phase-2 surface (real DataFusion, event-time windows, protobuf).
const expected = new Map([
  ['hello-generate', {chunk: 'base', rows: 12}],
  ['arrow-columnar', {chunk: 'base', rows: 20}],
  ['batch', {chunk: 'base', rows: 5, batches: 3}],
  ['debezium-cdc', {chunk: 'base', rows: 2}],
  ['multiple-inputs', {chunk: 'base', rows: 3}],
  ['tumbling-window', {chunk: 'base', rows: 3, batches: 1}],
  ['session-window', {chunk: 'base', rows: 3, batches: 1}],
  ['error-output', {chunk: 'base', rows: 1, dlq: 1}],
  ['sql-groups', {chunk: 'base', rows: 2, batches: 1, sample: [
    {device: 'hub', events: 1, mean: 20, total: 20},
    {device: 'sensor', events: 2, mean: 12, total: 24},
  ]}],
  ['sql-self-join', {chunk: 'base', rows: 2, batches: 1, sample: [
    {id: 2, child: 'sensor', parent: 'hub'},
    {id: 3, child: 'sensor', parent: 'hub'},
  ]}],
  ['sql-select', {chunk: 'base', rows: 2, sample: [{sensor: 'north', reading: 21.5}, {sensor: 'south', reading: 14.2}]}],
  ['native-sql', {chunk: 'base', mode: 'structure'}],
  // Phase-2 heavy surface.
  ['sql-filter', {chunk: 'heavy', rows: 30}],
  ['tumbling-window-event-time', {chunk: 'heavy', rows: 5}],
  ['protobuf-roundtrip', {chunk: 'heavy', rows: 2}],
]);

let failed = 0;
let executed = 0;

for (const preset of presets) {
  const name = preset.id;

  // Chunk routing, exactly the Playground's rule: an explicit per-preset
  // `chunk` wins (the preset author declares which surface it demos);
  // otherwise the referenced components — from a structure DAG export on
  // the base engine, which admits any whitelisted shape — decide: any
  // component outside the base execute surface runs on the heavy chunk.
  // A window buffer carrying time_field / aggregate_fields likewise wants
  // the event-time (heavy) window semantics; the same component without
  // them plays back processing-time on base.
  const shapeDag = JSON.parse(baseEngine.export_dag(preset.yaml));
  const referenced = new Set(
    (shapeDag.dag?.nodes ?? [])
      .flatMap((node) => [node.component, node.meta?.codec])
      .filter(Boolean),
  );
  const wantsHeavy =
    preset.chunk === 'heavy' ||
    /time_field|aggregate_fields/.test(preset.yaml) ||
    [...referenced].some((component) => !baseOps.has(component));
  const engine = wantsHeavy ? heavyEngine : baseEngine;
  const chunk = wantsHeavy ? 'heavy' : 'base';

  const goal = expected.get(name);
  if (!goal) {
    console.error(`FAIL ${name}: no expected outcome registered — add it to the expected map`);
    failed += 1;
    continue;
  }
  if (goal.chunk !== chunk) {
    console.error(`FAIL ${name}: routes to the ${chunk} chunk but its expectation says ${goal.chunk}`);
    failed += 1;
    continue;
  }

  const validated = JSON.parse(engine.parse_and_validate(preset.yaml));
  if (!validated.ok) {
    console.error(`FAIL ${name}: validation rejected on the ${chunk} chunk:\n${validated.errors.map((e) => `  - ${e.message}`).join('\n')}`);
    failed += 1;
    continue;
  }
  const dag = JSON.parse(engine.export_dag(preset.yaml));
  if (!dag.ok) {
    console.error(`FAIL ${name}: DAG export rejected: ${JSON.stringify(dag.error)}`);
    failed += 1;
    continue;
  }

  const run = JSON.parse(engine.run_pipeline(preset.yaml, ''));
  if (preset.mode === 'structure' || goal.mode === 'structure') {
    if (!validated.execution_blocker || run.error?.code !== 'UNSUPPORTED_OPERATOR' || run.outputs != null) {
      console.error('FAIL', name, 'must be structure-only', run.error);
      failed += 1;
    } else {
      console.log('PASS', name, 'structure-only');
    }
    continue;
  }

  const output = run.outputs?.[dag.dag.id];
  const dlq = run.dlq ?? [];
  if (validated.execution_blocker || run.status !== 'ok' || !output ||
      output.rows !== goal.rows || (goal.batches != null && output.batches !== goal.batches) ||
      (goal.sample && !isDeepStrictEqual(output.sample, goal.sample)) ||
      !Array.isArray(dlq) || dlq.length !== (goal.dlq ?? 0) || run.input_truncated) {
    console.error('FAIL', name, 'unexpected replay', run.error ?? {rows: output?.rows, batches: output?.batches, dlq: dlq.length});
    failed += 1;
    continue;
  }
  executed += 1;
  console.log('PASS', name, `(${chunk} chunk) rows:`, output.rows, 'batches:', output.batches, 'DLQ:', dlq.length);
}

// Capabilities honesty on the base engine: execute:true requires
// execute_caps, and every preset that shipped as runnable must be admissible.
const caps = JSON.parse(baseEngine.capabilities());
const limits = caps.execute_caps?.limits ?? {};
const capsOk =
  caps.execute === true &&
  caps.execute_caps != null &&
  limits.max_input_rows_hard === 100000 &&
  limits.timeout_ms === 5000 &&
  limits.capture_rows === 1000;
if (!capsOk) {
  console.error('FAIL capabilities honesty:', JSON.stringify(caps).slice(0, 200));
  failed += 1;
}

const total = presets.length;
if (failed > 0) {
  console.error(`${failed}/${total} preset(s) failed — samples are engine-true or they do not ship.`);
  process.exit(1);
}
console.log(`OK — ${total}/${total} presets validated (${executed} executed, ${total - executed} structure-only) against the real engine.`);
