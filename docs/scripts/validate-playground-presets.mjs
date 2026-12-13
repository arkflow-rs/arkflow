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

// Validate the Playground sample presets through the REAL wasm engine (L1
// contract from PR #1456): every preset must parse_and_validate ok and
// export_dag ok. Samples are engine-true or the docs build fails — the
// Playground never ships (or fakes) a sample the engine rejects.
//
// Usage: node validate-playground-presets.mjs <pkgNodeDir> <presets.json>
//   <pkgNodeDir>  directory with nodejs-target glue + arkflow_wasm_bg.wasm

import {readFileSync} from 'node:fs';
import {createRequire} from 'node:module';
import {resolve} from 'node:path';
import {pathToFileURL} from 'node:url';
import {isDeepStrictEqual} from 'node:util';

const [, , glueDir, presetsPath] = process.argv;
if (!glueDir || !presetsPath) {
  console.error('usage: validate-playground-presets.mjs <pkgNodeDir> <presets.json>');
  process.exit(2);
}

const require = createRequire(import.meta.url);
const web = process.argv[4] === '--web';
const engine = web ? await import(pathToFileURL(resolve(glueDir, 'arkflow_wasm.mjs')).href)
  : require(resolve(glueDir, 'arkflow_wasm.js'));
if (web) await engine.default({module_or_path: readFileSync(resolve(glueDir, 'arkflow_wasm_bg.wasm'))});

const presets = JSON.parse(readFileSync(presetsPath, 'utf8'));
if (!Array.isArray(presets) || presets.length === 0) {
  console.error('presets file must be a non-empty array');
  process.exit(2);
}

// A successful graph alone is not proof of execution. In particular a
// missing EOS drain will lose the final row of the batch demo.
const expected = new Map([
  ['hello-generate', {rows: 12}],
  ['arrow-columnar', {rows: 20}],
  ['batch', {rows: 5, batches: 3}],
  ['debezium-cdc', {rows: 2}],
  ['multiple-inputs', {rows: 3}],
  ['tumbling-window', {rows: 3, batches: 1}],
  ['session-window', {rows: 3, batches: 1}],
  ['error-output', {rows: 1, dlq: 1}],
  ['sql-groups', {rows: 2, batches: 1, sample: [
    {device: 'hub', events: 1, mean: 20, total: 20},
    {device: 'sensor', events: 2, mean: 12, total: 24},
  ]}],
  ['sql-self-join', {rows: 2, batches: 1, sample: [
    {id: 2, child: 'sensor', parent: 'hub'},
    {id: 3, child: 'sensor', parent: 'hub'},
  ]}],
  ['sql-select', {rows: 2, sample: [{sensor: 'north', reading: 21.5}, {sensor: 'south', reading: 14.2}]}],
]);
let failed = 0;
for (const preset of presets) {
  const name = `${preset.id} (${preset.labelKey ?? '?'})`;
  if (typeof preset.yaml !== 'string' || !preset.yaml.trim()) {
    console.error(`FAIL ${name}: missing yaml`);
    failed += 1;
    continue;
  }
  const validated = JSON.parse(engine.parse_and_validate(preset.yaml));
  if (!validated.ok) {
    console.error(`FAIL ${name}: validation rejected:\n${validated.errors.map((e) => `  - ${e.message}`).join('\n')}`);
    failed += 1;
    continue;
  }
  const dag = JSON.parse(engine.export_dag(preset.yaml));
  if (!dag.ok || !dag.dag || !dag.dag.nodes?.length) {
    console.error(`FAIL ${name}: export_dag did not produce a DAG`);
    failed += 1;
    continue;
  }
  const run = JSON.parse(engine.run_pipeline(preset.yaml, ''));
  if (preset.mode === 'structure') {
    if (!validated.execution_blocker || run.error?.code !== 'UNSUPPORTED_OPERATOR' || run.outputs != null) {
      console.error('FAIL', name, 'must be structure-only', run.error);
      failed += 1;
    } else {
      console.log('PASS', name, 'structure-only');
    }
    continue;
  }
  const goal = expected.get(preset.id);
  const output = run.outputs?.[dag.dag.id];
  const dlq = run.dlq ?? [];
  if (validated.execution_blocker || run.status !== 'ok' || !goal || !output ||
      output.rows !== goal.rows || (goal.batches != null && output.batches !== goal.batches) ||
      (goal.sample && !isDeepStrictEqual(output.sample, goal.sample)) ||
      !Array.isArray(dlq) || dlq.length !== (goal.dlq ?? 0) || run.input_truncated) {
    console.error('FAIL', name, 'unexpected replay', run.error ?? {rows: output?.rows, batches: output?.batches, dlq: dlq.length});
    failed += 1;
    continue;
  }
  console.log('PASS', name, 'rows:', output.rows, 'batches:', output.batches, 'DLQ:', dlq.length);
}

// l2-execute-contract.md §1: an L2 build declares execute:true REQUIRES
// execute_caps (the frontend treats the pair as a drift signal); a
// degraded build would declare execute:false + degrade_reason instead.
const caps = JSON.parse(engine.capabilities());
const limits = caps.execute_caps?.limits ?? {};
const capsOk =
  caps.execute === true &&
  caps.validate === true &&
  caps.dag === true &&
  caps.execute_caps != null &&
  limits.max_input_rows === 10000 &&
  limits.max_input_rows_hard === 100000 &&
  limits.max_payload_bytes === 8 * 1024 * 1024 &&
  limits.timeout_ms === 5000 &&
  limits.wasm_linear_memory_bytes === 256 * 1024 * 1024 &&
  limits.capture_rows === 1000;
if (!capsOk) {
  console.error(`FAIL capabilities contract drifted: ${JSON.stringify(caps)}`);
  failed += 1;
} else {
  console.log(`PASS capabilities contract — engine ${caps.version}, ${caps.components.length} component entries`);
}

if (failed > 0) {
  console.error(`${failed} preset(s) failed — fix the samples or the engine; the Playground must stay honest.`);
  process.exit(1);
}
console.log('PRESETS OK');
