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
// contract from PR #1456 + L2 execute from PR #1464/#1469): every preset
// must parse_and_validate ok, export_dag ok, and EXECUTE ok through the
// chunk that owns its surface — configs referencing only base operators
// run on the base chunk; configs with heavy-surface components (sql,
// protobuf, windows, fan-in) run on the heavy chunk. Samples are
// engine-true or the docs build fails — the Playground never ships (or
// fakes) a sample the engine rejects.
//
// Usage: node validate-playground-presets.mjs <pkgNodeDir> <presets.json>
//   <pkgNodeDir>  directory with nodejs-target glue for BOTH chunks
//                 (arkflow_wasm.js + arkflow_wasm_heavy.js)

import {readFileSync} from 'node:fs';
import {createRequire} from 'node:module';
import {join} from 'node:path';

const [, , glueDir, presetsPath] = process.argv;
if (!glueDir || !presetsPath) {
  console.error('usage: validate-playground-presets.mjs <pkgNodeDir> <presets.json>');
  process.exit(2);
}

const require = createRequire(import.meta.url);
const baseEngine = require(join(glueDir, 'arkflow_wasm.js'));
const heavyEngine = require(join(glueDir, 'arkflow_wasm_heavy.js'));

const presets = JSON.parse(readFileSync(presetsPath, 'utf8'));
if (!Array.isArray(presets) || presets.length === 0) {
  console.error('presets file must be a non-empty array');
  process.exit(2);
}

const baseOps = new Set(JSON.parse(baseEngine.capabilities()).execute_caps?.operators ?? []);
let failed = 0;
let executed = 0;
for (const preset of presets) {
  const name = `${preset.id} (${preset.labelKey ?? '?'})`;
  if (typeof preset.yaml !== 'string' || !preset.yaml.trim()) {
    console.error(`FAIL ${name}: missing yaml`);
    failed += 1;
    continue;
  }
  const dag = JSON.parse(baseEngine.export_dag(preset.yaml));
  if (!dag.ok || !dag.dag || !dag.dag.nodes?.length) {
    console.error(`FAIL ${name}: export_dag did not produce a DAG`);
    failed += 1;
    continue;
  }
  // Chunk routing, exactly the Playground's rule: a config referencing any
  // component outside the base execute surface runs on the heavy chunk.
  const referenced = new Set(
    dag.dag.nodes.flatMap((node) => [node.component, node.meta?.codec].filter(Boolean)),
  );
  const needsHeavy = [...referenced].some((component) => !baseOps.has(component));
  const engine = needsHeavy ? heavyEngine : baseEngine;
  const chunk = needsHeavy ? 'heavy' : 'base';

  const validated = JSON.parse(engine.parse_and_validate(preset.yaml));
  if (!validated.ok) {
    console.error(
      `FAIL ${name}: validation rejected on the ${chunk} chunk:\n${validated.errors.map((e) => `  - ${e.message}`).join('\n')}`,
    );
    failed += 1;
    continue;
  }
  const run = JSON.parse(engine.run_pipeline(preset.yaml, ''));
  if (run.status !== 'ok') {
    console.error(
      `FAIL ${name}: execution rejected on the ${chunk} chunk: ${JSON.stringify(run.error)}`,
    );
    failed += 1;
    continue;
  }
  executed += 1;
  const rows = Object.values(run.outputs ?? {}).reduce((sum, out) => sum + (out?.rows ?? 0), 0);
  console.log(
    `PASS ${name} — ${chunk} chunk, ${validated.summary.streams} stream(s), ${dag.dag.nodes.length} DAG nodes, ${rows} output row(s)${run.dlq?.length ? `, ${run.dlq.length} dead letter(s)` : ''}`,
  );
}

// l2-execute-contract.md §1: an L2 build declares execute:true REQUIRES
// execute_caps (the frontend treats the pair as a drift signal); a
// degraded build would declare execute:false + degrade_reason instead.
for (const [label, engine, minOperators] of [
  ['base', baseEngine, 8],
  ['heavy', heavyEngine, 17],
]) {
  const caps = JSON.parse(engine.capabilities());
  const limits = caps.execute_caps?.limits ?? {};
  const capsOk =
    caps.execute === true &&
    caps.validate === true &&
    caps.dag === true &&
    caps.execute_caps != null &&
    caps.execute_caps.operators.length >= minOperators &&
    limits.max_input_rows === 10000 &&
    limits.max_input_rows_hard === 100000 &&
    limits.max_payload_bytes === 8 * 1024 * 1024 &&
    limits.timeout_ms === 5000 &&
    limits.wasm_linear_memory_bytes === 256 * 1024 * 1024 &&
    limits.capture_rows === 1000;
  if (!capsOk) {
    console.error(`FAIL ${label} chunk capabilities contract drifted: ${JSON.stringify(caps)}`);
    failed += 1;
  } else {
    console.log(
      `PASS ${label} chunk capabilities — engine ${caps.version}, ${caps.execute_caps.operators.length} executable operators, ${caps.components.length} whitelisted components`,
    );
  }
}

if (failed > 0) {
  console.error(`${failed} preset(s) failed — fix the samples or the engine; the Playground must stay honest.`);
  process.exit(1);
}
if (executed === 0) {
  console.error('no preset executed — the presets must exercise the engine, not just validate.');
  process.exit(1);
}
console.log('PRESETS OK');
