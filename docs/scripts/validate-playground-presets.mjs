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
import {join} from 'node:path';

const [, , glueDir, presetsPath] = process.argv;
if (!glueDir || !presetsPath) {
  console.error('usage: validate-playground-presets.mjs <pkgNodeDir> <presets.json>');
  process.exit(2);
}

const require = createRequire(import.meta.url);
const engine = require(join(glueDir, 'arkflow_wasm.js'));

const presets = JSON.parse(readFileSync(presetsPath, 'utf8'));
if (!Array.isArray(presets) || presets.length === 0) {
  console.error('presets file must be a non-empty array');
  process.exit(2);
}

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
  console.log(`PASS ${name} — ${validated.summary.streams} stream(s), ${dag.dag.nodes.length} DAG nodes`);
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
  console.log(`PASS capabilities contract — engine ${caps.version}, ${caps.components.length} whitelisted components`);
}

if (failed > 0) {
  console.error(`${failed} preset(s) failed — fix the samples or the engine; the Playground must stay honest.`);
  process.exit(1);
}
console.log('PRESETS OK');
