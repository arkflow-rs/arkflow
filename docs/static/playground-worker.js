/*
 *    Licensed under the Apache License, Version 2.0 (the "License");
 *    you may not use this file except in compliance with the License.
 *    You may obtain a copy of the License at
 *
 *        http://www.apache.org/licenses/LICENSE-2.0
 *
 *    Unless required by applicable law or agreed to in writing, software
 *    distributed under the License is distributed on an "AS IS" BASIS,
 *    WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *    See the License for the specific language governing permissions and
 *    limitations under the License.
 */

// Web glue and Wasm are static assets in the same locale deployment.
// This module is loaded only by an explicit Run action.
//
// Two engine chunks ship side by side (l2-execute-contract.md §6): the
// base chunk (bounded-replay surface) and the heavy chunk (real DataFusion
// SQL, protobuf trio, event-time windows, fan-in). The request's `variant`
// picks the glue to import — dynamic import keeps the heavy module
// (several MB) out of every replay that does not need it. Each run gets
// its own Worker and memory either way.
const GLUE = {
  base: './wasm/arkflow_wasm.js',
  heavy: './wasm/arkflow_wasm_heavy.js',
};

self.onmessage = async ({data: {yaml, jsonl, variant}}) => {
  try {
    const glueUrl = GLUE[variant === 'heavy' ? 'heavy' : 'base'];
    // This file is a verbatim static asset (no bundler pass), so the
    // dynamic import resolves against static/wasm/ at runtime.
    const mod = await import(glueUrl);
    await mod.default();
    const engine = mod;
    const caps = JSON.parse(engine.capabilities());
    if (!caps.validate || !caps.dag ||
        (caps.execute && (!caps.execute_caps || typeof engine.run_pipeline !== 'function'))) {
      throw new Error('Incompatible Playground engine capabilities');
    }
    if (variant === 'heavy' && !caps.execute_caps?.operators?.includes('sql')) {
      throw new Error('the heavy chunk does not declare the phase-2 execute surface (l2-execute-contract §6 drift)');
    }
    self.postMessage({ready: true});
    const validation = JSON.parse(engine.parse_and_validate(yaml));
    const topology = validation.ok ? JSON.parse(engine.export_dag(yaml)) : undefined;
    const run = topology?.ok && caps.execute && !validation.execution_blocker
      ? JSON.parse(engine.run_pipeline(yaml, jsonl))
      : undefined;
    self.postMessage({caps, validation, topology, run});
  } catch (error) {
    self.postMessage({failure: error instanceof Error ? error.message : String(error)});
  }
};
