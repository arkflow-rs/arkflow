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
import init, * as engine from './wasm/arkflow_wasm.js';

self.onmessage = async ({data: {yaml, jsonl}}) => {
  try {
    await init();
    const caps = JSON.parse(engine.capabilities());
    if (!caps.validate || !caps.dag ||
        (caps.execute && (!caps.execute_caps || typeof engine.run_pipeline !== 'function'))) {
      throw new Error('Incompatible Playground engine capabilities');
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
