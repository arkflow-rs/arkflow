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

// Lazy, isolated bridge to the wasm-bindgen web entry point. Neither
// validation nor execution runs on the UI thread.

/** One validation issue; `line`/`column` are precise for syntax errors. */
export interface WasmValidationError {
  message: string;
  line: number | null;
  column: number | null;
  /** Config path for semantic issues (no precise location). */
  path?: string;
}

export interface WasmValidationResponse {
  ok: boolean;
  errors: WasmValidationError[];
  summary?: {streams: number; jobs: number};
  execution_blocker?: string;
}

export interface WasmDagNode {
  id: string;
  kind: string;
  component: string;
  label: string;
  meta: {
    stateful?: boolean;
    key_field?: string;
    error_sink?: boolean;
    [key: string]: unknown;
  };
}

export interface WasmDagEdge {
  from: string;
  to: string;
}

export interface WasmDag {
  id: string;
  nodes: WasmDagNode[];
  edges: WasmDagEdge[];
}

export interface WasmDagResponse {
  ok: boolean;
  dag?: WasmDag;
  errors?: WasmValidationError[];
}

export interface WasmExecuteCaps {
  operators: string[];
  limits: {
    max_input_rows: number;
    max_input_rows_hard: number;
    max_payload_bytes: number;
    timeout_ms: number;
    wasm_linear_memory_bytes: number;
    capture_rows: number;
  };
}

/**
 * capabilities response. L1 ships `execute:false`; per the L2 execute
 * contract (crates/arkflow-wasm/docs/l2-execute-contract.md) a degraded
 * build declares `execute:false` + `execute_caps:null` + a human-readable
 * `degrade_reason`, and an L2 build declares `execute:true` +
 * `execute_caps`. There is deliberately no third half-enabled state: the
 * UI branches on the `execute` boolean only.
 */
export interface WasmCapabilities {
  execute: boolean;
  validate: boolean;
  dag: boolean;
  version: string;
  components: {
    kind: string;
    name: string;
    deprecated: boolean;
    support?: 'execute' | 'subset' | 'structure' | 'rejected';
  }[];
  execute_caps?: WasmExecuteCaps | null;
  degrade_reason?: string;
}

// --- RunResponse envelope (l2-execute-contract.md §3) -----------------------
// Typed now so the result tabs branch on `capabilities.execute` with zero
// rework when L2 flips the flag; L1 builds never produce one.

export interface WasmRunError {
  code: string;
  message: string;
  line?: number | null;
  col?: number | null;
}

export interface WasmOutputSample {
  rows: number;
  batches?: number;
  truncated: boolean;
  sample?: Record<string, unknown>[];
}

export interface WasmDlqEntry {
  ts: number;
  stage: string;
  code: string;
  message: string;
  row_ref?: number;
}

export interface WasmRunResponse {
  status: 'ok' | 'error';
  input_truncated?: boolean;
  outputs?: Record<string, WasmOutputSample>;
  dlq?: WasmDlqEntry[];
  error?: WasmRunError | null;
}

interface WorkerResult {
  caps: WasmCapabilities;
  validation: WasmValidationResponse;
  topology?: WasmDagResponse;
  run?: WasmRunResponse;
}

type Reply = WorkerResult | {ready: true} | {failure: string};

/** Which engine chunk a replay runs on (l2-execute-contract.md §6). */
export type WasmChunkVariant = 'base' | 'heavy';

/**
 * Each run gets its own Worker and memory. A trap or a wedged operator
 * cannot freeze the page or leak state into the next replay. `variant`
 * picks the engine chunk: the base chunk ships the bounded-replay surface;
 * the heavy chunk (loaded on demand only) registers the real DataFusion
 * SQL engine, the protobuf trio and the event-time windows.
 */
export function runInWorker(
  baseUrl: string,
  yaml: string,
  jsonl: string,
  signal: AbortSignal,
  variant: WasmChunkVariant = 'base',
): Promise<WorkerResult> {
  return new Promise((resolve, reject) => {
    const worker = new Worker(baseUrl + 'playground-worker.js', {type: 'module'});
    let timer: ReturnType<typeof setTimeout>;
    const dispose = () => {
      clearTimeout(timer);
      signal.removeEventListener('abort', cancel);
      worker.terminate();
    };
    const fail = (message: string) => {
      dispose();
      reject(new Error(message));
    };
    const cancel = () => fail('Playground run cancelled');
    signal.addEventListener('abort', cancel, {once: true});
    timer = setTimeout(() => fail('WebAssembly startup timed out'), 30_000);
    worker.onmessage = ({data}: MessageEvent<Reply>) => {
      if ('ready' in data) {
        clearTimeout(timer);
        // Allow the engine to return TIMEOUT with partial results first.
        timer = setTimeout(() => fail('TIMEOUT: Playground worker terminated'), 6500);
      } else if ('failure' in data) {
        fail(data.failure);
      } else {
        dispose();
        resolve(data);
      }
    };
    worker.onerror = (event) => fail(event.message || 'WebAssembly worker unavailable');
    worker.onmessageerror = () => fail('Invalid Playground response');
    worker.postMessage({yaml, jsonl, variant});
  });
}
