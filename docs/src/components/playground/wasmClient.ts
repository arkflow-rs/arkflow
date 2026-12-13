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

// Loader for the arkflow-wasm L1 engine chunk (SPEC §4.1, PR #1456 JSON
// contract). The chunk lives under `static/wasm/` (gitignored, produced at
// build time by scripts/build-wasm-chunk.mjs) and is imported with
// webpackIgnore so it stays a plain static file loaded only when the user
// hits Run/Try — never on reading pages.
//
// Honesty contract: this module can ONLY expose what the engine actually
// returns. L1 declares execute:false — `runSample` surfaces the engine's
// own rejection verbatim instead of inventing output.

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

export interface WasmCapabilities {
  execute: boolean;
  validate: boolean;
  dag: boolean;
  version: string;
  components: {kind: string; name: string; deprecated: boolean}[];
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
  components: {kind: string; name: string; deprecated: boolean}[];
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

/** The L1 engine surface the Playground is allowed to call. */
export interface WasmEngine {
  parseAndValidate(yaml: string): WasmValidationResponse;
  exportDag(yaml: string): WasmDagResponse;
  capabilities(): WasmCapabilities;
  /** L2 only (l2-execute-contract.md §2). L1 builds reject honestly. */
  runPipeline?(yaml: string, inputJsonl: string): WasmRunResponse;
}

// Shape of the wasm-bindgen web-target glue module.
interface WasmGlue {
  default(input?: string | URL): Promise<unknown>;
  parse_and_validate(content: string): string;
  export_dag(content: string): string;
  capabilities(): string;
  run_pipeline?(content: string, inputJsonl: string): string;
}

/**
 * Which wasm chunk to load (l2-execute-contract.md §6). The base chunk
 * ships the phase-1 execute surface; the heavy chunk registers and drives
 * the full browser-executable component set (DataFusion SQL, Protobuf,
 * event-time windows, multi-source fan-in) and is loaded on demand only —
 * a config whose components exceed the base `execute_caps.operators` needs
 * it. Both expose the identical function surface and honest capabilities.
 */
export type WasmChunkVariant = 'base' | 'heavy';

const CHUNK_GLUE: Record<WasmChunkVariant, string> = {
  base: 'wasm/arkflow_wasm.js',
  heavy: 'wasm/arkflow_wasm_heavy.js',
};

const loadPromises = new Map<WasmChunkVariant, Promise<WasmEngine>>();

function parseJson(raw: string): unknown {
  try {
    return JSON.parse(raw) as unknown;
  } catch {
    throw new Error(`engine returned a non-JSON payload: ${raw.slice(0, 120)}`);
  }
}

/**
 * Load (and memoize) an engine chunk. Throws when the chunk is missing,
 * fails to compile, or does not honor the capabilities contract — callers
 * MUST render the honest degradation card on throw, never fake output.
 */
export function loadWasmEngine(baseUrl: string, variant: WasmChunkVariant = 'base'): Promise<WasmEngine> {
  const memoized = loadPromises.get(variant);
  if (memoized) {
    return memoized;
  }
  const promise = (async (): Promise<WasmEngine> => {
    const glueUrl = `${baseUrl}${CHUNK_GLUE[variant]}`;
    // webpackIgnore keeps the glue out of the bundle graph: the browser
    // fetches the static file on first Run only.
    const mod = (await import(/* webpackIgnore: true */ glueUrl)) as unknown as WasmGlue;
    if (typeof mod.default !== 'function') {
      throw new Error('wasm glue has no init export');
    }
    const wasmUrl = variant === 'heavy' ? `${baseUrl}wasm/arkflow_wasm_heavy_bg.wasm` : `${baseUrl}wasm/arkflow_wasm_bg.wasm`;
    await mod.default(wasmUrl);

    const caps = parseJson(mod.capabilities()) as WasmCapabilities;
    // Trust only an engine that truthfully declares itself. An execute
    // capability without the contract's execute_caps envelope is a drift
    // signal — refuse to render against it.
    if (caps.validate !== true || caps.dag !== true) {
      throw new Error(`unexpected engine capabilities: ${JSON.stringify(caps)}`);
    }
    if (caps.execute === true && !caps.execute_caps) {
      throw new Error('engine declares execute:true without execute_caps (l2-execute-contract drift)');
    }
    if (
      variant === 'heavy' &&
      !caps.execute_caps?.operators?.some((op) => op === 'sql')
    ) {
      throw new Error(
        'the heavy chunk does not declare the phase-2 execute surface (l2-execute-contract §6 drift)',
      );
    }
    return {
      parseAndValidate: (yaml) => parseJson(mod.parse_and_validate(yaml)) as WasmValidationResponse,
      exportDag: (yaml) => parseJson(mod.export_dag(yaml)) as WasmDagResponse,
      capabilities: () => caps,
      ...(caps.execute === true && typeof mod.run_pipeline === 'function'
        ? {
            runPipeline: (yaml: string, inputJsonl: string) =>
              parseJson(mod.run_pipeline!(yaml, inputJsonl)) as WasmRunResponse,
          }
        : {}),
    };
  })();
  // Do not cache rejections: a transient network failure should be
  // retryable with the next Run click.
  promise.catch(() => {
    loadPromises.delete(variant);
  });
  loadPromises.set(variant, promise);
  return promise;
}

/** Test hook: forget the memoized engines (used by error-state stories). */
export function forgetWasmEngine(): void {
  loadPromises.clear();
}
