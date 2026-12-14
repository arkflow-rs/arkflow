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

import {useCallback, useEffect, useRef, useState} from 'react';
import type {ReactNode} from 'react';
import {translate} from '@docusaurus/Translate';
import useDocusaurusContext from '@docusaurus/useDocusaurusContext';
import clsx from 'clsx';
import wasmManifest from '@site/src/data/wasm-manifest.generated';
import {
  Decoration,
  EditorView,
  GutterMarker,
  gutter,
  keymap,
  lineNumbers,
} from '@codemirror/view';
import type {DecorationSet} from '@codemirror/view';
import {EditorState, StateEffect, StateField, RangeSet} from '@codemirror/state';
import {defaultKeymap, history, historyKeymap, indentWithTab} from '@codemirror/commands';
import {HighlightStyle, syntaxHighlighting} from '@codemirror/language';
import {tags as hlTags} from '@lezer/highlight';
import {yaml} from '@codemirror/lang-yaml';
import {loadWasmEngine} from './wasmClient';
import type {
  WasmCapabilities,
  WasmDag,
  WasmDagNode,
  WasmDlqEntry,
  WasmEngine,
  WasmRunResponse,
  WasmValidationError,
} from './wasmClient';
import DagView from './DagView';

export interface PresetEntry {
  id: string;
  labelKey: string;
  descKey: string;
  label: string;
  desc: string;
  yaml: string;
}

export interface PlaygroundInnerProps {
  initialConfig: string;
  height?: number;
  label?: string;
  /** Preset chips (fullscreen form; embeds show their own config only). */
  presets?: PresetEntry[];
  /** Fullscreen extras: URL-hash sync + Export YAML. */
  fullscreen?: boolean;
  /** Notified on every (debounced) config change for hash serialization. */
  onConfigChange?: (yaml: string) => void;
}

type RunStatus = 'idle' | 'running' | 'succeeded' | 'failed';

// --- diagnostics plumbing (hand-rolled: line wash + gutter dot) -----------

interface DiagItem {
  line: number; // 1-based engine line number
  message: string;
}

const setDiags = StateEffect.define<DiagItem[]>();

const diagnosticsField = StateField.define<{items: DiagItem[]; decos: DecorationSet}>({
  create: () => ({items: [], decos: Decoration.none}),
  update(value, tr) {
    const effect = tr.effects.find((e) => e.is(setDiags));
    if (effect) {
      const decos: any[] = [];
      for (const item of effect.value) {
        if (item.line >= 1 && item.line <= tr.state.doc.lines) {
          const info = tr.state.doc.line(item.line);
          decos.push(Decoration.line({class: 'af-pg-errline'}).range(info.from));
        }
      }
      return {items: effect.value, decos: Decoration.set(decos, true)};
    }
    if (tr.docChanged) {
      // Line numbers shift with edits; clear stale marks until the next
      // validation run rather than guessing new positions.
      return {items: [], decos: Decoration.none};
    }
    return value;
  },
  provide: (field) => EditorView.decorations.from(field, (v) => v.decos),
});

class ErrorMarker extends GutterMarker {
  elementText = '●';
}

const errorMarker = new ErrorMarker();

const errorGutter = gutter({
  class: 'af-pg-errgutter',
  markers: (view) => {
    const {items} = view.state.field(diagnosticsField);
    const markers: any[] = [];
    for (const item of items) {
      if (item.line >= 1 && item.line <= view.state.doc.lines) {
        markers.push(errorMarker.range(view.state.doc.line(item.line).from));
      }
    }
    return RangeSet.of(markers, true);
  },
});

// YAML token colors resolve through the --afh-syn-* tokens (the same
// palette the site's prism themes map onto), so highlighting flips with
// the color mode instead of shipping a light-only scheme.
const yamlHighlight = HighlightStyle.define([
  {tag: [hlTags.propertyName, hlTags.labelName], color: 'var(--afh-syn-key)'},
  {tag: [hlTags.string, hlTags.special(hlTags.string)], color: 'var(--afh-syn-str)'},
  {tag: [hlTags.number, hlTags.bool, hlTags.keyword, hlTags.null], color: 'var(--afh-syn-num)'},
  {tag: hlTags.comment, color: 'var(--afh-syn-comment)', fontStyle: 'italic'},
  {tag: [hlTags.function(hlTags.variableName), hlTags.typeName], color: 'var(--afh-syn-fn)'},
]);

const editorTheme = EditorView.theme({
  '&': {
    color: 'var(--afh-fg)',
    backgroundColor: 'var(--afh-surface)',
    fontSize: '13px',
  },
  '.cm-content': {
    fontFamily: 'var(--ifm-font-family-monospace)',
    lineHeight: '1.6',
    caretColor: 'var(--afh-accent-strong)',
    paddingBottom: '12px',
  },
  '.cm-scroller': {fontFamily: 'var(--ifm-font-family-monospace)'},
  '.cm-gutters': {
    backgroundColor: 'var(--afh-surface-2)',
    color: 'var(--afh-faint)',
    border: 'none',
    borderRight: '1px solid var(--afh-border)',
  },
  '.af-pg-errgutter .cm-gutterElement': {color: 'var(--afh-danger)', padding: '0 4px'},
  '.cm-activeLine': {backgroundColor: 'transparent'},
  '.cm-activeLineGutter': {backgroundColor: 'transparent'},
  '.cm-selectionBackground, &.cm-focused .cm-selectionBackground': {
    backgroundColor: 'var(--afh-selection) !important',
  },
  '.cm-cursor': {borderLeftColor: 'var(--afh-accent-strong)'},
  '&.cm-focused': {outline: 'none'},
});

// --- component -------------------------------------------------------------

async function writeClipboard(text: string): Promise<boolean> {
  if (typeof navigator !== 'undefined' && navigator.clipboard) {
    try {
      await navigator.clipboard.writeText(text);
      return true;
    } catch {
      // Fall through to the legacy path.
    }
  }
  try {
    const textarea = document.createElement('textarea');
    textarea.value = text;
    textarea.setAttribute('readonly', '');
    textarea.style.position = 'fixed';
    textarea.style.top = '-9999px';
    document.body.appendChild(textarea);
    textarea.select();
    const ok = document.execCommand('copy');
    textarea.remove();
    return ok;
  } catch {
    return false;
  }
}

function buildLocalCommand(yamlText: string): string {
  return `cat <<'ARKFLOW_EOF' | arkflow -c -\n${yamlText}\nARKFLOW_EOF`;
}

// --- L2 result views (real RunResponse rendering) ---------------------------
// Both render ONLY what the engine returned (l2-execute-contract.md §3);
// when there is no run response (L1 build) the caller shows the honest L2
// capability card instead.

/** Sample column set: the union of keys across the kept sample rows. */
function sampleColumns(sample: Record<string, unknown>[]): string[] {
  const columns: string[] = [];
  for (const row of sample) {
    for (const key of Object.keys(row)) {
      if (!columns.includes(key)) {
        columns.push(key);
      }
    }
  }
  return columns.slice(0, 12);
}

function formatCell(value: unknown): string {
  if (value === null || value === undefined) {
    return 'null';
  }
  if (typeof value === 'object') {
    return JSON.stringify(value);
  }
  return String(value);
}

function RunOutputView({response}: {response: WasmRunResponse}): ReactNode {
  const outputs = response.outputs ?? {};
  const streamIds = Object.keys(outputs);
  // Structured errors render even without partial outputs (pre-flight
  // rejections carry none).
  const errorView = response.error ? (
    <div className="af-playground__runerror" role="alert">
      <strong>{response.error.code}</strong> {response.error.message}
      {response.error.line != null && (
        <span className="af-playground__enginelabel">
          {' '}
          (line {response.error.line}
          {response.error.col != null ? `:${response.error.col}` : ''})
        </span>
      )}
    </div>
  ) : null;
  if (streamIds.length === 0) {
    return errorView;
  }
  return (
    <>
      {errorView}
      {streamIds.map((streamId) => {
        const output = outputs[streamId];
        const sample = output.sample ?? [];
        const columns = sampleColumns(sample);
        return (
          <div key={streamId} className="af-playground__runblock">
            <p className="af-playground__runstat">
              <span className="af-playground__runstat-id">{streamId}</span>
              {output.rows}{' '}
              {translate({
                id: 'af.playground.outputRows',
                message: 'rows',
                description: 'Playground output tab: row count unit',
              })}
              {output.sample == null
                ? translate({
                    id: 'af.playground.outputCounted',
                    message: ' · counted only (this sink drops its rows)',
                    description: 'Playground output tab: counting-only sink note',
                  })
                : output.truncated
                  ? translate(
                      {
                        id: 'af.playground.outputTruncated',
                        message: ' · captured the first {captured} rows',
                        description: 'Playground output tab: truncated capture note',
                      },
                      {captured: sample.length},
                    )
                  : ''}
            </p>
            {sample.length > 0 && (
              <div className="af-playground__tablewrap">
                <table className="af-playground__table">
                  <thead>
                    <tr>
                      {columns.map((column) => (
                        <th key={column}>{column}</th>
                      ))}
                    </tr>
                  </thead>
                  <tbody>
                    {sample.map((row, index) => (
                      <tr key={index}>
                        {columns.map((column) => (
                          <td key={column}>{formatCell(row[column])}</td>
                        ))}
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            )}
          </div>
        );
      })}
    </>
  );
}

function RunDlqView({response}: {response: WasmRunResponse}): ReactNode {
  const dlq = response.dlq ?? [];
  if (dlq.length === 0) {
    // A failed run has no dead letters because it never routed rows —
    // surface the structured error instead of a misleading all-clear.
    if (response.error) {
      return (
        <div className="af-playground__runerror" role="alert">
          <strong>{response.error.code}</strong> {response.error.message}
        </div>
      );
    }
    return (
      <p className="af-playground__panelnote">
        {translate({
          id: 'af.playground.dlqEmpty',
          message: 'No dead letters — every row flowed through the pipeline.',
          description: 'Playground DLQ tab when the run produced no dead letters',
        })}
      </p>
    );
  }
  const rows = dlq.map((entry: WasmDlqEntry, index) => (
    <tr key={index}>
      <td>{new Date(entry.ts).toLocaleTimeString()}</td>
      <td>
        <code className="af-playground__codechip">{entry.stage}</code>
      </td>
      <td>
        <code
          className={clsx('af-playground__codechip', 'af-playground__codechip--err')}
        >
          {entry.code}
        </code>
      </td>
      <td className="af-playground__dlqmsg">{entry.message}</td>
      <td>{entry.row_ref ?? ''}</td>
    </tr>
  ));
  return (
    <>
      {response.status === 'error' && response.error && (
        <div className="af-playground__runerror" role="alert">
          <strong>{response.error.code}</strong> {response.error.message}
        </div>
      )}
      <div className="af-playground__tablewrap">
        <table className="af-playground__table">
          <thead>
            <tr>
              <th>
                {translate({id: 'af.playground.dlqTs', message: 'time', description: 'Playground DLQ tab column header'})}
              </th>
              <th>
                {translate({id: 'af.playground.dlqStage', message: 'stage', description: 'Playground DLQ tab column header'})}
              </th>
              <th>
                {translate({id: 'af.playground.dlqCode', message: 'code', description: 'Playground DLQ tab column header'})}
              </th>
              <th>
                {translate({id: 'af.playground.dlqMessage', message: 'message', description: 'Playground DLQ tab column header'})}
              </th>
              <th>
                {translate({id: 'af.playground.dlqRow', message: 'row', description: 'Playground DLQ tab column header'})}
              </th>
            </tr>
          </thead>
          <tbody>{rows}</tbody>
        </table>
      </div>
    </>
  );
}

export default function PlaygroundInner({
  initialConfig,
  height = 320,
  label,
  presets,
  fullscreen = false,
  onConfigChange,
}: PlaygroundInnerProps): ReactNode {
  const {siteConfig} = useDocusaurusContext();
  const baseUrl = siteConfig.baseUrl;

  const editorHostRef = useRef<HTMLDivElement>(null);
  const viewRef = useRef<EditorView | null>(null);
  const mountedRef = useRef(true);
  const changeTimer = useRef<ReturnType<typeof setTimeout>>(undefined);

  const [status, setStatus] = useState<RunStatus>('idle');
  const [engine, setEngine] = useState<WasmEngine | null>(null);
  const [heavyEngine, setHeavyEngine] = useState<WasmEngine | null>(null);
  const [engineError, setEngineError] = useState<string | null>(null);
  const [errors, setErrors] = useState<DiagItem[]>([]);
  const [dag, setDag] = useState<WasmDag | null>(null);
  const [caps, setCaps] = useState<WasmCapabilities | null>(null);
  const [runResponse, setRunResponse] = useState<WasmRunResponse | null>(null);
  const [resultTab, setResultTab] = useState<'dag' | 'output' | 'dlq'>('dag');
  const [mobilePane, setMobilePane] = useState<'editor' | 'result'>('editor');
  const [copyState, setCopyState] = useState<'idle' | 'copied' | 'failed'>('idle');
  const [activePreset, setActivePreset] = useState(0);

  useEffect(() => {
    mountedRef.current = true;
    return () => {
      mountedRef.current = false;
      clearTimeout(changeTimer.current);
    };
  }, []);

  // Create the editor once. This component only mounts after the lazy
  // chunk loads, so this is the exact point CodeMirror 6 enters the page.
  useEffect(() => {
    if (!editorHostRef.current || viewRef.current) {
      return;
    }
    const view = new EditorView({
      state: EditorState.create({
        doc: initialConfig,
        extensions: [
          lineNumbers(),
          history(),
          keymap.of([...defaultKeymap, ...historyKeymap, indentWithTab]),
          yaml(),
          diagnosticsField,
          errorGutter,
          syntaxHighlighting(yamlHighlight),
          editorTheme,
          EditorView.contentAttributes.of({
            'aria-label': label ?? 'Pipeline configuration editor',
          }),
        ],
      }),
      parent: editorHostRef.current,
    });
    viewRef.current = view;
    return () => {
      view.destroy();
      if (viewRef.current === view) {
        viewRef.current = null;
      }
    };
    // initialConfig is intentionally read once; preset swaps go through applyDoc.
  }, []);

  const currentDoc = useCallback((): string => viewRef.current?.state.doc.toString() ?? '', []);

  const applyDoc = useCallback((doc: string) => {
    const view = viewRef.current;
    if (!view) {
      return;
    }
    view.dispatch({changes: {from: 0, to: view.state.doc.length, insert: doc}});
  }, []);

  const applyDiags = useCallback((items: DiagItem[]) => {
    setErrors(items);
    const view = viewRef.current;
    if (view) {
      view.dispatch({effects: setDiags.of(items)});
    }
  }, []);

  // Debounced hash serialization (fullscreen only).
  const notifyChange = useCallback(() => {
    if (!fullscreen || !onConfigChange) {
      return;
    }
    clearTimeout(changeTimer.current);
    changeTimer.current = setTimeout(() => onConfigChange(currentDoc()), 400);
  }, [fullscreen, onConfigChange, currentDoc]);

  useEffect(() => {
    const view = viewRef.current;
    if (!view) {
      return;
    }
    const listener = () => notifyChange();
    view.dom.addEventListener('input', listener);
    return () => view.dom.removeEventListener('input', listener);
  }, [notifyChange]);

  const jumpToLine = useCallback((line: number) => {
    const view = viewRef.current;
    if (!view || line < 1 || line > view.state.doc.lines) {
      return;
    }
    const info = view.state.doc.line(line);
    view.dispatch({
      selection: {anchor: info.from},
      effects: EditorView.scrollIntoView(info.from, {y: 'center'}),
    });
    view.focus();
  }, []);

  const run = useCallback(async () => {
    setStatus('running');
    const yamlText = currentDoc();
    try {
      if (!wasmManifest.available) {
        // Honest static knowledge: this deployment shipped without a chunk.
        throw new Error(
          'the wasm engine chunk was not built into this deployment (build-time manifest says unavailable)',
        );
      }
      const active = engine ?? (await loadWasmEngine(baseUrl));
      if (!mountedRef.current) {
        return;
      }
      setEngine(active);
      setEngineError(null);
      setCaps(active.capabilities());

      // Chunk routing runs FIRST, off the stub-tolerant DAG export: a base
      // build's deep validation rejects heavy-surface configs outright
      // (stub codecs fail the validation decode probe), so the heavy-surface
      // decision must happen before parseAndValidate. exportDag compiles the
      // spec without constructing component internals, and surfaces syntax
      // errors with the same line/column shape.
      const dagResponse = active.exportDag(yamlText);
      if (!mountedRef.current) {
        return;
      }
      if (!dagResponse.ok) {
        applyDiags(
          (dagResponse.errors ?? [])
            .filter((e) => e.line != null)
            .map((e) => ({line: e.line as number, message: e.message})),
        );
        setStatus('failed');
        return;
      }
      setDag(dagResponse.dag ?? null);

      // Heavy-chunk routing (l2-execute-contract.md §6): a config that
      // references any component outside the base execute surface needs the
      // heavy chunk (DataFusion SQL, Protobuf, event-time windows, fan-in).
      // The whole flow re-runs through the heavy engine so every result
      // surface — validation, DAG, output — comes from the engine that
      // actually executed the config. The load is lazy and cached; a
      // failure renders the honest error card, never a fake result.
      const baseOps = new Set(active.capabilities().execute_caps?.operators ?? []);
      // Source codecs (debezium_json/protobuf/...) never appear as DAG
      // nodes; they ride the source node's meta (see dag_from_spec).
      const referenced = new Set(
        (dagResponse.dag?.nodes ?? []).flatMap((node: WasmDagNode) =>
          [node.component, (node.meta?.codec as string | undefined) ?? null].filter(Boolean),
        ),
      );
      const needsHeavy = [...referenced].some((component) => !baseOps.has(component));
      let executor = active;
      if (needsHeavy) {
        const heavy = heavyEngine ?? (await loadWasmEngine(baseUrl, 'heavy'));
        if (!mountedRef.current) {
          return;
        }
        setHeavyEngine(heavy);
        setCaps(heavy.capabilities());
        const heavyDag = heavy.exportDag(yamlText);
        if (!mountedRef.current) {
          return;
        }
        if (heavyDag.ok) {
          setDag(heavyDag.dag ?? null);
        }
        executor = heavy;
      }

      // Validate on the EXECUTING engine: base validation is stub-honest
      // (its stub codecs cannot decode), heavy validation constructs real
      // components.
      const validation = executor.parseAndValidate(yamlText);
      if (!mountedRef.current) {
        return;
      }
      applyDiags(
        validation.errors
          .filter((e: WasmValidationError) => e.line != null)
          .map((e) => ({line: e.line as number, message: e.message})),
      );
      if (!validation.ok) {
        setStatus('failed');
        return;
      }

      // L2: when the engine chunk declares execute, replay the pipeline for
      // real. An empty input_jsonl means the config's own generate/memory
      // source provides the data (every shipped preset is self-contained).
      // An L1 or degraded build has no runPipeline — the Output/DLQ tabs
      // keep their honest capability cards.
      setRunResponse(executor.runPipeline ? executor.runPipeline(yamlText, '') : null);
      setStatus('succeeded');
      setResultTab('dag');
    } catch (error) {
      if (!mountedRef.current) {
        return;
      }
      setEngineError(error instanceof Error ? error.message : String(error));
      setStatus('failed');
    }
  }, [engine, heavyEngine, baseUrl, currentDoc, applyDiags]);

  const reset = useCallback(() => {
    const doc = presets?.[activePreset]?.yaml ?? initialConfig;
    applyDoc(doc);
    applyDiags([]);
    setDag(null);
    setRunResponse(null);
    setEngineError(null);
    setStatus('idle');
    setResultTab('dag');
    if (fullscreen && onConfigChange) {
      onConfigChange(doc);
    }
  }, [applyDoc, applyDiags, presets, activePreset, initialConfig, fullscreen, onConfigChange]);

  const selectPreset = useCallback(
    (index: number) => {
      const doc = presets?.[index]?.yaml ?? initialConfig;
      setActivePreset(index);
      applyDoc(doc);
      applyDiags([]);
      setDag(null);
      setEngineError(null);
      setStatus('idle');
      if (fullscreen && onConfigChange) {
        onConfigChange(doc);
      }
    },
    [presets, applyDoc, applyDiags, initialConfig, fullscreen, onConfigChange],
  );

  const exportYaml = useCallback(() => {
    const blob = new Blob([currentDoc()], {type: 'application/yaml'});
    const url = URL.createObjectURL(blob);
    const anchor = document.createElement('a');
    anchor.href = url;
    anchor.download = 'config.yaml';
    anchor.click();
    URL.revokeObjectURL(url);
  }, [currentDoc]);

  const copyCommand = useCallback(() => {
    writeClipboard(buildLocalCommand(currentDoc())).then((ok) => {
      setCopyState(ok ? 'copied' : 'failed');
      setTimeout(() => setCopyState('idle'), 2000);
    });
  }, [currentDoc]);

  const busy = status === 'running';
  const gz = wasmManifest.available
    ? `${(wasmManifest.base.gzipBytes / 1024 / 1024).toFixed(2)} MB gz + heavy ${(wasmManifest.heavy.gzipBytes / 1024 / 1024).toFixed(1)} MB on demand`
    : null;

  const runLabel =
    busy
      ? translate({id: 'af.playground.running', message: 'Running…', description: 'Playground Run button while the engine works'})
      : translate({id: 'af.playground.run', message: 'Run', description: 'Playground Run button'});

  return (
    <div className="af-playground__frame">
      {/* ---------------- editor pane ---------------- */}
      <div
        className="af-playground__pane af-playground__pane--editor"
        data-mobile-active={mobilePane === 'editor' || undefined}>
        <div className="af-playground__head">
          <span className="af-playground__fname">config.yaml</span>
          {presets && presets.length > 0 && (
            <span className="af-playground__presetchips" role="group" aria-label="Sample presets">
              {presets.map((preset, i) => (
                <button
                  key={preset.id}
                  type="button"
                  title={preset.desc}
                  className={clsx('af-playground__presetchip', i === activePreset && 'af-playground__presetchip--active')}
                  onClick={() => selectPreset(i)}>
                  {translate({id: preset.labelKey, message: preset.label, description: 'Playground sample preset name'})}
                </button>
              ))}
            </span>
          )}
          <span className="af-playground__headgrow" />
          {fullscreen && (
            <button type="button" className="af-playground__ghostbtn" onClick={exportYaml}>
              {translate({id: 'af.playground.export', message: 'Export YAML', description: 'Export the current config as a YAML file'})}
            </button>
          )}
          <button
            type="button"
            className="af-playground__ghostbtn"
            onClick={reset}
            disabled={busy}>
            {translate({id: 'af.playground.reset', message: 'Reset', description: 'Playground Reset button'})}
          </button>
          <button
            type="button"
            className="af-playground__runbtn"
            data-status={status}
            onClick={run}
            disabled={busy}>
            {busy && <span className="af-playground__spinner" aria-hidden="true" />}
            {runLabel}
          </button>
        </div>
        <div
          className="af-playground__editor"
          style={{height}}
          data-status={status}
          ref={editorHostRef}
        />
        {status === 'failed' && errors.length > 0 && (
          <div className="af-playground__errbar" role="alert">
            <span className="af-playground__errbar-title">
              {translate({id: 'af.playground.invalid', message: 'Configuration rejected by the engine', description: 'Playground error bar title'})}
            </span>
            {errors.slice(0, 3).map((item, i) => (
              <div key={i} className="af-playground__errbar-row">
                {item.line != null && (
                  <button
                    type="button"
                    className="af-playground__errline-jump"
                    onClick={() => jumpToLine(item.line)}>
                    :{item.line}
                  </button>
                )}
                <span className="af-playground__errbar-msg">{item.message}</span>
              </div>
            ))}
            {errors.length > 3 && (
              <div className="af-playground__errbar-row">
                <span className="af-playground__errbar-msg">
                  {translate(
                    {id: 'af.playground.moreErrors', message: '…and {count} more', description: 'Playground error bar overflow note'},
                    {count: errors.length - 3},
                  )}
                </span>
              </div>
            )}
          </div>
        )}
        {status === 'failed' && engineError && (
          <div className="af-playground__errbar af-playground__errbar--engine" role="alert">
            <span className="af-playground__errbar-title">
              {translate({id: 'af.playground.engineFailed', message: 'Browser engine failed to load', description: 'Playground engine load failure title'})}
            </span>
            <span className="af-playground__errbar-msg">{engineError}</span>
          </div>
        )}
      </div>

      {/* ---------------- result pane ---------------- */}
      <div
        className="af-playground__pane af-playground__pane--result"
        data-mobile-active={mobilePane === 'result' || undefined}>
        <div className="af-playground__head">
          <span className="af-playground__rslabel">
            {translate({id: 'af.playground.result', message: 'RESULT', description: 'Playground result pane label'})}
          </span>
          <span className="af-playground__headgrow" />
          <span className="af-playground__wasmchip">
            wasm · in-browser{gz ? ` · ${gz}` : ''}
          </span>
        </div>
        <div className="af-playground__rstabs" role="tablist" aria-label="Result views">
          {(
            [
              ['dag', {id: 'af.playground.tabDag', message: 'DAG topology', description: 'Playground result tab: compiled DAG'}],
              ['output', {id: 'af.playground.tabOutput', message: 'Output', description: 'Playground result tab: output preview'}],
              ['dlq', {id: 'af.playground.tabDlq', message: 'DLQ', description: 'Playground result tab: dead-letter queue'}],
            ] as const
          ).map(([tab, t]) => (
            <button
              key={tab}
              type="button"
              role="tab"
              aria-selected={resultTab === tab}
              className={clsx('af-playground__rstab', resultTab === tab && 'af-playground__rstab--active')}
              onClick={() => setResultTab(tab)}>
              {translate(t)}
            </button>
          ))}
        </div>

        {engineError ? (
          <div className="af-playground__degrade" role="note">
            <p className="af-playground__degrade-title">
              {translate({
                id: 'af.playground.degradeTitle',
                message: 'Browser engine unavailable',
                description: 'Playground honest degradation card title',
              })}
            </p>
            <p className="af-playground__degrade-body">
              {translate({
                id: 'af.playground.degradeBody',
                message:
                  'The in-browser wasm engine failed to load in this environment, so no result can be shown here — the Playground never renders a fabricated one. Run the same config locally instead:',
                description: 'Playground honest degradation card body',
              })}
            </p>
            <pre className="af-playground__cmd">{`arkflow --config config.yaml --validate\narkflow --config config.yaml`}</pre>
            <div className="af-playground__degrade-links">
              <a href={`${baseUrl}docs/get-started/quickstart`}>
                {translate({id: 'af.playground.degradeQuickstart', message: 'Quickstart guide →', description: 'Degradation card link to the quickstart'})}
              </a>
              <a href={`${baseUrl}docs/reference/cli`}>
                {translate({id: 'af.playground.degradeCli', message: 'CLI reference →', description: 'Degradation card link to the CLI reference'})}
              </a>
            </div>
          </div>
        ) : resultTab === 'dag' ? (
          <div className="af-playground__panel" role="tabpanel">
            {status === 'succeeded' && dag ? (
              <DagView dag={dag} />
            ) : status === 'failed' ? (
              <p className="af-playground__panelnote">
                {translate({
                  id: 'af.playground.dagBlocked',
                  message: 'Validation failed — fix the highlighted lines and Run again to see the real compiled topology.',
                  description: 'Playground DAG tab when validation failed',
                })}
              </p>
            ) : (
              <p className="af-playground__panelnote">
                {status === 'running'
                  ? translate({id: 'af.playground.dagRunning', message: 'Compiling with the in-browser engine…', description: 'Playground DAG tab while running'})
                  : translate({id: 'af.playground.dagIdle', message: 'Not run yet. Press Run to compile this config with the real engine (in your browser).', description: 'Playground DAG tab in idle state'})}
              </p>
            )}
          </div>
        ) : runResponse ? (
          // L2 build: the engine replayed the pipeline — render the real
          // output sample / dead-letter rows it returned.
          <div className="af-playground__panel" role="tabpanel">
            {resultTab === 'output' ? (
              <RunOutputView response={runResponse} />
            ) : (
              <RunDlqView response={runResponse} />
            )}
          </div>
        ) : (
          <div className="af-playground__panel" role="tabpanel">
            <div className="af-playground__l2card">
              <p className="af-playground__l2title">
                {resultTab === 'output'
                  ? translate({id: 'af.playground.l2OutputTitle', message: 'Output preview ships with L2', description: 'Honest L2 card title for the Output tab'})
                  : translate({id: 'af.playground.l2DlqTitle', message: 'DLQ rows ship with L2', description: 'Honest L2 card title for the DLQ tab'})}
              </p>
              {caps?.degrade_reason && (
                <p className="af-playground__l2body">
                  <span className="af-playground__enginelabel">{caps.degrade_reason}</span>
                </p>
              )}
              <p className="af-playground__l2body">
                {translate({
                  id: 'af.playground.l2Body',
                  message:
                    'This sandbox is L1: real config validation and real compiled-DAG export, in your browser. Data-plane execution (output / DLQ rows) is planned for L2 — until then this site will not fabricate execution results. Run the exact config below locally:',
                  description: 'Honest L2 card body explaining the capability boundary',
                })}
              </p>
              <pre className="af-playground__cmd">{buildLocalCommand(currentDoc())}</pre>
              <div className="af-playground__l2row">
                <button type="button" className="af-playground__ghostbtn" onClick={copyCommand} data-state={copyState}>
                  {copyState === 'copied'
                    ? translate({id: 'af.playground.copied', message: 'Copied ✓', description: 'Label after copying the local run command'})
                    : translate({id: 'af.playground.copyCommand', message: 'Copy local run command', description: 'Copy the arkflow -c - command'})}
                </button>
                {caps && (
                  <span className="af-playground__enginelabel">
                    arkflow {caps.version} ·{' '}
                    {caps.execute
                      ? translate({
                          id: 'af.playground.engineL2',
                          message: 'L2 (real in-browser execution)',
                          description: 'Engine label when the build executes pipelines',
                        })
                      : translate({
                          id: 'af.playground.engineL1',
                          message: 'L1 (validation + DAG only)',
                          description: 'Engine label when the build cannot execute',
                        })}
                  </span>
                )}
              </div>
            </div>
          </div>
        )}
      </div>

      {/* ---------------- footer ---------------- */}
      <div className="af-playground__foot">
        <span>
          {translate({
            id: 'af.playground.privacy',
            message: 'Runs in your browser via WebAssembly — nothing leaves this page.',
            description: 'Playground persistent privacy footer',
          })}
          {caps && ` · arkflow ${caps.version} (wasm)`}
        </span>
        {caps && caps.components.length > 0 && (
          <details className="af-playground__wl">
            <summary>
              {translate(
                {id: 'af.playground.whitelist', message: 'Sandbox whitelist ({count} components)', description: 'Playground sandbox component whitelist disclosure'},
                {count: caps.components.length},
              )}
            </summary>
            <div className="af-playground__wlchips">
              {caps.components.map((component) => (
                <span
                  key={`${component.kind}/${component.name}`}
                  className={clsx('af-playground__wlchip', component.deprecated && 'af-playground__wlchip--deprecated')}>
                  {component.kind}/{component.name}
                  {component.deprecated && (
                    <em>{translate({id: 'af.playground.deprecated', message: 'rejected', description: 'Flag for deprecated sandbox components'})}</em>
                  )}
                </span>
              ))}
            </div>
          </details>
        )}
      </div>

      {/* Narrow-viewport segmented switcher (hidden on desktop by CSS) */}
      <div className="af-playground__seg" role="tablist" aria-label="Playground panes">
        {(
          [
            ['editor', {id: 'af.playground.segEditor', message: 'Editor', description: 'Mobile segment switch: editor pane'}],
            ['result', {id: 'af.playground.segResult', message: 'Result', description: 'Mobile segment switch: result pane'}],
          ] as const
        ).map(([pane, t]) => (
          <button
            key={pane}
            type="button"
            role="tab"
            aria-selected={mobilePane === pane}
            className={clsx('af-playground__segbtn', mobilePane === pane && 'af-playground__segbtn--active')}
            onClick={() => setMobilePane(pane)}>
            {translate(t)}
          </button>
        ))}
      </div>
    </div>
  );
}
