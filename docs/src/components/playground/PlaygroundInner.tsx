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

import {useCallback, useEffect, useMemo, useRef, useState} from 'react';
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
import {runInWorker} from './wasmClient';
import type {WasmChunkVariant} from './wasmClient';
import type {
  WasmCapabilities,
  WasmDag,
  WasmDlqEntry,
  WasmOutputSample,
  WasmRunError,
  WasmRunResponse,
} from './wasmClient';
import {attachOverflowFade} from '@site/src/components/overflowFade';
import DagView from './DagView';

export interface PresetEntry {
  id: string;
  labelKey: string;
  descKey: string;
  label: string;
  desc: string;
  yaml: string;
  /** Declared engine chunk for heavy-surface presets (§6); routing
   * heuristics cover the rest. */
  chunk?: 'base' | 'heavy';
  /** Structure-only presets: validate + DAG, never execute. */
  mode?: 'structure';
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
  line?: number; // semantic diagnostics can have a path but no line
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
        if (item.line != null && item.line >= 1 && item.line <= tr.state.doc.lines) {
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
      if (item.line != null && item.line >= 1 && item.line <= view.state.doc.lines) {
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

// Epoch-ms columns render as ISO-8601 instead of a bare 13-digit number
// (D4); the raw value stays available as the cell's title attribute.
const TS_COLUMN_RE = /^(ts|time|timestamp)$|_(ts|time|timestamp|at)$/;
const TS_VALUE_MIN = 1e12; // 2001-09-09 in ms — below this it's not an epoch ms column
const TS_VALUE_MAX = 1e14; // well beyond plausible timestamps

function isEpochMillis(column: string, value: unknown): value is number {
  return (
    TS_COLUMN_RE.test(column) &&
    typeof value === 'number' &&
    Number.isFinite(value) &&
    value >= TS_VALUE_MIN &&
    value <= TS_VALUE_MAX
  );
}

function formatEpoch(value: number): string {
  return new Date(value).toISOString().replace('T', ' ').replace('Z', ' UTC');
}

// Replay counts non-empty records, not lines in the input editor. Preserve
// the engine's row reference and map it back to a visible location. Do not
// allocate an array per blank line or try to decode the input a second time.
function inputLocations(jsonl: string, run: WasmRunResponse | null) {
  const lines = new Map<number, number>();
  const rejected = run?.error?.code === 'SOURCE_ERROR'
    ? /^source codec rejected row (\d+):/.exec(run.error.message)
    : null;
  const rejectedRow = rejected ? Number(rejected[1]) : undefined;
  if (jsonl && (rejectedRow || run?.dlq?.length)) {
    let start = 0;
    for (let line = 1; start < jsonl.length; line++) {
      const end = jsonl.indexOf('\n', start);
      const text = jsonl.slice(start, end === -1 ? undefined : end);
      if (/\P{White_Space}/u.test(text)) lines.set(lines.size + 1, line);
      if (end === -1 || lines.size === rejectedRow) break;
      start = end + 1;
    }
  }
  return {lines, rejectedLine: rejectedRow ? lines.get(rejectedRow) : undefined};
}

function RunErrorView({error, rejectedLine}: {error: WasmRunError; rejectedLine?: number}): ReactNode {
  return (
    <div className="af-playground__runerror" role="alert">
      {rejectedLine != null ? (
        <>
          <strong>{translate(
            {id: 'af.playground.rejectedLine', message: 'Input rejected at JSONL line {line}.'},
            {line: rejectedLine},
          )}</strong>
          <details>
            <summary>{error.code}</summary>
            {error.message}
          </details>
        </>
      ) : (
        <><strong>{error.code}</strong> {error.message}</>
      )}
      {error.line != null && (
        <span className="af-playground__enginelabel">
          {' '}
          (line {error.line}
          {error.col != null ? `:${error.col}` : ''})
        </span>
      )}
    </div>
  );
}

function RunOutputView({response, rejectedLine}: {
  response: WasmRunResponse;
  rejectedLine?: number;
}): ReactNode {
  const outputs = response.outputs ?? {};
  const streamIds = Object.keys(outputs);
  const tableWrapRef = useRef<HTMLDivElement | null>(null);
  // Edge fades on the sample table (D4): the wrapper carries data-overflow
  // flags so custom.css only paints gradients when content actually
  // continues beyond the visible box.
  useEffect(() => {
    const el = tableWrapRef.current;
    if (!el) {
      return undefined;
    }
    return attachOverflowFade(el);
  }, [streamIds.join(',')]);
  // Pre-flight rejections carry no output. Preserve any partial output
  // supplied by other errors and show the same location on both tabs.
  const errorView = response.error
    ? <RunErrorView error={response.error} rejectedLine={rejectedLine} />
    : null;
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
              {output.batches != null && translate(
                {id: 'af.playground.outputBatches', message: ' · batches: {count}'},
                {count: output.batches},
              )}
              {response.input_truncated && translate({id: 'af.playground.inputLimit', message: ' · input limit reached'})}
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
            {output.rows === 0 && response.status === 'ok' && !response.input_truncated && (
              <p className="af-playground__panelnote" role="status">
                {response.dlq?.length
                  ? translate({id: 'af.playground.emptyDlq', message: 'No output. Check the DLQ tab for rejected records.'})
                  : translate({id: 'af.playground.emptyOutput', message: 'Run completed with no output. Check the input values and filter conditions.'})}
              </p>
            )}
            {sample.length > 0 && (
              <>
                <div className="af-playground__tablefade">
                  <div className="af-playground__tablewrap" ref={tableWrapRef}>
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
                            {columns.map((column) => {
                              const value = row[column];
                              const epoch = isEpochMillis(column, value);
                              return (
                                <td
                                  key={column}
                                  title={epoch ? String(value) : undefined}>
                                  {epoch
                                    ? formatEpoch(value as number)
                                    : formatCell(value)}
                                </td>
                              );
                            })}
                          </tr>
                        ))}
                      </tbody>
                    </table>
                  </div>
                </div>
                {output.truncated && (
                  <p className="af-playground__tablefoot">
                    {translate(
                      {
                        id: 'af.playground.tableFoot',
                        message:
                          'Showing the first {shown} of {total} rows — scroll the table for more.',
                        description:
                          'Playground output tab: table footnote when the sample is truncated',
                      },
                      {shown: sample.length, total: output.rows},
                    )}
                  </p>
                )}
              </>
            )}
          </div>
        );
      })}
    </>
  );
}

function RunDlqView({response, locations}: {
  response: WasmRunResponse;
  locations: ReturnType<typeof inputLocations>;
}): ReactNode {
  const {lines, rejectedLine} = locations;
  const dlq = response.dlq ?? [];
  if (dlq.length === 0) {
    // A failed run has no dead letters because it never routed rows —
    // surface the structured error instead of a misleading all-clear.
    if (response.error) {
      return <RunErrorView error={response.error} rejectedLine={rejectedLine} />;
    }
    return (
      <p className="af-playground__panelnote">
        {translate({
          id: 'af.playground.dlqEmpty',
          message: 'No dead letters.',
          description: 'Playground DLQ tab when the run produced no dead letters',
        })}
      </p>
    );
  }
  const rows = dlq.slice(0, 1000).map((entry: WasmDlqEntry, index) => (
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
      <td>{entry.row_ref != null && lines.has(entry.row_ref)
        ? translate({id: 'af.playground.inputLine', message: 'JSONL line {line}'}, {line: lines.get(entry.row_ref)!})
        : entry.row_ref ?? ''}</td>
    </tr>
  ));
  return (
    <>
      {response.status === 'error' && response.error && (
        <RunErrorView error={response.error} rejectedLine={rejectedLine} />
      )}
      {dlq.length > 1000 && (
        <p className="af-playground__panelnote">
          {translate({id: 'af.playground.dlqLimit', message: 'Showing the first 1,000 dead letters.'})}
        </p>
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
  const controller = useRef<AbortController | null>(null);
  const [blocker, setBlocker] = useState<string | null>(null);
  const [jsonl, setJsonl] = useState('');
  const [editorYaml, setEditorYaml] = useState(initialConfig);
  const [engineError, setEngineError] = useState<string | null>(null);
  const [errors, setErrors] = useState<DiagItem[]>([]);
  const [dag, setDag] = useState<WasmDag | null>(null);
  const [caps, setCaps] = useState<WasmCapabilities | null>(null);
  const [runResponse, setRunResponse] = useState<WasmRunResponse | null>(null);
  const [resultTab, setResultTab] = useState<'dag' | 'output' | 'dlq'>('dag');
  const [mobilePane, setMobilePane] = useState<'editor' | 'result'>('editor');
  const [copyState, setCopyState] = useState<'idle' | 'copied' | 'failed'>('idle');
  const [activePreset, setActivePreset] = useState(() => presets?.findIndex((p) => p.yaml === initialConfig) ?? -1);
  // D9: runSeq re-keys the DAG panel so each success replays the subtle
  // pop-in transition.
  const [runSeq, setRunSeq] = useState(0);

  const clearResult = useCallback(() => {
    controller.current?.abort();
    setDag(null);
    setRunResponse(null);
    setBlocker(null);
    setEngineError(null);
    setErrors([]);
    setStatus('idle');
    setResultTab('dag');
  }, []);

  useEffect(() => {
    mountedRef.current = true;
    return () => {
      mountedRef.current = false;
      controller.current?.abort();
      clearTimeout(changeTimer.current);
    };
  }, []);

  // Create the editor once. This component only mounts after the lazy
  // chunk loads, so this is the exact point CodeMirror 6 enters the page.
  // Mod-Enter runs the pipeline (D5); the closure reads the latest run
  // through a ref so the one-shot extension stays current.
  const runRef = useRef<() => void>((): void => {});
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
          keymap.of([
            {
              key: 'Mod-Enter',
              run: () => {
                runRef.current();
                return true;
              },
            },
          ]),
          keymap.of([...defaultKeymap, ...historyKeymap, indentWithTab]),
          yaml(),
          diagnosticsField,
          errorGutter,
          syntaxHighlighting(yamlHighlight),
          editorTheme,
          EditorView.updateListener.of((update) => {
            if (!update.docChanged) return;
            setEditorYaml(update.state.doc.toString());
            clearResult();
            if (fullscreen && onConfigChange) {
              clearTimeout(changeTimer.current);
              changeTimer.current = setTimeout(() => onConfigChange(update.state.doc.toString()), 400);
            }
          }),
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
    clearResult();
    const current = new AbortController();
    controller.current = current;
    setStatus('running');
    // Chunk routing (l2-execute-contract.md §6): the preset's own `chunk`
    // declaration wins; a window buffer carrying time_field /
    // aggregate_fields wants the heavy chunk's event-time semantics; and a
    // base-chunk refusal whose validation flagged an execution blocker (the
    // bounded SQL subset, or a component outside the base execute set)
    // escalates to the heavy chunk once before surfacing the error.
    const text = currentDoc();
    const activePresetEntry = presets?.find((preset) => preset.yaml === text);
    let variant: WasmChunkVariant =
      activePresetEntry?.chunk === 'heavy' || /time_field|aggregate_fields/.test(text)
        ? 'heavy'
        : 'base';
    try {
      if (!wasmManifest.available) throw new Error('This deployment has no WebAssembly bundle.');
      let result = await runInWorker(baseUrl, text, jsonl.trim() ? jsonl : '', current.signal, variant);
      if (
        variant === 'base' &&
        // An explicitly structure-only preset must keep its advertised
        // behavior even when the optional engine could execute its SQL.
        activePresetEntry?.mode !== 'structure' &&
        result.validation.ok &&
        result.validation.execution_blocker &&
        wasmManifest.heavy
      ) {
        // The base chunk admits the structure but refuses execution; the
        // heavy chunk may own the surface (bounded-SQL refusals, protobuf,
        // fan-in children). One escalation, then the result stands.
        variant = 'heavy';
        result = await runInWorker(baseUrl, text, jsonl.trim() ? jsonl : '', current.signal, variant);
      }
      const {caps, validation, topology, run} = result;
      if (!mountedRef.current || current.signal.aborted) return;
      setCaps(caps);
      const issues = validation.ok ? topology?.errors : validation.errors;
      applyDiags((issues ?? []).map((issue) => ({
        line: issue.line ?? undefined,
        message: issue.path ? issue.path + ': ' + issue.message : issue.message,
      })));
      if (!validation.ok || !topology?.ok) {
        setStatus('failed');
        return;
      }
      setDag(topology.dag ?? null);
      setBlocker(validation.execution_blocker ?? caps.degrade_reason ?? null);
      setRunResponse(run ?? null);
      setStatus(run?.status === 'error' ? 'failed' : 'succeeded');
      setResultTab(run ? 'output' : 'dag');
      setMobilePane('result');
      // D9: re-key the DAG panel so each success replays the pop-in.
      setRunSeq((value) => value + 1);
    } catch (error) {
      if (!mountedRef.current || current.signal.aborted) return;
      setEngineError(error instanceof Error ? error.message : String(error));
      setStatus('failed');
    }
  }, [baseUrl, currentDoc, jsonl, presets, clearResult, applyDiags]);
  runRef.current = run;

  const selectPreset = useCallback((index: number) => {
    setActivePreset(index);
    applyDoc(presets?.[index]?.yaml ?? initialConfig);
    applyDiags([]);
    clearResult();
    setJsonl('');
    setMobilePane('editor');
  }, [presets, applyDoc, applyDiags, clearResult, initialConfig]);

  const reset = useCallback(() => selectPreset(activePreset), [selectPreset, activePreset]);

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

  // Keep the reset target independent of the live sample label. Editing
  // the query or overriding its rows invalidates the sample's explanation.
  const exactPreset = presets?.findIndex((p) => p.yaml === editorYaml) ?? -1;
  const preview = presets?.[exactPreset];
  const locations = useMemo(() => inputLocations(jsonl, runResponse), [jsonl, runResponse]);
  const busy = status === 'running';
  const baseChunk = (wasmManifest as typeof wasmManifest & {
    base?: {gzipBytes: number};
    gzipBytes?: number;
  });
  const gzBytes = baseChunk.base?.gzipBytes ?? baseChunk.gzipBytes;
  const gz = wasmManifest.available && gzBytes
    ? `${(gzBytes / 1024 / 1024).toFixed(2)} MB gz`
    : null;
  // ⌘⏎ on Apple keyboards, Ctrl+⏎ elsewhere (D5 button affordance).
  const isMac =
    typeof navigator !== 'undefined' && /Mac|iPhone|iPad/i.test(navigator.userAgent);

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
          {presets?.length ? (
            <select
              className="af-playground__preset"
              aria-label={translate({id: 'af.playground.examples', message: 'Sample pipeline'})}
              value={exactPreset}
              onChange={(event) => selectPreset(Number(event.target.value))}>
              {exactPreset === -1 && <option value="-1" disabled>config.yaml</option>}
              {presets.map((preset, i) => (
                <option key={preset.id} value={i}>
                  {translate({id: preset.labelKey, message: preset.label, description: 'Playground sample preset name'})}
                </option>
              ))}
            </select>
          ) : (
            <span className="af-playground__fname">config.yaml</span>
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
            disabled={busy}
            title={translate({
              id: 'af.playground.runHint',
              message: 'Run the pipeline ({shortcut})',
              description: 'Playground Run button tooltip with the keyboard shortcut',
            }, {shortcut: isMac ? '⌘⏎' : 'Ctrl+⏎'})}>
            {busy && <span className="af-playground__spinner" aria-hidden="true" />}
            {runLabel}
            <kbd className="af-playground__runkbd">{isMac ? '⌘⏎' : 'Ctrl ⏎'}</kbd>
          </button>
        </div>
        {fullscreen && (jsonl.trim() || preview) && (
          <p className="af-playground__presetdesc">
            {jsonl.trim()
              ? translate({id: 'af.playground.usingJsonl', message: 'Using the JSONL below instead of the YAML input. Clear it to switch back.'})
              : preview && translate({id: preview.descKey, message: preview.desc})}
          </p>
        )}
        <div
          className="af-playground__editor"
          style={{height}}
          data-status={status}
          ref={editorHostRef}
        />
        {fullscreen && (
          <details className="af-playground__jsonl">
            <summary>
              {translate({id: 'af.playground.jsonl', message: 'Input data · JSON Lines (optional)'})}
              {jsonl.trim() && ' · ' + translate({id: 'af.playground.override', message: 'Override active'})}
            </summary>
            <label>
              {translate({id: 'af.playground.inputHint', message: 'One message per line replaces a single source. Leave blank to use YAML. Input rows are not included in the share link.'})}
              <textarea
                rows={4}
                spellCheck={false}
                value={jsonl}
                placeholder={'{"sensor":"A","value":21}\n{"sensor":"B","value":23}'}
                onChange={(event) => {
                  clearResult();
                  setJsonl(event.target.value);
                }}
              />
            </label>
          </details>
        )}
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
                    onClick={() => jumpToLine(item.line!)}>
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
              {translate({id: 'af.playground.engineFailed', message: 'Browser engine unavailable', description: 'Playground engine load failure title'})}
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
            {translate({id: 'af.playground.wasmChip', message: 'Wasm · in-browser'})}{gz ? ` · ${gz}` : ''}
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
              {tab === 'dlq' && runResponse?.dlq && ' (' + runResponse.dlq.length + ')'}
            </button>
          ))}
        </div>

        {blocker && (
          <div className="af-playground__scope" role="status">
            <strong>{translate({id: 'af.playground.structureOnly', message: 'Structure only'})}</strong>
            {' · '}{blocker.startsWith('sql:') ? translate({
              id: 'af.playground.sqlBlocker',
              message: 'This SQL query needs native ArkFlow. Try the SQL filter, group or same-batch self-join examples.',
            }) : blocker}
          </div>
        )}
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
          <div
            className="af-playground__panel"
            role="tabpanel"
            key={dag ? `dag-${runSeq}` : 'dag-static'}>
            {dag ? (
              <>
                <DagView dag={dag} response={runResponse} />
                {runResponse && !runResponse.error && runResponse.outputs && (
                  <p className="af-playground__dagstat">
                    {translate(
                      {
                        id: 'af.playground.dagstat',
                        message: 'Run complete — {rows} rows captured, {dlq} dead letters.',
                        description: 'Playground DAG tab: honest run summary line under the topology',
                      },
                      {
                        rows: Object.values(
                          runResponse.outputs as Record<string, WasmOutputSample>,
                        ).reduce((sum, output) => sum + output.rows, 0),
                        dlq: runResponse.dlq?.length ?? 0,
                      },
                    )}
                  </p>
                )}
              </>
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
              <RunOutputView response={runResponse} rejectedLine={locations.rejectedLine} />
            ) : (
              <RunDlqView response={runResponse} locations={locations} />
            )}
          </div>
        ) : !dag ? (
          <div className="af-playground__panel" role="tabpanel">
            <p className="af-playground__panelnote">
              {translate({id: 'af.playground.noOutput', message: 'Run a valid pipeline to inspect output and dead letters.'})}
            </p>
          </div>
        ) : (
          <div className="af-playground__panel" role="tabpanel">
            <div className="af-playground__l2card">
              <p className="af-playground__l2body">
                {translate({id: 'af.playground.native', message: 'No rows were run. Save the YAML and validate it with native ArkFlow before running locally.'})}
              </p>
              <pre className="af-playground__cmd">{buildLocalCommand(currentDoc())}</pre>
              <div className="af-playground__l2row">
                <button type="button" className="af-playground__ghostbtn" onClick={copyCommand} data-state={copyState}>
                  {copyState === 'copied'
                    ? translate({id: 'af.playground.copied', message: 'Copied ✓', description: 'Label after copying the local run command'})
                    : translate({id: 'af.playground.copyCommand', message: 'Copy local run command', description: 'Copy the arkflow -c - command'})}
                </button>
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
                {id: 'af.playground.whitelist', message: 'Component support ({count})'},
                {count: caps.components.length},
              )}
            </summary>
            {(['execute', 'subset', 'structure', 'rejected'] as const).map((mode) => {
              const components = caps.components.filter((component) => {
                if (component.deprecated) return mode === 'rejected';
                return (caps.execute ? component.support ?? 'structure' : 'structure') === mode;
              });
              if (!components.length) return null;
              const labels = {
                execute: translate({id: 'af.playground.canRun', message: 'Browser replay'}),
                subset: translate({id: 'af.playground.sqlSubset', message: 'Batch SQL · filter, aggregate or self-join'}),
                structure: translate({id: 'af.playground.structureOnly', message: 'Structure only'}),
                rejected: translate({id: 'af.playground.deprecated', message: 'Rejected'}),
              };
              return (
                <div key={mode} className="af-playground__support">
                  <strong>{labels[mode]} · {components.length}</strong>
                  <div className="af-playground__wlchips">
                    {components.map(({kind, name}) => (
                      <span key={kind + '/' + name} className="af-playground__wlchip">{kind}/{name}</span>
                    ))}
                  </div>
                </div>
              );
            })}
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
