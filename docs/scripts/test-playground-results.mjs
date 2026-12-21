import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {test} from 'node:test';
import ts from 'typescript';

const source = readFileSync(new URL('../src/components/playground/wasmClient.ts', import.meta.url), 'utf8');
const {outputText} = ts.transpileModule(source, {
  compilerOptions: {module: ts.ModuleKind.ESNext, target: ts.ScriptTarget.ES2022},
});
const {replayTotals} = await import(
  `data:text/javascript;base64,${Buffer.from(outputText).toString('base64')}`
);

test('counting sinks deliver rows without capturing samples', () => {
  assert.deepEqual(replayTotals({dropped: {rows: 2, truncated: false}}), {rows: 2, captured: 0});
});

test('capped and complete captures use retained entries rather than delivered rows', () => {
  const capped = {rows: 1002, truncated: true, sample: Array.from({length: 1000}, () => ({}))};
  const complete = {rows: 1, truncated: false, sample: [{reading: 0}]};
  assert.deepEqual(replayTotals({capped, complete}), {rows: 1003, captured: 1001});
  assert.deepEqual(replayTotals({}), {rows: 0, captured: 0});
});
