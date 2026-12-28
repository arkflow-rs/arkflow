import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {test} from 'node:test';
import {createRequire} from 'node:module';
import {createElement} from 'react';
import {renderToStaticMarkup} from 'react-dom/server';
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

// Render the real result views with React's existing server renderer. The
// Worker is not needed for presentation tests; Docusaurus's locale and
// bundler aliases are supplied here instead of starting a docs server.
const require = createRequire(import.meta.url);
const zh = JSON.parse(readFileSync(new URL('../i18n/zh-Hans/code.json', import.meta.url), 'utf8'));
const components = new URL('../src/components/', import.meta.url);

function resultViews(locale) {
  const translate = ({id, message}, values = {}) =>
    (locale === 'zh-Hans' ? zh[id].message : message).replace(/\{(\w+)\}/g, (_, key) => values[key]);
  const modules = {'@docusaurus/Translate': {translate}};
  function load(file) {
    const source = readFileSync(new URL(file, components), 'utf8');
    const {outputText} = ts.transpileModule(source, {
      compilerOptions: {
        module: ts.ModuleKind.CommonJS,
        jsx: ts.JsxEmit.ReactJSX,
        target: ts.ScriptTarget.ES2022,
        esModuleInterop: true,
      },
    });
    const module = {exports: {}};
    new Function('require', 'module', 'exports', outputText)(
      id => Object.hasOwn(modules, id) ? modules[id] : require(id),
      module, module.exports,
    );
    return module.exports;
  }
  const dag = load('playground/DagView.tsx');
  modules['./DagView'] = dag;
  modules['./wasmClient'] = load('playground/wasmClient.ts');
  modules['@site/src/data/wasm-manifest.generated'] = load('../data/wasm-manifest.generated.ts');
  modules['@site/src/components/overflowFade'] = load('overflowFade.ts');
  modules['@docusaurus/useDocusaurusContext'] = () => { throw new Error('Unexpected full playground render'); };
  const {RunOutputView} = load('playground/PlaygroundInner.tsx');
  return {
    dag: props => renderToStaticMarkup(createElement(dag.default, props)),
    output: response => renderToStaticMarkup(createElement(RunOutputView, {response})),
  };
}

const helloDag = {
  id: 'hello',
  nodes: [
    {id: 'source', kind: 'source', label: 'generate', component: 'generate'},
    {id: 'sink', kind: 'sink', label: 'stdout', component: 'stdout'},
  ],
  edges: [{from: 'source', to: 'sink'}],
};
const cappedOutput = {
  rows: 1002, batches: 1002, truncated: true,
  sample: Array.from({length: 1000}, (_, reading) => ({reading})),
};

for (const [locale, messages] of Object.entries({
  en: {
    threshold: 'replay input threshold reached',
    preview: 'This preview contains only the first 1000 of 1002 output rows.',
    empty: 'Run completed with no output.',
  },
  'zh-Hans': {
    threshold: '输入行数已达到回放阈值',
    preview: '共输出 1002 行；此预览仅包含前 1000 行。',
    empty: '运行完成，没有输出。',
  },
})) {
  test(locale + ': the replay soft-limit flag is not proof that input rows were dropped', () => {
    const view = resultViews(locale);
    // The engine's soft_bound_truncates_with_the_flag_and_runs_to_the_hard_bound
    // test demonstrates that a finite 20,000-row input is processed in full.
    const response = {status: 'ok', input_truncated: true, outputs: {hello: {...cappedOutput, rows: 20000, batches: 20000}}};
    assert.ok(view.dag({dag: helloDag, response}).includes(messages.threshold));
    assert.ok(view.output(response).includes(messages.threshold));
  });

  test(locale + ': capped output displays only retained samples', () => {
    const view = resultViews(locale);
    const response = {status: 'ok', input_truncated: false, outputs: {hello: cappedOutput}};
    const html = view.output(response);
    assert.ok(html.includes(messages.preview), 'uncaptured rows are not available by scrolling');
    const body = html.match(/<tbody>(.*?)<\/tbody>/s)?.[1];
    assert.equal(body?.match(/<tr>/g)?.length, 1000);
    assert.ok(!html.includes(messages.threshold));
  });

  test(locale + ': zero-output guidance remains for a normal completed replay', () => {
    const view = resultViews(locale);
    const response = {status: 'ok', input_truncated: false, outputs: {hello: {rows: 0, batches: 0, truncated: false, sample: []}}};
    assert.ok(!view.dag({dag: helloDag, response}).includes(messages.threshold));
    assert.ok(view.output(response).includes(messages.empty));
  });
}
