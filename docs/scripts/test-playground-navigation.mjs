import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {test} from 'node:test';
import ts from 'typescript';

// Reuse the browser's TypeScript without needing a bundler or a DOM for the URL rules.
const source = readFileSync(new URL('../src/components/playground/configHash.ts', import.meta.url), 'utf8');
const {outputText} = ts.transpileModule(source, {
  compilerOptions: {module: ts.ModuleKind.ESNext, target: ts.ScriptTarget.ES2022},
});
const {encodeConfigHash, resolveConfigNavigation} = await import(
  `data:text/javascript;base64,${Buffer.from(outputText).toString('base64')}`
);

test('Playground Back and Forward reload the configuration matching the URL', () => {
  const defaultConfig = '# default example';
  const sharedConfig = '# 分享配置\nstreams: []';
  const hash = '#config=' + encodeConfigHash(sharedConfig);
  assert.equal(resolveConfigNavigation('', hash, defaultConfig), sharedConfig);
  assert.equal(resolveConfigNavigation(hash, '', defaultConfig), defaultConfig);
});

test('ordinary anchors and malformed hashes do not reset the editor', () => {
  const hash = '#config=' + encodeConfigHash('streams: []');
  assert.equal(resolveConfigNavigation(hash, '#main-content', 'fallback'), null);
  assert.equal(resolveConfigNavigation('#main-content', '', 'fallback'), null);
  assert.equal(resolveConfigNavigation(hash, '#config=A', 'fallback'), null);
});
