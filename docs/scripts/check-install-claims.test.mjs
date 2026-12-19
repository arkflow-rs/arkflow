import assert from 'node:assert/strict';
import {spawnSync} from 'node:child_process';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import test from 'node:test';

test('check translated pages and distinguish package names from local installs', (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'arkflow-install-claims-'));
  t.after(() => fs.rmSync(root, {recursive: true, force: true}));
  const script = path.join(root, 'docs/scripts/check-install-claims.mjs');
  const locale = path.join(root, 'docs/i18n/zh-Hans/tutorial.md');
  for (const file of [script, locale]) fs.mkdirSync(path.dirname(file), {recursive: true});
  fs.copyFileSync(new URL('./check-install-claims.mjs', import.meta.url), script);
  const check = (lines) => {
    fs.writeFileSync(locale, lines.join('\n'));
    return spawnSync(process.execPath, [script], {encoding: 'utf8'});
  };

  const valid = check([
    'python -m pip install ./arkflow-0.6.0-cp312-cp312-manylinux_x86_64.whl',
    'pip3 install --upgrade arkflow-tools',
    'pip install "arkflow @ file:///tmp/arkflow.whl"',
    'pip install --no-index --find-links ./dist arkflow',
  ]);
  assert.equal(valid.status, 0, valid.stderr);

  const invalid = check(['# 安装', 'pip3 install arkflow', 'python -m pip install --upgrade arkflow', 'pip install -U "arkflow==0.6.0"']);
  assert.equal(invalid.status, 1, invalid.stderr);
  for (const line of [2, 3, 4]) assert.ok(invalid.stderr.includes(`tutorial.md:${line}:`), invalid.stderr);
});
