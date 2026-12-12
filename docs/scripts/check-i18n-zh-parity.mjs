#!/usr/bin/env node
/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

// Hard gate (SPEC §5.8): every translate({id: '...'}) / <Translate id>
// declared in site source MUST have a zh-Hans entry in code.json. A
// missing key turns the CI red here, instead of silently rendering the
// English default to Chinese readers.

import {readdirSync, readFileSync, statSync} from 'node:fs';
import {join, dirname} from 'node:path';
import {fileURLToPath} from 'node:url';

const root = join(dirname(fileURLToPath(import.meta.url)), '..');

function walk(dir, acc = []) {
  for (const name of readdirSync(dir)) {
    const path = join(dir, name);
    const stats = statSync(path);
    if (stats.isDirectory()) {
      walk(path, acc);
    } else if (/\.(ts|tsx|js|jsx|mdx?)$/.test(name)) {
      acc.push(path);
    }
  }
  return acc;
}

const zh = JSON.parse(
  readFileSync(join(root, 'i18n/zh-Hans/code.json'), 'utf8'),
);

const usedIds = new Map(); // id -> [file:line]
const idPatterns = [
  /translate\(\s*\{\s*id:\s*['"`]([^'"`]+)['"`]/g,
  /<Translate\s+[^>]*id=['"`]([^'"`]+)['"`]/g,
];

for (const file of walk(join(root, 'src'))) {
  const text = readFileSync(file, 'utf8');
  for (const pattern of idPatterns) {
    pattern.lastIndex = 0;
    let match;
    while ((match = pattern.exec(text)) !== null) {
      const line = text.slice(0, match.index).split('\n').length;
      const rel = file.slice(root.length + 1);
      const ids = usedIds.get(match[1]) ?? [];
      ids.push(`${rel}:${line}`);
      usedIds.set(match[1], ids);
    }
  }
}

// Only site-declared ids (ours) are gated here. Docusaurus theme keys
// (theme.*) ship pre-translated with the framework and are covered by
// `docusaurus write-translations` snapshots instead.
const siteIds = [...usedIds.keys()].filter((id) => !id.startsWith('theme.'));

const missing = siteIds.filter((id) => !(id in zh));

if (missing.length > 0) {
  console.error(
    [
      '✗ zh-Hans code.json is missing keys that site source declares:',
      ...missing.map((id) =>
        `  - ${id}\n    ${usedIds.get(id).map((loc) => `at ${loc}`).join('\n    ')}`,
      ),
      '',
      'Add each key to docs/i18n/zh-Hans/code.json with a real translation.',
    ].join('\n'),
  );
  process.exit(1);
}

console.log(`✓ zh-Hans i18n parity: ${siteIds.length} site ids covered`);
