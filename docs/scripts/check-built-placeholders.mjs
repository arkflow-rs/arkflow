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

// Built-artifact gate (D1): a translation whose message still carries an
// interpolation placeholder the component never supplies leaks the literal
// "{siteTitle}" / "{versionLabel}" onto the rendered page. Source-level
// checks cannot see this (the zh parity gate deliberately skips theme.*
// ids, and nothing ties a message's placeholder set to the values a
// swizzle passes), so this runs AFTER `docusaurus build` and greps the
// prerendered HTML. Wired into `pnpm build` (same CI job as docs:check);
// exits 1 listing every offending file when the literal appears anywhere.

import fs from 'node:fs';
import path from 'node:path';
import {fileURLToPath} from 'node:url';

const buildDir = path.resolve(
  fileURLToPath(new URL('../build', import.meta.url)),
);

if (!fs.existsSync(buildDir)) {
  console.log(
    '· build/ not found — skipping the placeholder artifact gate (run after `docusaurus build`)',
  );
  process.exit(0);
}

const LEAK_RE = /\{(siteTitle|versionLabel)\}/;
const offenders = [];

function walk(dir) {
  for (const name of fs.readdirSync(dir)) {
    const file = path.join(dir, name);
    if (fs.statSync(file).isDirectory()) {
      walk(file);
    } else if (file.endsWith('.html')) {
      const text = fs.readFileSync(file, 'utf8');
      if (LEAK_RE.test(text)) {
        offenders.push(path.relative(buildDir, file));
      }
    }
  }
}

walk(buildDir);

if (offenders.length > 0) {
  console.error(
    [
      '✗ built HTML contains leaked i18n placeholders ({siteTitle}/{versionLabel}):',
      ...offenders.map((file) => `  - ${file}`),
      '',
      'A Translate message renders its placeholder literally when the',
      'component does not supply a matching value. Fix the translation in',
      'docs/i18n/zh-Hans/code.json (or pass the value in the swizzle), then',
      'rebuild.',
    ].join('\n'),
  );
  process.exit(1);
}

console.log('✓ no leaked i18n placeholders in built HTML');
