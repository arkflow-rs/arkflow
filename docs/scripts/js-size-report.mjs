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

// Reading-page JS budget report (SPEC §5.6 / S2 red line): walks the built
// HTML of a route, follows its <script src> + <link rel=preload as=script>
// assets, and reports raw + gzip bytes. Usage:
//   node scripts/js-size-report.mjs <buildDir> <routeHtmlRelativePath...>
// A pure reading page must not grow when the Playground ships.

import {readFileSync, statSync} from 'node:fs';
import {gzipSync} from 'node:zlib';
import {join, dirname, resolve} from 'node:path';

const [, , buildDir, ...routes] = process.argv;
if (!buildDir || routes.length === 0) {
  console.error('usage: js-size-report.mjs <buildDir> <route.html...>');
  process.exit(2);
}

function assetBytes(src) {
  const path = resolve(buildDir, src.replace(/^\//, ''));
  const raw = readFileSync(path);
  return {raw: raw.length, gz: gzipSync(raw).length};
}

for (const route of routes) {
  const html = readFileSync(join(buildDir, route), 'utf8');
  const srcs = new Set();
  for (const match of html.matchAll(/<script[^>]+src="([^"]+\.js)"/g)) {
    srcs.add(match[1]);
  }
  for (const match of html.matchAll(/<link[^>]+rel="preload"[^>]+as="script"[^>]+href="([^"]+\.js)"/g)) {
    srcs.add(match[1]);
  }
  let raw = 0;
  let gz = 0;
  const files = [];
  for (const src of [...srcs].sort()) {
    try {
      const {raw: r, gz: g} = assetBytes(src);
      raw += r;
      gz += g;
      files.push(`${src} ${r}B/${g}B gz`);
    } catch {
      files.push(`${src} MISSING`);
    }
  }
  console.log(`route ${route}: ${srcs.size} scripts, ${raw} B raw, ${gz} B gz`);
  for (const line of files) {
    console.log(`  ${line}`);
  }
}
