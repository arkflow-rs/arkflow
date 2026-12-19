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

// Build-time semantic search index for the ⌘K command palette (SPEC §3.2).
// Walks the en docs tree and the zh-Hans translation tree, extracts title /
// description / first headings per page, merges the curated alias table
// (Chinese–English synonyms, same spirit as the hover-card vocabulary), and
// writes static/search-index.json plus a gzip variant the palette
// decompresses client-side. The budget is a hard gate: gzip ≤ 200 KB.
//
// `--check` regenerates in memory and fails on stale committed output
// (wired into `pnpm docs:check`), same pattern as the other generators.

import fs from 'node:fs';
import path from 'node:path';
import zlib from 'node:zlib';
import {fileURLToPath} from 'node:url';

const root = path.resolve(fileURLToPath(new URL('../..', import.meta.url)));
const docsRoot = path.join(root, 'docs');
const enRoot = path.join(docsRoot, 'docs');
const zhRoot = path.join(docsRoot, 'i18n/zh-Hans/docusaurus-plugin-content-docs/current');
const aliasesPath = path.join(docsRoot, 'search-aliases.json');
const jsonPath = path.join(docsRoot, 'static', 'search-index.json');
const gzPath = path.join(docsRoot, 'static', 'search-index.json.gz');

const GZ_BUDGET_BYTES = 200 * 1024;
const MAX_HEADINGS = 5;

// Route prefix -> space id (mirrors src/components/docs/spaces.tsx and the
// five sidebars in sidebars.ts; keep the three in sync).
const SPACE_BY_PREFIX = [
  [/^components(\/|\.|$)/, 'components'],
  [/^sql(\.|\/|$)/, 'sql'],
  [/^operate\//, 'operate'],
  [/^(reference|develop)\//, 'reference'],
];

function spaceFor(route) {
  const base = route.replace(/\.mdx?$/, '').replace(/^\d+-/, '');
  for (const [pattern, space] of SPACE_BY_PREFIX) {
    if (pattern.test(base)) {
      return space;
    }
  }
  return 'learn';
}

function stripFrontMatter(text) {
  const match = /^---\n([\s\S]*?)\n---\n?/.exec(text);
  if (!match) {
    return {meta: {}, body: text};
  }
  const meta = {};
  for (const line of match[1].split('\n')) {
    const m = /^(title|description|sidebar_label):\s*(.*)$/.exec(line);
    if (m) {
      meta[m[1]] = m[2].replace(/^["']|["']$/g, '');
    }
  }
  return {meta, body: text.slice(match[0].length)};
}

function headingsOf(body) {
  const headings = [];
  for (const line of body.split('\n')) {
    const m = /^#{2,3}\s+(.+?)\s*$/.exec(line);
    if (m) {
      headings.push(m[1].replace(/[#*`]/g, '').trim());
      if (headings.length >= MAX_HEADINGS) {
        break;
      }
    }
  }
  return headings;
}

function collect(contentRoot, routePrefix, locale) {
  const entries = [];
  const walk = (dir) => {
    for (const name of fs.readdirSync(dir)) {
      const file = path.join(dir, name);
      if (fs.statSync(file).isDirectory()) {
        walk(file);
      } else if (/\.mdx?$/.test(name) && name !== '_category_.md') {
        const rel = path.relative(contentRoot, file);
        const text = fs.readFileSync(file, 'utf8');
        const {meta, body} = stripFrontMatter(text);
        const title = meta.title ?? /^#\s+(.+?)\s*$/m.exec(body)?.[1] ?? name;
        const route =
          rel
            .replace(/\.mdx?$/, '')
            .split(path.sep)
            .map((segment) => segment.replace(/^\d+-/, ''))
            .join('/');
        entries.push({
          t: title,
          u: `${routePrefix}${route === 'index' ? '' : `/${route}`}`,
          s: spaceFor(route),
          l: locale,
          d: meta.description ?? '',
          h: headingsOf(body),
          a: [],
        });
      }
    }
  };
  walk(contentRoot);
  return entries;
}

function main() {
  const en = collect(enRoot, '/docs', 'en');
  const zh = fs.existsSync(zhRoot) ? collect(zhRoot, '/zh-Hans/docs', 'zh') : [];

  // Curated alias table: route (en form) -> synonym list. Applies to the
  // en entry and, when present, its zh counterpart.
  const aliases = JSON.parse(fs.readFileSync(aliasesPath, 'utf8'));
  // Apply aliases to every locale variant of the route (en + zh share the
  // synonym table; the palette shows the matched alias as a pill).
  const stripped = new Map();
  for (const entry of [...en, ...zh]) {
    const key = entry.u.replace(/^\/zh-Hans/, '');
    const list = stripped.get(key) ?? [];
    list.push(entry);
    stripped.set(key, list);
  }
  for (const [route, aliasList] of Object.entries(aliases)) {
    const entries = stripped.get(route);
    if (!entries) {
      throw new Error(`search-aliases.json: route "${route}" does not match any doc page`);
    }
    for (const entry of entries) {
      entry.a = aliasList;
    }
  }

  // Deterministic order: readdir differs between macOS and Linux runners,
  // and the --check gate compares bytes — sort by URL.
  const all = [...en, ...zh].sort((a, b) => (a.u < b.u ? -1 : a.u > b.u ? 1 : 0));
  const json = JSON.stringify({v: 1, entries: all});
  const gz = zlib.gzipSync(Buffer.from(json), {level: 9});

  if (gz.length > GZ_BUDGET_BYTES) {
    throw new Error(
      `search index gzip budget exceeded: ${gz.length} bytes > ${GZ_BUDGET_BYTES} (SPEC §3.2)`,
    );
  }

  if (process.argv.includes('--check')) {
    // JSON is compared byte-exact. The gzip blob is NOT byte-compared:
    // zlib encoder output differs across Node versions, so equivalence is
    // checked by inflating the committed blob (decompression is exact) —
    // a genuinely stale/mismatched gz still fails, a different encoder
    // does not. The size budget is enforced on the freshly regenerated gz.
    const current = fs.existsSync(jsonPath) ? fs.readFileSync(jsonPath) : Buffer.alloc(0);
    const currentGz = fs.existsSync(gzPath) ? fs.readFileSync(gzPath) : Buffer.alloc(0);
    let gzEquivalent = false;
    try {
      gzEquivalent = zlib.gunzipSync(currentGz).equals(Buffer.from(json));
    } catch {
      gzEquivalent = false;
    }
    const stale = !current.equals(Buffer.from(json)) || !gzEquivalent;
    if (stale || gz.length > GZ_BUDGET_BYTES) {
      console.error('✗ search index is stale — run: pnpm search-index:generate');
      process.exit(1);
    }
    console.log(
      `✓ search index up to date (${all.length} entries, gz ${gz.length} bytes)`,
    );
    return;
  }

  fs.writeFileSync(jsonPath, json);
  fs.writeFileSync(gzPath, gz);
  console.log(
    `✓ generated search index: ${all.length} entries, json ${json.length} B, gz ${gz.length} B`,
  );
}

main();
