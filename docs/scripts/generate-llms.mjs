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

// Generate /llms.txt and /llms-full.txt (SPEC §6 S1): the LLM-friendly
// site index and full-text export, regenerated from the docs tree so they
// can never drift from it. Content sources are the en markdown files (the
// canonical locale); URLs point at the production origin.
//
// `--check` fails on stale committed output (wired into `pnpm docs:check`).

import fs from 'node:fs';
import path from 'node:path';
import {fileURLToPath} from 'node:url';

const root = path.resolve(fileURLToPath(new URL('../..', import.meta.url)));
const docsRoot = path.join(root, 'docs');
const enRoot = path.join(docsRoot, 'docs');
const origin = 'https://arkflow-rs.com';
const llmsPath = path.join(docsRoot, 'static', 'llms.txt');
const fullPath = path.join(docsRoot, 'static', 'llms-full.txt');

const SPACES = [
  ['learn', 'Learn', (route) => !/^(components|components\.md|sql(\.|\/)|operate\/|(reference|develop)\/)/.test(route)],
  ['components', 'Components', (route) => /^components(\.|\/|$)/.test(route)],
  ['sql', 'SQL', (route) => /^sql(\.|\/|$)/.test(route)],
  ['operate', 'Operate', (route) => /^operate\//.test(route)],
  ['reference', 'API & CLI', (route) => /^(reference|develop)\//.test(route)],
];

function stripFrontMatter(text) {
  const match = /^---\n([\s\S]*?)\n---\n?/.exec(text);
  if (!match) {
    return {meta: {}, body: text};
  }
  const meta = {};
  for (const line of match[1].split('\n')) {
    const m = /^(title|description):\s*(.*)$/.exec(line);
    if (m) {
      meta[m[1]] = m[2].replace(/^["']|["']$/g, '');
    }
  }
  return {meta, body: text.slice(match[0].length)};
}

function collect() {
  const pages = [];
  const walk = (dir) => {
    for (const name of fs.readdirSync(dir)) {
      const file = path.join(dir, name);
      if (fs.statSync(file).isDirectory()) {
        walk(file);
      } else if (/\.mdx?$/.test(name) && name !== '_category_.md') {
        const rel = path.relative(enRoot, file);
        const text = fs.readFileSync(file, 'utf8');
        const {meta, body} = stripFrontMatter(text);
        const route = rel
          .replace(/\.mdx?$/, '')
          .split(path.sep)
          .map((segment) => segment.replace(/^\d+-/, ''))
          .join('/');
        const title = meta.title ?? /^#\s+(.+?)\s*$/m.exec(body)?.[1] ?? route;
        pages.push({
          route,
          url: `${origin}/docs${route === 'index' ? '' : `/${route}`}`,
          title,
          description: meta.description ?? '',
          body: body.replace(/\n{3,}/g, '\n\n').trim(),
        });
      }
    }
  };
  walk(enRoot);
  return pages;
}

function main() {
  // Codepoint compare (not localeCompare): the --check gate compares
  // bytes across macOS and Linux runners.
  const pages = collect().sort((a, b) => (a.route < b.route ? -1 : a.route > b.route ? 1 : 0));

  const llms = [
    `# ArkFlow Documentation`,
    '',
    '> High-performance Rust stream processing: Kafka/HTTP/anything → SQL/Python/VRL → any sink, with WAL durability, checkpoints and an optional control plane.',
    '',
    ...SPACES.flatMap(([, label, match]) => [
      `## ${label}`,
      '',
      ...pages
        .filter((page) => match(page.route))
        .map((page) => `- [${page.title}](${page.url})${page.description ? `: ${page.description}` : ''}`),
      '',
    ]),
  ].join('\n');

  const full = [
    `# ArkFlow Documentation`,
    '',
    `> Full-text export for LLM consumption. Canonical locale: English. Generated from the docs tree.`,
    '',
    ...pages.flatMap((page) => [
      '---',
      '',
      `# ${page.title}`,
      `URL: ${page.url}`,
      '',
      page.body,
      '',
    ]),
  ].join('\n');

  if (process.argv.includes('--check')) {
    const current = fs.existsSync(llmsPath) ? fs.readFileSync(llmsPath, 'utf8') : '';
    const currentFull = fs.existsSync(fullPath) ? fs.readFileSync(fullPath, 'utf8') : '';
    if (current !== llms || currentFull !== full) {
      console.error('✗ llms.txt / llms-full.txt are stale — run: pnpm llms:generate');
      process.exit(1);
    }
    console.log(`✓ llms.txt up to date (${pages.length} pages)`);
    return;
  }

  fs.writeFileSync(llmsPath, llms);
  fs.writeFileSync(fullPath, full);
  console.log(
    `✓ generated llms.txt (${llms.length} B) and llms-full.txt (${full.length} B) from ${pages.length} pages`,
  );
}

main();
