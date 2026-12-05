#!/usr/bin/env node
// Translation freshness report for the zh-Hans locale.
// Report-only: always exits 0, regardless of findings (see
// docs/DOCUMENTATION.md — content staleness never fails a gate).
//
// Two dimensions per page:
//   recency     — the English source committed more recently than the zh page
//   structure   — heading count / YAML fence count / link count / front-matter
//                 identity mismatch between the English page and the zh page
// The structural dimension is actionable even for brand-new pages: the docs
// gate (pnpm docs:check) enforces fence byte-parity and front-matter identity;
// this report additionally surfaces heading/link-count drift that fencing
// rules permit, so a translator can close the gap.
//
// Usage:
//   node scripts/i18n-freshness-report.mjs            # stale + structural mismatches + coverage
//   node scripts/i18n-freshness-report.mjs --verbose  # also list clean pairs

import { execFileSync } from 'node:child_process';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const root = path.resolve(fileURLToPath(new URL('..', import.meta.url)));
const docsRoot = path.join(root, 'docs');
const zhRoot = path.join(
  root,
  'i18n',
  'zh-Hans',
  'docusaurus-plugin-content-docs',
  'current',
);
const verbose = process.argv.includes('--verbose');

const gitTime = (file) => {
  try {
    return Number(
      execFileSync('git', ['log', '-1', '--format=%ct', '--', file], {
        cwd: root,
        encoding: 'utf8',
      }).trim(),
    );
  } catch {
    return 0;
  }
};

const walk = (dir) => {
  const out = [];
  for (const e of fs.readdirSync(dir, { withFileTypes: true })) {
    const p = path.join(dir, e.name);
    if (e.isDirectory()) out.push(...walk(p));
    else if (/\.(md|mdx)$/.test(e.name)) out.push(p);
  }
  return out;
};

// Structural fingerprint: heading count by level, YAML fence count, internal
// link count, and the scalar front-matter identity keys the gate enforces.
function structure(text) {
  const normalized = text.replace(/\r\n?/g, '\n');
  const fm = /^---\n([\s\S]*?)\n---/.exec(normalized);
  const fmBlock = fm ? fm[1] : '';
  const scalars = {};
  for (const line of fmBlock.split('\n')) {
    const m = /^([A-Za-z_][\w-]*):\s*(.*)$/.exec(line);
    if (m && !['components', 'tags', 'keywords'].includes(m[1])) {
      scalars[m[1]] = m[2].trim().replace(/^['"]|['"]$/g, '');
    }
  }
  let headings = 0;
  let yamlFences = 0;
  let links = 0;
  let inFence = false;
  let fenceIsYaml = false;
  for (const line of normalized.split('\n')) {
    if (/^\s*(```|~~~)/.test(line)) {
      if (!inFence) {
        inFence = true;
        fenceIsYaml = /^\s*```yaml(\s|$)/.test(line);
      } else {
        inFence = false;
        if (fenceIsYaml) yamlFences += 1;
      }
      continue;
    }
    if (inFence) continue;
    if (/^#{1,6}\s+\S/.test(line)) headings += 1;
    for (const _ of line.matchAll(/\]\(([^)]+)\)/g)) links += 1;
  }
  return { headings, yamlFences, links, scalars };
}

const enFiles = walk(docsRoot);
const fresh = [];
const stale = [];
const structural = [];
const untranslated = [];
for (const en of enFiles) {
  const rel = path.relative(docsRoot, en);
  const zh = path.join(zhRoot, rel);
  if (!fs.existsSync(zh)) {
    untranslated.push(rel);
    continue;
  }
  const enText = fs.readFileSync(en, 'utf8');
  const zhText = fs.readFileSync(zh, 'utf8');
  const enStruct = structure(enText);
  const zhStruct = structure(zhText);

  const mismatches = [];
  if (enStruct.headings !== zhStruct.headings)
    mismatches.push(`headings ${enStruct.headings} != ${zhStruct.headings}`);
  if (enStruct.yamlFences !== zhStruct.yamlFences)
    mismatches.push(`yaml fences ${enStruct.yamlFences} != ${zhStruct.yamlFences}`);
  if (enStruct.links !== zhStruct.links)
    mismatches.push(`links ${enStruct.links} != ${zhStruct.links}`);
  for (const key of ['id', 'slug', 'sidebar_position', 'sidebar_label']) {
    if ((enStruct.scalars[key] ?? '') !== (zhStruct.scalars[key] ?? ''))
      mismatches.push(`front matter "${key}" ${enStruct.scalars[key] || 'unset'} != ${zhStruct.scalars[key] || 'unset'}`);
  }
  if (mismatches.length) structural.push({ rel, mismatches });

  const enTime = gitTime(path.relative(root, en));
  const zhTime = gitTime(path.relative(root, zh));
  // A file without git history (timestamp 0) is newly added and cannot be
  // stale — it was written against the current English page.
  if (enTime > zhTime && zhTime > 0) stale.push({ rel, enTime, zhTime });
  else fresh.push(rel);
}

const total = enFiles.length;
const translated = total - untranslated.length;
const fmt = (ts) => new Date(ts * 1000).toISOString().slice(0, 10);

console.log(`# zh-Hans translation freshness report`);
console.log('');
console.log(`coverage: ${translated}/${total} pages (${Math.round((translated / total) * 100)}%)`);
console.log(`stale candidates (recency): ${stale.length}`);
console.log(`structural mismatches: ${structural.length}`);
console.log('');
if (structural.length > 0) {
  console.log('## Structure parity (actionable for translators)');
  console.log('');
  for (const s of structural) {
    console.log(`- ${s.rel}: ${s.mismatches.join('; ')}`);
  }
  console.log('');
}
if (stale.length > 0) {
  console.log('## Recency candidates');
  console.log('');
  console.log('| page | english last commit | translation last commit |');
  console.log('|------|--------------------|-------------------------|');
  for (const s of stale) {
    console.log(`| ${s.rel} | ${fmt(s.enTime)} | ${fmt(s.zhTime)} |`);
  }
  console.log('');
}
if (verbose) {
  console.log(`fresh pairs (${fresh.length}):`);
  for (const f of fresh) console.log(`  - ${f}`);
}
console.log('report-only: staleness never fails a gate (see docs/DOCUMENTATION.md).');
process.exit(0);
