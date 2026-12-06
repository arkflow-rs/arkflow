#!/usr/bin/env node
// Generates the examples gallery (docs/docs/reference/examples.md) from
// docs/reference/example-manifest.json between COMPONENT-style markers.
// Run with --check to fail when the committed page is stale.
import fs from 'node:fs';
import path from 'node:path';
import {fileURLToPath} from 'node:url';

const root = path.resolve(fileURLToPath(new URL('..', import.meta.url)));
const manifestPath = path.join(root, 'reference', 'example-manifest.json');
const pagePath = path.join(root, 'docs', 'reference', 'examples.md');
const START = '<!-- EXAMPLES_GALLERY:START -->';
const END = '<!-- EXAMPLES_GALLERY:END -->';

const manifest = JSON.parse(fs.readFileSync(manifestPath, 'utf8'));
const examples = [...(manifest.examples ?? [])].sort((a, b) =>
  a.name.localeCompare(b.name),
);

const rows = examples.map((example) => {
  const file = example.path.replace(/^\.\.\//, '');
  const url = `https://github.com/arkflow-rs/arkflow/blob/main/examples/${file.split('/').pop()}`;
  const offline = example.validate === false
    ? `offline: ${example.reason ?? 'see manifest'}`
    : 'validated offline';
  return `| \`${example.name}\` | [\`${file.split('/').pop()}\`](${url}) | ${offline} |`;
});

const gallery = [
  START,
  '',
  `${examples.length} examples are registered in \`docs/reference/example-manifest.json\`. Every YAML under \`examples/\` must be registered there — an unregistered file is a gate failure. "Validated offline" means the registered example is deep-validated through the real engine parser by a workspace test; exceptions carry an explicit reason in the manifest.`,
  '',
  '| Name | File | Validation |',
  '| --- | --- | --- |',
  ...rows,
  '',
  END,
].join('\n');

const existing = fs.existsSync(pagePath) ? fs.readFileSync(pagePath, 'utf8') : '';
const startAt = existing.indexOf(START);
const endAt = existing.indexOf(END);
if (startAt === -1 || endAt === -1 || endAt < startAt) {
  console.error(
    'docs/reference/examples.md: missing EXAMPLES_GALLERY markers — add the START/END comments around the generated table.',
  );
  process.exit(1);
}
const updated = existing.slice(0, startAt) + gallery + existing.slice(endAt + END.length);

// The zh-Hans counterpart carries the same generated table between its own
// markers (prose differs; the table's GitHub links are locale-independent).
const zhPagePath = path.join(
  root,
  'i18n',
  'zh-Hans',
  'docusaurus-plugin-content-docs',
  'current',
  'reference',
  'examples.md',
);
let zhUpdated = null;
if (fs.existsSync(zhPagePath)) {
  const zhExisting = fs.readFileSync(zhPagePath, 'utf8');
  const zhStart = zhExisting.indexOf(START);
  const zhEnd = zhExisting.indexOf(END);
  if (zhStart === -1 || zhEnd === -1 || zhEnd < zhStart) {
    console.error(
      `${path.relative(root, zhPagePath)}: missing EXAMPLES_GALLERY markers — add the START/END comments around the generated table.`,
    );
    process.exit(1);
  }
  zhUpdated = zhExisting.slice(0, zhStart) + gallery + zhExisting.slice(zhEnd + END.length);
}

const check = process.argv.includes('--check');
if (check) {
  const stale = [];
  if (updated !== existing) stale.push('docs/reference/examples.md');
  if (zhUpdated !== null && zhUpdated !== fs.readFileSync(zhPagePath, 'utf8'))
    stale.push(path.relative(root, zhPagePath));
  if (stale.length) {
    console.error(
      `examples gallery is stale for: ${stale.join(', ')} — run \`node scripts/generate-examples-gallery.mjs\` and commit.`,
    );
    process.exit(1);
  }
  console.log(`examples gallery is up to date (${examples.length} examples)`);
} else {
  fs.writeFileSync(pagePath, updated);
  if (zhUpdated !== null) fs.writeFileSync(zhPagePath, zhUpdated);
  console.log(`examples gallery regenerated (${examples.length} examples)`);
}
