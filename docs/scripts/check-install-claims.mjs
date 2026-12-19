import fs from 'node:fs';
import path from 'node:path';
import {fileURLToPath} from 'node:url';

// Install-claim honesty gate (openspec polish-release-hotpath, D2-A2): while
// no `arkflow` package exists on PyPI, no user-facing surface may carry a
// bare `pip install arkflow` command — it would fail for everyone who runs
// it. Wheels built from source (`maturin develop`) and the wheels attached
// to GitHub Releases are the real install paths; `pip install ./arkflow-…whl`
// (a local wheel file) is fine. The gate scans the user-facing install
// surfaces and fails the docs run when the claim reappears.

const docsRoot = path.resolve(fileURLToPath(new URL('..', import.meta.url)));
const repoRoot = path.dirname(docsRoot);

const SCAN_ROOTS = [
  path.join(repoRoot, 'README.md'),
  path.join(repoRoot, 'README_zh.md'),
  path.join(docsRoot, 'docs'),
  path.join(docsRoot, 'versioned_docs'),
  path.join(docsRoot, 'i18n'),
  path.join(docsRoot, 'blog'),
  path.join(docsRoot, 'src'),
  path.join(repoRoot, 'crates', 'arkflow-py', 'README.md'),
];

// Non-user-facing surfaces: specs/proposals quote the claim to forbid it, and
// the generated llms bundles are separately freshness-checked by
// generate-llms.mjs (which regenerates from the sources this gate scans).
const SKIP_DIRS = new Set(['node_modules', '.docusaurus', 'openspec']);

// Only match named package installs, not paths, wheel filenames or direct URLs.
// Keep horizontal whitespace: distinct shell commands cannot span bare newlines.
const CLAIM = /\bpip(?:3(?:\.\d+)?)?[ \t]+install[ \t]+(?:(?:--upgrade|-U|--force-reinstall|--no-deps|--user|-q|--quiet)[ \t]+)*["']?arkflow(?![\w./-]|[ \t]*@)/gi;
const errors = [];

function scanFile(file) {
  const text = fs.readFileSync(file, 'utf8');
  for (const match of text.matchAll(CLAIM)) {
    const line = text.slice(0, match.index).split('\n').length;
    errors.push(`${path.relative(repoRoot, file)}:${line}: bare 'pip install arkflow' — no PyPI package exists; use the maturin source build or a Release wheel (pip install ./arkflow-*.whl)`);
  }
}

function walk(dir) {
  for (const entry of fs.readdirSync(dir, {withFileTypes: true})) {
    if (entry.isDirectory()) {
      if (SKIP_DIRS.has(entry.name)) continue;
      walk(path.join(dir, entry.name));
    } else if (/\.(md|mdx|ts|tsx|mjs|js|json)$/.test(entry.name)) {
      scanFile(path.join(dir, entry.name));
    }
  }
}

for (const root of SCAN_ROOTS) {
  if (!fs.existsSync(root)) continue;
  if (fs.statSync(root).isFile()) {
    scanFile(root);
  } else {
    walk(root);
  }
}

if (errors.length > 0) {
  console.error(`check-install-claims: ${errors.length} dishonest install command(s):`);
  for (const error of errors) console.error(`  ${error}`);
  process.exit(1);
}
console.log('check-install-claims: OK');
