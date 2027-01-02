import fs from 'node:fs';
import path from 'node:path';
import {fileURLToPath} from 'node:url';
import Ajv2020 from 'ajv/dist/2020.js';
import {parse as parseYaml} from 'yaml';
import {parseComponentOwnership, routeFor, walk} from './lib.mjs';

const root = path.resolve(fileURLToPath(new URL('..', import.meta.url)));
const docsRoot = path.join(root, 'docs');
const repoRoot = path.dirname(root);
const inventoryPath = path.join(root, 'reference', 'component-inventory.json');
const examplesPath = path.join(root, 'reference', 'example-manifest.json');
const errors = [];

function walkFlat(dir) {
  return fs.readdirSync(dir, {withFileTypes: true}).flatMap((entry) => {
    const file = path.join(dir, entry.name);
    return entry.isDirectory() ? walkFlat(file) : [file];
  });
}

const markdown = walkFlat(docsRoot).filter(
  (file) => file.endsWith('.md') || file.endsWith('.mdx'),
);
const routeFiles = new Set(
  markdown.map((file) => routeFor(docsRoot, file)),
);
// Route → source file, so a route-only link target (no file at the relative
// path) still validates its #anchor against the page it actually lands on.
const routeToFile = new Map(
  markdown.map((file) => [routeFor(docsRoot, file), file]),
);

// ---------------------------------------------------------------------------
// Headings and anchors. GitHub-style slugs (Docusaurus uses the same rules):
// lowercase, strip punctuation, whitespace -> "-", deduplicated with -N.
// ---------------------------------------------------------------------------

function slugify(raw) {
  // Strip markdown formatting but keep underscores: Docusaurus derives
  // heading ids with github-slugger, which preserves `snake_case` text.
  let text = raw
    .replace(/`([^`]*)`/g, '$1')
    .replace(/!\[([^\]]*)\]\([^)]*\)/g, '$1')
    .replace(/\[([^\]]*)\]\([^)]*\)/g, '$1')
    .replace(/\*\*([^*]+)\*\*/g, '$1')
    .replace(/\*([^*]+)\*/g, '$1');
  text = text.toLowerCase().trim();
  let out = '';
  for (const ch of text) {
    if (/[\p{L}\p{N}\p{M}_-]/u.test(ch)) out += ch;
    else if (/\s/.test(ch)) out += '-';
  }
  return out;
}

function headingSlugs(text) {
  const slugs = new Set();
  const counts = new Map();
  let inFence = false;
  for (const line of text.split('\n')) {
    if (/^\s*(```|~~~)/.test(line)) {
      inFence = !inFence;
      continue;
    }
    if (inFence) continue;
    const heading = /^(#{1,6})\s+(.*?)\s*#*\s*$/.exec(line);
    if (!heading) continue;
    const explicit = /\{#([\w-]+)\}\s*$/.exec(heading[2]);
    const base = explicit ? explicit[1] : slugify(heading[2]);
    const count = counts.get(base) ?? 0;
    counts.set(base, count + 1);
    slugs.add(count === 0 ? base : `${base}-${count}`);
  }
  return slugs;
}

const slugCache = new Map();
function slugsFor(file) {
  if (!slugCache.has(file)) {
    slugCache.set(file, headingSlugs(fs.readFileSync(file, 'utf8')));
  }
  return slugCache.get(file);
}

// ---------------------------------------------------------------------------
// Per-page checks: front matter, H1, internal links, anchors.
// ---------------------------------------------------------------------------

for (const file of markdown) {
  const text = fs.readFileSync(file, 'utf8').replace(/\r\n/g, '\n');
  if (!text.startsWith('---\n') && !file.includes(`${path.sep}versioned_docs${path.sep}`)) {
    errors.push(`${path.relative(root, file)}: missing front matter`);
  }
  if (!/^#\s+\S+/m.test(text)) {
    errors.push(`${path.relative(root, file)}: missing level-one heading`);
  }
  for (const match of text.matchAll(/\]\(([^)]+)\)/g)) {
    const raw = match[1].replace(/^<|>$/g, '').trim();
    const hashAt = raw.indexOf('#');
    const target = hashAt === -1 ? raw : raw.slice(0, hashAt);
    const anchor = hashAt === -1 ? null : raw.slice(hashAt + 1);
    if (!target && !anchor) continue;
    if (
      target &&
      (target.includes('/category/') ||
        target.startsWith('http://') ||
        target.startsWith('https://') ||
        target.startsWith('mailto:') ||
        target.startsWith('pathname:') ||
        target.startsWith('/'))
    ) {
      continue;
    }

    // Resolve the linked file: an empty target means this page itself.
    let resolved = null;
    if (!target) {
      resolved = file;
    } else {
      const base = path.resolve(path.dirname(file), target);
      // Prefer a Markdown file over a same-named directory: links to
      // `guide` resolve to `guide.md` (or `guide/index.md`) so the anchor
      // check runs instead of silently skipping a directory match.
      const candidates = [`${base}.md`, path.join(base, 'index.md'), base];
      resolved = candidates.find((candidate) => fs.existsSync(candidate)) ?? null;
      const route = path
        .relative(docsRoot, base)
        .replace(/\.(md|mdx)$/, '')
        .split(path.sep)
        .map((segment) => segment.replace(/^\d+-/, ''))
        .join('/');
      if (!resolved && !routeFiles.has(route)) {
        errors.push(`${path.relative(root, file)}: unresolved internal link ${target}`);
        continue;
      }
      if (!resolved) {
        // Route-only target: validate the anchor against the file behind the
        // route instead of silently skipping it.
        resolved = routeToFile.get(route) ?? null;
      }
    }

    if (anchor && resolved && /\.(md|mdx)$/.test(resolved)) {
      // Links may percent-encode the anchor (e.g. #caf%C3%A9): compare the
      // decoded text against the heading slug. Invalid encoding keeps the
      // raw text so the broken anchor is still reported.
      let expected = anchor;
      try {
        expected = decodeURIComponent(anchor);
      } catch {
        expected = anchor;
      }
      if (!slugsFor(resolved).has(expected)) {
        errors.push(`${path.relative(root, file)}: broken anchor #${anchor} in link to ${target || path.basename(file)}`);
      }
    }
  }
}

// Component coverage: the committed inventory is a generated export of the
// Rust registry (see crates/arkflow-plugin/tests/docs_inventory_snapshot.rs);
// pages declare ownership in front matter and this check validates the two
// directions against each other. Inventory format v3 adds editorial fields
// per component (capabilities / scenarios / aliases / minimal_yaml) that are
// maintained in the committed file — the single source of truth the site
// generator reads — and validated here for vocabulary, completeness, and
// minimal-fragment legality (against the generated engine config schema).
let inventory;
try {
  inventory = JSON.parse(fs.readFileSync(inventoryPath, 'utf8'));
  if (inventory.version !== 3) {
    errors.push(
      `reference/component-inventory.json: expected format version 3, got ${inventory.version}`,
    );
  }
} catch (error) {
  errors.push(`reference/component-inventory.json: ${error.message}`);
  inventory = {components: []};
}

const inventoryKeys = new Set(
  (inventory.components ?? []).map((component) => `${component.kind}:${component.name}`),
);
const declaredKeys = new Set();

const componentsDir = path.join(docsRoot, 'components');
for (const file of walkFlat(componentsDir)) {
  if (!file.endsWith('.md') || file.endsWith('_category_.md')) continue;
  const text = fs.readFileSync(file, 'utf8');
  const where = path.relative(root, file);
  try {
    const owned = parseComponentOwnership(docsRoot, file, text);
    for (const {kind, name} of owned) {
      const key = `${kind}:${name}`;
      declaredKeys.add(key);
      if (!inventoryKeys.has(key)) {
        errors.push(`${where}: declares ${key} but the generated inventory has no such component`);
      }
    }
  } catch (error) {
    errors.push(error.message);
  }
}
for (const key of inventoryKeys) {
  if (!declaredKeys.has(key)) {
    errors.push(
      `reference/component-inventory.json: component ${key} has no page declaring it under docs/components`,
    );
  }
}

// ---------------------------------------------------------------------------
// Inventory v3 editorial fields: vocabulary, completeness, and minimal-YAML
// legality. Every component carries capabilities / scenarios / aliases /
// minimal_yaml (maintained in the committed inventory, preserved by the Rust
// snapshot regeneration). Fragments are wrapped into a stream skeleton and
// validated against the generated engine config schema
// (docs/static/config-schema.json, snapshot-enforced on the Rust side).
// ---------------------------------------------------------------------------

const CAPABILITY_VOCAB = new Set(['eos', 'wal', 'tls', 'mtls', 'stream_ok', 'job_ok']);
const SCENARIO_VOCAB = new Set(['stream', 'batch', 'ai', 'cdc', 'timeseries']);

// Cargo features declared on arkflow-plugin — the component-family features
// a component's `feature` field may reference (same validation as the
// plugin's own hint-table test).
const pluginCargoToml = fs.readFileSync(
  path.join(repoRoot, 'crates', 'arkflow-plugin', 'Cargo.toml'),
  'utf8',
);
const featuresBlock = /^\[features\]\n([\s\S]*?)(?=^\[)/m.exec(pluginCargoToml);
const pluginFeatures = new Set(
  featuresBlock
    ? [...featuresBlock[1].matchAll(/^([a-z0-9_-]+)\s*=/gm)].map((match) => match[1])
    : [],
);

let validateFragment = null;
try {
  const configSchema = JSON.parse(
    fs.readFileSync(path.join(root, 'static', 'config-schema.json'), 'utf8'),
  );
  // logger:false silences ajv's "unknown format uintNN" notes for the
  // schema's u64-style integer formats; violations still hard-error above.
  const ajv = new Ajv2020({strict: false, allErrors: true, logger: false});
  validateFragment = ajv.compile(configSchema);
} catch (error) {
  errors.push(`static/config-schema.json: ${error.message}`);
}

function wrapFragmentIntoStream(component, fragment) {
  // A fragment is a slice of one stream entry: an `input:`/`output:`/
  // `buffer:`/`temporary:` map, a `codec:` map (placed under a minimal kafka
  // input, the documented carrier), or a `processors:` list (placed under
  // pipeline.processors). Missing stream halves are filled with the minimal
  // ungated components (memory input, stdout output).
  let entry;
  if (component.kind === 'codec') {
    entry = {
      input: {
        type: 'kafka',
        brokers: ['localhost:9092'],
        topics: ['events'],
        consumer_group: 'arkflow',
        ...fragment,
      },
    };
  } else {
    entry = {...fragment};
    if (entry.processors) {
      entry.pipeline = {processors: entry.processors};
      delete entry.processors;
    }
  }
  if (!entry.input) entry.input = {type: 'memory'};
  if (!entry.output) entry.output = {type: 'stdout'};
  if (!entry.pipeline) entry.pipeline = {processors: []};
  return {logging: {level: 'info'}, streams: [entry]};
}

for (const component of inventory.components ?? []) {
  const where = `reference/component-inventory.json#${component.kind}/${component.name}`;

  const capabilities = component.capabilities;
  if (!Array.isArray(capabilities) || capabilities.length === 0) {
    errors.push(`${where}: missing capabilities array`);
  } else {
    for (const capability of capabilities) {
      if (!CAPABILITY_VOCAB.has(capability)) {
        errors.push(`${where}: unknown capability "${capability}"`);
      }
    }
  }

  const scenarios = component.scenarios;
  if (!Array.isArray(scenarios) || scenarios.length === 0) {
    errors.push(`${where}: missing scenarios array`);
  } else {
    for (const scenario of scenarios) {
      if (!SCENARIO_VOCAB.has(scenario)) {
        errors.push(`${where}: unknown scenario "${scenario}"`);
      }
    }
  }

  const aliases = component.aliases;
  if (!Array.isArray(aliases) || aliases.length === 0 || aliases.some((a) => typeof a !== 'string')) {
    errors.push(`${where}: aliases must be a non-empty array of strings`);
  }

  if ('feature' in component && !pluginFeatures.has(component.feature)) {
    errors.push(
      `${where}: feature "${component.feature}" is not declared in crates/arkflow-plugin/Cargo.toml [features]`,
    );
  }

  const yamlText = component.minimal_yaml;
  if (typeof yamlText !== 'string' || yamlText.length === 0) {
    errors.push(`${where}: missing minimal_yaml fragment`);
    continue;
  }
  const typeMark = component.kind === 'processor' ? `- type: ${component.name}` : `type: ${component.name}`;
  if (!yamlText.includes(typeMark)) {
    errors.push(`${where}: minimal_yaml does not declare type "${component.name}"`);
  }
  if (validateFragment) {
    try {
      const fragment = parseYaml(yamlText);
      if (!fragment || typeof fragment !== 'object') throw new Error('fragment is not a mapping or list');
      if (!validateFragment(wrapFragmentIntoStream(component, fragment))) {
        for (const issue of validateFragment.errors ?? []) {
          errors.push(`${where}: minimal_yaml violates the config schema (${issue.instancePath} ${issue.message})`);
        }
      }
    } catch (error) {
      errors.push(`${where}: minimal_yaml does not parse as YAML (${error.message})`);
    }
  }
}

const inventoryPage = path.join(docsRoot, 'reference', 'component-inventory.md');
const inventoryText = fs.existsSync(inventoryPage)
  ? fs.readFileSync(inventoryPage, 'utf8')
  : '';
if (!inventoryText.includes('COMPONENT_INVENTORY_START') || !inventoryText.includes('COMPONENT_INVENTORY_END')) {
  errors.push('docs/reference/component-inventory.md: missing generated section markers');
}

// ---------------------------------------------------------------------------
// Keep published releases separate from a candidate Cargo version on main.
// A public stable pin must have a snapshot, a release entry, and must agree
// with the values used by the site chrome and generated install snippets.
try {
  const {latestStableVersion} = JSON.parse(
    fs.readFileSync(path.join(root, 'published-version.json'), 'utf8'),
  );
  if (!/^\d+\.\d+\.\d+$/.test(latestStableVersion)) {
    throw new Error('published-version.json: expected a stable numeric version');
  }

  const versionsJson = JSON.parse(
    fs.readFileSync(path.join(root, 'versions.json'), 'utf8'),
  );
  const versionedDir = path.join(root, 'versioned_docs');
  const snapshotDirs = new Set(
    fs
      .readdirSync(versionedDir, {withFileTypes: true})
      .filter((entry) => entry.isDirectory() && entry.name.startsWith('version-'))
      .map((entry) => entry.name.slice('version-'.length)),
  );
  for (const version of versionsJson) {
    if (!snapshotDirs.has(version)) {
      errors.push(
        `versions.json lists "${version}" but docs/versioned_docs/version-${version} is missing`,
      );
    }
  }
  for (const snapshot of snapshotDirs) {
    if (!versionsJson.includes(snapshot)) {
      errors.push(
        `docs/versioned_docs/version-${snapshot} has no versions.json entry`,
      );
    }
  }

  const announced = new Set();
  const blogDir = path.join(root, 'blog');
  for (const file of walkFlat(blogDir)) {
    if (!file.endsWith('.md') && !file.endsWith('.mdx')) continue;
    const name = path.basename(file);
    const match = /v?(\d+\.\d+\.\d+(?:-[0-9A-Za-z.-]+)?)/.exec(name);
    if (!match || !name.toLowerCase().includes('release')) continue;
    announced.add(match[1]);
  }
  for (const version of announced) {
    const minor = version.split('.').slice(0, 2).join('.');
    if (!versionsJson.some((entry) => entry === `${minor}.x`)) {
      errors.push(
        `blog announces release ${version} but versions.json has no "${minor}.x" snapshot`,
      );
    }
  }

  const stableSnapshot = latestStableVersion.split('.').slice(0, 2).join('.') + '.x';
  if (!versionsJson.includes(stableSnapshot)) {
    errors.push(`published version ${latestStableVersion} has no "${stableSnapshot}" snapshot`);
  }
  const changelog = fs.readFileSync(path.join(repoRoot, 'CHANGELOG.md'), 'utf8');
  if (!changelog.split('\n').some((line) => line.startsWith(`## [${latestStableVersion}]`))) {
    errors.push(`CHANGELOG.md: no release entry for published version ${latestStableVersion}`);
  }
  const configText = fs.readFileSync(path.join(root, 'docusaurus.config.ts'), 'utf8');
  if (!configText.includes("import {latestStableVersion} from './published-version.json'") ||
      !configText.includes('customFields: {latestStableVersion}')) {
    errors.push('docusaurus.config.ts: use the published version for the Next banner');
  }
} catch (error) {
  errors.push(`version consistency: ${error.message}`);
}

// ---------------------------------------------------------------------------
// Example manifest: registered entries must exist, and every YAML example on
// disk must be registered — silent skipping is not permitted.
// ---------------------------------------------------------------------------

try {
  const manifest = JSON.parse(fs.readFileSync(examplesPath, 'utf8'));
  const manifestNames = new Map();
  const declaredExamplePaths = new Set();
  for (const example of manifest.examples ?? []) {
    if (!manifestNames.has(example.name)) manifestNames.set(example.name, 0);
    manifestNames.set(example.name, manifestNames.get(example.name) + 1);
    const exampleFile = path.resolve(root, example.path);
    declaredExamplePaths.add(exampleFile);
    if (!fs.existsSync(exampleFile)) errors.push(`reference/example-manifest.json: missing example ${example.path}`);
    else if (fs.statSync(exampleFile).size === 0) errors.push(`reference/example-manifest.json: empty example ${example.path}`);
  }
  for (const [name, count] of manifestNames) {
    if (count > 1) errors.push(`reference/example-manifest.json: duplicate example name ${name}`);
  }
  const examplesDir = path.join(repoRoot, 'examples');
  if (fs.existsSync(examplesDir)) {
    // Recursive: nested example trees (examples/python/…) were invisible to
    // the old top-level-only scan, so an unregistered or invalid nested YAML
    // passed the check.
    for (const full of walkFlat(examplesDir)) {
      if (!/\.(ya?ml)$/.test(path.basename(full))) continue;
      if (!declaredExamplePaths.has(full)) {
        errors.push(
          `${path.relative(repoRoot, full)} is not registered in reference/example-manifest.json`,
        );
      }
    }
  }
} catch (error) {
  errors.push(`reference/example-manifest.json: ${error.message}`);
}

// ---------------------------------------------------------------------------
// Images: every Markdown image reference must carry non-empty alternative
// text and resolve to an existing file under docs/static (see
// docs/DOCUMENTATION.md — console screenshots live in static/img/console).
// ---------------------------------------------------------------------------

for (const file of markdown) {
  const text = fs.readFileSync(file, 'utf8');
  for (const match of text.matchAll(/!\[([^\]]*)\]\(([^)\s]+)\)/g)) {
    const alt = match[1].trim();
    const src = match[2].replace(/^<|>$/g, '').trim();
    const where = path.relative(root, file);
    if (!alt) {
      errors.push(`${where}: image ${src || '(empty target)'} has empty alternative text`);
    }
    if (src.startsWith('http://') || src.startsWith('https://') || src.startsWith('/')) continue;
    const base = path.resolve(path.dirname(file), src);
    if (!fs.existsSync(base)) {
      errors.push(`${where}: image ${src} does not exist (console screenshots live under docs/static/img/console)`);
    }
  }
}

// ---------------------------------------------------------------------------
// Inline YAML classification. Every ```yaml block must carry a classification
// marker in its fence metastring (see docs/DOCUMENTATION.md). The vocabulary
// here MUST stay in sync with crates/arkflow/tests/docs_snippets_validate.rs;
// drift fails both gates loudly, and both run in CI.
// ---------------------------------------------------------------------------

const YAML_CLASSIFICATIONS = new Set(['full', 'fragment', 'foreign']);
const YAML_WRAP_KINDS = new Set(['input', 'output', 'processors', 'durability', 'buffer', 'stream', 'codec', 'engine']);

function classifyYamlMeta(meta) {
  // Returns null when classified, or an error message string.
  const validate = /(?:^|\s)validate=([\w-]+)/.exec(meta);
  if (!validate) {
    return 'missing classification marker (add validate=full, validate=fragment wrap=<input|output|processors|durability|buffer|stream|codec|engine>, or validate=foreign reason="..." — see docs/DOCUMENTATION.md)';
  }
  const kind = validate[1];
  if (kind === 'full') return null;
  if (kind === 'foreign') {
    const reason = /(?:^|\s)reason="([^"]+)"|(?:^|\s)reason=([^\s"]+)/.exec(meta);
    if (!reason) {
      return 'validate=foreign requires a reason="..." (why this block is not an ArkFlow config)';
    }
    return null;
  }
  if (kind === 'fragment') {
    const wrap = /(?:^|\s)wrap=([\w-]+)/.exec(meta);
    if (!wrap) {
      return 'validate=fragment requires wrap=<input|output|processors|durability|buffer|stream|codec|engine>';
    }
    if (!YAML_WRAP_KINDS.has(wrap[1])) {
      return `unknown wrap kind 'wrap=${wrap[1]}' (expected one of: ${[...YAML_WRAP_KINDS].join(', ')})`;
    }
    return null;
  }
  return `unknown validate kind 'validate=${kind}' (expected full, fragment, or foreign)`;
}

function checkYamlClassifications() {
  for (const file of markdown) {
    const text = fs.readFileSync(file, 'utf8');
    const lines = text.split('\n');
    let inFence = false;
    let fenceStart = -1;
    let meta = '';
    for (let i = 0; i < lines.length; i++) {
      const line = lines[i];
      if (!inFence && /^\s*(```|~~~)/.test(line)) {
        inFence = true;
        fenceStart = i + 1;
        meta = line.replace(/^\s*(```|~~~)/, '').trim();
        continue;
      }
      if (inFence && /^\s*(```|~~~)\s*$/.test(line)) {
        inFence = false;
        if (/^yaml(\s|$)/.test(meta)) {
          const problem = classifyYamlMeta(meta.replace(/^yaml\b/, ''));
          if (problem) {
            errors.push(
              `${path.relative(root, file)}:${fenceStart}: yaml code block ${problem}`,
            );
          }
        }
        continue;
      }
    }
  }
}

checkYamlClassifications();

// ---------------------------------------------------------------------------
// Sidebar reachability: every content page must be reachable from
// docs/sidebars.ts (explicit id or autogenerated directory) or belong to the
// legacy compatibility stubs, which are intentionally absent from the sidebar
// until the next release removes them (see docs/docs/migration/routes.md).
// ---------------------------------------------------------------------------

const LEGACY_STUB_ROUTES = new Set([
  // Stable compatibility route for existing links (kept intentionally;
  // points at the documentation home).
  'intro',
  // Root-level compatibility stubs and the moved-tree stubs are gone: those
  // routes are served by @docusaurus/plugin-client-redirects now (see
  // docusaurus.config.ts), so they no longer exist as pages and stay out of
  // the search index.
]);

const LEGACY_STUB_PREFIXES = [];

function sidebarsReachableRoutes() {
  const source = fs.readFileSync(path.join(root, 'sidebars.ts'), 'utf8');
  const routes = new Set();
  // Explicit doc ids: array-element strings plus link {type: 'doc', id: '...'}.
  // Skip strings that are labels, types, or autogenerated dirNames.
  for (const match of source.matchAll(/(?<!label:\s)(?<!type:\s)(?<!dirName:\s)['"]([a-z0-9_][a-z0-9_./-]*)['"]/g)) {
    routes.add(match[1]);
  }
  // Autogenerated categories expand to every page below the directory.
  for (const match of source.matchAll(/dirName:\s*'([^']+)'/g)) {
    const dir = path.join(docsRoot, match[1]);
    if (!fs.existsSync(dir)) {
      errors.push(`sidebars.ts: autogenerated dirName '${match[1]}' does not exist under docs/`);
      continue;
    }
    for (const file of walk(dir)) {
      if (!file.endsWith('.md') || file.endsWith('_category_.md')) continue;
      routes.add(routeFor(docsRoot, file));
    }
  }
  return routes;
}

try {
  const reachableRoutes = sidebarsReachableRoutes();
  for (const file of markdown) {
    const base = path.basename(file);
    if (base === '_category_.md') continue;
    const route = routeFor(docsRoot, file);
    if (reachableRoutes.has(route)) continue;
    if (LEGACY_STUB_ROUTES.has(route)) continue;
    if (LEGACY_STUB_PREFIXES.some((prefix) => route.startsWith(prefix))) continue;
    errors.push(`${path.relative(root, file)}: page is not reachable from the sidebar`);
  }
} catch (error) {
  errors.push(`sidebars.ts: ${error.message}`);
}

// ---------------------------------------------------------------------------
// Localized trees (docs/i18n/<locale>/docusaurus-plugin-content-docs/current).
// English is canonical; a translated page must structurally mirror its
// English counterpart: the counterpart must exist, front-matter identity and
// component ownership must be preserved, file-relative links/anchors must
// resolve inside the localized tree (untranslated targets are linked via
// locale-prefixed absolute routes, which render English fallback content),
// and YAML code fences must be byte-identical so translated pages are
// snippet-valid by construction (the Rust-side validator keeps reading
// docs/docs/ only).
// ---------------------------------------------------------------------------

const FRONT_MATTER_PARITY_KEYS = ['id', 'slug', 'sidebar_position', 'sidebar_label'];

function frontMatterBlock(text) {
  const normalizedText = text.replace(/\r\n?/g, '\n');
  const match = /^---\n([\s\S]*?)\n---/.exec(normalizedText);
  return match ? match[1] : null;
}

function scalarFrontMatter(text) {
  const block = frontMatterBlock(text);
  const scalars = {};
  if (block === null) return scalars;
  for (const line of block.split('\n')) {
    const match = /^([A-Za-z_][\w-]*):\s*(.*)$/.exec(line);
    if (match && !['components', 'tags', 'keywords'].includes(match[1])) {
      scalars[match[1]] = match[2].trim().replace(/^['"]|['"]$/g, '');
    }
  }
  return scalars;
}

function componentsDeclaration(text) {
  const block = frontMatterBlock(text);
  if (block === null) return null;
  const lines = block.split('\n');
  const at = lines.findIndex((line) => /^components:/.test(line));
  if (at === -1) return null;
  const inline = lines[at].slice('components:'.length).trim();
  if (inline) return inline;
  const items = [];
  for (const line of lines.slice(at + 1)) {
    if (/^\s*-\s*\S+\s*$/.test(line)) items.push(line.replace(/^\s*-\s*/, '').trim());
    else if (line.trim() === '') continue;
    else break;
  }
  return items.join(', ');
}

function yamlFences(text) {
  const fences = [];
  let inFence = false;
  let meta = '';
  let content = [];
  for (const line of text.split('\n')) {
    if (!inFence && /^\s*(```|~~~)/.test(line)) {
      inFence = true;
      meta = line.replace(/^\s*(```|~~~)/, '').trim();
      content = [];
      continue;
    }
    if (inFence && /^\s*(```|~~~)\s*$/.test(line)) {
      inFence = false;
      if (/^yaml(\s|$)/.test(meta)) fences.push({meta, content: content.join('\n')});
      continue;
    }
    if (inFence) content.push(line);
  }
  return fences;
}

for (const locale of ['zh-Hans']) {
  const localeDocsRoot = path.join(root, 'i18n', locale, 'docusaurus-plugin-content-docs', 'current');
  if (!fs.existsSync(localeDocsRoot)) continue;
  const localePrefix = `i18n/${locale}/docusaurus-plugin-content-docs/current`;

  // Pre-detection for the localized-build resolution rule: a file-relative
  // link from an untranslated English page to a page that HAS a localized
  // counterpart fails the localized build (the target is registered under
  // its localized source path). Convert such links to their absolute
  // /docs/... route, or translate the English page (see docs/DOCUMENTATION.md).
  for (const file of markdown) {
    const rel = path.relative(docsRoot, file);
    if (fs.existsSync(path.join(localeDocsRoot, rel))) continue;
    const text = fs.readFileSync(file, 'utf8');
    for (const match of text.matchAll(/\]\(([^)]+)\)/g)) {
      const raw = match[1].replace(/^<|>$/g, '').trim();
      const hashAt = raw.indexOf('#');
      const target = hashAt === -1 ? raw : raw.slice(0, hashAt);
      if (
        !target ||
        !/\.(md|mdx)$/.test(target) ||
        target.startsWith(('http')) ||
        target.startsWith('/')
      ) {
        continue;
      }
      const base = path.resolve(path.dirname(file), target);
      for (const candidate of [base, `${base}.md`, path.join(base, 'index.md')]) {
        if (fs.existsSync(candidate) && fs.existsSync(path.join(localeDocsRoot, path.relative(docsRoot, candidate)))) {
          errors.push(
            `${path.relative(root, file)}: links to localized page ${target} — convert the link to its absolute /docs/... route, or translate this page, or the localized build fails to resolve the link (see docs/DOCUMENTATION.md)`,
          );
          break;
        }
      }
    }
  }

  for (const file of walkFlat(localeDocsRoot)) {
    if (!file.endsWith('.md') && !file.endsWith('.mdx')) continue;
    const rel = path.relative(localeDocsRoot, file);
    const where = `${localePrefix}${path.sep}${rel}`;
    const enFile = path.join(docsRoot, rel);

    if (!fs.existsSync(enFile)) {
      errors.push(`${where}: no English counterpart at docs${path.sep}${rel} — the page moved or was deleted upstream; mirror the move or delete the translation`);
      continue;
    }

    const text = fs.readFileSync(file, 'utf8');
    const enText = fs.readFileSync(enFile, 'utf8');

    if (!/^#\s+\S+/m.test(text)) {
      errors.push(`${where}: missing level-one heading`);
    }

    const scalars = scalarFrontMatter(text);
    const enScalars = scalarFrontMatter(enText);
    for (const key of FRONT_MATTER_PARITY_KEYS) {
      if ((scalars[key] ?? '') !== (enScalars[key] ?? '')) {
        errors.push(
          `${where}: front matter "${key}" must equal the English counterpart's (${enScalars[key] || 'unset'} != ${scalars[key] || 'unset'})`,
        );
      }
    }

    const components = componentsDeclaration(text);
    const enComponents = componentsDeclaration(enText);
    if (components !== enComponents) {
      errors.push(
        `${where}: "components:" ownership list must equal the English counterpart's (${enComponents ?? 'unset'} != ${components ?? 'unset'})`,
      );
    }

    for (const match of text.matchAll(/\]\(([^)]+)\)/g)) {
      const raw = match[1].replace(/^<|>$/g, '').trim();
      const hashAt = raw.indexOf('#');
      const target = hashAt === -1 ? raw : raw.slice(0, hashAt);
      const anchor = hashAt === -1 ? null : raw.slice(hashAt + 1);
      if (!target && !anchor) continue;
      if (
        target &&
        (target.includes('/category/') ||
          target.startsWith('http://') ||
          target.startsWith('https://') ||
          target.startsWith('mailto:') ||
          target.startsWith('pathname:') ||
          target.startsWith('/'))
      ) {
        continue;
      }

      // File-relative links must resolve inside the localized tree: the
      // production build (onBrokenMarkdownLinks: throw) resolves them the
      // same way and cannot fall back to the English tree. Links to
      // untranslated pages use locale-prefixed absolute routes instead
      // (skipped here, same policy as the English tree).
      let resolved = null;
      if (!target) {
        resolved = file;
      } else {
        const base = path.resolve(path.dirname(file), target);
        const candidates = [base, `${base}.md`, path.join(base, 'index.md')];
        resolved = candidates.find((candidate) => fs.existsSync(candidate)) ?? null;
        if (!resolved) {
          errors.push(
            `${where}: unresolved internal link ${target} — file-relative links must target a localized page; for untranslated pages link the /${locale}/... route absolutely`,
          );
          continue;
        }
      }

      if (anchor && resolved && /\.(md|mdx)$/.test(resolved)) {
        if (!slugsFor(resolved).has(anchor)) {
          errors.push(`${where}: broken anchor #${anchor} in link to ${target || path.basename(file)}`);
        }
      }
    }

    const enFences = yamlFences(enText);
    const localeFences = yamlFences(text);
    if (localeFences.length !== enFences.length) {
      errors.push(
        `${where}: yaml code block count (${localeFences.length}) differs from the English counterpart (${enFences.length}) — code fences are not translated`,
      );
    } else {
      for (let i = 0; i < enFences.length; i++) {
        if (
          localeFences[i].meta !== enFences[i].meta ||
          localeFences[i].content !== enFences[i].content
        ) {
          errors.push(
            `${where}: yaml code block #${i + 1} differs from the English counterpart — fence classification and content must be byte-identical`,
          );
        }
      }
    }
  }
}

// ---------------------------------------------------------------------------
// zh punctuation (D2). Chinese prose must use full-width , : ; ? ! ( ) —
// half-width forms touching a han character render as cramped latin
// punctuation inside CJK text. Scans the localized docs trees (current +
// version-0.7.x, the release snapshot; older frozen snapshots are exempt),
// the zh blog tree and the zh translation JSON chrome. Protected regions —
// code fences, inline code spans, markdown link/image targets, HTML/JSX
// tags, link definitions — are stripped before the adjacency test, and a
// paren pair must be width-consistent with han context driving the width.
// ---------------------------------------------------------------------------

const ZH_PUNCT_TREES = [
  'i18n/zh-Hans/docusaurus-plugin-content-docs/current',
  'i18n/zh-Hans/docusaurus-plugin-content-docs/version-0.8.x',
  'i18n/zh-Hans/docusaurus-plugin-content-docs/version-0.7.x',
  'i18n/zh-Hans/docusaurus-plugin-content-blog',
];
const ZH_PUNCT_JSONS = [
  'i18n/zh-Hans/code.json',
  'i18n/zh-Hans/docusaurus-theme-classic',
];

const ZH_HAN = /[一-鿿㐀-䶿]/;
const ZH_HALF_PUNCT = /[,:;?!]/;

// Inline code becomes a transparent sentinel: punctuation hugging a code
// span must still see the prose beyond it, while the code content itself
// never counts as prose. Links collapse to their label text for the same
// reason ([SQL 输出](url)(UPSERT) reads as han-adjacent parens).
const ZH_CODE_SENTINEL = '';

function zhStripProtected(line) {
  return line
    .replace(/!\[[^\]]*\]\([^)]*\)/g, '') // images carry no prose flow
    .replace(/`[^`]*`/g, ZH_CODE_SENTINEL)
    .replace(/\[([^\]]*)\]\([^)]*\)/g, '$1')
    .replace(/<[^<>\n]*>/g, '');
}

function zhVisibleNeighbor(clean, index, step) {
  let i = index;
  while (i >= 0 && i < clean.length && clean[i] === ZH_CODE_SENTINEL) {
    i += step;
  }
  return i >= 0 && i < clean.length ? clean[i] : '';
}

function zhScanLine(line, rel, lineno, errors, where) {
  if (/^\s{0,3}\[[^\]]+\]:\s*\S/.test(line)) {
    return; // markdown link definition, not prose
  }
  const clean = zhStripProtected(line);
  for (let i = 0; i < clean.length; i++) {
    const ch = clean[i];
    if (ZH_HALF_PUNCT.test(ch)) {
      const prev = zhVisibleNeighbor(clean, i - 1, -1);
      const next = zhVisibleNeighbor(clean, i + 1, 1);
      if (ZH_HAN.test(prev) || ZH_HAN.test(next)) {
        errors.push(
          `${where}:${lineno}: half-width "${ch}" adjacent to han — use full-width punctuation in zh prose (D2)`,
        );
      }
    }
  }
  // Paren pairs must be width-consistent; a pair converts to full-width
  // when han sits at either edge or just inside it, so a surviving
  // half-width pair around han (or a mismatched pair) is drift.
  const chars = [...clean];
  const stack = [];
  const pairs = [];
  for (let i = 0; i < chars.length; i++) {
    if (chars[i] === '(' || chars[i] === '（') {
      stack.push(i);
    } else if ((chars[i] === ')' || chars[i] === '）') && stack.length > 0) {
      pairs.push([stack.pop(), i]);
    }
  }
  for (const [lo, hi] of pairs) {
    const fullLo = chars[lo] === '（';
    const fullHi = chars[hi] === '）';
    if (fullLo !== fullHi) {
      errors.push(
        `${where}:${lineno}: paren pair (${chars[lo]}…${chars[hi]}) mixes widths — both halves must match (D2)`,
      );
      continue;
    }
    if (fullLo) {
      continue;
    }
    const ctx = [
      zhVisibleNeighbor(clean, lo - 1, -1),
      zhVisibleNeighbor(clean, hi + 1, 1),
      lo + 1 < hi ? chars[lo + 1] : '',
      hi - 1 > lo ? chars[hi - 1] : '',
    ];
    if (ctx.some((c) => ZH_HAN.test(c))) {
      errors.push(
        `${where}:${lineno}: half-width paren pair around han context — use （） (D2)`,
      );
    }
  }
}

function checkZhPunctuation() {
  for (const tree of ZH_PUNCT_TREES) {
    const treeRoot = path.join(root, tree);
    if (!fs.existsSync(treeRoot)) continue;
    for (const file of walkFlat(treeRoot)) {
      if (!file.endsWith('.md') && !file.endsWith('.mdx')) continue;
      const where = tree + path.sep + path.relative(treeRoot, file);
      let inFence = false;
      const lines = fs.readFileSync(file, 'utf8').split('\n');
      for (let i = 0; i < lines.length; i++) {
        if (/^\s*(```|~~~)/.test(lines[i])) {
          inFence = !inFence;
          continue;
        }
        if (inFence) continue;
        zhScanLine(lines[i], file, i + 1, errors, where);
      }
    }
  }
  for (const entry of ZH_PUNCT_JSONS) {
    const jsonPath = path.join(root, entry);
    const stats = fs.existsSync(jsonPath) ? fs.statSync(jsonPath) : null;
    if (stats?.isFile()) {
      const data = JSON.parse(fs.readFileSync(jsonPath, 'utf8'));
      const where = entry;
      const visit = (value) => {
        if (typeof value === 'string') {
          value.split('\n').forEach((line, i) =>
            zhScanLine(line, jsonPath, i + 1, errors, where),
          );
        } else if (Array.isArray(value)) {
          value.forEach(visit);
        } else if (value && typeof value === 'object') {
          Object.values(value).forEach(visit);
        }
      };
      visit(data);
    } else if (stats?.isDirectory()) {
      for (const file of walkFlat(jsonPath)) {
        if (!file.endsWith('.json')) continue;
        const data = JSON.parse(fs.readFileSync(file, 'utf8'));
        const where = entry + path.sep + path.relative(jsonPath, file);
        const visit = (value) => {
          if (typeof value === 'string') {
            value.split('\n').forEach((line, i) =>
              zhScanLine(line, file, i + 1, errors, where),
            );
          } else if (Array.isArray(value)) {
            value.forEach(visit);
          } else if (value && typeof value === 'object') {
            Object.values(value).forEach(visit);
          }
        };
        visit(data);
      }
    }
  }
}

checkZhPunctuation();

if (errors.length) {
  console.error(`docs check failed (${errors.length} issue${errors.length === 1 ? '' : 's'}):`);
  for (const error of errors) console.error(`- ${error}`);
  process.exitCode = 1;
} else {
  console.log(`docs check passed: ${markdown.length} markdown pages, ${inventoryKeys.size} inventory entries`);
}
