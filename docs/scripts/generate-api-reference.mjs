#!/usr/bin/env node
// OpenAPI route inventory: the single source of truth is the Rust-side
// operation registry (crates/arkflow-server/src/api/openapi_registry.rs).
// The reconciliation test in the same crate renders and pins
// docs/reference/openapi.json against the REAL axum routers (regenerate the
// artifact with `ARKFLOW_REGENERATE_DOCS=1 cargo test -p arkflow-server
// --lib openapi`). This script no longer scrapes router source code — that
// regex path silently dropped 16 multi-line route registrations. Its job is
// now only to regenerate the route inventory section of
// docs/docs/reference/api.md FROM the committed openapi.json, and to fail
// loudly in --check mode when either artifact is stale or carries the
// retired `See the reference page` placeholder.
import fs from 'node:fs';
import path from 'node:path';
import {fileURLToPath} from 'node:url';

const repoRoot = path.resolve(fileURLToPath(new URL('../..', import.meta.url)));
const openapiPath = path.join(repoRoot, 'docs/reference/openapi.json');
const apiPagePath = path.join(repoRoot, 'docs/docs/reference/api.md');
const START = '<!-- API_ROUTE_INVENTORY:START -->';
const END = '<!-- API_ROUTE_INVENTORY:END -->';
const API_VERSION = 'v1';

const openapi = JSON.parse(fs.readFileSync(openapiPath, 'utf8'));

const METHODS = ['get', 'post', 'put', 'patch', 'delete'];

// path -> {methods: {method: op}, planes}
const routeMap = new Map();
for (const [routePath, pathItem] of Object.entries(openapi.paths)) {
  const entry = {methods: {}, planes: []};
  for (const [method, op] of Object.entries(pathItem)) {
    if (!METHODS.includes(method)) continue;
    entry.methods[method] = op;
    for (const plane of op['x-planes'] ?? []) {
      if (!entry.planes.includes(plane)) entry.planes.push(plane);
    }
  }
  if (entry.methods && Object.keys(entry.methods).length > 0) {
    routeMap.set(routePath, entry);
  }
}
const paths = [...routeMap.entries()].sort(([a], [b]) => a.localeCompare(b));
const totalMethods = paths.reduce((sum, [, e]) => sum + Object.keys(e.methods).length, 0);

// Regenerate the route inventory section of the reference page.
const lines = [
  START,
  '',
  `Generated route inventory: **${paths.length} paths, ${totalMethods} operations** under the versioned prefix \`/api/v1\`, rendered from the Rust operation registry in \`crates/arkflow-server/src/api/openapi_registry.rs\` into [\`docs/reference/openapi.json\`](https://github.com/arkflow-rs/arkflow/blob/main/docs/reference/openapi.json). The registry is reconciled against the real axum routers by a workspace test (bidirectional route diff must be zero), so a route cannot exist in one artifact without the other; the machine-readable document carries real request/response schemas and examples for every operation. Conditional OIDC login routes are documented and mounted only when OIDC is configured.`,
  '',
  '| Path | Methods | Plane |',
  '| --- | --- | --- |',
  ...paths.map(([routePath, entry]) => {
    const plane = entry.planes.includes('hub') && entry.planes.includes('local')
      ? 'local + hub'
      : entry.planes.join(' + ');
    const methods = METHODS.filter((m) => entry.methods[m]);
    return `| \`${routePath}\` | ${methods.map((m) => `\`${m.toUpperCase()}\``).join(' ')} | ${plane} |`;
  }),
  '',
  END,
];
const inventory = lines.join('\n');

const check = process.argv.includes('--check');
const existingPage = fs.readFileSync(apiPagePath, 'utf8');
const startAt = existingPage.indexOf(START);
const endAt = existingPage.indexOf(END);
if (startAt === -1 || endAt === -1 || endAt < startAt) {
  console.error('docs/docs/reference/api.md: missing API_ROUTE_INVENTORY markers.');
  process.exit(1);
}
const updatedPage =
  existingPage.slice(0, startAt) + inventory + existingPage.slice(endAt + END.length);

if (check) {
  const stale = [];
  if (JSON.stringify(openapi).includes('See the reference page')) {
    stale.push('docs/reference/openapi.json still carries the retired `See the reference page` placeholder');
  }
  if (updatedPage !== existingPage) stale.push('docs/docs/reference/api.md');
  if (stale.length) {
    console.error(
      `API route inventory is stale for: ${stale.join(', ')} — for api.md run \`node docs/scripts/generate-api-reference.mjs\`; for openapi.json run \`ARKFLOW_REGENERATE_DOCS=1 cargo test -p arkflow-server --lib openapi\`, and commit.`,
    );
    process.exit(1);
  }
  console.log(`api route inventory is up to date (${paths.length} paths, ${totalMethods} operations)`);
} else {
  fs.writeFileSync(apiPagePath, updatedPage);
  console.log(`api route inventory regenerated (${paths.length} paths, ${totalMethods} operations)`);
}
