#!/usr/bin/env node
// OpenAPI route inventory: the single source of truth for the control-plane
// route set is the Rust router (crates/arkflow-server/src/api/mod.rs). This
// script parses the versioned (`nest(prefix, api)`) route registrations,
// regenerates docs/reference/openapi.json, and regenerates the route
// inventory section of docs/docs/reference/api.md. Run with --check to fail
// when either committed artifact is stale.
//
// The check runs in CI (part of `pnpm docs:check`); a route added to the
// router without regenerating fails loudly with the regeneration command.
import fs from 'node:fs';
import path from 'node:path';
import {fileURLToPath} from 'node:url';

const repoRoot = path.resolve(fileURLToPath(new URL('../..', import.meta.url)));
const routerSource = path.join(repoRoot, 'crates/arkflow-server/src/api/mod.rs');
const openapiPath = path.join(repoRoot, 'docs/reference/openapi.json');
const apiPagePath = path.join(repoRoot, 'docs/docs/reference/api.md');
const START = '<!-- API_ROUTE_INVENTORY:START -->';
const END = '<!-- API_ROUTE_INVENTORY:END -->';
const API_VERSION = 'v1';

const source = fs.readFileSync(routerSource, 'utf8');

// The versioned routers are the `let api = Router::new()` blocks terminated
// by `.with_state(...)` — the standalone (local plane) block first, then the
// Hub block. Dynamic probe/metrics routes registered with `&config.…` paths
// live outside these blocks and stay out of the versioned inventory.
function routerBlocks(text) {
  const blocks = [];
  const marker = /let api = Router::new\(\)/g;
  let match;
  while ((match = marker.exec(text)) !== null) {
    const end = text.indexOf('.with_state(', match.index);
    if (end === -1) continue;
    blocks.push(text.slice(match.index, end));
  }
  return blocks;
}

const METHODS = ['get', 'post', 'put', 'patch', 'delete'];

function routesIn(block) {
  const routes = [];
  const routeRegex = /\.route\(\s*"([^"]+)"\s*,\s*([a-z_]+(?:\([^)]*\))?(?:\s*\.\s*(?:get|post|put|patch|delete)\([^)]*\))*)\s*\)/g;
  let match;
  while ((match = routeRegex.exec(block)) !== null) {
    const [, routePath, chain] = match;
    const methods = [];
    for (const m of chain.matchAll(/\b(get|post|put|patch|delete)\s*\(/g)) {
      if (!methods.includes(m[1].toUpperCase())) methods.push(m[1].toUpperCase());
    }
    if (methods.length === 0) continue;
    routes.push({path: routePath, methods});
  }
  return routes;
}

const blocks = routerBlocks(source);
if (blocks.length < 2) {
  console.error(
    `generate-api-reference: expected the standalone and Hub versioned router blocks in ${path.relative(repoRoot, routerSource)}; found ${blocks.length}. The parser needs updating after a router refactor.`,
  );
  process.exit(1);
}
const planes = ['local', 'hub'];
const perPlane = blocks.slice(0, 2).map((block) => routesIn(block));

// path -> {methods, planes}
const routeMap = new Map();
for (let i = 0; i < perPlane.length; i++) {
  for (const route of perPlane[i]) {
    const entry = routeMap.get(route.path) ?? {methods: [], planes: []};
    for (const m of route.methods) if (!entry.methods.includes(m)) entry.methods.push(m);
    if (!entry.planes.includes(planes[i])) entry.planes.push(planes[i]);
    routeMap.set(route.path, entry);
  }
}
const paths = [...routeMap.entries()].sort(([a], [b]) => a.localeCompare(b));
const totalMethods = paths.reduce((sum, [, e]) => sum + e.methods.length, 0);

// 1) Regenerate docs/reference/openapi.json (deterministic formatting).
function methodEntry(method, entry, routePath) {
  return {
    summary: `${method} ${entry.planes.includes('hub') && entry.planes.includes('local') ? 'local plane and Hub' : entry.planes.includes('hub') ? 'Hub plane' : 'local plane'}`,
    tags: [entry.planes.includes('hub') ? (routePath.startsWith('/agent/') ? 'agent' : 'operator') : 'local'],
    responses: {
      default: {description: 'See the reference page for the response shape.'},
    },
  };
}

const openapi = {
  openapi: '3.0.3',
  info: {
    title: 'ArkFlow control-plane API',
    version: API_VERSION,
    description:
      'Route inventory generated from crates/arkflow-server/src/api/mod.rs by docs/scripts/generate-api-reference.mjs. Served under the configured api_prefix (default /api/v1). Request/response shapes are documented in docs/docs/reference/api.md; this document is the machine-checked route set.',
  },
  servers: [{url: '/api/v1'}],
  paths: Object.fromEntries(
    paths.map(([routePath, entry]) => [
      routePath,
      Object.fromEntries(entry.methods.map((m) => [m.toLowerCase(), methodEntry(m, entry, routePath)])),
    ]),
  ),
};
const openapiText = JSON.stringify(openapi, null, 2) + '\n';

// 2) Regenerate the route inventory section of the reference page.
const lines = [
  START,
  '',
  `Generated route inventory: **${paths.length} paths, ${totalMethods} operations** under the versioned prefix \`/api/v1\`, parsed from the router in \`crates/arkflow-server/src/api/mod.rs\`. The machine-readable form is [\`docs/reference/openapi.json\`](https://github.com/arkflow-rs/arkflow/blob/main/docs/reference/openapi.json); \`pnpm docs:check\` fails when a route exists in one but not the other. Conditional OIDC login routes appear only when OIDC is configured.`,
  '',
  '| Path | Methods | Plane |',
  '| --- | --- | --- |',
  ...paths.map(([routePath, entry]) => {
    const plane = entry.planes.includes('hub') && entry.planes.includes('local')
      ? 'local + hub'
      : entry.planes.join(' + ');
    return `| \`${routePath}\` | ${entry.methods.map((m) => `\`${m}\``).join(' ')} | ${plane} |`;
  }),
  '',
  END,
];
const inventory = lines.join('\n');

const check = process.argv.includes('--check');
const existingOpenapi = fs.existsSync(openapiPath)
  ? fs.readFileSync(openapiPath, 'utf8')
  : null;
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
  if (existingOpenapi !== openapiText) stale.push('docs/reference/openapi.json');
  if (updatedPage !== existingPage) stale.push('docs/docs/reference/api.md');
  if (stale.length) {
    console.error(
      `API route inventory is stale for: ${stale.join(', ')} — run \`node docs/scripts/generate-api-reference.mjs\` and commit.`,
    );
    process.exit(1);
  }
  console.log(`api route inventory is up to date (${paths.length} paths, ${totalMethods} operations)`);
} else {
  fs.writeFileSync(openapiPath, openapiText);
  fs.writeFileSync(apiPagePath, updatedPage);
  console.log(`api route inventory regenerated (${paths.length} paths, ${totalMethods} operations)`);
}
