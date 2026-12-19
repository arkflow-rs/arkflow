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

// Build-time data for the Stripe-style API workbench (SPEC §4.4). The
// single source of truth is docs/reference/openapi.json — rendered from
// the Rust operation registry by the arkflow-server reconciliation test
// (real request/response schemas and examples for every operation). This
// script NEVER hand-writes routes: it reshapes the route set into the
// plane-grouped endpoint tree the workbench renders.
//
//   --check  fail when the committed generated module is stale (wired
//            into `pnpm docs:check`)

import {readFileSync, writeFileSync} from 'node:fs';
import path from 'node:path';
import {fileURLToPath} from 'node:url';

const repoRoot = path.resolve(fileURLToPath(new URL('../..', import.meta.url)));
const openapiPath = path.join(repoRoot, 'docs/reference/openapi.json');
const outPath = path.join(repoRoot, 'docs/src/data/api-workbench.generated.json');

const PLANES = [
  {tag: 'local', id: 'node', label: 'Node'},
  {tag: 'operator', id: 'hub-operator', label: 'Hub Operator'},
  {tag: 'agent', id: 'hub-agent', label: 'Hub Agent'},
];

const openapi = JSON.parse(readFileSync(openapiPath, 'utf8'));
const componentSchemas = openapi.components?.schemas ?? null;

// Inline `$ref: #/components/schemas/Name` pointers so the workbench can
// render a schema without a resolver: references stay one level deep.
function resolveSchema(schema) {
  if (!schema || typeof schema !== 'object') return schema;
  if (typeof schema.$ref === 'string') {
    const name = schema.$ref.split('/').pop();
    return componentSchemas?.[name] ?? schema;
  }
  return schema;
}

function reshapeOperation(op, routePath) {
  const parameters = (op.parameters ?? []).map((parameter) => ({
    name: parameter.name,
    in: parameter.in,
    required: parameter.required === true,
    schema: parameter.schema ?? null,
    example: parameter.example ?? null,
  }));
  let request = null;
  if (op.requestBody) {
    const content = op.requestBody.content?.['application/json'] ?? null;
    if (content) {
      request = {
        schema: resolveSchema(content.schema),
        example: content.example ?? null,
      };
    }
  }
  const responses = Object.entries(op.responses ?? {})
    .filter(([, response]) => response.content)
    .map(([status, response]) => {
      // One representative content entry per response (JSON preferred).
      const media =
        response.content['application/json'] ??
        Object.values(response.content)[0] ??
        null;
      return {
        status,
        description: response.description ?? '',
        contentType: response.content['application/json']
          ? 'application/json'
          : Object.keys(response.content)[0],
        schema: media ? resolveSchema(media.schema) : null,
        example: media?.example ?? null,
      };
    });
  return {
    summary: op.summary ?? '',
    parameters,
    request,
    responses,
    pathTemplate: routePath,
  };
}

function slug(operationIdLike, method, routePath) {
  return `${method.toLowerCase()}-${routePath
    .replace(/^\//, '')
    .replace(/[^a-zA-Z0-9]+/g, '-')
  .toLowerCase()}`;
}

const groups = PLANES.map((plane) => ({...plane, endpoints: []}));
const byTag = new Map(groups.map((g) => [g.tag, g]));

let operations = 0;
for (const [routePath, pathItem] of Object.entries(openapi.paths)) {
  for (const [method, op] of Object.entries(pathItem)) {
    if (!['get', 'post', 'put', 'patch', 'delete'].includes(method)) {
      continue;
    }
    operations += 1;
    const tag = op.tags?.[0] ?? 'local';
    const group = byTag.get(tag) ?? byTag.get('local');
    // Path template parameters are the REAL documented parameters in the
    // openapi.json (each carries schema + example from the Rust registry).
    const params = [...routePath.matchAll(/\{(\w+)\}/g)].map((m) => m[1]);
    const shaped = reshapeOperation(op, routePath);
    group.endpoints.push({
      id: slug(op.operationId, method.toUpperCase(), routePath),
      method: method.toUpperCase(),
      path: routePath,
      summary: shaped.summary,
      params,
      parameters: shaped.parameters,
      request: shaped.request,
      responses: shaped.responses,
    });
  }
}

for (const group of groups) {
  group.endpoints.sort((a, b) => a.path.localeCompare(b.path) || a.method.localeCompare(b.method));
}

const data = {
  generatedFrom: 'docs/reference/openapi.json',
  basePath: openapi.servers?.[0]?.url ?? '/api/v1',
  totals: {
    paths: Object.keys(openapi.paths).length,
    operations,
  },
  schemas: componentSchemas,
  groups: groups.map(({tag, id, label, endpoints}) => ({tag, id, label, endpoints})),
};

const text = JSON.stringify(data, null, 2) + '\n';

if (process.argv.includes('--check')) {
  const existing = readFileSync(outPath, 'utf8');
  if (existing !== text) {
    console.error('api workbench data is stale — run: pnpm api-workbench:generate');
    process.exit(1);
  }
  console.log(`✓ api workbench data up to date (${data.totals.paths} paths, ${data.totals.operations} operations)`);
} else {
  writeFileSync(outPath, text);
  console.log(`✓ generated api workbench data: ${data.totals.paths} paths, ${data.totals.operations} operations`);
}
