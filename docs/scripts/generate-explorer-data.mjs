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

// Build-time data for the interactive component explorer (SPEC §4.4). The
// single source is docs/reference/component-inventory.json (v3, generated
// from the live registry) — this script NEVER maintains a second component
// list; it only compacts the inventory for the client (property summaries
// instead of full JSON Schema) so the catalog page stays light.
//
//   --check  fail when the committed generated module is stale

import {readFileSync, writeFileSync} from 'node:fs';
import path from 'node:path';
import {fileURLToPath} from 'node:url';

const repoRoot = path.resolve(fileURLToPath(new URL('../..', import.meta.url)));
const inventoryPath = path.join(repoRoot, 'docs/reference/component-inventory.json');
const outPath = path.join(repoRoot, 'docs/src/data/component-explorer.generated.json');

const KIND_DIR = {
  input: 'inputs',
  output: 'outputs',
  processor: 'processors',
  buffer: 'buffers',
  codec: 'codecs',
  temporary: 'temporary',
};

const inventory = JSON.parse(readFileSync(inventoryPath, 'utf8'));
if (inventory.version !== 3) {
  console.error(`component-inventory.json schema version ${inventory.version} — explorer expects v3`);
  process.exit(1);
}

const components = inventory.components.map((component) => {
  const schema = component.config_schema ?? {};
  const required = new Set(schema.required ?? []);
  const props = Object.entries(schema.properties ?? {}).map(([name, prop]) => {
    const type = Array.isArray(prop.type) ? prop.type.join('|') : prop.type ?? (prop.$ref ? 'ref' : 'any');
    return {
      name,
      type,
      required: required.has(name),
      default: prop.default,
      // Keep the first sentence of the description — the full text lives on
      // the component page (deep link), not in the client bundle.
      desc: (prop.description ?? '').split('. ')[0],
    };
  });
  return {
    kind: component.kind,
    name: component.name,
    description: component.description,
    feature: component.feature,
    capabilities: component.capabilities ?? [],
    scenarios: component.scenarios ?? [],
    aliases: component.aliases ?? [],
    minimalYaml: component.minimal_yaml ?? '',
    example: component.config_example ?? null,
    props,
    href: `/docs/components/${KIND_DIR[component.kind]}/${component.name}`,
  };
});

if (components.length === 0) {
  console.error('component-inventory.json has no components');
  process.exit(1);
}

const text = JSON.stringify({version: inventory.version, components}, null, 2) + '\n';

if (process.argv.includes('--check')) {
  const existing = readFileSync(outPath, 'utf8');
  if (existing !== text) {
    console.error('component explorer data is stale — run: pnpm explorer:generate');
    process.exit(1);
  }
  console.log(`✓ component explorer data up to date (${components.length} components)`);
} else {
  writeFileSync(outPath, text);
  console.log(`✓ generated component explorer data: ${components.length} components`);
}
