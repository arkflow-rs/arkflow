/*
 *    Licensed under the Apache License, Version 2.0 (the "License");
 *    you may not use this file except in compliance with the License.
 *    You may obtain a copy of the License at
 *
 *        http://www.apache.org/licenses/LICENSE-2.0
 *
 *    Unless required by applicable law or agreed to in writing, software
 *    distributed under the License is distributed on an "AS IS" BASIS,
 *    WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *    See the License for the specific language governing permissions and
 *    limitations under the License.
 */

// Generate the homepage's fact data from repository truth so the page can
// never drift from it:
//
//   - the 53 component chips come from reference/component-inventory.json,
//     joined with the pages that declare ownership (same mapping the
//     reference inventory page uses), so every chip links a real doc route;
//   - the code scenarios are byte-identical to their `examples/*.yaml` files
//     and the Python snippet to the SDK quickstart fence;
//   - the version comes from the workspace Cargo.toml.
//
// `--check` regenerates in memory and fails when the committed file is stale
// (wired into `pnpm docs:check`, same pattern as the other generators).

import fs from 'node:fs';
import path from 'node:path';
import {fileURLToPath} from 'node:url';
import {parseComponentOwnership, routeFor, walk} from './lib.mjs';

const root = path.resolve(fileURLToPath(new URL('../..', import.meta.url)));
const docsRoot = path.join(root, 'docs');
// lib.mjs helpers expect the markdown content root (docs/docs).
const docsContentRoot = path.join(docsRoot, 'docs');
const inventoryPath = path.join(docsRoot, 'reference', 'component-inventory.json');
const examplesDir = path.join(root, 'examples');
const outputPath = path.join(docsRoot, 'src', 'components', 'home', 'homeData.generated.ts');

const inventory = JSON.parse(fs.readFileSync(inventoryPath, 'utf8'));
if (inventory.version !== 3) {
  throw new Error(
    `${path.relative(root, inventoryPath)}: expected format version 3, got ${inventory.version}`,
  );
}

// Component -> owning doc page(s). Only these routes are safe to link.
const owners = new Map();
for (const file of walk(path.join(docsContentRoot, 'components'))) {
  if (!file.endsWith('.md') || file.endsWith('_category_.md')) continue;
  const text = fs.readFileSync(file, 'utf8');
  for (const {kind, name} of parseComponentOwnership(docsContentRoot, file, text)) {
    const key = `${kind}:${name}`;
    if (!owners.has(key)) owners.set(key, []);
    owners.set(key, owners.get(key).concat(routeFor(docsContentRoot, file)));
  }
}

// Components the stream compiler rejects in Stream configs are flagged in
// the inventory itself (`stream_ok: false`, maintained next to the
// component's other editorial fields), so the homepage flag and the
// inventory cannot disagree.
const KIND_ORDER = ['input', 'output', 'processor', 'buffer', 'codec', 'temporary'];

const groups = KIND_ORDER.map((kind) => {
  const chips = inventory.components
    .filter((component) => component.kind === kind)
    .map((component) => {
      const routes = owners.get(`${kind}:${component.name}`);
      if (!routes || routes.length === 0) {
        throw new Error(
          `component ${kind}:${component.name} has no owning docs page — the homepage chip would be a dead end`,
        );
      }
      const route = `/docs/${routes[0]}`;
      // The stream compiler rejects components whose capability set omits
      // `stream_ok` (currently only the legacy sliding_window buffer).
      const streamRejected = !component.capabilities.includes('stream_ok');
      return {
        name: component.name,
        route,
        description: String(component.description || ''),
        feature: component.feature ?? null,
        capabilities: Array.isArray(component.capabilities) ? component.capabilities : [],
        scenarios: Array.isArray(component.scenarios) ? component.scenarios : [],
        aliases: Array.isArray(component.aliases) ? component.aliases : [],
        minimalYaml: String(component.minimal_yaml || ''),
        ...(streamRejected ? {streamRejected: true} : {}),
      };
    });
  return {kind, chips};
});

const missing = inventory.components.length -
  groups.reduce((sum, group) => sum + group.chips.length, 0);
if (missing !== 0) {
  throw new Error(`inventory has components outside known kinds (${missing} unaccounted)`);
}

// The quickstart fence in the Python SDK overview is the canonical snippet.
const sdkOverviewPath = path.join(docsContentRoot, 'sdk', 'python', 'overview.md');
const sdkOverview = fs.readFileSync(sdkOverviewPath, 'utf8').replace(/\r\n/g, '\n');
const quickstartAt = sdkOverview.indexOf('## Quickstart');
if (quickstartAt === -1) throw new Error(`${sdkOverviewPath}: missing "## Quickstart"`);
const fenceStart = sdkOverview.indexOf('```python', quickstartAt);
if (fenceStart === -1) throw new Error(`${sdkOverviewPath}: no python fence after Quickstart`);
const fenceContentStart = sdkOverview.indexOf('\n', fenceStart) + 1;
const fenceEnd = sdkOverview.indexOf('```', fenceContentStart);
if (fenceEnd === -1) throw new Error(`${sdkOverviewPath}: unterminated python fence`);
const pythonExample = sdkOverview.slice(fenceContentStart, fenceEnd).replace(/\n$/, '');

// The two-line zero-copy interchange snippet (capability-grid Python card).
const udfArrowPath = path.join(docsContentRoot, 'sdk', 'python', 'udf-and-arrow.md');
const udfArrow = fs.readFileSync(udfArrowPath, 'utf8').replace(/\r\n/g, '\n');
const interchangeAt = udfArrow.indexOf('## Zero-copy interchange');
if (interchangeAt === -1) throw new Error(`${udfArrowPath}: missing "## Zero-copy interchange"`);
const pyStart = udfArrow.indexOf('```python', interchangeAt);
if (pyStart === -1) throw new Error(`${udfArrowPath}: no python fence after Zero-copy interchange`);
const pyBodyStart = udfArrow.indexOf('\n', pyStart) + 1;
const pyBodyEnd = udfArrow.indexOf('```', pyBodyStart);
if (pyBodyEnd === -1) throw new Error(`${udfArrowPath}: unterminated python fence`);
const interchangeLines = udfArrow
  .slice(pyBodyStart, pyBodyEnd)
  .replace(/\n$/, '')
  .split('\n')
  .filter((line) => line.trim() !== '' && !/^import /.test(line));
const pycapsuleExample = interchangeLines.join('\n');

const cargoToml = fs.readFileSync(path.join(root, 'Cargo.toml'), 'utf8');
const version = /^version = "([^"]+)"$/m.exec(cargoToml)?.[1];
if (!version) throw new Error('Cargo.toml: missing workspace version');

// ---------------------------------------------------------------------------
// Stream samples and code scenarios: real repository example files, embedded
// byte-identical. The window-card stream rows and the code-tabs scenarios
// present these files as-is (ids, flows, header comments included), so every
// sample on the landing page is verifiable in the repo.
// ---------------------------------------------------------------------------

const readExample = (file) =>
  fs.readFileSync(path.join(root, file), 'utf8').replace(/\r\n/g, '\n').replace(/\n$/, '');

// Component ids referenced by an example, in first-occurrence order, joined
// with their kind and owning docs route — the scenario's deep links.
const componentMentions = (yamlText) => {
  const known = new Map(
    inventory.components.map((component) => [component.name, component.kind]),
  );
  const seen = new Set();
  const links = [];
  for (const match of yamlText.matchAll(/^\s*-?\s*type:\s*([a-z0-9_]+)\s*$/gm)) {
    const name = match[1];
    const kind = known.get(name);
    if (!kind || seen.has(name)) continue;
    seen.add(name);
    const routes = owners.get(`${kind}:${name}`);
    if (!routes || routes.length === 0) continue;
    links.push({name, kind, route: `/docs/${routes[0]}`});
  }
  return links;
};

// The three window-card streams map 1:1 onto repository files: the id and
// flow line mirror the file's own stream id and component chain.
const STREAM_SAMPLES = [
  {
    id: 'orders-to-mysql',
    flow: 'kafka → sql → mysql',
    running: true,
    file: 'examples/case_order_stream_sql.yaml',
    yaml: readExample('examples/case_order_stream_sql.yaml'),
  },
  {
    id: 'rag-ingestion',
    flow: 'memory → embedding → qdrant',
    running: true,
    file: 'examples/embedding_qdrant_pipeline.yaml',
    yaml: readExample('examples/embedding_qdrant_pipeline.yaml'),
  },
  {
    id: 'dlq-structured',
    flow: 'kafka → sql → stdout',
    running: false,
    file: 'examples/dlq_structured_example.yaml',
    yaml: readExample('examples/dlq_structured_example.yaml'),
  },
];

// Raw base URL for the CLI tabs: commands that download a real example.
const RAW_BASE = 'https://raw.githubusercontent.com/arkflow-rs/arkflow/main';

const CODE_SCENARIOS = [
  {id: 'dlq', file: 'examples/dlq_structured_example.yaml', standalone: false},
  {id: 'telemetry', file: 'examples/case_telemetry_windows.yaml', standalone: true},
  {id: 'cdc', file: 'examples/case_cdc_warehouse.yaml', standalone: false},
  {id: 'orders', file: 'examples/case_order_stream_sql.yaml', standalone: false},
  {id: 'webhook', file: 'examples/case_webhook_durable.yaml', standalone: false},
  {id: 'fleet', file: 'examples/case_fleet_rollout.yaml', standalone: false},
].map(({id, file, standalone}) => {
  const yaml = readExample(file);
  return {
    id,
    file,
    yaml,
    standalone,
    components: componentMentions(yaml),
  };
});

const quote = (value) =>
  '`' + String(value).replace(/\\/g, '\\\\').replace(/`/g, '\\`').replace(/\$\{/g, '\\${') + '`';

const body = `// Generated by docs/scripts/generate-homepage-data.mjs — do not edit.
// Sources: reference/component-inventory.json (+ component page ownership),
// examples/dlq_structured_example.yaml, docs/docs/sdk/python/overview.md,
// Cargo.toml. \`pnpm homepage:check\` fails when this file is stale.

export const ARKFLOW_VERSION = '${version}';

export const PYTHON_EXAMPLE = ${quote(pythonExample)};

export const PYTHON_EXAMPLE_SOURCE = 'docs/docs/sdk/python/overview.md · quickstart';

export const PYCAPSULE_EXAMPLE = ${quote(pycapsuleExample)};

export type HomeComponentKind =
  | 'input'
  | 'output'
  | 'processor'
  | 'buffer'
  | 'codec'
  | 'temporary';

export type HomeComponent = {
  name: string;
  route: string;
  description: string;
  /** Cargo feature gating the component family; null when always compiled. */
  feature: string | null;
  /** Subset of eos / wal / tls / mtls / stream_ok / job_ok. */
  capabilities: string[];
  /** Subset of stream / batch / ai / cdc / timeseries. */
  scenarios: string[];
  /** Chinese/English search aliases (e.g. 卡夫卡 for kafka). */
  aliases: string[];
  /** Minimal legal YAML fragment (one stream-entry slice). */
  minimalYaml: string;
  /** Rejected in Stream configs by the stream compiler; model as a Job DAG. */
  streamRejected?: boolean;
};

export type HomeComponentGroup = {
  kind: HomeComponentKind;
  chips: HomeComponent[];
};

export const HOME_COMPONENT_GROUPS: HomeComponentGroup[] = [
${groups
  .map(
    (group) => `  {
    kind: '${group.kind}',
    chips: [
${group.chips
  .map(
    (chip) => `      {
        name: '${chip.name}',
        route: '${chip.route}',
        description: ${quote(chip.description)},
        feature: ${chip.feature ? `'${chip.feature}'` : 'null'},
        capabilities: ['${chip.capabilities.join("', '")}'],
        scenarios: ['${chip.scenarios.join("', '")}'],
        aliases: ['${chip.aliases.join("', '")}'],
        minimalYaml: ${quote(chip.minimalYaml)}${chip.streamRejected ? ',\n        streamRejected: true' : ''},
      },`,
  )
  .join('\n')}
    ],
  },`,
  )
  .join('\n')}
];

export const HOME_COMPONENT_TOTAL = HOME_COMPONENT_GROUPS.reduce(
  (sum, group) => sum + group.chips.length,
  0,
);

export type StreamSample = {
  id: string;
  /** One-line component chain, mirroring the file's own pipeline. */
  flow: string;
  running: boolean;
  /** Repository file this sample is lifted from, byte-identical. */
  file: string;
  yaml: string;
};

export const STREAM_SAMPLES: StreamSample[] = [
${STREAM_SAMPLES.map(
  (sample) => `  {
    id: '${sample.id}',
    flow: '${sample.flow}',
    running: ${sample.running},
    file: '${sample.file}',
    yaml: ${quote(sample.yaml)},
  },`,
).join('\n')}
];

export const RAW_EXAMPLES_BASE = '${RAW_BASE}';

export type CodeScenario = {
  /** Scenario id; translate ids derive from it (home.scenario.<id>.*). */
  id: string;
  file: string;
  yaml: string;
  /** Safe to run without external services (generate/memory inputs only). */
  standalone: boolean;
  /** Components the file actually uses, with their docs deep links. */
  components: Array<{name: string; kind: string; route: string}>;
};

export const CODE_SCENARIOS: CodeScenario[] = [
${CODE_SCENARIOS.map(
  (scenario) => `  {
    id: '${scenario.id}',
    file: '${scenario.file}',
    yaml: ${quote(scenario.yaml)},
    standalone: ${scenario.standalone},
    components: [
${scenario.components
  .map(
    (component) =>
      `      {name: '${component.name}', kind: '${component.kind}', route: '${component.route}'},`,
  )
  .join('\n')}
    ],
  },`,
).join('\n')}
];
`;

const current = fs.existsSync(outputPath) ? fs.readFileSync(outputPath, 'utf8') : '';
if (process.argv.includes('--check')) {
  if (current !== body) {
    console.error(
      `${path.relative(root, outputPath)} is stale; run pnpm homepage:generate`,
    );
    process.exitCode = 1;
  } else {
    console.log('homepage data is up to date');
  }
} else {
  fs.writeFileSync(outputPath, body);
  const counts = groups
    .map((group) => `${group.kind}=${group.chips.length}`)
    .join(' ');
  console.log(
    `wrote ${path.relative(root, outputPath)} (v${version}, total=${inventory.components.length}: ${counts})`,
  );
}
