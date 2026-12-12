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

// All homepage copy as locale-resolved strings. English defaults mirror the
// approved design prototype; zh-Hans messages live in
// docs/i18n/zh-Hans/code.json under the same ids. Strings that embed inline
// <code> elements are composed in the components with <Translate values={...}>
// instead, so the code identifiers stay untranslated.

import {translate} from '@docusaurus/Translate';

// Component-kind display names (catalog groups, capability-grid stats, footer).
export const KIND_LABELS: Record<string, string> = {
  input: translate({
    id: 'home.kind.input',
    message: 'Inputs',
    description: 'Component kind label: inputs',
  }),
  output: translate({
    id: 'home.kind.output',
    message: 'Outputs',
    description: 'Component kind label: outputs',
  }),
  processor: translate({
    id: 'home.kind.processor',
    message: 'Processors',
    description: 'Component kind label: processors',
  }),
  buffer: translate({
    id: 'home.kind.buffer',
    message: 'Buffers',
    description: 'Component kind label: buffers',
  }),
  codec: translate({
    id: 'home.kind.codec',
    message: 'Codecs',
    description: 'Component kind label: codecs',
  }),
  temporary: translate({
    id: 'home.kind.temporary',
    message: 'Temporary',
    description: 'Component kind label: temporary stores',
  }),
};

export const HERO_EYEBROW = 'Rust · Tokio · Apache Arrow · DataFusion';

export const HERO_CTA_PRIMARY = translate({
  id: 'home.hero.cta.getStarted',
  message: 'Get Started',
  description: 'Hero primary call to action',
});

export const HERO_CTA_GITHUB = translate({
  id: 'home.hero.cta.github',
  message: 'View on GitHub',
  description: 'Hero secondary call to action',
});

export const WINDOW_HERO_TITLE = translate({
  id: 'home.window.hero.title',
  message: 'ArkFlow Console',
  description: 'Title of the illustrative console window on the hero',
});

// Stream rows of the illustrative console window come from the generated
// STREAM_SAMPLES (real repository example files); see homeData.generated.ts.

export const CONSOLE_SIDEBAR = [
  'Overview',
  'Streams',
  'Jobs',
  'Connectors',
  'DLQ',
  'Settings',
];

// Code-tab scenarios. The YAML/CLI payloads are generated from repository
// example files (homeData.generated.ts); only the labels and blurbs live
// here, as locale-resolved strings keyed by scenario id.
export const SCENARIO_TAB_META: Record<string, {label: string; blurb: string}> = {
  dlq: {
    label: translate({
      id: 'home.scenarioTab.dlq.label',
      message: 'Essentials',
      description: 'Code scenario label: dead-letter-queue essentials',
    }),
    blurb: translate({
      id: 'home.scenarioTab.dlq.blurb',
      message:
        'Structured dead-letter queueing: a codec and processor route poison pills to a schema-fixed error stream.',
      description: 'Code scenario blurb: dead-letter-queue essentials',
    }),
  },
  telemetry: {
    label: translate({
      id: 'home.scenarioTab.telemetry.label',
      message: 'Telemetry windows',
      description: 'Code scenario label: tumbling-window telemetry',
    }),
    blurb: translate({
      id: 'home.scenarioTab.telemetry.blurb',
      message:
        'IoT telemetry: synthetic sensor readings aggregated per 10s tumbling window with SQL.',
      description: 'Code scenario blurb: tumbling-window telemetry',
    }),
  },
  cdc: {
    label: translate({
      id: 'home.scenarioTab.cdc.label',
      message: 'CDC warehouse',
      description: 'Code scenario label: Debezium CDC into PostgreSQL',
    }),
    blurb: translate({
      id: 'home.scenarioTab.cdc.blurb',
      message: 'CDC to warehouse: Debezium changes upserted into a keyed PostgreSQL table.',
      description: 'Code scenario blurb: Debezium CDC into PostgreSQL',
    }),
  },
  orders: {
    label: translate({
      id: 'home.scenarioTab.orders.label',
      message: 'Orders to MySQL',
      description: 'Code scenario label: order stream into MySQL',
    }),
    blurb: translate({
      id: 'home.scenarioTab.orders.blurb',
      message: 'Order flow: Kafka orders aggregated with SQL and upserted into MySQL.',
      description: 'Code scenario blurb: order stream into MySQL',
    }),
  },
  webhook: {
    label: translate({
      id: 'home.scenarioTab.webhook.label',
      message: 'Webhook durable',
      description: 'Code scenario label: durable webhook ingestion',
    }),
    blurb: translate({
      id: 'home.scenarioTab.webhook.blurb',
      message: 'Webhook ingestion with WAL durability, forwarded to Kafka.',
      description: 'Code scenario blurb: durable webhook ingestion',
    }),
  },
  fleet: {
    label: translate({
      id: 'home.scenarioTab.fleet.label',
      message: 'Fleet rollout',
      description: 'Code scenario label: Hub-managed node config',
    }),
    blurb: translate({
      id: 'home.scenarioTab.fleet.blurb',
      message: 'Node config for a Hub-managed edge fleet rollout.',
      description: 'Code scenario blurb: Hub-managed node config',
    }),
  },
};

export const TRUST_ITEMS: Array<{label: string; sub: string}> = [
  {
    label: 'Apache-2.0',
    sub: translate({id: 'home.trust.license', message: 'License', description: 'Trust strip: license'}),
  },
  {
    label: 'CNCF Landscape',
    sub: translate({id: 'home.trust.cncf', message: 'Listed', description: 'Trust strip: CNCF Landscape listing'}),
  },
  {
    label: 'Product Hunt',
    sub: translate({id: 'home.trust.productHunt', message: 'Featured', description: 'Trust strip: Product Hunt feature'}),
  },
  {
    label: 'Rust 1.97',
    sub: translate({id: 'home.trust.msrv', message: 'MSRV', description: 'Trust strip: minimum supported Rust version'}),
  },
  {
    label: 'Arrow 58.4',
    sub: translate({id: 'home.trust.arrow', message: 'Columnar format', description: 'Trust strip: Arrow role'}),
  },
  {
    label: 'DataFusion 54.1',
    sub: translate({id: 'home.trust.datafusion', message: 'SQL engine', description: 'Trust strip: DataFusion role'}),
  },
];

export const BENCHMARK_COMMAND = 'cargo run -p arkflow --release --example benchmark';

export const STATUS_RUNNING = translate({
  id: 'home.status.running',
  message: 'Running',
  description: 'Status: running',
});

export const STATUS_PAUSED = translate({
  id: 'home.status.paused',
  message: 'Paused',
  description: 'Status: paused',
});
