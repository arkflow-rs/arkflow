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

import {ARKFLOW_VERSION} from './homeData.generated';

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

// Stream rows of the illustrative console window. IDs and flows are real
// component identifiers and stay untranslated.
export const HERO_STREAMS = [
  {name: 'orders-ingest', flow: 'kafka → sql → iceberg', running: true},
  {name: 'rag-sync', flow: 'kafka → embedding → qdrant', running: true},
  {name: 'dlq-replay', flow: 'kafka → vrl → stdout', running: false},
];

export const CONSOLE_SIDEBAR = [
  'Overview',
  'Streams',
  'Jobs',
  'Connectors',
  'DLQ',
  'Settings',
];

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

// The image's CMD is `arkflow --config /app/etc/config.yaml`, and the image
// ships no config, so the install command must mount one (same form as the
// README's Docker section). A mount-less command exits immediately.
export const DOCKER_INSTALL_COMMAND = `docker run -d --name arkflow -p 8080:8080 -v "$PWD/config.yaml:/app/etc/config.yaml:ro" ghcr.io/arkflow-rs/arkflow:${ARKFLOW_VERSION}`;

export const CLI_EXAMPLE = [
  'arkflow --config config.yaml --validate',
  'arkflow --config config.yaml',
  'arkflow components list',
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
