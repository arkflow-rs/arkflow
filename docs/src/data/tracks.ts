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

// Learning Tracks (SPEC §3.1): six task-scenario tracks that replace the
// docs-home card grid. A track lists real documentation pages in reading
// order; member pages embed <TrackMark track id/> so read progress is a
// real per-page visit record in localStorage (`arkflow.track.<id>`),
// never a guess.

export interface TrackPage {
  /** Route path (locale-prefixed routes are resolved at runtime). */
  path: string;
  /** Page title shown in the meta line / CTA. */
  title: string;
}

export interface Track {
  id: string;
  /** Task-scenario name, 15px/700 on the card. */
  title: {en: string; zh: string};
  /** One-line description. */
  description: {en: string; zh: string};
  /** Member pages in reading order. */
  pages: TrackPage[];
}

export const TRACKS: Track[] = [
  {
    id: 'quickstart',
    title: {en: 'Build your first stream', zh: '搭建第一条数据流'},
    description: {
      en: 'Fix a bad JSON reading, install ArkFlow and test crash recovery.',
      zh: '修复 JSON 读数，再安装 ArkFlow、验证崩溃恢复。',
    },
    pages: [
      {path: '/docs/get-started/quickstart', title: 'Quickstart'},
      {path: '/docs/get-started/install', title: 'Install'},
      {path: '/docs/get-started/durable-pipeline', title: 'Durable pipeline'},
    ],
  },
  {
    id: 'kafka-to-iceberg',
    title: {en: 'Write Kafka events to Iceberg', zh: '把 Kafka 事件写入 Iceberg'},
    description: {
      en: 'Configure a consumer and table, then check delivery guarantees.',
      zh: '配置消费者与目标表，确认投递语义。',
    },
    pages: [
      {path: '/docs/components/inputs/kafka', title: 'Kafka input'},
      {path: '/docs/components/outputs/iceberg', title: 'Iceberg output'},
      {path: '/docs/build/exactly-once', title: 'Exactly-once'},
      {path: '/docs/build/recipes/kafka-to-sql', title: 'Kafka→SQL recipe'},
    ],
  },
  {
    id: 'iot-windowing',
    title: {en: 'Aggregate sensor readings', zh: '按窗口聚合传感器数据'},
    description: {
      en: 'Choose an event-time window and handle late arrivals.',
      zh: '选择事件时间窗口，处理迟到数据。',
    },
    pages: [
      {path: '/docs/concepts/event-time-and-watermarks', title: 'Event time & watermarks'},
      {path: '/docs/components/buffers/tumbling_window', title: 'Tumbling window'},
      {path: '/docs/build/recipes/windowed-aggregation', title: 'Windowed aggregation'},
    ],
  },
  {
    id: 'cdc-warehouse',
    title: {en: 'Capture database changes', zh: '捕获数据库变更'},
    description: {
      en: 'Read MySQL changes with Debezium and route failed records.',
      zh: '用 Debezium 读取 MySQL 变更，分流失败记录。',
    },
    pages: [
      {path: '/docs/build/recipes/cdc-debezium', title: 'CDC Debezium'},
      {path: '/docs/build/wal', title: 'WAL'},
      {path: '/docs/build/dead-letter-queues', title: 'DLQ'},
      {path: '/docs/build/recipes/case-cdc-warehouse', title: 'CDC warehouse case'},
    ],
  },
  {
    id: 'ai-rag',
    title: {en: 'Build a vector search pipeline', zh: '搭建向量搜索管道'},
    description: {
      en: 'Embed documents, store vectors in pgvector and query them.',
      zh: '生成文档向量，写入 pgvector，再做语义搜索。',
    },
    pages: [
      {path: '/docs/build/recipes/vector-rag-pipeline', title: 'Vector RAG pipeline'},
      {path: '/docs/components/outputs/pgvector', title: 'PgVector output'},
      {path: '/docs/build/recipes/semantic-search', title: 'Semantic search'},
    ],
  },
  {
    id: 'unattended-ops',
    title: {en: 'Prepare for production', zh: '准备上线'},
    description: {
      en: 'Review failure recovery, job upgrades and alerting.',
      zh: '检查故障恢复、作业升级和告警配置。',
    },
    pages: [
      {path: '/docs/operate/production-readiness', title: 'Production readiness'},
      {path: '/docs/operate/recovery', title: 'Recovery runbook'},
      {path: '/docs/operate/rollout', title: 'Rollout'},
      {path: '/docs/operate/control-plane/job-upgrades', title: 'Job upgrades'},
      {path: '/docs/operate/control-plane/webhook-alerting', title: 'Webhook alerting'},
      {path: '/docs/operate/control-plane/operations', title: 'Control-plane operations'},
    ],
  },
];

export function trackProgressKey(id: string): string {
  return `arkflow.track.${id}`;
}
