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
  /** Estimated reading/doing time in minutes. */
  minutes: number;
  /** Whether the track ships runnable configs (honesty badge). */
  runnable: boolean;
  /** Member pages in reading order. */
  pages: TrackPage[];
}

export const TRACKS: Track[] = [
  {
    id: 'quickstart',
    title: {en: '5-minute first pipeline', zh: '5 分钟跑通第一条管道'},
    description: {
      en: 'Install the binary, run a generate→SQL→stdout stream, see real output.',
      zh: '安装二进制、写一条 generate→SQL→stdout 流、看到真实输出。',
    },
    minutes: 5,
    runnable: true,
    pages: [
      {path: '/docs/get-started/install', title: 'Install'},
      {path: '/docs/get-started/quickstart', title: 'Quickstart'},
      {path: '/docs/get-started/durable-pipeline', title: 'Durable pipeline'},
    ],
  },
  {
    id: 'kafka-to-iceberg',
    title: {en: 'Kafka to Iceberg lakehouse', zh: '从 Kafka 到 Iceberg 湖仓'},
    description: {
      en: 'Exactly-once appends into an existing Iceberg table, with checkpoints and offset watermarks.',
      zh: 'Exactly-once 追加写入已有 Iceberg 表,含 checkpoint 与位点水位。',
    },
    minutes: 15,
    runnable: true,
    pages: [
      {path: '/docs/components/inputs/kafka', title: 'Kafka input'},
      {path: '/docs/components/outputs/iceberg', title: 'Iceberg output'},
      {path: '/docs/build/exactly-once', title: 'Exactly-once'},
      {path: '/docs/build/recipes/kafka-to-sql', title: 'Kafka→SQL recipe'},
    ],
  },
  {
    id: 'iot-windowing',
    title: {en: 'IoT windowed aggregation', zh: 'IoT 窗口聚合'},
    description: {
      en: 'Aggregate sensor readings with streaming SQL over tumbling windows; event time and lateness, first taste.',
      zh: '传感器读数按滚动窗口用流式 SQL 聚合,事件时间与迟到策略入门。',
    },
    minutes: 10,
    runnable: true,
    pages: [
      {path: '/docs/concepts/event-time-and-watermarks', title: 'Event time & watermarks'},
      {path: '/docs/components/buffers/tumbling_window', title: 'Tumbling window'},
      {path: '/docs/build/recipes/windowed-aggregation', title: 'Windowed aggregation'},
    ],
  },
  {
    id: 'cdc-warehouse',
    title: {en: 'CDC into the warehouse', zh: 'CDC 入仓'},
    description: {
      en: 'Capture MySQL changes and deliver them to the lakehouse and alerts, with WAL and DLQ.',
      zh: '捕获 MySQL 变更,经 WAL 与 DLQ 投递到湖仓与告警。',
    },
    minutes: 20,
    runnable: true,
    pages: [
      {path: '/docs/build/recipes/cdc-debezium', title: 'CDC Debezium'},
      {path: '/docs/build/wal', title: 'WAL'},
      {path: '/docs/build/dead-letter-queues', title: 'DLQ'},
      {path: '/docs/build/recipes/case-cdc-warehouse', title: 'CDC warehouse case'},
    ],
  },
  {
    id: 'ai-rag',
    title: {en: 'AI RAG ingestion', zh: 'AI RAG 摄取'},
    description: {
      en: 'Embed documents in-flight and upsert into a vector store, end to end with an OpenAI-compatible API.',
      zh: '文档流式嵌入并向量库 upsert,OpenAI 兼容 API 端到端。',
    },
    minutes: 15,
    runnable: true,
    pages: [
      {path: '/docs/build/recipes/vector-rag-pipeline', title: 'Vector RAG pipeline'},
      {path: '/docs/components/outputs/pgvector', title: 'PgVector output'},
      {path: '/docs/build/recipes/semantic-search', title: 'Semantic search'},
    ],
  },
  {
    id: 'unattended-ops',
    title: {en: 'Unattended operations', zh: '无人值守运维'},
    description: {
      en: 'Production readiness checklist, guarded recovery runbook, control-plane job upgrades and alerting.',
      zh: '生产就绪清单、守护与恢复 runbook、控制面作业升级与告警。',
    },
    minutes: 25,
    runnable: false,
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
