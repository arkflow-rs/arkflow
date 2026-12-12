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

// Inline hover-card vocabulary (SPEC §2.5). Keys are referenced from MDX
// as <HoverCard k="kafka">. Definitions are bilingual; the locale pick
// happens at render time in the (lazily loaded) card module. `link` is a
// deep link into the reference the card summarizes — real pages only.

export interface HoverCardEntry {
  /** Canonical term, shown mono-bold in the card head. */
  term: string;
  /** One-line definition. */
  def: string;
  /** Optional ≤4-line minimal snippet. */
  snippet?: string;
  /** Deep link to the reference page ("View reference"). */
  link?: string;
}

type BilingualEntry = {en: HoverCardEntry; zh: HoverCardEntry};

export const HOVER_CARDS: Record<string, BilingualEntry> = {
  'at-least-once': {
    en: {
      term: 'at-least-once',
      def: 'Delivery contract: after a crash, in-flight messages may be delivered more than once — outputs must tolerate duplicates.',
      link: '/docs/build/delivery-semantics',
    },
    zh: {
      term: 'at-least-once（至少一次）',
      def: '投递契约：崩溃恢复后，在途消息可能被投递多次——输出必须容忍重复。',
      link: '/zh-Hans/docs/build/delivery-semantics',
    },
  },
  kafka: {
    en: {
      term: 'kafka',
      def: 'Distributed log: ArkFlow consumes topics as replayable, at-least-once inputs with consumer-group offset coordination.',
      snippet: '- type: kafka\n  brokers: [h1:9092]\n  topics: [events]\n  consumer_group: flow',
      link: '/docs/components/input/kafka',
    },
    zh: {
      term: 'kafka',
      def: '分布式日志：ArkFlow 以消费组协调 offset，把 topic 当作可重放的 at-least-once 输入。',
      snippet: '- type: kafka\n  brokers: [h1:9092]\n  topics: [events]\n  consumer_group: flow',
      link: '/zh-Hans/docs/components/input/kafka',
    },
  },
  watermark: {
    en: {
      term: 'watermark',
      def: 'Event-time progress marker: once the watermark passes a window end, that window fires and later arrivals are late data.',
      snippet: 'window:\n  type: tumbling\n  interval: 10s\n  lateness: 5s',
      link: '/docs/concepts/event-time-and-watermarks',
    },
    zh: {
      term: 'watermark（水位线）',
      def: 'event time 进度标记：水位线越过窗口末端后窗口触发，之后到达的数据算迟到。',
      snippet: 'window:\n  type: tumbling\n  interval: 10s\n  lateness: 5s',
      link: '/zh-Hans/docs/concepts/event-time-and-watermarks',
    },
  },
  'exactly-once': {
    en: {
      term: 'exactly-once',
      def: 'Deterministic reprocessing: checkpointed state + idempotent (or transactional) sinks make replays produce the same result.',
      link: '/docs/build/exactly-once',
    },
    zh: {
      term: 'exactly-once（精确一次）',
      def: '确定性重放：checkpoint 状态 + 幂等/事务写出，重放后结果不变。',
      link: '/zh-Hans/docs/build/exactly-once',
    },
  },
  wal: {
    en: {
      term: 'WAL',
      def: 'Write-ahead log: acknowledged pipeline state is journaled before offsets advance, so crashes replay to the same point.',
      link: '/docs/build/wal',
    },
    zh: {
      term: 'WAL（写前日志）',
      def: '写前日志：先记录已确认的管道状态再推进 offset，崩溃后从同一位置恢复。',
      link: '/zh-Hans/docs/build/wal',
    },
  },
  dlq: {
    en: {
      term: 'DLQ',
      def: 'Dead-letter queue: poison payloads are diverted to a side channel while the main flow keeps running — inspectable and replayable.',
      snippet: 'on_error:\n  policy: dlq\n  output:\n    type: kafka',
      link: '/docs/build/dead-letter-queues',
    },
    zh: {
      term: 'DLQ（死信队列）',
      def: '死信队列：毒载荷转入旁路通道，主流程不停——坏数据可查、可重放。',
      snippet: 'on_error:\n  policy: dlq\n  output:\n    type: kafka',
      link: '/zh-Hans/docs/build/dead-letter-queues',
    },
  },
  backpressure: {
    en: {
      term: 'backpressure',
      def: 'Slow downstream → buffer grows → upstream is throttled. Bounded 1024-message edges keep the choice explicit: shed or block.',
      link: '/docs/build/backpressure',
    },
    zh: {
      term: 'backpressure（背压）',
      def: '下游慢 → 缓冲涨 → 上游被限速。有界 1024 条的边让取舍显式：丢旧还是阻塞。',
      link: '/zh-Hans/docs/build/backpressure',
    },
  },
  checkpoint: {
    en: {
      term: 'checkpoint',
      def: 'Periodic snapshot of windowed/aggregated state; a fired window commits its state before the input is acknowledged.',
      link: '/docs/build/exactly-once',
    },
    zh: {
      term: 'checkpoint（检查点）',
      def: '对窗口/聚合状态的周期快照；窗口提交状态之后才确认输入。',
      link: '/zh-Hans/docs/build/exactly-once',
    },
  },
  'arrow-recordbatch': {
    en: {
      term: 'RecordBatch',
      def: 'Arrow columnar batch: ArkFlow moves data between components as RecordBatch columns, not rows.',
      link: '/docs/build/architecture',
    },
    zh: {
      term: 'RecordBatch',
      def: 'Arrow 列式批：组件之间以 RecordBatch 列而非行的方式传输数据。',
      link: '/zh-Hans/docs/build/architecture',
    },
  },
};

export function hoverCardEntry(
  key: string,
  locale: string,
): HoverCardEntry | undefined {
  const entry = HOVER_CARDS[key];
  if (!entry) {
    return undefined;
  }
  return locale === 'zh-Hans' ? entry.zh : entry.en;
}
