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

// Deterministic scene scripts for <ConceptScope> (SPEC §4.3): the four
// concept "data-flow microscopes". Everything is a fixed script — no
// randomness, constant speeds, one pass ≤ 3 s, ending on the causal
// caption. Each scene is engine-metaphor-true: nodes and outcomes mirror
// what the documented mechanism (watermark / DLQ / backpressure /
// exactly-once) actually does; nothing here pretends to be a live run.

export type ScopeTone = 'ok' | 'alarm' | 'accent' | 'faint';

export interface ScopeNode {
  id: string;
  /** 11px mono uppercase stage tag (SOURCE / WINDOW / SINK / ...). */
  tag: string;
  /** Component name, mono bold. */
  name: string;
  /** One-line detail under the name. */
  desc?: string;
  /** 0 = main chain row; 1 = side branch (rendered offset right). */
  lane: 0 | 1;
  accent?: boolean;
  /** Buffer fill gauge (0..1) rendered on the card. */
  gauge?: boolean;
}

export type ScopeOp =
  | {op: 'spawn'; dot: string; row: number; lane?: 0 | 1; tone: ScopeTone; dx?: number; label?: string; labelKey?: string}
  | {op: 'move'; dot: string; row: number; lane?: 0 | 1; dx?: number; tone?: ScopeTone; label?: string; labelKey?: string}
  | {op: 'drop'; dot: string}
  | {op: 'glow'; node: string; on: boolean; tone?: ScopeTone}
  | {op: 'flash'; node: string; tone: ScopeTone}
  | {op: 'gauge'; level: number}
  | {op: 'counter'; id: string; key: string; n?: number; text?: string}
  | {op: 'dim'; node: string; on: boolean};

export interface ScopeStep {
  /** ms from scene start (or from injection trigger). */
  at: number;
  /** translate id of the caption shown from this step on. */
  captionKey: string;
  ops: ScopeOp[];
}

export interface ScopeScene {
  nodes: ScopeNode[];
  steps: ScopeStep[];
  /** translate id of the causal injection button. */
  injectLabelKey: string;
  /** Steps appended when the injection button is pressed. */
  injectSteps: ScopeStep[];
}

// --- watermark -------------------------------------------------------------
// On-time readings window normally; after the watermark advances, a late
// event is dropped. Readings: tumbling_window + watermark config.

const watermark: ScopeScene = {
  nodes: [
    {id: 'src', tag: 'SOURCE', name: 'kafka', desc: 'readings · event time', lane: 0},
    {id: 'win', tag: 'WINDOW', name: 'tumbling_window', desc: '10 s · watermark 2 s', lane: 0, accent: true},
    {id: 'sink', tag: 'SINK', name: 'window output', desc: 'on-time rows only', lane: 0},
  ],
  steps: [
    {
      at: 0,
      captionKey: 'af.scope.watermark.cap1',
      ops: [
        {op: 'spawn', dot: 'e1', row: 0, tone: 'ok', label: 't=10:01'},
        {op: 'spawn', dot: 'w1', row: 0, tone: 'accent', label: 'W'},
        {op: 'counter', id: 'win-count', key: 'af.scope.counter.accepted', n: 0},
      ],
    },
    {
      at: 500,
      captionKey: 'af.scope.watermark.cap2',
      ops: [
        {op: 'move', dot: 'e1', row: 1, label: 't=10:03'},
        {op: 'move', dot: 'w1', row: 1},
        {op: 'glow', node: 'win', on: true},
        {op: 'counter', id: 'win-count', key: 'af.scope.counter.accepted', n: 1},
      ],
    },
    {
      at: 1100,
      captionKey: 'af.scope.watermark.cap3',
      ops: [
        {op: 'move', dot: 'e1', row: 2, label: ''},
        {op: 'move', dot: 'w1', row: 2},
        {op: 'glow', node: 'sink', on: true, tone: 'ok'},
      ],
    },
    {
      at: 1800,
      captionKey: 'af.scope.watermark.cap4',
      ops: [
        {op: 'spawn', dot: 'e2', row: 0, tone: 'alarm', label: 't=10:00'},
        {op: 'glow', node: 'win', on: false},
      ],
    },
    {
      at: 2400,
      captionKey: 'af.scope.watermark.cap5',
      ops: [
        {op: 'move', dot: 'e2', row: 1, tone: 'alarm'},
        {op: 'flash', node: 'win', tone: 'alarm'},
        {op: 'drop', dot: 'w1'},
        {op: 'counter', id: 'late-drop', key: 'af.scope.counter.dropped', n: 1},
      ],
    },
    {
      at: 3000,
      captionKey: 'af.scope.watermark.cap6',
      ops: [{op: 'drop', dot: 'e2'}],
    },
  ],
  injectLabelKey: 'af.scope.watermark.inject',
  injectSteps: [
    {
      at: 0,
      captionKey: 'af.scope.watermark.capInject',
      ops: [{op: 'spawn', dot: 'e3', row: 0, tone: 'alarm', label: 't=09:58'}],
    },
    {
      at: 600,
      captionKey: 'af.scope.watermark.capInject',
      ops: [
        {op: 'move', dot: 'e3', row: 1, tone: 'alarm'},
        {op: 'flash', node: 'win', tone: 'alarm'},
        {op: 'counter', id: 'late-drop', key: 'af.scope.counter.dropped', n: 2},
      ],
    },
    {
      at: 1200,
      captionKey: 'af.scope.watermark.capInject',
      ops: [{op: 'drop', dot: 'e3'}],
    },
  ],
};

// --- dead-letter queue -----------------------------------------------------
// A poison payload diverts to the error lane; the main flow continues.

const dlq: ScopeScene = {
  nodes: [
    {id: 'src', tag: 'SOURCE', name: 'input', desc: 'raw rows', lane: 0},
    {id: 'proc', tag: 'PROCESSOR', name: 'json_to_arrow', desc: 'parse · typed columns', lane: 0, accent: true},
    {id: 'sink', tag: 'SINK', name: 'output', desc: 'main flow keeps running', lane: 0},
    {id: 'dlq', tag: 'DLQ', name: 'error_output', desc: 'bad rows · queryable · replayable', lane: 1, accent: true},
  ],
  steps: [
    {
      at: 0,
      captionKey: 'af.scope.dlq.cap1',
      ops: [{op: 'spawn', dot: 'r1', row: 0, tone: 'ok', labelKey: 'af.scope.label.row'}],
    },
    {
      at: 550,
      captionKey: 'af.scope.dlq.cap2',
      ops: [
        {op: 'move', dot: 'r1', row: 1},
        {op: 'glow', node: 'proc', on: true},
        {op: 'spawn', dot: 'bad', row: 0, tone: 'alarm', labelKey: 'af.scope.label.poison'},
      ],
    },
    {
      at: 1150,
      captionKey: 'af.scope.dlq.cap3',
      ops: [
        {op: 'move', dot: 'r1', row: 2},
        {op: 'glow', node: 'sink', on: true, tone: 'ok'},
        {op: 'move', dot: 'bad', row: 1, tone: 'alarm'},
      ],
    },
    {
      at: 1800,
      captionKey: 'af.scope.dlq.cap4',
      ops: [
        {op: 'flash', node: 'proc', tone: 'alarm'},
        {op: 'move', dot: 'bad', row: 3, lane: 1},
        {op: 'glow', node: 'dlq', on: true, tone: 'alarm'},
        {op: 'counter', id: 'dlq-count', key: 'af.scope.counter.deadLetters', n: 1},
      ],
    },
    {
      at: 2600,
      captionKey: 'af.scope.dlq.cap5',
      ops: [{op: 'glow', node: 'dlq', on: false}],
    },
  ],
  injectLabelKey: 'af.scope.dlq.inject',
  injectSteps: [
    {
      at: 0,
      captionKey: 'af.scope.dlq.capInject',
      ops: [{op: 'spawn', dot: 'bad2', row: 0, tone: 'alarm', labelKey: 'af.scope.label.poison'}],
    },
    {
      at: 600,
      captionKey: 'af.scope.dlq.capInject',
      ops: [
        {op: 'move', dot: 'bad2', row: 1, tone: 'alarm'},
        {op: 'flash', node: 'proc', tone: 'alarm'},
      ],
    },
    {
      at: 1300,
      captionKey: 'af.scope.dlq.capInject',
      ops: [
        {op: 'move', dot: 'bad2', row: 3, lane: 1, tone: 'alarm'},
        {op: 'glow', node: 'dlq', on: true, tone: 'alarm'},
        {op: 'counter', id: 'dlq-count', key: 'af.scope.counter.deadLetters', n: 2},
      ],
    },
    {
      at: 2100,
      captionKey: 'af.scope.dlq.capInject',
      ops: [{op: 'glow', node: 'dlq', on: false}],
    },
  ],
};

// --- backpressure ----------------------------------------------------------
// The sink slows, the buffer fills, the source is held back.

const backpressure: ScopeScene = {
  nodes: [
    {id: 'src', tag: 'SOURCE', name: 'generate', desc: 'fast producer', lane: 0},
    {id: 'buf', tag: 'BUFFER', name: 'memory', desc: 'bounded channel', lane: 0, accent: true, gauge: true},
    {id: 'sink', tag: 'SINK', name: 'iceberg', desc: 'slow writer', lane: 0},
  ],
  steps: [
    {
      at: 0,
      captionKey: 'af.scope.backpressure.cap1',
      ops: [
        {op: 'spawn', dot: 'a', row: 0, tone: 'ok'},
        {op: 'spawn', dot: 'b', row: 0, tone: 'ok', dx: 12},
        {op: 'gauge', level: 0.05},
      ],
    },
    {
      at: 450,
      captionKey: 'af.scope.backpressure.cap2',
      ops: [
        {op: 'move', dot: 'a', row: 1},
        {op: 'move', dot: 'b', row: 1, dx: 12},
        {op: 'spawn', dot: 'c', row: 0, tone: 'ok'},
        {op: 'gauge', level: 0.25},
      ],
    },
    {
      at: 950,
      captionKey: 'af.scope.backpressure.cap3',
      ops: [
        {op: 'dim', node: 'sink', on: true},
        {op: 'move', dot: 'a', row: 2},
        {op: 'move', dot: 'b', row: 1, dx: -6},
        {op: 'move', dot: 'c', row: 1, dx: 6},
        {op: 'gauge', level: 0.6},
      ],
    },
    {
      at: 1550,
      captionKey: 'af.scope.backpressure.cap4',
      ops: [
        {op: 'dim', node: 'src', on: true},
        {op: 'gauge', level: 1},
        {op: 'counter', id: 'bp-state', key: 'af.scope.counter.held'},
      ],
    },
    {
      at: 2100,
      captionKey: 'af.scope.backpressure.cap5',
      ops: [
        {op: 'move', dot: 'a', row: 2},
        {op: 'gauge', level: 0.75},
      ],
    },
    {
      at: 2700,
      captionKey: 'af.scope.backpressure.cap6',
      ops: [
        {op: 'move', dot: 'b', row: 2, dx: 0},
        {op: 'move', dot: 'c', row: 2, dx: 0},
        {op: 'gauge', level: 0.3},
        {op: 'dim', node: 'src', on: false},
        {op: 'dim', node: 'sink', on: false},
      ],
    },
  ],
  injectLabelKey: 'af.scope.backpressure.inject',
  injectSteps: [
    {
      at: 0,
      captionKey: 'af.scope.backpressure.capInject',
      ops: [
        {op: 'dim', node: 'sink', on: true},
        {op: 'gauge', level: 0.85},
        {op: 'flash', node: 'buf', tone: 'accent'},
      ],
    },
    {
      at: 600,
      captionKey: 'af.scope.backpressure.capInject',
      ops: [
        {op: 'dim', node: 'src', on: true},
        {op: 'gauge', level: 1},
        {op: 'counter', id: 'bp-state', key: 'af.scope.counter.held'},
      ],
    },
    {
      at: 1400,
      captionKey: 'af.scope.backpressure.capInject',
      ops: [
        {op: 'dim', node: 'src', on: false},
        {op: 'dim', node: 'sink', on: false},
        {op: 'gauge', level: 0.4},
        {op: 'counter', id: 'bp-state', key: 'af.scope.counter.drained'},
      ],
    },
  ],
};

// --- exactly-once ----------------------------------------------------------
// A duplicate event is absorbed by the checkpoint's seen-set; the sink
// writes once.

const exactlyOnce: ScopeScene = {
  nodes: [
    {id: 'src', tag: 'SOURCE', name: 'kafka', desc: 'events · may repeat', lane: 0},
    {id: 'ck', tag: 'CHECKPOINT', name: 'dedup', desc: 'seen-set · stateful', lane: 0, accent: true},
    {id: 'sink', tag: 'SINK', name: 'iceberg', desc: 'idempotent write', lane: 0},
  ],
  steps: [
    {
      at: 0,
      captionKey: 'af.scope.exactlyonce.cap1',
      ops: [
        {op: 'spawn', dot: 'x1', row: 0, tone: 'ok', label: 'order#7'},
        {op: 'counter', id: 'written', key: 'af.scope.counter.written', n: 0},
      ],
    },
    {
      at: 550,
      captionKey: 'af.scope.exactlyonce.cap2',
      ops: [
        {op: 'move', dot: 'x1', row: 1},
        {op: 'glow', node: 'ck', on: true},
        {op: 'counter', id: 'seen', key: 'af.scope.counter.seen'},
      ],
    },
    {
      at: 1150,
      captionKey: 'af.scope.exactlyonce.cap3',
      ops: [
        {op: 'move', dot: 'x1', row: 2},
        {op: 'counter', id: 'written', key: 'af.scope.counter.written', n: 1},
        {op: 'spawn', dot: 'x2', row: 0, tone: 'accent', labelKey: 'af.scope.label.dup'},
      ],
    },
    {
      at: 1750,
      captionKey: 'af.scope.exactlyonce.cap4',
      ops: [
        {op: 'move', dot: 'x2', row: 1, tone: 'accent'},
        {op: 'flash', node: 'ck', tone: 'alarm'},
        {op: 'counter', id: 'dup-drop', key: 'af.scope.counter.deduped', n: 1},
      ],
    },
    {
      at: 2400,
      captionKey: 'af.scope.exactlyonce.cap5',
      ops: [
        {op: 'drop', dot: 'x2'},
        {op: 'glow', node: 'sink', on: true, tone: 'ok'},
      ],
    },
  ],
  injectLabelKey: 'af.scope.exactlyonce.inject',
  injectSteps: [
    {
      at: 0,
      captionKey: 'af.scope.exactlyonce.capInject',
      ops: [{op: 'spawn', dot: 'x3', row: 0, tone: 'accent', labelKey: 'af.scope.label.dup'}],
    },
    {
      at: 600,
      captionKey: 'af.scope.exactlyonce.capInject',
      ops: [
        {op: 'move', dot: 'x3', row: 1, tone: 'accent'},
        {op: 'flash', node: 'ck', tone: 'alarm'},
        {op: 'counter', id: 'dup-drop', key: 'af.scope.counter.deduped', n: 2},
      ],
    },
    {
      at: 1300,
      captionKey: 'af.scope.exactlyonce.capInject',
      ops: [{op: 'drop', dot: 'x3'}],
    },
  ],
};

export const CONCEPT_SCENES: Record<string, ScopeScene> = {
  watermark,
  dlq,
  backpressure,
  'exactly-once': exactlyOnce,
};

export type ConceptId = keyof typeof CONCEPT_SCENES;

// --- English fallback copy --------------------------------------------------
// zh-Hans equivalents live in i18n/zh-Hans/code.json under the same ids
// (the CI parity gate fails on a missing key). En is inline by the
// translate() convention.

export const CAPTION_EN: Record<string, string> = {
  'af.scope.watermark.cap1': 'On-time readings flow toward the window — event time decides their home.',
  'af.scope.watermark.cap2': 'The window aggregates and emits; the watermark advances behind it.',
  'af.scope.watermark.cap3': 'On-time rows reach the sink as window output.',
  'af.scope.watermark.cap4': 'The watermark has advanced — the window now only accepts t ≥ 10:01.',
  'af.scope.watermark.cap5': 'A late event (t=10:00) arrives after the watermark: dropped.',
  'af.scope.watermark.cap6': 'The watermark has advanced, so the late event is dropped: event time decides what a window accepts.',
  'af.scope.watermark.capInject': 'Injected late event arrives after the watermark — dropped, exactly as the mechanism defines.',
  'af.scope.watermark.inject': 'Trigger late event',
  'af.scope.dlq.cap1': 'A normal row enters the processor.',
  'af.scope.dlq.cap2': 'Main flow parses rows; a poison payload enters behind it.',
  'af.scope.dlq.cap3': 'The good row keeps flowing to the sink.',
  'af.scope.dlq.cap4': 'The poison payload diverts to the error lane — the main flow never stops.',
  'af.scope.dlq.cap5': 'Dead letters stay queryable and replayable.',
  'af.scope.dlq.capInject': 'Injected poison payload: diverted to the DLQ, main flow untouched.',
  'af.scope.dlq.inject': 'Inject dirty data',
  'af.scope.backpressure.cap1': 'A fast producer pushes events toward a bounded buffer.',
  'af.scope.backpressure.cap2': 'The buffer fills as events arrive.',
  'af.scope.backpressure.cap3': 'The downstream sink slows — the buffer starts to back up.',
  'af.scope.backpressure.cap4': 'The buffer is full: backpressure holds the upstream in-flight work.',
  'af.scope.backpressure.cap5': 'The sink drains one batch; the buffer level drops.',
  'af.scope.backpressure.cap6': 'Downstream slow → buffer grows → upstream held: drop-old vs block is a config choice.',
  'af.scope.backpressure.capInject': 'Injected slowdown: the buffer rises and the upstream is held until it drains.',
  'af.scope.backpressure.inject': 'Apply backpressure',
  'af.scope.exactlyonce.cap1': 'Event order#7 enters the checkpoint stage.',
  'af.scope.exactlyonce.cap2': 'The checkpoint records order#7 in its seen-set.',
  'af.scope.exactlyonce.cap3': 'order#7 passes once and is written. A duplicate enters.',
  'af.scope.exactlyonce.cap4': 'The duplicate hits the seen-set: absorbed at the checkpoint.',
  'af.scope.exactlyonce.cap5': 'Only one write happens — the result stays deterministic.',
  'af.scope.exactlyonce.capInject': 'Injected duplicate: absorbed again, the sink still counts one.',
  'af.scope.exactlyonce.inject': 'Inject duplicate event',
  'af.scope.label.poison': 'poison',
  'af.scope.label.row': 'row',
  'af.scope.label.dup': 'order#7 (dup)',
};

// Counter chips: ICU `{n}` interpolation; en fallback here, zh in code.json.
export const COUNTER_EN: Record<string, string> = {
  'af.scope.counter.accepted': 'accepted: {n}',
  'af.scope.counter.dropped': 'dropped: {n}',
  'af.scope.counter.deadLetters': 'dead letters: {n}',
  'af.scope.counter.held': 'in-flight held',
  'af.scope.counter.drained': 'drained',
  'af.scope.counter.written': 'written: {n}',
  'af.scope.counter.seen': 'seen-set: order#7',
  'af.scope.counter.deduped': 'duplicates absorbed: {n}',
};
