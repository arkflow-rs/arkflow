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

import {useCallback, useEffect, useRef, useState} from 'react';
import type {ReactNode} from 'react';
import {translate} from '@docusaurus/Translate';
import {useLocation} from '@docusaurus/router';
import clsx from 'clsx';
import {CAPTION_EN, CONCEPT_SCENES, COUNTER_EN} from './conceptScenes';
import type {ConceptId, ScopeOp, ScopeScene, ScopeStep, ScopeTone} from './conceptScenes';

// <ConceptScope concept="watermark|dlq|backpressure|exactly-once"> (SPEC
// §4.3): an operable data-flow microscope. One canvas, 2-4 TopologyCards,
// deterministic event dots along the edges, play / pause / step / reset +
// a single causal injection button per concept. One automatic pass (≤ 3 s)
// stops on the end state with the causal caption; prefers-reduced-motion
// skips auto-play entirely (click to step). The `deterministic animation`
// corner badge marks the scene as a scripted demo, never a live run.

const ROW = 92; // px per node row (card 64 + edge 28) — keep in sync with CSS
const CARD = 64; // node card height

export interface ConceptScopeProps {
  concept: ConceptId;
}

interface DotState {
  id: string;
  row: number;
  lane: 0 | 1;
  tone: ScopeTone;
  dx: number;
  label?: string;
  /** translate id for locale-dependent labels (poison / dup / …). */
  labelKey?: string;
}

interface ScopeState {
  dots: DotState[];
  glows: Record<string, {tone: ScopeTone} | undefined>;
  flashes: Record<string, {tone: ScopeTone; seq: number} | undefined>;
  dims: Record<string, boolean | undefined>;
  gauge: number;
  counters: {id: string; key: string; n?: number; text?: string}[];
  captionKey: string;
}

function applyOps(state: ScopeState, ops: ScopeOp[], flashSeq: number): ScopeState {
  const next: ScopeState = {
    dots: [...state.dots],
    glows: {...state.glows},
    flashes: {...state.flashes},
    dims: {...state.dims},
    gauge: state.gauge,
    counters: [...state.counters],
    captionKey: state.captionKey,
  };
  for (const op of ops) {
    switch (op.op) {
      case 'spawn': {
        next.dots = next.dots.filter((d) => d.id !== op.dot);
        next.dots.push({
          id: op.dot,
          row: op.row,
          lane: op.lane ?? 0,
          tone: op.tone,
          dx: op.dx ?? 0,
          label: op.label,
          labelKey: op.labelKey,
        });
        break;
      }
      case 'move': {
        next.dots = next.dots.map((d) =>
          d.id === op.dot
            ? {
                ...d,
                row: op.row,
                lane: op.lane ?? d.lane,
                tone: op.tone ?? d.tone,
                dx: op.dx ?? d.dx,
                label: op.label ?? d.label,
                labelKey: op.labelKey ?? d.labelKey,
              }
            : d,
        );
        break;
      }
      case 'drop': {
        next.dots = next.dots.filter((d) => d.id !== op.dot);
        break;
      }
      case 'glow': {
        next.glows[op.node] = op.on ? {tone: op.tone ?? 'accent'} : undefined;
        break;
      }
      case 'flash': {
        next.flashes[op.node] = {tone: op.tone, seq: flashSeq};
        break;
      }
      case 'dim': {
        next.dims[op.node] = op.on;
        break;
      }
      case 'gauge': {
        next.gauge = op.level;
        break;
      }
      case 'counter': {
        next.counters = [
          ...next.counters.filter((c) => c.id !== op.id),
          {id: op.id, key: op.key, n: op.n, text: op.text},
        ];
        break;
      }
    }
  }
  return next;
}

function initialState(scene: ScopeScene): ScopeState {
  return applyOps(
    {
      dots: [],
      glows: {},
      flashes: {},
      dims: {},
      gauge: 0,
      counters: [],
      captionKey: scene.steps[0]?.captionKey ?? '',
    },
    scene.steps[0]?.ops ?? [],
    0,
  );
}

function endState(scene: ScopeScene): ScopeState {
  let next = initialState(scene);
  scene.steps.forEach((step) => {
    next = applyOps({...next, captionKey: step.captionKey}, step.ops, 0);
  });
  return next;
}

export default function ConceptScope({concept}: ConceptScopeProps): ReactNode {
  const scene: ScopeScene = CONCEPT_SCENES[concept];
  const {search} = useLocation();

  const canvasRef = useRef<HTMLDivElement>(null);
  const [state, setState] = useState<ScopeState>(() => initialState(scene));
  const [playing, setPlaying] = useState(false);
  const [schedule, setSchedule] = useState<ScopeStep[]>(scene.steps);
  const [flashSeq, setFlashSeq] = useState(0);
  const flashSeqRef = useRef(0);
  const cursorRef = useRef(1); // step 0 is applied by initialState
  const clockRef = useRef<number | null>(null);
  const scheduleRef = useRef<ScopeStep[]>(scene.steps);

  const stopClock = useCallback(() => {
    if (clockRef.current != null) {
      window.clearInterval(clockRef.current);
      clockRef.current = null;
    }
    setPlaying(false);
  }, []);

  const applyStep = useCallback((index: number, steps: ScopeStep[]) => {
    const step = steps[index];
    if (!step) {
      return;
    }
    if (step.ops.some((op) => op.op === 'flash')) {
      flashSeqRef.current += 1;
      setFlashSeq(flashSeqRef.current);
    }
    setState((prev) => applyOps({...prev, captionKey: step.captionKey}, step.ops, flashSeqRef.current));
  }, []);

  const playFrom = useCallback(
    (steps: ScopeStep[], startIndex: number, startElapsed: number) => {
      stopClock();
      scheduleRef.current = steps;
      cursorRef.current = startIndex;
      setPlaying(true);
      const t0 = performance.now() - startElapsed;
      clockRef.current = window.setInterval(() => {
        const elapsed = performance.now() - t0;
        while (cursorRef.current < steps.length && steps[cursorRef.current].at <= elapsed) {
          applyStep(cursorRef.current, steps);
          cursorRef.current += 1;
        }
        if (cursorRef.current >= steps.length) {
          stopClock();
        }
      }, 60);
    },
    [applyStep, stopClock],
  );

  // One automatic pass when the canvas becomes visible (threshold 0.5,
  // once). prefers-reduced-motion never auto-plays: the end state renders
  // instantly and only explicit controls advance the scene. Decided here,
  // client-only, so SSR output never mismatches.
  useEffect(() => {
    const host = canvasRef.current;
    if (!host) {
      return undefined;
    }
    const reduced = window.matchMedia('(prefers-reduced-motion: reduce)').matches;
    const start = () => {
      if (reduced) {
        setState(endState(scene));
        return;
      }
      playFrom(scene.steps, 1, 0);
    };
    if (new URLSearchParams(search).get('scope-play') === '1') {
      start();
      return undefined;
    }
    const observer = new IntersectionObserver(
      (entries) => {
        if (entries.some((entry) => entry.isIntersecting)) {
          observer.disconnect();
          start();
        }
      },
      {threshold: 0.5},
    );
    observer.observe(host);
    return () => observer.disconnect();
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  useEffect(
    () => () => {
      if (clockRef.current != null) {
        window.clearInterval(clockRef.current);
      }
    },
    [],
  );

  const onToggle = () => {
    if (playing) {
      stopClock();
      return;
    }
    const cursor = Math.min(cursorRef.current, schedule.length);
    playFrom(schedule, cursor, schedule[cursor]?.at ?? 0);
  };

  const onStep = () => {
    stopClock();
    const cursor = cursorRef.current;
    if (cursor < schedule.length) {
      applyStep(cursor, schedule);
      cursorRef.current = cursor + 1;
    }
  };

  const onReset = () => {
    stopClock();
    scheduleRef.current = scene.steps;
    setSchedule(scene.steps);
    cursorRef.current = 1;
    setState(initialState(scene));
  };

  const onInject = () => {
    stopClock();
    const baseLen = schedule.length;
    const merged = [...schedule, ...scene.injectSteps];
    scheduleRef.current = merged;
    setSchedule(merged);
    // The injection script runs from its own t=0, right now.
    playFrom(merged, baseLen, 0);
  };

  const caption = translate({
    id: state.captionKey,
    message: CAPTION_EN[state.captionKey] ?? state.captionKey,
    description: 'ConceptScope causal caption',
  });

  return (
    <figure className="af-scope" data-concept={concept}>
      <span className="af-scope__badge">
        {translate({id: 'af.scope.deterministic', message: 'deterministic animation', description: 'Corner badge marking a scripted demo scene'})}
      </span>
      <div className="af-scope__canvas" ref={canvasRef}>
        {scene.nodes.map((node, i) => {
          const prev = i > 0 ? scene.nodes[i - 1] : null;
          const chained = prev != null;
          const laneChange = chained && prev.lane !== node.lane;
          const flash = state.flashes[node.id];
          return (
            <div
              key={node.id}
              className={clsx(
                'af-scope__rowwrap',
                node.lane === 1 && 'af-scope__rowwrap--side',
                chained && 'af-scope__rowwrap--chained',
              )}>
              {chained &&
                (laneChange ? (
                  <div className="af-scope__connector" aria-hidden="true" />
                ) : (
                  <div className="af-topology-edge" aria-hidden="true">
                    <span className="af-topology-edge__line" />
                  </div>
                ))}
              <div
                key={flash ? `${node.id}-${flash.seq}-${flashSeq}` : node.id}
                className={clsx(
                  'af-topology-card',
                  'af-scope__card',
                  node.accent && 'af-topology-card--accent',
                  state.glows[node.id] && 'af-scope__card--glow',
                  state.glows[node.id]?.tone === 'ok' && 'af-scope__card--glow-ok',
                  state.glows[node.id]?.tone === 'alarm' && 'af-scope__card--glow-alarm',
                  flash && `af-scope__card--flash-${flash.tone}`,
                  state.dims[node.id] && 'af-scope__card--dim',
                )}>
                <div className="af-topology-card__type">{node.tag}</div>
                <div className="af-topology-card__name">{node.name}</div>
                {node.desc && <div className="af-topology-card__desc">{node.desc}</div>}
                {node.gauge && (
                  <div
                    className="af-scope__gauge"
                    role="img"
                    aria-label={translate(
                      {
                        id: 'af.scope.gaugeLevel',
                        message: 'buffer fill {level} percent',
                        description: 'Buffer fill gauge accessible label',
                      },
                      {level: Math.round(state.gauge * 100)},
                    )}>
                    <span className="af-scope__gaugefill" style={{width: `${state.gauge * 100}%`}} />
                  </div>
                )}
              </div>
            </div>
          );
        })}
        {/* Event dots: one absolutely-positioned layer over the rows. */}
        <div className="af-scope__dots" aria-hidden="true">
          {state.dots.map((dot) => (
            <span
              key={dot.id}
              className={clsx('af-scope__dot', `af-scope__dot--${dot.tone}`)}
              style={{
                top: `${dot.row * ROW + CARD + (ROW - CARD) / 2}px`,
                transform: `translate(calc(-50% + ${dot.lane === 1 ? 'var(--af-scope-side)' : '0px'} + ${dot.dx}px), -50%)`,
              }}>
              {dot.labelKey
                ? translate({
                    id: dot.labelKey,
                    message: CAPTION_EN[dot.labelKey] ?? dot.labelKey,
                    description: 'ConceptScope event dot label',
                  })
                : dot.label}
            </span>
          ))}
        </div>
      </div>
      {state.counters.length > 0 && (
        <div className="af-scope__counters" aria-live="polite">
          {state.counters.map((counter) => (
            <span key={counter.id} className="af-scope__counter">
              {translate(
                {
                  id: counter.key,
                  message: COUNTER_EN[counter.key] ?? counter.key,
                  description: 'ConceptScope live counter chip',
                },
                counter.n != null ? {n: counter.n} : undefined,
              )}
            </span>
          ))}
        </div>
      )}
      <figcaption className="af-scope__caption" aria-live="polite">{caption}</figcaption>
      <div className="af-scope__controls">
        <button type="button" className="af-scope__btn" onClick={onToggle} aria-pressed={playing}>
          {playing
            ? translate({id: 'af.scope.pause', message: 'Pause', description: 'ConceptScope pause control'})
            : translate({id: 'af.scope.play', message: 'Play', description: 'ConceptScope play control'})}
        </button>
        <button type="button" className="af-scope__btn" onClick={onStep}>
          {translate({id: 'af.scope.step', message: 'Step', description: 'ConceptScope single-step control'})}
        </button>
        <button type="button" className="af-scope__btn" onClick={onReset}>
          {translate({id: 'af.scope.reset', message: 'Reset', description: 'ConceptScope reset control'})}
        </button>
        <button type="button" className="af-scope__btn af-scope__btn--inject" onClick={onInject}>
          {translate({
            id: scene.injectLabelKey,
            message: CAPTION_EN[scene.injectLabelKey] ?? 'Inject',
            description: 'ConceptScope causal injection button',
          })}
        </button>
      </div>
    </figure>
  );
}
