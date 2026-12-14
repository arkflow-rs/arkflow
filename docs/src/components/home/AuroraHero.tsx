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

import type {ReactNode} from 'react';
import {useEffect, useRef, useState} from 'react';
import Link from '@docusaurus/Link';
import {translate} from '@docusaurus/Translate';
import {ArrowDown, ArrowRight, Cpu, Database, Pause, Play, Radio} from 'lucide-react';
import clsx from 'clsx';

import {auroraSketch, mountAurora} from './aurora';
import {HERO_CTA_PRIMARY} from './content';
import type {HomeComponentKind} from './homeData.generated';
import styles from './aurora.module.css';
import landing from './landing.module.css';

type Props = {selectKind: (kind: HomeComponentKind) => void};

const stages = [
  {
    kind: 'input',
    title: translate({id: 'home.flow.ingest', message: 'Ingest'}),
    detail: 'Kafka · HTTP · MQTT',
    icon: Radio,
  },
  {
    kind: 'processor',
    title: translate({id: 'home.flow.process', message: 'Process'}),
    detail: 'Arrow · SQL · VRL',
    icon: Cpu,
  },
  {
    kind: 'output',
    title: translate({id: 'home.flow.deliver', message: 'Deliver'}),
    detail: 'Iceberg · SQL · Kafka',
    icon: Database,
  },
] as const;

function Sketch(): ReactNode {
  return (
    <svg
      className={styles.sketch}
      viewBox="0 0 1600 760"
      fill="none"
      focusable="false"
      aria-hidden="true">
      <defs>
        <radialGradient id="af-aurora-halo">
          <stop stopColor="#4761e9" stopOpacity=".31" />
          <stop offset="1" stopColor="#143989" stopOpacity="0" />
        </radialGradient>
        {auroraSketch.map(({id, colors}) => (
          <linearGradient key={id} id={'af-aurora-' + id} gradientUnits="userSpaceOnUse" x2="1610">
            {colors.map(([offset, tone, alpha]) => (
              <stop
                key={offset}
                offset={offset}
                stopColor={'rgb(' + tone + ')'}
                stopOpacity={alpha}
              />
            ))}
          </linearGradient>
        ))}
      </defs>
      <ellipse cx="1150" cy="367" rx="555" ry="342" fill="url(#af-aurora-halo)" />
      {auroraSketch.map(({id, strands}) => (
        <g key={id} stroke={'url(#af-aurora-' + id + ')'} strokeLinecap="round">
          {strands.map(({d, edge}) => (
            <path key={d} d={d} strokeWidth={edge ? 1.5 : 0.83} opacity={edge ? 0.78 : 0.36} />
          ))}
        </g>
      ))}
    </svg>
  );
}

function AuroraVisual({playing}: {playing: boolean}): ReactNode {
  const visual = useRef<HTMLDivElement>(null);
  const plate = useRef<HTMLCanvasElement>(null);
  const motion = useRef<HTMLCanvasElement>(null);
  const runtime = useRef<ReturnType<typeof mountAurora> | null>(null);

  useEffect(() => {
    if (!visual.current || !plate.current || !motion.current) return;
    const controller = mountAurora(visual.current, plate.current, motion.current);
    runtime.current = controller;
    return () => {
      controller.dispose();
      runtime.current = null;
    };
  }, []);
  useEffect(() => runtime.current?.setPlaying(playing), [playing]);

  return (
    <div className={styles.visual} ref={visual} data-home-aurora aria-hidden="true">
      <Sketch />
      <canvas ref={plate} />
      <canvas ref={motion} data-aurora-packets />
    </div>
  );
}

function StageRail({selectKind}: Props): ReactNode {
  return (
    <nav
      className={clsx(styles.frame, styles.rail)}
      aria-label={translate({
        id: 'home.hero.aurora.stages',
        message: 'Browse components by stage',
      })}>
      {stages.map(({kind, title, detail, icon: Icon}) => (
        <a href="#components" key={kind} onClick={() => selectKind(kind)}>
          <Icon aria-hidden="true" />
          <span>
            <strong>{title}</strong>
            <small>{detail}</small>
          </span>
        </a>
      ))}
    </nav>
  );
}

export function AuroraHero({selectKind}: Props): ReactNode {
  // Server and initial hydration render the same static frame. Changing the
  // OS preference resets the default but does not disable an explicit play.
  const [hydrated, setHydrated] = useState(false);
  const [playing, setPlaying] = useState(false);
  useEffect(() => {
    const preference = window.matchMedia('(prefers-reduced-motion: reduce)');
    const sync = () => setPlaying(!preference.matches);
    sync();
    setHydrated(true);
    preference.addEventListener('change', sync);
    return () => preference.removeEventListener('change', sync);
  }, []);

  return (
    <div className={styles.introduction}>
      <section className={styles.hero} aria-labelledby="home-hero-title">
        <AuroraVisual playing={playing} />
        <div className={clsx(styles.frame, styles.featured)}>
          <div className={styles.copy}>
            <p className={styles.eyebrow}>
              <span className={styles.miniMark} aria-hidden="true">
                <i />
                <i />
                <i />
              </span>
              {translate({
                id: 'home.hero.aurora.eyebrow',
                message: 'Open-source stream processing',
              })}
            </p>
            <h1 id="home-hero-title">
              <span>{translate({id: 'home.hero.aurora.title1', message: 'One config.'})}</span>
              <br />
              <span className={styles.shine}>
                {translate({id: 'home.hero.aurora.title2', message: 'Real-time streams.'})}
              </span>
            </h1>
            <p className={styles.lead}>
              <span>
                {translate({
                  id: 'home.hero.aurora.foundation',
                  message: 'ArkFlow runs on Rust and Apache Arrow.',
                })}
              </span>{' '}
              <span>
                {translate({
                  id: 'home.hero.aurora.action',
                  message:
                    'Connect sources with YAML and transform events with SQL. No cluster required.',
                })}
              </span>
            </p>
            <div className={styles.actions}>
              <Link className={clsx(landing.btn, styles.primary)} to="/docs/get-started/quickstart">
                {HERO_CTA_PRIMARY}
                <ArrowRight aria-hidden="true" />
              </Link>
              <Link className={clsx(landing.btn, styles.secondary)} to="/playground">
                <Play fill="currentColor" aria-hidden="true" />
                {translate({id: 'home.hero.aurora.playground', message: 'Playground'})}
              </Link>
            </div>
          </div>
        </div>
        <div className={clsx(styles.frame, styles.heroFooter)}>
          <a className={styles.down} href="#example">
            <ArrowDown aria-hidden="true" />
            {translate({id: 'home.hero.aurora.explore', message: 'Explore the flow'})}
          </a>
          <button
            type="button"
            className={styles.motion}
            hidden={!hydrated}
            data-aurora-control
            onClick={() => setPlaying((value) => !value)}
            aria-label={
              playing
                ? translate({id: 'home.flow.pause', message: 'Pause animation'})
                : translate({id: 'home.flow.play', message: 'Play animation'})
            }>
            {playing ? (
              <Pause aria-hidden="true" fill="currentColor" />
            ) : (
              <Play aria-hidden="true" fill="currentColor" />
            )}
          </button>
        </div>
      </section>
      <StageRail selectKind={selectKind} />
    </div>
  );
}
