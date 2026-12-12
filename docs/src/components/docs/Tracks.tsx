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

import {createElement, useEffect, useState} from 'react';
import type {ReactNode} from 'react';
import useDocusaurusContext from '@docusaurus/useDocusaurusContext';
import useBaseUrl from '@docusaurus/useBaseUrl';
import {translate} from '@docusaurus/Translate';
import {useLocation} from '@docusaurus/router';

import {TRACKS, trackProgressKey, type Track} from '@site/src/data/tracks';

// Learning Tracks for the Docs Home (SPEC §3.1): six task-scenario cards
// (2×3 grid at >=1024px, two columns at 768, single column at 390). Each
// card shows the honest meta line (minutes · steps · runnable configs) and
// a real reading-progress bar driven by <TrackMark> visits recorded in
// localStorage — unstarted tracks show only the CTA, per spec.

function useLocalizedPath(path: string): string {
  const {i18n} = useDocusaurusContext();
  const base = useBaseUrl('/');
  const prefix = i18n.currentLocale === 'en' ? '' : `/${i18n.currentLocale}`;
  return `${base.replace(/\/$/, '')}${prefix}${path}`;
}

function readProgress(track: Track): Set<string> {
  if (typeof window === 'undefined') {
    return new Set();
  }
  try {
    const raw = window.localStorage.getItem(trackProgressKey(track.id));
    const list = raw ? (JSON.parse(raw) as string[]) : [];
    return new Set(list);
  } catch {
    return new Set();
  }
}

function TrackCard({track}: {track: Track}): ReactNode {
  const {i18n} = useDocusaurusContext();
  const [visited, setVisited] = useState<Set<string>>(() => readProgress(track));
  const firstHref = useLocalizedPath(track.pages[0].path);
  const zh = i18n.currentLocale === 'zh-Hans';

  useEffect(() => {
    const onStorage = () => setVisited(readProgress(track));
    window.addEventListener('storage', onStorage);
    return () => window.removeEventListener('storage', onStorage);
  }, [track]);

  const total = track.pages.length;
  const done = visited.size;
  const started = done > 0;
  const complete = done >= total;
  const title = zh ? track.title.zh : track.title.en;
  const description = zh ? track.description.zh : track.description.en;

  const cta = complete
    ? translate({id: 'af.tracks.completed', message: 'Completed ✓', description: 'Track card CTA when every page is visited'})
    : started
      ? translate({
          id: 'af.tracks.continue',
          message: 'Continue ({done}/{total}) →',
          description: 'Track card CTA when the track is partially read',
        }, {done, total})
      : translate({id: 'af.tracks.start', message: 'Start →', description: 'Track card CTA when the track is not started'});

  const runnableLabel = zh ? '含可跑配置' : 'runnable configs';
  const minutesLabel = zh ? `≈${track.minutes} 分钟` : `≈${track.minutes} min`;
  const stepsLabel = zh ? `${total} 步` : `${total} steps`;

  return (
    <a className="af-track" href={firstHref} data-testid={`af-track-${track.id}`}>
      <h3 className="af-track__title">{title}</h3>
      <p className="af-track__desc">{description}</p>
      <div className="af-track__meta">
        {minutesLabel} · {stepsLabel} · {track.runnable ? runnableLabel : translate({id: 'af.tracks.guide', message: 'guide', description: 'Track meta label when a track has no runnable configs'})}
      </div>
      {started && (
        <div
          className="af-track__bar"
          role="progressbar"
          aria-valuemin={0}
          aria-valuemax={total}
          aria-valuenow={Math.min(done, total)}>
          <i style={{width: `${Math.min(100, (done / total) * 100)}%`}} />
        </div>
      )}
      <span className="af-track__cta">{cta}</span>
    </a>
  );
}

export default function TrackGrid(): ReactNode {
  return (
    <div className="af-tracks">
      {TRACKS.map((track) =>
        // createElement keeps the list key out of the component's prop type
        // (React 19 types no longer fold `key` into JSX props for bare
        // function components).
        createElement(TrackCard, {key: track.id, track}),
      )}
    </div>
  );
}

// Marks the current page as visited for its track. Renders nothing; the
// write happens on mount (honest per-page signal — no scroll heuristics).
export function TrackMark({track}: {track: string}): ReactNode {
  const {pathname} = useLocation();
  useEffect(() => {
    const trackDef = TRACKS.find((candidate) => candidate.id === track);
    if (!trackDef) {
      return;
    }
    // Strip the locale prefix before matching member paths.
    const normalized = pathname.replace(/^\/(?:zh-Hans)\//, '/');
    const page = trackDef.pages.find((candidate) =>
      normalized.endsWith(candidate.path.replace(/\/$/, '')),
    );
    if (!page) {
      return;
    }
    try {
      const key = trackProgressKey(trackDef.id);
      const raw = window.localStorage.getItem(key);
      const visited = new Set<string>(raw ? (JSON.parse(raw) as string[]) : []);
      if (!visited.has(page.path)) {
        visited.add(page.path);
        window.localStorage.setItem(key, JSON.stringify([...visited]));
      }
    } catch {
      // Private-mode storage failures just mean no progress tracking.
    }
  }, [track, pathname]);
  return null;
}
