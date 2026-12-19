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

import {useEffect, useState} from 'react';
import type {ReactNode} from 'react';
import useDocusaurusContext from '@docusaurus/useDocusaurusContext';
import useBaseUrl from '@docusaurus/useBaseUrl';
import Link from '@docusaurus/Link';
import {translate} from '@docusaurus/Translate';
import {useLocation} from '@docusaurus/router';
import {Activity, Database, Layers, Network, Rocket, Workflow, type LucideIcon} from 'lucide-react';

import {TRACKS, trackProgressKey, type Track} from '@site/src/data/tracks';

const trackIcons: Record<string, LucideIcon> = {
  quickstart: Rocket,
  'kafka-to-iceberg': Layers,
  'iot-windowing': Activity,
  'cdc-warehouse': Database,
  'ai-rag': Network,
  'unattended-ops': Workflow,
};

// Visits are not task completions: resume at the first unvisited document.
function readProgress(track: Track): Set<string> {
  if (typeof window === 'undefined') {
    return new Set();
  }
  try {
    const raw = window.localStorage.getItem(trackProgressKey(track.id));
    const list = raw ? (JSON.parse(raw) as string[]) : [];
    return new Set(track.pages.map((page) => page.path).filter((path) => list.includes(path)));
  } catch {
    return new Set();
  }
}

function TrackCard({track}: {track: Track}): ReactNode {
  const {i18n} = useDocusaurusContext();
  // Keep the first client render identical to SSR; read persisted progress after hydration.
  const [visited, setVisited] = useState<Set<string>>(() => new Set());
  const zh = i18n.currentLocale === 'zh-Hans';

  useEffect(() => {
    const onStorage = () => setVisited(readProgress(track));
    onStorage();
    window.addEventListener('storage', onStorage);
    return () => window.removeEventListener('storage', onStorage);
  }, [track]);

  const Icon = trackIcons[track.id] ?? Workflow;
  const total = track.pages.length;
  const done = visited.size;
  const started = done > 0;
  const next = track.pages.find((page) => !visited.has(page.path));
  const title = zh ? track.title.zh : track.title.en;
  const description = zh ? track.description.zh : track.description.en;

  const cta = !next
    ? translate({id: 'af.tracks.completed', message: 'Review →', description: 'Track card CTA when every page is visited'})
    : started
      ? translate({
          id: 'af.tracks.continue',
          message: 'Continue ({done}/{total}) →',
          description: 'Track card CTA when the track is partially read',
        }, {done, total})
      : translate({id: 'af.tracks.start', message: 'Start →', description: 'Track card CTA when the track is not started'});

  return (
    <Link className="af-track" to={(next ?? track.pages[0]).path} data-testid={`af-track-${track.id}`}>
      <Icon className="af-track__icon" aria-hidden="true" size={20} />
      <h3 className="af-track__title">{title}</h3>
      <span className="af-track__cta">{cta}</span>
      <p className="af-track__desc">{description}</p>
      {started && (
        <div
          className="af-track__bar"
          role="progressbar"
          aria-label={zh ? `${title}：已浏览页数` : `${title}: pages visited`}
          aria-valuemin={0}
          aria-valuemax={total}
          aria-valuenow={done}>
          <i style={{width: `${(done / total) * 100}%`}} />
        </div>
      )}
    </Link>
  );
}

export default function TrackGrid(): ReactNode {
  return (
    <div className="af-tracks">
      {TRACKS.map((track) => <TrackCard key={track.id} track={track} />)}
    </div>
  );
}

// Marks the current page as visited for its track. Renders nothing; the
// write happens on mount (honest per-page signal — no scroll heuristics).
export function TrackMark({track}: {track: string}): ReactNode {
  const {pathname} = useLocation();
  const base = useBaseUrl('/');
  useEffect(() => {
    const trackDef = TRACKS.find((candidate) => candidate.id === track);
    if (!trackDef) {
      return;
    }
    // Docusaurus base already contains the locale, when present.
    const path = pathname.startsWith(base) ? `/${pathname.slice(base.length)}` : pathname;
    const normalized = path.replace(/\/$/, '');
    const page = trackDef.pages.find((candidate) => normalized === candidate.path.replace(/\/$/, ''));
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
  }, [track, pathname, base]);
  return null;
}
