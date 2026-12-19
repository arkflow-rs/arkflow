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

import {createPortal} from 'react-dom';
import {memo, useCallback, useEffect, useMemo, useRef, useState} from 'react';
import type {ReactNode} from 'react';
import useDocusaurusContext from '@docusaurus/useDocusaurusContext';
import useBaseUrl from '@docusaurus/useBaseUrl';
import {translate} from '@docusaurus/Translate';
import {SPACES} from './spaces';

// Semantic ⌘K command palette (SPEC §3.2). Index: build-time
// static/search-index.json.gz (generate-search-index.mjs, gz ≤ 200 KB
// hard gate), decompressed in the browser on first open and filtered in
// memory — hits are well under the 50ms budget for a few hundred pages.
// Entries carry a locale tag (`l`, N2) and localIndex() below collapses the
// two locale shards into exactly one destination per document, localized
// first — the EN site never offers a zh destination when an EN page exists
// and vice versa. Stub/redirect pages are not in the index by construction
// (the generator only walks real markdown).

interface IndexEntry {
  t: string;
  u: string;
  s: string;
  l?: 'en' | 'zh';
  d: string;
  h?: string[];
  a?: string[];
}

type Index = {v: number; entries: IndexEntry[]};

function spaceLabel(id: string): string {
  return SPACES.find((space) => space.id === id)?.label() ?? id;
}

// Chips per SPEC: the five spaces plus the two high-traffic pseudo-spaces.
const CHIPS: {id: string; label: () => string}[] = [
  {id: 'all', label: () => translate({id: 'af.palette.chip.all', message: 'All', description: 'Command palette chip: everything'})},
  ...SPACES.map(({id, label}) => ({id, label})),
  {id: 'errors', label: () => translate({id: 'af.palette.chip.errors', message: 'Error codes', description: 'Command palette chip: error codes'})},
  {id: 'cli', label: () => translate({id: 'af.palette.chip.cli', message: 'CLI', description: 'Command palette chip: CLI reference'})},
];

function chipMatches(chip: string, entry: IndexEntry): boolean {
  switch (chip) {
    case 'all':
      return true;
    case 'errors':
      return entry.u.endsWith('/reference/error-codes');
    case 'cli':
      return entry.u.endsWith('/reference/cli');
    default:
      return entry.s === chip;
  }
}

let indexPromise: Promise<Index> | undefined;

async function loadIndex(baseUrl: string): Promise<Index> {
  indexPromise ??= (async () => {
    try {
      const response = await fetch(`${baseUrl}search-index.json.gz`);
      if (response.ok && typeof DecompressionStream !== 'undefined' && response.body) {
        const stream = response.body.pipeThrough(new DecompressionStream('gzip'));
        return JSON.parse(await new Response(stream).text()) as Index;
      }
    } catch {
      // Fall through to the uncompressed index.
    }
    const response = await fetch(`${baseUrl}search-index.json`);
    if (!response.ok) {
      throw new Error('search index unavailable');
    }
    return JSON.parse(await response.text()) as Index;
  })();
  return indexPromise;
}

interface Hit {
  entry: IndexEntry;
  score: number;
  matchedAlias?: string;
}

function search(entries: IndexEntry[], query: string, chip: string): Hit[] {
  const tokens = query.toLowerCase().split(/\s+/).filter(Boolean);
  if (tokens.length === 0 && chip === 'all') {
    return [];
  }
  const hits: Hit[] = [];
  for (const entry of entries) {
    if (!chipMatches(chip, entry)) {
      continue;
    }
    const title = entry.t.toLowerCase();
    const desc = entry.d.toLowerCase();
    const headings = (entry.h ?? []).join(' ').toLowerCase();
    const aliases = (entry.a ?? []).map((a) => a.toLowerCase());
    let score = 0;
    let matchedAlias: string | undefined;
    let allMatched = true;
    for (const token of tokens) {
      let tokenScore = 0;
      if (title.startsWith(token)) {
        tokenScore += 3;
      } else if (title.includes(token)) {
        tokenScore += 2;
      }
      const alias = aliases.find((a) => a.includes(token) || token.includes(a));
      if (alias) {
        tokenScore += 1.5;
        matchedAlias = alias;
      }
      if (headings.includes(token)) {
        tokenScore += 0.4;
      }
      if (desc.includes(token)) {
        tokenScore += 0.3;
      }
      if (tokenScore === 0) {
        allMatched = false;
        break;
      }
      score += tokenScore;
    }
    if (allMatched) {
      hits.push({entry, score, matchedAlias});
    }
  }
  return hits.sort((a, b) => b.score - a.score);
}

function recentPaths(): string[] {
  try {
    return JSON.parse(window.localStorage.getItem('arkflow.recent') ?? '[]') as string[];
  } catch {
    return [];
  }
}

/** Open the palette from anywhere (navbar button, homepage nav). */
export function openPalette(): void {
  window.dispatchEvent(new CustomEvent('af:open-palette'));
}

function pushRecent(path: string): void {
  try {
    const list = [path, ...recentPaths().filter((p) => p !== path)].slice(0, 5);
    window.localStorage.setItem('arkflow.recent', JSON.stringify(list));
  } catch {
    // Private mode — recent tracking simply doesn't persist.
  }
}

const GROUP_LIMIT = 8;

// The index includes translations. Search either title but offer exactly
// one destination per document, including Docusaurus's fallback translation.
function localIndex(index: Index, baseUrl: string, zh: boolean): Index {
  const pages = new Map<string, IndexEntry>();
  for (const entry of index.entries) {
    const key = entry.u.replace(/^\/zh-Hans\//, '/');
    const other = pages.get(key);
    const localized = entry.u === (zh ? '/zh-Hans' : '') + key;
    const preferred = localized || !other ? entry : other;
    const aliases = new Set([...(other?.a ?? []), ...(entry.a ?? []), entry.t]);
    if (other) aliases.add(other.t);
    aliases.delete(preferred.t);
    pages.set(key, {...preferred, u: baseUrl + key.slice(1), a: [...aliases]});
  }
  return {...index, entries: [...pages.values()]};
}

export default function CommandPalette(): ReactNode {
  const {siteConfig, i18n} = useDocusaurusContext();
  const zh = i18n.currentLocale === 'zh-Hans';
  const baseUrl = useBaseUrl('/');
  const [open, setOpen] = useState(false);
  const [query, setQuery] = useState('');
  const [chip, setChip] = useState('all');
  const [index, setIndex] = useState<Index | undefined>(undefined);
  const [recent, setRecent] = useState<string[]>([]);
  const [selected, setSelected] = useState(0);
  const [flash, setFlash] = useState('');
  const [unavailable, setUnavailable] = useState(false);
  const inputRef = useRef<HTMLInputElement>(null);
  const dialogRef = useRef<HTMLDivElement>(null);

  // Global openers: ⌘K anywhere, plus the navbar/home buttons via event.
  useEffect(() => {
    const onKey = (event: KeyboardEvent) => {
      if (!(event.metaKey || event.ctrlKey) || event.altKey || event.shiftKey) {
        return;
      }
      if (event.key.toLowerCase() !== 'k') {
        return;
      }
      event.preventDefault();
      setOpen((value) => !value);
    };
    const onOpenEvent = () => setOpen(true);
    document.addEventListener('keydown', onKey);
    window.addEventListener('af:open-palette', onOpenEvent);
    return () => {
      document.removeEventListener('keydown', onKey);
      window.removeEventListener('af:open-palette', onOpenEvent);
    };
  }, []);

  useEffect(() => {
    if (!open) {
      return undefined;
    }
    setQuery('');
    setSelected(0);
    setChip('all');
    setRecent(recentPaths());
    setUnavailable(false);
    loadIndex(baseUrl)
      .then((data) => setIndex(localIndex(data, baseUrl, zh)))
      .catch(() => {
        indexPromise = undefined; // retry when reopened
        setUnavailable(true);
      });
    // Focus after the dialog mounts.
    requestAnimationFrame(() => inputRef.current?.focus());
    const previouslyFocused = document.activeElement as HTMLElement | null;
    return () => previouslyFocused?.focus?.();
  }, [open, baseUrl, zh]);

  const hits = useMemo(
    () => (index && (query.trim() || chip !== 'all') ? search(index.entries, query, chip) : []),
    [index, query, chip],
  );

  // Flat keyboard list: grouped hits (≤8 per space) or recent + space homes.
  const flat: IndexEntry[] = useMemo(() => {
    if (!index) {
      return [];
    }
    if (query.trim() || chip !== 'all') {
      const groups = new Map<string, IndexEntry[]>();
      for (const {entry} of hits) {
        const list = groups.get(entry.s) ?? [];
        if (list.length < GROUP_LIMIT) {
          list.push(entry);
          groups.set(entry.s, list);
        }
      }
      return [...groups.values()].flat();
    }
    const recentEntries = recent
      .map((path) => index.entries.find((candidate) => candidate.u === path))
      .filter((entry): entry is IndexEntry => entry !== undefined)
      .slice(0, 3);
    const spaceEntries = SPACES.map(({href}) =>
      index.entries.find((candidate) => candidate.u === baseUrl + href.slice(1).replace(/\/$/, '')),
    ).filter((entry): entry is IndexEntry => entry !== undefined);
    const seen = new Set<string>();
    return [...recentEntries, ...spaceEntries].filter((entry) => {
      if (seen.has(entry.u)) {
        return false;
      }
      seen.add(entry.u);
      return true;
    });
  }, [index, query, hits, recent, baseUrl, chip]);

  const recentCount = useMemo(
    () => Math.min(flat.filter((entry) => recent.includes(entry.u)).length, 3),
    [flat, recent],
  );

  useEffect(() => {
    if (open) {
      dialogRef.current?.querySelector('#af-palette-active')?.scrollIntoView({block: 'nearest'});
    }
  }, [open, selected, query, chip]);

  const close = useCallback(() => setOpen(false), []);

  const selectEntry = useCallback((entry: IndexEntry) => {
    pushRecent(entry.u);
    window.location.assign(entry.u);
  }, []);

  // Palette keyboard flow: ↑↓ move / ↵ open / ⌘↑↓ chips / ⌘C copy / Esc.
  const onKeyDown = (event: React.KeyboardEvent) => {
    if (event.nativeEvent.isComposing) return;
    if (event.key === 'Tab') {
      const stops = dialogRef.current?.querySelectorAll<HTMLElement>('input,button');
      if (stops?.length) {
        const first = stops[0];
        const last = stops[stops.length - 1];
        if (event.shiftKey && event.target === first) {
          event.preventDefault();
          last.focus();
        } else if (!event.shiftKey && event.target === last) {
          event.preventDefault();
          first.focus();
        }
      }
      return;
    }
    if (event.key === 'Escape') {
      event.preventDefault();
      close();
      return;
    }
    if (event.target !== inputRef.current) return;
    if ((event.metaKey || event.ctrlKey) && event.key.toLowerCase() === 'c') {
      if (inputRef.current?.selectionStart !== inputRef.current?.selectionEnd) return;
      const selection = window.getSelection()?.toString() ?? '';
      if (!selection && flat[selected]) {
        event.preventDefault();
        navigator.clipboard
          ?.writeText(`${siteConfig.url}${flat[selected].u}`)
          .then(() => {
            setFlash(translate({
              id: 'af.palette.linkCopied',
              message: 'Link copied',
              description: 'Palette footer flash after ⌘C',
            }));
            window.setTimeout(() => setFlash(''), 1500);
          });
      }
      return;
    }
    if ((event.metaKey || event.ctrlKey) && (event.key === 'ArrowDown' || event.key === 'ArrowUp')) {
      event.preventDefault();
      setSelected(0);
      setChip((current) => {
        const i = CHIPS.findIndex((candidate) => candidate.id === current);
        const next = event.key === 'ArrowDown' ? (i + 1) % CHIPS.length : (i - 1 + CHIPS.length) % CHIPS.length;
        return CHIPS[next].id;
      });
      return;
    }
    if (event.key === 'ArrowDown') {
      event.preventDefault();
      setSelected((value) => Math.max(0, Math.min(value + 1, flat.length - 1)));
    } else if (event.key === 'ArrowUp') {
      event.preventDefault();
      setSelected((value) => Math.max(value - 1, 0));
    } else if (event.key === 'Enter') {
      event.preventDefault();
      const entry = flat[selected];
      if (entry) {
        selectEntry(entry);
      }
    }
  };

  if (!open) {
    return null;
  }

  const renderGroups = (): ReactNode => {
    if ((query.trim() || chip !== 'all') && hits.length === 0) {
      return (
        <div className="af-palette__empty">
          {translate({id: 'af.palette.noResults', message: 'No matches — try a component name, SQL keyword or error code.', description: 'Command palette empty state'})}
        </div>
      );
    }
    if (query.trim() || chip !== 'all') {
      const groups = new Map<string, IndexEntry[]>();
      for (const {entry} of hits) {
        const list = groups.get(entry.s) ?? [];
        if (list.length < GROUP_LIMIT) {
          list.push(entry);
          groups.set(entry.s, list);
        }
      }
      let running = 0;
      return [...groups.entries()].map(([space, entries]) => (
        <div key={space} className="af-palette__group">
          <div className="af-palette__group-title">
            {spaceLabel(space)} · {entries.length}
          </div>
          {entries.map((entry) => {
            const i = running++;
            const hit = hits.find((candidate) => candidate.entry === entry);
            return (
              <MemoRow
                key={entry.u}
                entry={entry}
                selected={i === selected}
                matchedAlias={hit?.matchedAlias}
                onHover={() => setSelected(i)}
                onPick={() => selectEntry(entry)}
              />
            );
          })}
        </div>
      ));
    }
    // Empty query: Recent (≤3) then the five space homes (already flattened).
    return (
      <>
        {recentCount > 0 && (
          <div className="af-palette__group">
            <div className="af-palette__group-title">
              {translate({id: 'af.palette.recent', message: 'Recent', description: 'Command palette recent group'})}
            </div>
            {flat.slice(0, recentCount).map((entry, i) => (
              <MemoRow
                key={entry.u}
                entry={entry}
                selected={i === selected}
                onHover={() => setSelected(i)}
                onPick={() => selectEntry(entry)}
              />
            ))}
          </div>
        )}
        <div className="af-palette__group">
          <div className="af-palette__group-title">
            {translate({id: 'af.palette.spaces', message: 'Spaces', description: 'Command palette space entries group'})}
          </div>
          {flat.slice(recentCount).map((entry, i) => (
            <MemoRow
              key={entry.u}
              entry={entry}
              selected={recentCount + i === selected}
              onHover={() => setSelected(recentCount + i)}
              onPick={() => selectEntry(entry)}
            />
          ))}
        </div>
      </>
    );
  };

  return createPortal(
    <div className="af-palette-scrim" onPointerDown={close}>
      <div
        ref={dialogRef}
        className="af-palette"
        role="dialog"
        aria-modal="true"
        aria-label={translate({id: 'af.palette.title', message: 'Search documentation', description: 'Command palette dialog label'})}
        onPointerDown={(e) => e.stopPropagation()}
        onKeyDown={onKeyDown}>
        <div className="af-palette__input-row">
          <input
            ref={inputRef}
            role="combobox"
            aria-label={zh ? '搜索 Next 版文档' : 'Search Next documentation'}
            aria-controls="af-palette-results"
            aria-autocomplete="list"
            aria-expanded="true"
            aria-activedescendant={flat[selected] ? 'af-palette-active' : undefined}
            className="af-palette__input"
            value={query}
            onChange={(e) => {
              setQuery(e.target.value);
              setSelected(0);
            }}
            placeholder={translate({
              id: 'af.palette.placeholder',
              message: 'Search docs, components, SQL and error codes…',
              description: 'Command palette input placeholder',
            })}
            spellCheck={false}
          />
          <button type="button" className="af-palette__esc" onClick={close}
            aria-label={zh ? '关闭搜索' : 'Close search'}>{zh ? '关闭' : 'Close'}</button>
        </div>
        <div className="af-palette__chips">
          {CHIPS.map((candidate) => (
            <button
              key={candidate.id}
              aria-pressed={chip === candidate.id}
              type="button"
              className={`af-palette__chip${chip === candidate.id ? ' af-palette__chip--on' : ''}`}
              onClick={() => {
                setChip(candidate.id);
                setSelected(0);
              }}>
              {candidate.label()}
            </button>
          ))}
        </div>
        <div className="af-palette__results" id="af-palette-results" role="listbox"
          aria-label={zh ? '搜索结果' : 'Search results'}>
          {unavailable ? (
            <div className="af-palette__empty" role="status">
              {zh ? '索引加载失败，请重新打开搜索。' : 'Index unavailable. Reopen search to retry.'}
            </div>
          ) : index ? renderGroups() : (
            <div className="af-palette__empty">…</div>
          )}
        </div>
        <div className="af-palette__footer">
          <span>↑↓ {translate({id: 'af.palette.hintMove', message: 'move', description: 'Palette hint: move'})}</span>
          <span>↵ {translate({id: 'af.palette.hintOpen', message: 'open', description: 'Palette hint: open'})}</span>
          <span>⌘C {translate({id: 'af.palette.hintCopy', message: 'copy link', description: 'Palette hint: copy link'})}</span>
          <span>Esc {translate({id: 'af.palette.hintClose', message: 'close', description: 'Palette hint: close'})}</span>
          {flash && <span className="af-palette__flash">{flash}</span>}
          <span className="af-palette__count">
            Next · {index ? translate({id: 'af.palette.indexCount', message: 'index {count} docs', description: 'Palette footer index size'}, {count: index.entries.length}) : ''}
          </span>
        </div>
      </div>
    </div>,
    document.body,
  );
}

const MemoRow = memo(function Row({
  entry,
  selected,
  matchedAlias,
  onHover,
  onPick,
}: {
  entry: IndexEntry;
  selected: boolean;
  matchedAlias?: string;
  onHover: () => void;
  onPick: () => void;
}): ReactNode {
  return (
    <div
      className={`af-palette__row${selected ? ' af-palette__row--sel' : ''}`}
      onMouseEnter={onHover}
      onClick={onPick}
      role="option"
      id={selected ? 'af-palette-active' : undefined}
      aria-selected={selected}>
      <span className="af-palette__badge">{spaceLabel(entry.s)}</span>
      <span className="af-palette__row-title">{entry.t}</span>
      {entry.d && <span className="af-palette__row-desc">— {entry.d}</span>}
      {matchedAlias && (
        <span className="af-palette__alias">
          {translate(
            {
              id: 'af.palette.aliasPrefix',
              message: 'alias: {alias}',
              description: 'Alias pill in palette results ({alias} is the matched synonym)',
            },
            {alias: matchedAlias},
          )}
        </span>
      )}
    </div>
  );
});
