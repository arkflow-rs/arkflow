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
import {useEffect, useState} from 'react';
import Link from '@docusaurus/Link';
import Translate, {translate} from '@docusaurus/Translate';
import clsx from 'clsx';

import {ComponentPreview} from './ComponentPreview';
import {IconSearch} from './icons';
import {HOME_COMPONENT_GROUPS, HOME_COMPONENT_TOTAL, type HomeComponent} from './homeData.generated';
import {KIND_LABELS} from './content';
import styles from './home.module.css';

type Selection = {kind: string; component: HomeComponent} | null;

const SCENARIO_FILTERS: Array<{id: string; label: ReactNode}> = [
  {
    id: 'stream',
    label: translate({
      id: 'home.scenario.stream',
      message: 'Streaming',
      description: 'Scenario tag: streaming',
    }),
  },
  {
    id: 'batch',
    label: translate({
      id: 'home.scenario.batch',
      message: 'Batch',
      description: 'Scenario tag: batch',
    }),
  },
  {
    id: 'ai',
    label: translate({
      id: 'home.scenario.ai',
      message: 'AI',
      description: 'Scenario tag: AI',
    }),
  },
  {
    id: 'cdc',
    label: translate({
      id: 'home.scenario.cdc',
      message: 'CDC',
      description: 'Scenario tag: change data capture',
    }),
  },
  {
    id: 'timeseries',
    label: translate({
      id: 'home.scenario.timeseries',
      message: 'Time series',
      description: 'Scenario tag: time series',
    }),
  },
];

/**
 * The 53-component catalog. Chip data is generated from the component
 * inventory (see docs/scripts/generate-homepage-data.mjs), so the grid can
 * never drift from the registry: feature flags, capability and scenario
 * tags, Chinese/English search aliases, and the minimal YAML fragment shown
 * in the preview all come from the same single source. Filtering matches
 * the component id and its aliases; chips open an in-page read-only
 * preview overlay (no navigation away), and the deprecated chip carries a
 * tooltip plus a direct link to the migration note.
 */
export function ComponentCatalog(): ReactNode {
  const [query, setQuery] = useState('');
  const [kindFilter, setKindFilter] = useState('all');
  const [scenarioFilter, setScenarioFilter] = useState('all');
  const [selected, setSelected] = useState<Selection>(null);
  const q = query.trim().toLowerCase();
  let shown = 0;

  const groups = HOME_COMPONENT_GROUPS.map((group) => {
    const chips = group.chips.filter((chip) => {
      if (kindFilter !== 'all' && group.kind !== kindFilter) return false;
      if (scenarioFilter !== 'all' && !chip.scenarios.includes(scenarioFilter)) {
        return false;
      }
      if (!q) return true;
      return (
        chip.name.includes(q) || chip.aliases.some((alias) => alias.toLowerCase().includes(q))
      );
    });
    shown += chips.length;
    return {group, chips};
  });

  useEffect(() => {
    if (!selected) return;
    // Lock page scroll behind the preview; restore on close.
    const previous = document.body.style.overflow;
    document.body.style.overflow = 'hidden';
    return () => {
      document.body.style.overflow = previous;
    };
  }, [selected]);

  const open = (kind: string, component: HomeComponent) =>
    setSelected({kind, component});

  return (
    <>
      <div className={styles.filterBar}>
        <div className={styles.filterInput}>
          <IconSearch className={styles.filterIcon} />
          <label className={styles.srOnly} htmlFor="home-comp-filter">
            {translate({
              id: 'home.components.filter.label',
              message: 'Filter components',
              description: 'Label of the component filter input',
            })}
          </label>
          <input
            id="home-comp-filter"
            type="search"
            placeholder={translate({
              id: 'home.components.filter.placeholder',
              message: 'Filter components or search 卡夫卡, 向量…',
              description:
                'Placeholder of the component filter input (mentions alias search)',
            })}
            autoComplete="off"
            spellCheck={false}
            value={query}
            onChange={(e) => setQuery(e.target.value)}
          />
          <button
            type="button"
            className={styles.filterClear}
            aria-label={translate({
              id: 'home.components.filter.clear',
              message: 'Clear filter',
              description: 'Aria label of the filter clear button',
            })}
            hidden={!q}
            onClick={() => {
              setQuery('');
              document.getElementById('home-comp-filter')?.focus();
            }}>
            ×
          </button>
        </div>
        <span className={styles.filterCount} aria-live="polite">
          {shown} / {HOME_COMPONENT_TOTAL}
        </span>
      </div>
      <div className={styles.filterChips} role="group" aria-label={translate({
        id: 'home.components.filter.groups',
        message: 'Filter by kind and scenario',
        description: 'Aria label of the kind/scenario filter chip rows',
      })}>
        <div className={styles.chipRow}>
          <FilterChip
            label={<Translate id="home.kind.all" description="Kind filter: all">{'All'}</Translate>}
            active={kindFilter === 'all'}
            onClick={() => setKindFilter('all')}
          />
          {HOME_COMPONENT_GROUPS.map((group) => (
            <FilterChip
              key={group.kind}
              label={KIND_LABELS[group.kind]}
              active={kindFilter === group.kind}
              onClick={() => setKindFilter(group.kind)}
            />
          ))}
        </div>
        <div className={styles.chipRow}>
          <FilterChip
            label={
              <Translate
                id="home.scenario.any"
                description="Scenario filter: any scenario">
                {'Any scenario'}
              </Translate>
            }
            active={scenarioFilter === 'all'}
            onClick={() => setScenarioFilter('all')}
          />
          {SCENARIO_FILTERS.map((scenario) => (
            <FilterChip
              key={scenario.id}
              label={scenario.label}
              active={scenarioFilter === scenario.id}
              onClick={() => setScenarioFilter(scenario.id)}
            />
          ))}
        </div>
      </div>
      <div className={styles.compGroups}>
        {groups.map(({group, chips}) => (
          <section
            key={group.kind}
            className={styles.compGroup}
            hidden={chips.length === 0}
            aria-labelledby={`home-group-${group.kind}`}>
            <div className={styles.compGroupHead}>
              <h3 id={`home-group-${group.kind}`}>{KIND_LABELS[group.kind]}</h3>
              <span className={styles.groupCount}>{chips.length}</span>
            </div>
            <div className={styles.chips}>
              {chips.map((chip) =>
                chip.streamRejected ? (
                  // Deprecated chip: greyed body (opens the preview) plus a
                  // direct anchor to the migration note — two siblings, so
                  // no interactive element nests inside another.
                  <span key={`${group.kind}:${chip.name}`} className={styles.chipDepWrap}>
                    <button
                      type="button"
                      className={clsx(styles.chip, styles.chipDep)}
                      title={chip.description}
                      onClick={() => open(group.kind, chip)}>
                      {chip.name}
                      <span className={styles.depDot} aria-hidden="true" />
                    </button>
                    <Link
                      className={styles.depLink}
                      to="/docs/build/streams"
                      title={translate({
                        id: 'home.components.depLinkTitle',
                        message: 'Migration note',
                        description: 'Tooltip of the deprecated chip migration link',
                      })}
                      aria-label={translate({
                        id: 'home.components.depLink',
                        message: 'sliding_window migration note',
                        description:
                          'Aria label of the deprecated chip direct migration link',
                      })}>
                      ↗
                    </Link>
                  </span>
                ) : (
                  <button
                    key={`${group.kind}:${chip.name}`}
                    type="button"
                    className={styles.chip}
                    title={chip.description}
                    onClick={() => open(group.kind, chip)}>
                    {chip.name}
                  </button>
                ),
              )}
            </div>
            {group.kind === 'buffer' && !q && (
              <p className={styles.groupNote}>
                <Translate
                  id="home.components.bufferNote"
                  values={{sliding: <code>sliding_window</code>}}
                  description="Note under the buffers group about the stream compiler rejecting sliding windows">
                  {'{sliding} is rejected in Stream configs — use a Job DAG.'}
                </Translate>
              </p>
            )}
            {group.kind === 'temporary' && !q && (
              <p className={styles.groupNote}>
                <Translate
                  id="home.components.temporaryNote"
                  description="Note under the temporary group">
                  {'External lookup state, read through a codec.'}
                </Translate>
              </p>
            )}
          </section>
        ))}
      </div>
      <p className={styles.compNote}>
        <Translate
          id="home.components.boundaries"
          values={{
            experimental: translate({
              id: 'home.badge.experimental',
              message: 'Experimental (Alpha) · API may change',
              description: 'Python SDK status badge',
            }),
          }}
          description="Boundary note under the component catalog">
          {
            'AI/RAG processors call an OpenAI-compatible HTTP API — the engine embeds no model weights. The Iceberg output writes existing tables only. Python SDK status: {experimental}.'
          }
        </Translate>
      </p>
      {selected && (
        <ComponentPreview
          component={selected.component}
          kind={selected.kind}
          onClose={() => setSelected(null)}
        />
      )}
    </>
  );
}

function FilterChip({
  label,
  active,
  onClick,
}: {
  label: ReactNode;
  active: boolean;
  onClick: () => void;
}): ReactNode {
  return (
    <button
      type="button"
      className={clsx(styles.filterChip, active && styles.filterChipActive)}
      aria-pressed={active}
      onClick={onClick}>
      {label}
    </button>
  );
}
