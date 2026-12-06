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
import {useState} from 'react';
import Link from '@docusaurus/Link';
import Translate, {translate} from '@docusaurus/Translate';
import clsx from 'clsx';

import {IconSearch} from './icons';
import {HOME_COMPONENT_GROUPS, HOME_COMPONENT_TOTAL} from './homeData.generated';
import {KIND_LABELS} from './content';
import styles from './home.module.css';

/**
 * The 53-component catalog. Chip data is generated from the component
 * inventory and the docs pages that own each component (see
 * docs/scripts/generate-homepage-data.mjs), so the grid can never drift
 * from the registry. Filtering is a case-insensitive substring match on
 * the component id; empty groups hide and the counter tracks matches.
 */
export function ComponentCatalog(): ReactNode {
  const [query, setQuery] = useState('');
  const q = query.trim().toLowerCase();
  let shown = 0;

  const groups = HOME_COMPONENT_GROUPS.map((group) => {
    const chips = group.chips.filter((chip) => !q || chip.name.includes(q));
    shown += chips.length;
    return {group, chips};
  });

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
              message: 'Filter components…',
              description: 'Placeholder of the component filter input',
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
              {chips.map((chip) => (
                <Link
                  key={`${group.kind}:${chip.name}`}
                  className={clsx(styles.chip, chip.streamRejected && styles.chipDep)}
                  to={chip.route}
                  title={chip.description}>
                  {chip.name}
                  {chip.streamRejected && <span className={styles.depDot} aria-hidden="true" />}
                </Link>
              ))}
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
    </>
  );
}
