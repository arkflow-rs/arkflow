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

import {useMemo, useState} from 'react';
import type {ReactNode} from 'react';
import {translate} from '@docusaurus/Translate';
import {useColorMode} from '@docusaurus/theme-common';
import {Highlight, themes} from 'prism-react-renderer';
import clsx from 'clsx';
import data from '@site/src/data/component-explorer.generated.json';

// Interactive component explorer (SPEC §4.4): kind / capability filters +
// zh/en alias search over the ONE generated catalog
// (component-explorer.generated.json, compacted at build time from
// component-inventory.json v3 — never a second hand-maintained list).
// Each card expands in place to a config quick view (minimal YAML +
// typed property list) and deep-links to the component page.

interface ExplorerProp {
  name: string;
  type: string;
  required: boolean;
  default?: unknown;
  desc: string;
}

interface ExplorerComponent {
  kind: string;
  name: string;
  description: string;
  feature?: string;
  capabilities: string[];
  scenarios: string[];
  aliases: string[];
  minimalYaml: string;
  example: Record<string, unknown> | null;
  props: ExplorerProp[];
  href: string;
}

const catalog = data as unknown as {version: number; components: ExplorerComponent[]};

const KINDS = ['input', 'output', 'processor', 'buffer', 'codec', 'temporary'] as const;

const KIND_LABEL: Record<string, string> = {
  input: 'Input',
  output: 'Output',
  processor: 'Processor',
  buffer: 'Buffer',
  codec: 'Codec',
  temporary: 'Temporary',
};

function kindLabel(kind: string): string {
  // All six registered kinds have hardcoded labels (KIND_LABEL); an
  // unknown future kind falls back to its raw registry name — a dynamic
  // translate id here would break the zh parity gate.
  return KIND_LABEL[kind] ?? kind;
}

const CAP_DESCRIPTION: Record<string, string> = {
  eos: 'Exactly-once delivery supported',
  job_ok: 'Usable in Job DAG configs',
  mtls: 'Mutual TLS support',
  stream_ok: 'Usable in Stream configs',
  tls: 'TLS support',
  wal: 'Write-ahead log durability',
};

function capDescription(cap: string): string {
  return CAP_DESCRIPTION[cap] ?? cap;
}

export default function ComponentExplorer(): ReactNode {
  const {colorMode} = useColorMode();
  const [query, setQuery] = useState('');
  const [kind, setKind] = useState<string>('all');
  const [capability, setCapability] = useState<string>('all');
  const [expanded, setExpanded] = useState<string | null>(null);

  const capabilities = useMemo(() => {
    const set = new Set<string>();
    for (const component of catalog.components) {
      for (const cap of component.capabilities) {
        set.add(cap);
      }
    }
    return [...set].sort();
  }, []);

  const results = useMemo(() => {
    const q = query.trim().toLowerCase();
    return catalog.components.filter((component) => {
      if (kind !== 'all' && component.kind !== kind) {
        return false;
      }
      if (capability !== 'all' && !component.capabilities.includes(capability)) {
        return false;
      }
      if (!q) {
        return true;
      }
      const haystack = [
        component.name,
        component.description,
        ...component.aliases,
        ...component.scenarios,
      ]
        .join(' ')
        .toLowerCase();
      return haystack.includes(q);
    });
  }, [query, kind, capability]);

  return (
    <div className="af-explorer">
      <div className="af-explorer__controls">
        <input
          type="search"
          className="af-explorer__search"
          placeholder={translate({
            id: 'af.explorer.searchPlaceholder',
            message: 'Search components — try 卡夫卡, 向量, window…',
            description: 'Component explorer search placeholder (alias-aware)',
          })}
          aria-label={translate({id: 'af.explorer.searchLabel', message: 'Search components', description: 'Component explorer search aria label'})}
          value={query}
          onChange={(e) => setQuery(e.target.value)}
        />
        <div className="af-explorer__chips" role="group" aria-label="Filter by kind">
          <button
            type="button"
            className={clsx('af-explorer__chip', kind === 'all' && 'af-explorer__chip--active')}
            onClick={() => setKind('all')}>
            {translate({id: 'af.explorer.allKinds', message: 'All kinds', description: 'Explorer kind filter: all'})}
          </button>
          {KINDS.map((k) => (
            <button
              key={k}
              type="button"
              className={clsx('af-explorer__chip', kind === k && 'af-explorer__chip--active')}
              onClick={() => setKind(k)}>
              {kindLabel(k)}
            </button>
          ))}
        </div>
        <div className="af-explorer__chips" role="group" aria-label="Filter by capability">
          <button
            type="button"
            className={clsx('af-explorer__chip', capability === 'all' && 'af-explorer__chip--active')}
            onClick={() => setCapability('all')}>
            {translate({id: 'af.explorer.allCaps', message: 'All capabilities', description: 'Explorer capability filter: all'})}
          </button>
          {capabilities.map((cap) => (
            <button
              key={cap}
              type="button"
              className={clsx('af-explorer__chip', capability === cap && 'af-explorer__chip--active')}
              onClick={() => setCapability(cap)}
              title={capDescription(cap)}>
              {cap}
            </button>
          ))}
        </div>
        <div className="af-explorer__count" aria-live="polite">
          {translate(
            {id: 'af.explorer.count', message: '{count} of {total} components', description: 'Explorer result count'},
            {count: results.length, total: catalog.components.length},
          )}
        </div>
      </div>

      {results.length === 0 ? (
        <p className="af-explorer__empty">
          {translate({
            id: 'af.explorer.empty',
            message: 'No component matches these filters — clear the search or chips.',
            description: 'Explorer empty state',
          })}
        </p>
      ) : (
        <div className="af-explorer__grid">
          {results.map((component) => {
            const key = `${component.kind}/${component.name}`;
            const open = expanded === key;
            return (
              <div key={key} className={clsx('af-explorer__card', open && 'af-explorer__card--open')}>
                <button
                  type="button"
                  className="af-explorer__cardhead"
                  aria-expanded={open}
                  onClick={() => setExpanded(open ? null : key)}>
                  <span className="af-explorer__cardname">
                    {component.name}
                    <span className="af-explorer__cardkind">{kindLabel(component.kind)}</span>
                  </span>
                  <span className="af-explorer__carddesc">{component.description}</span>
                  {component.aliases.length > 0 && (
                    <span className="af-explorer__cardalias">
                      {translate(
                        {id: 'af.explorer.aliases', message: 'aliases: {list}', description: 'Explorer alias pill label'},
                        {list: component.aliases.join(', ')},
                      )}
                    </span>
                  )}
                  <span className="af-explorer__cardcaps">
                    {component.capabilities.map((cap) => (
                      <span key={cap} className="af-explorer__cappill">{cap}</span>
                    ))}
                  </span>
                </button>
                {open && (
                  <div className="af-explorer__cardbody">
                    {component.minimalYaml && (
                      <Highlight
                        theme={colorMode === 'dark' ? themes.dracula : themes.github}
                        code={component.minimalYaml}
                        language="yaml">
                        {({tokens, getLineProps, getTokenProps}) => (
                          <pre className="af-explorer__yaml">
                            <code>
                              {tokens.map((line, i) => (
                                <span key={i} {...getLineProps({line})}>
                                  {line.map((token, k) => (
                                    token.empty ? null : <span key={k} {...getTokenProps({token})} />
                                  ))}
                                  {i < tokens.length - 1 ? '\n' : null}
                                </span>
                              ))}
                            </code>
                          </pre>
                        )}
                      </Highlight>
                    )}
                    {component.props.length > 0 && (
                      <table className="af-explorer__props">
                        <thead>
                          <tr>
                            <th>{translate({id: 'af.explorer.propName', message: 'key', description: 'Explorer config property column'})}</th>
                            <th>{translate({id: 'af.explorer.propType', message: 'type', description: 'Explorer config type column'})}</th>
                            <th>{translate({id: 'af.explorer.propNote', message: 'notes', description: 'Explorer config notes column'})}</th>
                          </tr>
                        </thead>
                        <tbody>
                          {component.props.map((prop) => (
                            <tr key={prop.name}>
                              <td><code>{prop.name}</code></td>
                              <td>{prop.type}</td>
                              <td>
                                {prop.required && (
                                  <span className="af-explorer__req">
                                    {translate({id: 'af.explorer.required', message: 'required', description: 'Explorer required property pill'})}
                                  </span>
                                )}
                                {prop.default != null && <span className="af-explorer__def">default: {String(prop.default)}</span>}
                                {prop.desc && <span className="af-explorer__propdesc">{prop.desc}</span>}
                              </td>
                            </tr>
                          ))}
                        </tbody>
                      </table>
                    )}
                    <a className="af-explorer__link" href={component.href}>
                      {translate({id: 'af.explorer.openRef', message: 'Open reference →', description: 'Explorer deep link to the component page'})}
                    </a>
                  </div>
                )}
              </div>
            );
          })}
        </div>
      )}
    </div>
  );
}
