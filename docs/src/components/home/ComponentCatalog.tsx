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
import {useEffect, useRef} from 'react';
import Link from '@docusaurus/Link';
import {translate} from '@docusaurus/Translate';
import {
  ArrowRight,
  ArrowUpRight,
  ArrowRightToLine,
  Clock,
  CodeXml,
  Cpu,
  Database,
  FileText,
  Globe,
  Layers,
  Network,
  Search,
  Terminal,
  Zap,
} from 'lucide-react';
import {
  HOME_COMPONENT_GROUPS,
  HOME_COMPONENT_TOTAL,
  type HomeComponent,
  type HomeComponentKind,
} from './homeData.generated';
import {KIND_LABELS} from './content';
import styles from './landing.module.css';

export type CatalogFilter = {kind: HomeComponentKind; query: string};

// Preferences affect presentation only. Components, aliases, counts and
// destinations always come from the same registry as the documentation.
const priority = [
  'kafka',
  'http',
  'mqtt',
  'sql',
  'file',
  'nats',
  'redis',
  'websocket',
  'json_to_arrow',
  'protobuf_to_arrow',
  'batch',
  'vrl',
  'python',
  'llm',
  'iceberg',
  'mongodb',
  'stdout',
  'amqp09',
  'pulsar',
  'generate',
];
const names: Record<string, string> = {
  amqp09: 'AMQP 0.9',
  sql: 'SQL',
  http: 'HTTP',
  mqtt: 'MQTT',
  nats: 'NATS',
  websocket: 'WebSocket',
  iceberg: 'Apache Iceberg',
  influxdb: 'InfluxDB',
  mongodb: 'MongoDB',
  pgvector: 'pgvector',
  stdout: 'stdout',
  json: 'JSON',
  llm: 'LLM',
  vrl: 'VRL',
  arrow_to_protobuf: 'Arrow → Protobuf',
  protobuf_to_arrow: 'Protobuf → Arrow',
  arrow_to_json: 'Arrow → JSON',
  json_to_arrow: 'JSON → Arrow',
  pgvector_search: 'pgvector Search',
  debezium_json: 'Debezium JSON',
  schema_registry: 'Schema Registry',
};

function iconFor(kind: HomeComponentKind, name: string) {
  if (name.endsWith('_window')) return Clock;
  if (
    ['redis', 'iceberg', 'influxdb', 'milvus', 'pgvector', 'qdrant', 'sql', 'mongodb'].includes(
      name,
    )
  )
    return Database;
  if (['http', 'websocket'].includes(name)) return Globe;
  if (['file', 'json', 'protobuf', 'schema_registry'].includes(name)) return FileText;
  if (['mqtt', 'kafka', 'amqp09', 'nats', 'pulsar', 'modbus'].includes(name)) return Network;
  if (['memory', 'batch', 'multiple_inputs'].includes(name)) return Layers;
  if (['llm', 'embedding'].includes(name)) return Cpu;
  if (name.includes('search') || name === 'lookup') return Search;
  if (name === 'generate') return Zap;
  if (name === 'stdout') return Terminal;
  return kind === 'processor' || kind === 'codec' ? CodeXml : ArrowRightToLine;
}

function entry(kind: HomeComponentKind, chip: HomeComponent) {
  const title =
    names[chip.name] ??
    chip.name
      .split('_')
      .map((word) => word[0].toUpperCase() + word.slice(1))
      .join(' ');
  const order = priority.indexOf(chip.name);
  return {
    kind,
    chip,
    title,
    Icon: iconFor(kind, chip.name),
    order: order < 0 ? priority.length : order,
    keywords: [chip.name, title, ...chip.aliases, kind, KIND_LABELS[kind]].join(' ').toLowerCase(),
  };
}
const order: HomeComponentKind[] = ['input', 'processor', 'output', 'buffer', 'codec', 'temporary'];
const groups = [...HOME_COMPONENT_GROUPS].sort(
  (a, b) => order.indexOf(a.kind) - order.indexOf(b.kind),
);
const entries = groups
  .flatMap(({kind, chips}) => chips.map((chip) => entry(kind, chip)))
  .sort((a, b) => a.order - b.order);

export function ComponentCatalog({
  filter,
  setFilter,
}: {
  filter: CatalogFilter;
  setFilter: (next: CatalogFilter) => void;
}): ReactNode {
  const input = useRef<HTMLInputElement>(null);
  const q = filter.query.trim().toLowerCase();
  const matches = entries.filter((e) => (q ? e.keywords.includes(q) : e.kind === filter.kind));
  useEffect(() => {
    const focus = (e: KeyboardEvent) => {
      if (
        e.defaultPrevented ||
        e.isComposing ||
        e.ctrlKey ||
        e.metaKey ||
        e.altKey ||
        e.key !== '/'
      )
        return;
      if (
        e.target instanceof HTMLElement &&
        (e.target.isContentEditable || e.target.closest('input, textarea, select, [role="dialog"]'))
      )
        return;
      e.preventDefault();
      input.current?.focus({preventScroll: true});
      input.current?.scrollIntoView({block: 'center'});
    };
    window.addEventListener('keydown', focus);
    return () => window.removeEventListener('keydown', focus);
  }, []);
  return (
    <section id="components" className={styles.components} aria-labelledby="home-components-title">
      <div className={styles.wrap}>
        <div className={styles.catalogHead}>
          <div>
            <div className={styles.kicker}>
              <Layers aria-hidden="true" />
              {translate({id: 'home.components.kicker', message: 'Component catalog'})}
            </div>
            <h2 id="home-components-title">
              {translate({id: 'home.components.title', message: 'Connect your stack'})}
            </h2>
          </div>
          <div className={styles.searchbar}>
            <Search aria-hidden="true" />
            <input
              ref={input}
              id="home-comp-filter"
              type="search"
              spellCheck={false}
              autoComplete="off"
              aria-label={translate({
                id: 'home.components.filter.label',
                message: 'Search all components',
              })}
              aria-keyshortcuts="/"
              placeholder={translate(
                {id: 'home.components.filter.placeholder', message: 'Search {count} components'},
                {count: String(HOME_COMPONENT_TOTAL)},
              )}
              value={filter.query}
              onChange={(e) => setFilter({...filter, query: e.target.value})}
            />
            <kbd aria-hidden="true">/</kbd>
          </div>
        </div>
        <div
          className={styles.filters}
          role="group"
          aria-label={translate({id: 'home.components.filter.groups', message: 'Component type'})}
        >
          {groups.map(({kind, chips}) => (
            <button
              key={kind}
              type="button"
              aria-pressed={!q && filter.kind === kind}
              onClick={() => setFilter({kind, query: ''})}
            >
              {KIND_LABELS[kind]} <i>{chips.length}</i>
            </button>
          ))}
        </div>
        <span aria-live="polite" className={styles.sr}>
          {translate(
            {id: 'home.components.matches', message: '{count} components found'},
            {count: String(matches.length)},
          )}
        </span>
        <div className={styles.list}>
          {matches.map(({kind, chip, title, Icon}) => (
            <Link
              key={kind + '/' + chip.name}
              to={chip.route}
              aria-label={title + ' · ' + KIND_LABELS[kind]}
            >
              <Icon aria-hidden="true" />
              <span>
                {title}
                {q && <small>{KIND_LABELS[kind]}</small>}
              </span>
              <ArrowUpRight aria-hidden="true" />
            </Link>
          ))}
          {!matches.length && (
            <p className={styles.empty}>
              {translate({id: 'home.components.empty', message: 'No matching components.'})}
              <button
                type="button"
                onClick={() => {
                  setFilter({...filter, query: ''});
                  input.current?.focus();
                }}
              >
                {translate({id: 'home.components.filter.clear', message: 'Clear search'})}
              </button>
            </p>
          )}
        </div>
        <Link to="/docs/components" className={styles.textlink}>
          {translate({id: 'home.components.allDocs', message: 'Browse all component docs'})}
          <ArrowRight aria-hidden="true" />
        </Link>
      </div>
    </section>
  );
}
