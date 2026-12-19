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
import Translate, {translate} from '@docusaurus/Translate';
import clsx from 'clsx';

import {CopyButton, ReceiptLine, useReceipt, COPY_FAILED} from './CopyButton';
import {highlight} from './highlight';
import {
  HOME_COMPONENT_GROUPS,
  HOME_COMPONENT_TOTAL,
  ARKFLOW_VERSION,
  STREAM_SAMPLES,
} from './homeData.generated';
import {CONSOLE_SIDEBAR, KIND_LABELS, STATUS_PAUSED, STATUS_RUNNING, WINDOW_HERO_TITLE} from './content';
import {IconSidebarItem} from './icons';
import styles from './home.module.css';

function TrafficDots(): ReactNode {
  return (
    <span className={styles.dots} aria-hidden="true">
      <i />
      <i />
      <i />
    </span>
  );
}

type ViewId =
  | 'overview'
  | 'streams'
  | 'jobs'
  | 'connectors'
  | 'dlq'
  | 'settings';

// Real schema names from the DLQ envelope (docs/docs/build/dead-letter-queues.md);
// row values below are explicitly synthetic samples.
const DLQ_COLUMNS = ['__dlq_operator', '__dlq_error_kind', '__dlq_error_msg'];

const DLQ_SAMPLE_ROWS = [
  {
    operator: 'codec:json',
    errorKind: 'parse_error',
    errorMsg: 'expected value at line 1 column 1',
  },
  {
    operator: 'processor:llm-1',
    errorKind: 'timeout',
    errorMsg: 'request deadline exceeded',
  },
];

// Settings view: real config keys from the engine schema and their sample
// values (same sample job the Hub window shows).
const SETTINGS_SAMPLE = [
  {key: 'durability.enabled', value: 'true'},
  {key: 'checkpoint.interval', value: '30s'},
  {key: 'recovery', value: 'latest_checkpoint'},
  {key: 'ai_copilot', value: 'proposal-only'},
];

/**
 * Hero product window: an illustration of the Hub console. The six sidebar
 * entries switch the main pane between sample views (Streams rows open the
 * real example YAML they map to, in-window — no overlay). Everything shown
 * is static sample data and the caption says so in every locale; there is
 * no fake live metric anywhere.
 */
export function HeroConsoleWindow(): ReactNode {
  const [view, setView] = useState<ViewId>('streams');
  const [openStream, setOpenStream] = useState<number | null>(null);
  const {receipt, show} = useReceipt();

  const selectView = (id: ViewId) => {
    setView(id);
    setOpenStream(null);
  };

  return (
    <div className={clsx(styles.window, styles.heroWindow)}>
      <div className={styles.windowGlow} aria-hidden="true" />
      <div className={styles.winBar}>
        <TrafficDots />
        <span className={styles.winTitle}>{WINDOW_HERO_TITLE}</span>
        <span className={styles.winTag}>
          <Translate id="home.window.hero.tag" description="Tag of the hero console window">
            {'Streams'}
          </Translate>
        </span>
      </div>
      <div className={styles.app}>
        <aside
          className={styles.appSide}
          aria-label={translate({
            id: 'home.window.hero.sideLabel',
            message: 'Console navigation illustration',
            description: 'Aria label of the console sidebar mock',
          })}>
          {CONSOLE_SIDEBAR.map((item, index) => {
            const id = item.toLowerCase() as ViewId;
            const active = view === id && openStream === null;
            return (
              <button
                key={item}
                type="button"
                className={clsx(styles.sideItem, active && styles.sideActive)}
                aria-current={view === id ? 'true' : undefined}
                onClick={() => selectView(id)}>
                <IconSidebarItem index={index} className={styles.sideIcon} />
                {item}
              </button>
            );
          })}
        </aside>
        <div className={styles.appMain}>
          {openStream !== null ? (
            <StreamDetail
              sample={STREAM_SAMPLES[openStream]}
              onBack={() => {
                setOpenStream(null);
                setView('streams');
              }}
              onCopied={(text) => show(text)}
              receipt={receipt}
            />
          ) : (
            <>
              <div className={styles.appHead}>
                <h3>{viewHeadTitle(view)}</h3>
                <span className={styles.count}>
                  {view === 'connectors'
                    ? HOME_COMPONENT_TOTAL
                    : view === 'dlq'
                      ? DLQ_SAMPLE_ROWS.length
                      : view === 'jobs'
                        ? 1
                        : view === 'streams'
                          ? STREAM_SAMPLES.length
                          : view === 'settings'
                            ? SETTINGS_SAMPLE.length
                            : 4}
                </span>
                <span className={styles.appHint}>Hub mode</span>
              </div>
              {view === 'streams' && (
                <>
                  {STREAM_SAMPLES.map((sample, index) => (
                    <button
                      key={sample.id}
                      type="button"
                      className={clsx(styles.srow, styles.srowButton)}
                      onClick={() => setOpenStream(index)}
                      aria-label={translate(
                        {
                          id: 'home.window.hero.streamAria',
                          message: 'Open the config of stream {name}',
                          description: 'Aria label of a stream row in the console mock',
                        },
                        {name: sample.id},
                      )}>
                      <span className={styles.srowName}>{sample.id}</span>
                      <span className={styles.srowFlow}>{sample.flow}</span>
                      <span className={clsx(styles.status, sample.running ? styles.stRun : styles.stPause)}>
                        <i aria-hidden="true" />
                        {sample.running ? STATUS_RUNNING : STATUS_PAUSED}
                      </span>
                    </button>
                  ))}
                  <p className={styles.sampleNote}>
                    <Translate
                      id="home.window.hero.sampleNote"
                      description="Streams view note: rows open the real example configs">
                      {'Sample streams — click a row to see its real config.'}
                    </Translate>
                  </p>
                </>
              )}
              {view === 'overview' && (
                <div className={styles.statGrid}>
                  <div className={styles.statTile}>
                    <b>{HOME_COMPONENT_TOTAL}</b>
                    <span>
                      <Translate id="home.window.hero.stat.components" description="Overview stat: components">
                        {'components'}
                      </Translate>
                    </span>
                  </div>
                  <div className={styles.statTile}>
                    <b>{STREAM_SAMPLES.length}</b>
                    <span>
                      <Translate id="home.window.hero.stat.streams" description="Overview stat: sample streams">
                        {'sample streams'}
                      </Translate>
                    </span>
                  </div>
                  <div className={styles.statTile}>
                    <b>v{ARKFLOW_VERSION}</b>
                    <span>
                      <Translate id="home.window.hero.stat.version" description="Overview stat: engine version">
                        {'engine'}
                      </Translate>
                    </span>
                  </div>
                  <div className={styles.statTile}>
                    <b>4</b>
                    <span>
                      <Translate id="home.window.hero.stat.fleet" description="Overview stat: fleet nodes (sample)">
                        {'fleet nodes (sample)'}
                      </Translate>
                    </span>
                  </div>
                </div>
              )}
              {view === 'jobs' && (
                <div className={styles.jobCard}>
                  <div className={styles.jobCardHead}>
                    <span className={styles.srowName}>sensor-window-job</span>
                    <span className={clsx(styles.status, styles.stRun)}>
                      <i aria-hidden="true" />
                      {STATUS_RUNNING}
                    </span>
                  </div>
                  <p className={styles.jobCardBody}>
                    <Translate
                      id="home.window.hero.jobsBody"
                      description="Jobs view body (sample job summary)">
                      {
                        'One sample Job DAG: kafka source → tumbling window → iceberg sink, checkpointed every 30s.'
                      }
                    </Translate>
                  </p>
                  <div className={styles.tagrow}>
                    <span className={styles.tag}>state: embedded_kv</span>
                    <span className={styles.tag}>checkpoint: 30s</span>
                    <span className={styles.tag}>recovery: latest_checkpoint</span>
                  </div>
                </div>
              )}
              {view === 'connectors' && (
                <div className={styles.statGrid}>
                  {HOME_COMPONENT_GROUPS.map((group) => (
                    <div key={group.kind} className={styles.statTile}>
                      <b>{group.chips.length}</b>
                      <span>{KIND_LABELS[group.kind]}</span>
                    </div>
                  ))}
                </div>
              )}
              {view === 'dlq' && (
                <table className={styles.dlqTable}>
                  <thead>
                    <tr>
                      {DLQ_COLUMNS.map((column) => (
                        <th key={column} scope="col">
                          {column}
                        </th>
                      ))}
                    </tr>
                  </thead>
                  <tbody>
                    {DLQ_SAMPLE_ROWS.map((row) => (
                      <tr key={row.operator}>
                        <td>{row.operator}</td>
                        <td>
                          <span className={clsx(styles.status, styles.stPause)}>{row.errorKind}</span>
                        </td>
                        <td>{row.errorMsg}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              )}
              {view === 'settings' && (
                <ul className={styles.settingsList}>
                  {SETTINGS_SAMPLE.map((entry) => (
                    <li key={entry.key} className={styles.settingsRow}>
                      <code>{entry.key}</code>
                      <span className={styles.settingsValue}>{entry.value}</span>
                    </li>
                  ))}
                </ul>
              )}
            </>
          )}
        </div>
      </div>
      <p className={styles.windowCaption}>
        <Translate
          id="home.window.hero.caption"
          description="Caption of the hero console window (sample views)">
          {
            'Illustrative interface — static sample views. Click around; nothing here is live.'
          }
        </Translate>
      </p>
    </div>
  );
}

function viewHeadTitle(view: ViewId): ReactNode {
  // The sidebar labels double as view headings (illustrative chrome, like
  // the real console; the caption and notes carry the translations).
  const labels: Record<ViewId, string> = {
    overview: 'Overview',
    streams: 'Streams',
    jobs: 'Jobs',
    connectors: 'Connectors',
    dlq: 'DLQ',
    settings: 'Settings',
  };
  return labels[view];
}

/** In-window detail for one sample stream: the real example YAML. */
function StreamDetail({
  sample,
  onBack,
  onCopied,
  receipt,
}: {
  sample: (typeof STREAM_SAMPLES)[number];
  onBack: () => void;
  onCopied: (text: string) => void;
  receipt: string;
}): ReactNode {
  const copiedPrefix = translate({
    id: 'home.receipt.prefix',
    message: 'Copied:',
    description: 'Receipt prefix before the copied payload',
  });
  return (
    <div className={styles.streamDetail}>
      <button type="button" className={styles.backLink} onClick={onBack}>
        <span aria-hidden="true">←</span>{' '}
        <Translate id="home.window.hero.back" description="Back link of the stream detail view">
          {'Streams'}
        </Translate>
      </button>
      <div className={styles.streamDetailHead}>
        <span className={styles.srowName}>{sample.id}</span>
        <span className={styles.srowFlow}>{sample.flow}</span>
        <span className={clsx(styles.status, sample.running ? styles.stRun : styles.stPause)}>
          <i aria-hidden="true" />
          {sample.running ? STATUS_RUNNING : STATUS_PAUSED}
        </span>
      </div>
      <div className={styles.streamCode}>
        <div className={styles.previewCodeHead}>
          <span className={styles.previewCodeFile}>{sample.file}</span>
          <CopyButton
            className={styles.previewCopy}
            text={sample.yaml}
            ariaLabel={translate(
              {
                id: 'home.window.hero.copyStream',
                message: 'Copy the config of stream {name}',
                description: 'Aria label of the stream-detail copy button',
              },
              {name: sample.id},
            )}
            onCopied={() => onCopied(`${copiedPrefix} ${sample.file}`)}
            onFailed={() => onCopied(COPY_FAILED)}
          />
        </div>
        <pre className={styles.streamPre}>
          {/* Repository example file, byte-identical (generated data). */}
          <code dangerouslySetInnerHTML={{__html: highlight(sample.yaml, 'yaml')}} />
        </pre>
        <ReceiptLine receipt={receipt} className={styles.previewReceipt} />
      </div>
    </div>
  );
}

const NODE_KIND_LABELS = {
  source: translate({
    id: 'home.window.hub.node.source',
    message: 'source',
    description: 'DAG node kind: source',
  }),
  window: translate({
    id: 'home.window.hub.node.window',
    message: 'window',
    description: 'DAG node kind: window',
  }),
  sink: translate({
    id: 'home.window.hub.node.sink',
    message: 'sink',
    description: 'DAG node kind: sink',
  }),
};

// Each DAG node points at a real registered component; the detail bar reads
// its description and feature flag straight from the generated inventory.
const DAG_NODES = [
  {tag: 'source', kind: 'input', name: 'kafka', sub: 'topic · events'},
  {tag: 'window', kind: 'buffer', name: 'tumbling_window', sub: 'event_time · watermark 2s'},
  {tag: 'sink', kind: 'output', name: 'iceberg', sub: 'existing table'},
] as const;

// Deterministic fleet rotation: the demo cycles agent maintenance states in
// a fixed order (no failover is simulated, nothing is editable). The first
// frame is server-rendered identically, so hydration stays stable.
const FLEET_ROTATION = [
  ['ok', 'ok', 'ok'],
  ['ok', 'maintain', 'ok'],
  ['ok', 'ok', 'maintain'],
];

/**
 * Hub product window: an illustration of the xyflow Job DAG view plus the
 * fleet status strip. Clicking a DAG node shows that component's real
 * inventory metadata in a fixed detail bar; the fleet strip rotates
 * deterministically and is labeled as a demo.
 */
export function HubWindow(): ReactNode {
  const [selectedNode, setSelectedNode] = useState<number | null>(null);
  const [fleetTick, setFleetTick] = useState(0);

  useEffect(() => {
    if (window.matchMedia('(prefers-reduced-motion: reduce)').matches) return;
    const id = setInterval(() => setFleetTick((tick) => (tick + 1) % FLEET_ROTATION.length), 4000);
    return () => clearInterval(id);
  }, []);

  const node = selectedNode === null ? null : DAG_NODES[selectedNode];
  const selected =
    node === null
      ? undefined
      : HOME_COMPONENT_GROUPS.find((group) => group.kind === node.kind)?.chips.find(
          (chip) => chip.name === node.name,
        );
  const agentStates = FLEET_ROTATION[fleetTick];
  const agentNames = ['agent-1', 'agent-2', 'agent-3'];

  return (
    <div className={clsx(styles.window, styles.hubWindow)}>
      <div className={styles.windowGlow} aria-hidden="true" />
      <div className={styles.winBar}>
        <TrafficDots />
        <span className={styles.winTitle}>arkflow console</span>
        <span className={styles.winTag}>
          <Translate
            id="home.window.hub.tag"
            description="Tag of the hub window: xyflow Job DAG view">
            {'Hub Console · xyflow Job DAG'}
          </Translate>
        </span>
      </div>
      <div className={styles.dagWrap}>
        <div className={styles.dagBar}>
          <span className={styles.dagJob}>sensor-window-job</span>
          <span className={clsx(styles.pill, styles.pillRun)}>
            <i aria-hidden="true" />
            {STATUS_RUNNING}
          </span>
          <span className={styles.pill}>
            <Translate
              id="home.window.hub.parallelism"
              values={{value: '1'}}
              description="DAG bar pill: job parallelism">
              {'parallelism {value}'}
            </Translate>
          </span>
          <span
            className={clsx(styles.pill, styles.pillAi)}
            title={translate({
              id: 'home.window.hub.aiTitle',
              message:
                'Proposal-only. Visible only when the Hub enables ai_copilot.',
              description: 'Tooltip of the AI Copilot pill',
            })}>
            <Translate
              id="home.window.hub.ai"
              description="DAG bar pill: AI copilot status">
              {'AI Copilot · Proposal-only'}
            </Translate>
          </span>
        </div>
        <div
          className={styles.dag}
          role="group"
          aria-label={translate({
            id: 'home.window.hub.dagLabel',
            message:
              'Illustrative Job DAG: a kafka source feeds a tumbling window, which writes to an iceberg sink.',
            description: 'Aria label of the Job DAG illustration',
          })}>
          {DAG_NODES.map((node, index) => (
            // eslint-disable-next-line react/no-array-index-key
            <NodeWithEdge key={node.name} index={index}>
              <button
                type="button"
                className={clsx(styles.dagNode, selectedNode === index && styles.dagNodeActive)}
                aria-pressed={selectedNode === index}
                onClick={() =>
                  setSelectedNode((current) => (current === index ? null : index))
                }>
                <span className={styles.nodeTag}>{NODE_KIND_LABELS[node.tag]}</span>
                <span className={styles.nodeName}>{node.name}</span>
                <span className={styles.nodeSub}>
                  {node.tag === 'sink' ? (
                    <Translate
                      id="home.window.hub.node.sinkSub"
                      description="DAG sink node sub-label: writes existing tables only">
                      {'existing table'}
                    </Translate>
                  ) : (
                    node.sub
                  )}
                </span>
              </button>
            </NodeWithEdge>
          ))}
        </div>
        {selected && node && (
          <div className={styles.dagDetail} role="status">
            <span className={styles.dagDetailName}>{selected.name}</span>
            <span className={styles.dagDetailKind}>{KIND_LABELS[node.kind]}</span>
            {selected.feature && <span className={styles.dagDetailFeature}>{selected.feature}</span>}
            <span className={styles.dagDetailDesc}>{selected.description}</span>
          </div>
        )}
        <div className={styles.dagMeta}>
          <span className={styles.tag}>state: embedded_kv</span>
          <span className={styles.tag}>checkpoint: 30s</span>
          <span className={styles.tag}>recovery: latest_checkpoint</span>
        </div>
        <div className={styles.fleet}>
          <span className={styles.fleetLabel}>
            <Translate id="home.window.hub.fleet" description="Fleet strip label">
              {'Fleet'}
            </Translate>
          </span>
          <span className={styles.fleetDemo}>
            <Translate id="home.window.hub.demo" description="Fleet strip demo marker">
              {'demo'}
            </Translate>
          </span>
          <span className={clsx(styles.nodeStatus, styles.nodeStatusOk)}>
            <i aria-hidden="true" />
            hub · primary
          </span>
          {agentNames.map((name, index) => (
            <span
              key={name}
              className={clsx(
                styles.nodeStatus,
                agentStates[index] === 'ok' ? styles.nodeStatusOk : styles.nodeStatusWarn,
              )}>
              <i aria-hidden="true" />
              {name}
              {agentStates[index] === 'maintain' && ' · maintain'}
            </span>
          ))}
        </div>
      </div>
      <p className={styles.windowCaption}>
        <Translate
          id="home.window.hub.caption"
          description="Caption of the hub window (Job DAG and fleet view)">
          {
            'Illustrative interface — Job DAG and fleet view. Fleet strip is a demo rotation, not live data.'
          }
        </Translate>
      </p>
    </div>
  );
}

/** Vertical edge between DAG nodes (horizontal on desktop, per CSS). */
function NodeWithEdge({index, children}: {index: number; children: ReactNode}): ReactNode {
  return (
    <>
      {index > 0 && <span className={styles.dagEdge} aria-hidden="true" />}
      {children}
    </>
  );
}
