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
import Translate, {translate} from '@docusaurus/Translate';
import clsx from 'clsx';

import {CONSOLE_SIDEBAR, HERO_STREAMS, STATUS_PAUSED, STATUS_RUNNING, WINDOW_HERO_TITLE} from './content';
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

/**
 * Hero product window: an illustration of the Hub console Streams view.
 * Static by design — the caption says so in every locale.
 */
export function HeroConsoleWindow(): ReactNode {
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
          {CONSOLE_SIDEBAR.map((item, index) => (
            <span
              key={item}
              className={clsx(styles.sideItem, item === 'Streams' && styles.sideActive)}>
              <IconSidebarItem index={index} className={styles.sideIcon} />
              {item}
            </span>
          ))}
        </aside>
        <div className={styles.appMain}>
          <div className={styles.appHead}>
            <h3>
              <Translate id="home.window.hero.tag" description="Streams heading in the console mock">
                {'Streams'}
              </Translate>
            </h3>
            <span className={styles.count}>{HERO_STREAMS.length}</span>
            <span className={styles.appHint}>Hub mode</span>
          </div>
          {HERO_STREAMS.map((stream) => (
            <div key={stream.name} className={styles.srow}>
              <span className={styles.srowName}>{stream.name}</span>
              <span className={styles.srowFlow}>{stream.flow}</span>
              <span className={clsx(styles.status, stream.running ? styles.stRun : styles.stPause)}>
                <i aria-hidden="true" />
                {stream.running ? STATUS_RUNNING : STATUS_PAUSED}
              </span>
            </div>
          ))}
        </div>
      </div>
      <p className={styles.windowCaption}>
        <Translate
          id="home.window.hero.caption"
          description="Caption of the hero console window (Streams view)">
          {
            'Illustrative interface — Streams view. Not live data.'
          }
        </Translate>
      </p>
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

const DAG_NODES = [
  {tag: 'source', name: 'kafka', sub: 'topic · events'},
  {tag: 'window', name: 'tumbling_window', sub: 'event_time · watermark 2s'},
  {tag: 'sink', name: 'iceberg', sub: 'existing table'},
];

/**
 * Hub product window: an illustration of the xyflow Job DAG view plus the
 * fleet status strip.
 */
export function HubWindow(): ReactNode {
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
          role="img"
          aria-label={translate({
            id: 'home.window.hub.dagLabel',
            message:
              'Illustrative Job DAG: a kafka source feeds a tumbling window, which writes to an iceberg sink.',
            description: 'Aria label of the Job DAG illustration',
          })}>
          {DAG_NODES.map((node, index) => (
            // eslint-disable-next-line react/no-array-index-key
            <NodeWithEdge key={node.name} index={index}>
              <div className={styles.dagNode}>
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
              </div>
            </NodeWithEdge>
          ))}
        </div>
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
          <span className={clsx(styles.nodeStatus, styles.nodeStatusOk)}>
            <i aria-hidden="true" />
            hub · primary
          </span>
          <span className={clsx(styles.nodeStatus, styles.nodeStatusOk)}>
            <i aria-hidden="true" />
            agent-1
          </span>
          <span className={clsx(styles.nodeStatus, styles.nodeStatusOk)}>
            <i aria-hidden="true" />
            agent-2
          </span>
          <span className={clsx(styles.nodeStatus, styles.nodeStatusWarn)}>
            <i aria-hidden="true" />
            agent-3 · maintain
          </span>
        </div>
      </div>
      <p className={styles.windowCaption}>
        <Translate
          id="home.window.hub.caption"
          description="Caption of the hub window (Job DAG and fleet view)">
          {'Illustrative interface — Job DAG and fleet view. Not live data.'}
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
