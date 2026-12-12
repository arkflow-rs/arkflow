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

import {Fragment} from 'react';
import type {ReactNode} from 'react';
import clsx from 'clsx';

// Topology figure family (SPEC §1.4): structured node-edge diagrams
// rendered as cards on the 8px dot-grid canvas — the replacement for
// default-mermaid styling. All components are plain markup + inline SVG,
// no runtime dependencies. Data is a structured JSON array of nodes;
// edges connect consecutive nodes (vertical flow by default).

export interface TopologyNode {
  /** 11px mono uppercase stage tag, e.g. SOURCE / WINDOW / SINK. */
  type?: string;
  /** Component name, 14px mono bold. */
  name: string;
  /** One-line detail, e.g. "topic · events". */
  desc?: string;
  /** State dot rendered in the type row. */
  state?: 'running' | 'probing' | 'alerting' | 'stopped';
  /** Accent the card border (e.g. the sink of the flow). */
  accent?: boolean;
}

const STATE_GLYPHS: Record<NonNullable<TopologyNode['state']>, string> = {
  running: '●',
  probing: '○',
  alerting: '▲',
  stopped: '■',
};

export function StateDot({
  state,
  label,
}: {
  state: NonNullable<TopologyNode['state']>;
  label?: string;
}): ReactNode {
  return (
    <span className={clsx('af-statedot', `af-statedot--${state}`)}>
      <span className="af-statedot__glyph" aria-hidden="true">
        {STATE_GLYPHS[state]}
      </span>
      {label ?? state}
    </span>
  );
}

export function LaneBadge({children}: {children: ReactNode}): ReactNode {
  return <span className="af-lanebadge">{children}</span>;
}

export function TopologyCard({node}: {node: TopologyNode}): ReactNode {
  return (
    <div
      className={clsx('af-topology-card', node.accent && 'af-topology-card--accent')}>
      <div className="af-topology-card__type">
        {node.type}
        {node.state && <StateDot state={node.state} />}
      </div>
      <div className="af-topology-card__name">{node.name}</div>
      {node.desc && <div className="af-topology-card__desc">{node.desc}</div>}
    </div>
  );
}

export function FlowEdge({
  label,
}: {
  label?: string;
}): ReactNode {
  return (
    <div
      className="af-topology-edge"
      role="img"
      aria-label={label ? `flow${label ? `: ${label}` : ''}` : 'flow'}>
      <span className="af-topology-edge__line" />
      {label && <span className="af-topology-edge__label">{label}</span>}
    </div>
  );
}

export interface TopologyProps {
  /** Optional 11px mono uppercase canvas title. */
  title?: string;
  /** Event flow direction; never mixed on one canvas (SPEC §1.4). */
  direction?: 'vertical' | 'horizontal';
  /** Ordered nodes; edges connect consecutive entries. */
  nodes: TopologyNode[];
  /** Optional per-edge labels (n-1 entries). */
  edgeLabels?: string[];
}

export default function Topology({
  title,
  direction = 'vertical',
  nodes,
  edgeLabels,
}: TopologyProps): ReactNode {
  return (
    <figure className="af-topology">
      {title && <figcaption className="af-topology__title">{title}</figcaption>}
      <div
        className={clsx(
          'af-topology__flow',
          direction === 'horizontal' && 'af-topology__flow--horizontal',
        )}>
        {nodes.map((node, i) => (
          <Fragment key={`${node.name}-${i}`}>
            {i > 0 && (
              <FlowEdge label={edgeLabels ? edgeLabels[i - 1] : undefined} />
            )}
            <TopologyCard node={node} />
          </Fragment>
        ))}
      </div>
    </figure>
  );
}
