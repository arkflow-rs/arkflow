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
import clsx from 'clsx';
import type {WasmDag, WasmDagNode} from './wasmClient';

// Compiled-DAG view (SPEC §4.1): renders the REAL `export_dag` payload as
// a vertical TopologyCard chain — the same card family as docs figures
// (SPEC §1.4). Deliberately no state dots: the L1 sandbox compiles but
// never executes, so a green "running" glyph would be a fabricated fact.

const KIND_TAGS: Record<string, string> = {
  source: 'SOURCE',
  map: 'PROCESSOR',
  filter: 'PROCESSOR',
  aggregate: 'AGGREGATE',
  window: 'WINDOW',
  join: 'JOIN',
  sink: 'SINK',
  udf: 'UDF',
};

function orderNodes(dag: WasmDag): {main: WasmDagNode[]; errorLane: WasmDagNode[]} {
  const byId = new Map(dag.nodes.map((node) => [node.id, node]));
  const successors = new Map<string, string[]>();
  for (const edge of dag.edges) {
    successors.set(edge.from, [...(successors.get(edge.from) ?? []), edge.to]);
  }
  const main: WasmDagNode[] = [];
  const errorLane: WasmDagNode[] = [];
  const seen = new Set<string>();
  // Walk from the source in edge order so the chain reads top to bottom.
  const queue = dag.nodes.filter((node) => node.kind === 'source');
  for (const root of queue) {
    if (!seen.has(root.id)) {
      seen.add(root.id);
      (root.meta?.error_sink ? errorLane : main).push(root);
    }
  }
  while (queue.length > 0) {
    const node = queue.shift() as WasmDagNode;
    for (const nextId of successors.get(node.id) ?? []) {
      const next = byId.get(nextId);
      if (!next || seen.has(nextId)) {
        continue;
      }
      seen.add(nextId);
      (next.meta?.error_sink ? errorLane : main).push(next);
      queue.push(next);
    }
  }
  // Anything unreachable stays visible in declaration order — the view
  // must never silently drop a node the engine compiled.
  for (const node of dag.nodes) {
    if (!seen.has(node.id)) {
      (node.meta?.error_sink ? errorLane : main).push(node);
    }
  }
  return {main, errorLane};
}

function nodeMeta(node: WasmDagNode): string {
  const bits: string[] = [];
  // The component name is already the card label for sources/sinks —
  // only surface it here when it adds information.
  if (node.component !== node.label) {
    bits.push(node.component);
  }
  if (node.meta?.stateful) {
    bits.push('stateful');
  }
  if (typeof node.meta?.key_field === 'string') {
    bits.push(`key: ${node.meta.key_field}`);
  }
  return bits.join(' · ');
}

export default function DagView({dag}: {dag: WasmDag}): ReactNode {
  const {main, errorLane} = orderNodes(dag);
  return (
    <div className="af-dagview">
      <div className="af-dagview__chain">
        {main.map((node, i) => (
          <div key={node.id} className="af-dagview__step">
            {i > 0 && <div className="af-topology-edge" aria-hidden="true"><span className="af-topology-edge__line" /></div>}
            <div className={clsx('af-topology-card', 'af-dagview__card')}>
              <div className="af-topology-card__type">{KIND_TAGS[node.kind] ?? node.kind.toUpperCase()}</div>
              <div className="af-topology-card__name">{node.label}</div>
              <div className="af-topology-card__desc">{nodeMeta(node)}</div>
            </div>
          </div>
        ))}
      </div>
      {errorLane.length > 0 && (
        <div className="af-dagview__errorlane">
          <div className="af-dagview__errorlane-title">
            error lane
            {main.length > 0 && <span className="af-dagview__errorlane-arrow" aria-hidden="true">↘</span>}
          </div>
          {errorLane.map((node) => (
            <div key={node.id} className="af-topology-card af-dagview__card af-dagview__card--error">
              <div className="af-topology-card__type">{KIND_TAGS[node.kind] ?? node.kind.toUpperCase()}</div>
              <div className="af-topology-card__name">{node.label}</div>
              <div className="af-topology-card__desc">{nodeMeta(node)}</div>
            </div>
          ))}
        </div>
      )}
    </div>
  );
}
