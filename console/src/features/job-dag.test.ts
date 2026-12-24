import { describe, expect, it } from 'vitest'
import { dagToJobSpec, edgeIssue, jobSpecToDag } from './job-dag'

describe('Job DAG model', () => {
  const spec = {
    id: 'orders',
    version: 2,
    parallelism: 2,
    max_parallelism: 32,
    operators: [
      { id: 'in', kind: 'source', config: {} },
      { id: 'map', kind: 'map', stateful: true, key_field: 'id', config: { expression: 'x' } },
      { id: 'out', kind: 'sink', config: {} },
    ],
    edges: [
      { id: 'in-map', from: 'in', to: 'map', partitioned: true },
      { id: 'map-out', from: 'map', to: 'out', partitioned: false },
    ],
    sources: [
      {
        operator_id: 'in',
        input_type: 'generate',
        config: { batch_size: 1 },
        time: { mode: 'event_time', timestamp_field: 'ts' },
      },
    ],
    sinks: [{ operator_id: 'out', output_type: 'stdout', config: { pretty: true } }],
    recovery: 'latest_checkpoint',
  }
  it('round-trips persisted JobSpecs without layout state', () => {
    const graph = jobSpecToDag(spec)
    expect(graph.nodes.map((node) => node.data.kind)).toEqual(['source', 'processor', 'sink'])
    expect(dagToJobSpec(graph.nodes, graph.edges, spec)).toMatchObject(spec)
  })
  it('keeps bindings, native operators and untyped processors distinct from registry types', () => {
    const { nodes } = jobSpecToDag({
      operators: [
        { id: 'in', kind: 'source', config: { type: 'not-the-input-binding' } },
        { id: 'join', kind: 'join', config: { type: 'not-a-processor' } },
        { id: 'window', kind: 'window', config: { type: 'not-a-processor' } },
        { id: 'filter', kind: 'filter' },
        { id: 'out', kind: 'sink', config: { type: 'not-the-output-binding' } },
      ],
      sources: spec.sources,
      sinks: spec.sinks,
    })
    expect(nodes.map((node) => node.data.component)).toEqual([
      'generate',
      'join',
      'window',
      'filter',
      'stdout',
    ])
  })
  it('rejects self loops, duplicate and invalid source/sink connections', () => {
    const graph = jobSpecToDag(spec)
    expect(edgeIssue(graph.nodes, graph.edges, { source: 'in', target: 'in' })).toMatch(/dag.edge.self/)
    expect(edgeIssue(graph.nodes, graph.edges, { source: 'in', target: 'map' })).toMatch(/dag.edge.duplicate/)
    expect(edgeIssue(graph.nodes, graph.edges, { source: 'out', target: 'map' })).toMatch(/dag.edge.sinkOut/)
    expect(edgeIssue(graph.nodes, graph.edges, { source: 'map', target: 'in' })).toMatch(/dag.edge.sourceIn/)
  })
  it('rejects graph cycles', () => {
    const graph = jobSpecToDag(spec)
    expect(edgeIssue(graph.nodes, graph.edges, { source: 'out', target: 'in' })).toMatch(/dag.edge.sinkOut/)
    expect(edgeIssue(graph.nodes, graph.edges, { source: 'map', target: 'in' })).toMatch(/dag.edge.sourceIn/)
    const processorOnly = jobSpecToDag({
      ...spec,
      operators: spec.operators.slice(0, 2),
      sources: [],
      sinks: [],
      edges: [{ id: 'in-map', from: 'in', to: 'map', partitioned: true }],
    })
    expect(edgeIssue(processorOnly.nodes, processorOnly.edges, { source: 'map', target: 'in' })).toMatch(
      /cycle/,
    )
  })
})
