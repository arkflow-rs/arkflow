import { describe, expect, it } from 'vitest'
import { dagToJobSpec, defaultJobSpec, edgeIssue, jobSpecToDag } from './job-dag'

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
  const endpointJob = {
    ...defaultJobSpec('readings'),
    operators: [
      { id: 'in', kind: 'source', config: { __arkflow_processor_parallelism: 2 } },
      {
        id: 'out',
        kind: 'sink',
        config: { __arkflow_on_error: 'drop', __arkflow_operator_label: 'output:stdout' },
      },
    ],
    edges: [{ id: 'in-out', from: 'in', to: 'out' }],
    sources: [
      {
        operator_id: 'in',
        input_type: 'generate',
        config: { context: '{"value":1}', interval: '1s', batch_size: 1 },
        time: { mode: 'processing_time' },
      },
    ],
    sinks: [{ operator_id: 'out', output_type: 'stdout', config: { append_newline: true } }],
  }
  it('keeps operator settings separate when editing input and output bindings', () => {
    // These markers belong to the runtime operators, not the connector editor.
    const { nodes, edges } = jobSpecToDag(endpointJob)
    nodes[0].data.config.batch_size = 4
    nodes[1].data.config.append_newline = false
    const saved = dagToJobSpec(nodes, edges, endpointJob)
    expect(saved.sources[0].config).toEqual({ ...endpointJob.sources[0].config, batch_size: 4 })
    expect(saved.sinks[0].config).toEqual({ append_newline: false })
    expect(saved.operators.map((op: { config: unknown }) => op.config)).toEqual(
      endpointJob.operators.map((op) => op.config),
    )
  })
  it('does not fill an empty connector binding from its operator settings', () => {
    const dropJob = {
      ...endpointJob,
      operators: [
        endpointJob.operators[0],
        { id: 'out', kind: 'sink', config: { __arkflow_on_error: 'drop' } },
      ],
      sinks: [{ operator_id: 'out', output_type: 'drop' }],
    }
    const { nodes, edges } = jobSpecToDag(dropJob)
    expect(nodes[1].data.config).toEqual({})
    const saved = dagToJobSpec(nodes, edges, dropJob)
    expect(saved.sinks[0].config).toEqual({})
    expect(saved.operators[1].config).toEqual({ __arkflow_on_error: 'drop' })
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
  it('does not write a registry type into native configs when saving a DAG', () => {
    const operators = [
      { id: 'merge', kind: 'join', config: { left_key: 'id', right_key: 'id', window_ms: 5000 } },
      {
        id: 'group',
        kind: 'window',
        config: { kind: 'tumbling', size_ms: 1000, timestamp_field: 'ts', key_field: 'id' },
      },
      { id: 'encode', kind: 'map', config: { type: 'arrow_to_json' } },
    ]
    const { nodes, edges } = jobSpecToDag({ operators })
    expect(dagToJobSpec(nodes, edges, { operators }).operators).toEqual(operators)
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
