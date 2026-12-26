import type { Edge, Node } from '@xyflow/react'

export type JobSpec = Record<string, any>
export type DagNodeData = {
  label: string
  kind: 'source' | 'processor' | 'sink'
  component: string
  operatorKind?: string
  config: Record<string, any>
  // For endpoints the editable config belongs to the connector binding, not the operator.
  operatorConfig?: unknown
  stateful?: boolean
  key_field?: string
  description?: string
  schema?: any
  example?: any
}
export type DagNode = Node<DagNodeData>

const clone = <T>(value: T): T => structuredClone(value)

// Join and window execute natively, not through the processor registry.
export function usesRegistryProcessor(kind: DagNodeData['kind'], operatorKind?: string): boolean {
  return kind === 'processor' && operatorKind !== 'join' && operatorKind !== 'window'
}

export function jobSpecToDag(spec: JobSpec): { nodes: DagNode[]; edges: Edge[] } {
  const operators = Array.isArray(spec.operators) ? spec.operators : []
  const sources = Array.isArray(spec.sources) ? spec.sources : []
  const sinks = Array.isArray(spec.sinks) ? spec.sinks : []
  const nodes = operators.map((operator: any, index: number) => {
    const source = sources.find((item: any) => item.operator_id === operator.id)
    const sink = sinks.find((item: any) => item.operator_id === operator.id)
    const kind: DagNodeData['kind'] = source ? 'source' : sink ? 'sink' : 'processor'
    // Registry-backed processors are selected by config.type, not by their DAG kind (usually "map").
    const processorType =
      usesRegistryProcessor(kind, operator.kind) && typeof operator.config?.type === 'string'
        ? operator.config.type
        : undefined
    const component = source?.input_type ?? sink?.output_type ?? processorType ?? operator.kind ?? 'processor'
    const config = clone((source ? source.config : sink ? sink.config : operator.config) ?? {})
    return {
      id: operator.id,
      type: 'jobNode',
      position: { x: (index % 3) * 280, y: Math.floor(index / 3) * 150 },
      data: {
        label: operator.id,
        kind,
        component,
        operatorKind: operator.kind,
        config,
        ...(kind !== 'processor' ? { operatorConfig: clone(operator.config) } : {}),
        stateful: operator.stateful,
        key_field: operator.key_field,
      },
    }
  })
  const edges = (Array.isArray(spec.edges) ? spec.edges : []).map((edge: any) => ({
    id: edge.id ?? `${edge.from}-${edge.to}`,
    source: edge.from,
    target: edge.to,
    // The Rust EdgeSpec serde default is `false`: an omitted field must
    // round-trip as false instead of silently becoming true.
    data: { partitioned: edge.partitioned === true },
    label: edge.partitioned === true ? 'partitioned' : undefined,
    animated: false,
  }))
  return { nodes, edges }
}

export function dagToJobSpec(nodes: DagNode[], edges: Edge[], base: JobSpec = {}): JobSpec {
  const sources: any[] = [],
    sinks: any[] = []
  const operators = nodes.map((node) => {
    const data = node.data
    // Start from the base spec's record and override only what the editor
    // models: the stored SourceSpec/SinkSpec carries fields the editor does
    // not render (codec, name, …) that must survive a round-trip instead of
    // being dropped on every save.
    if (data.kind === 'source') {
      const baseSource = base.sources?.find((item: any) => item.operator_id === node.id)
      sources.push({
        ...clone(baseSource ?? {}),
        operator_id: node.id,
        input_type: data.component,
        config: clone(data.config ?? {}),
        time: clone(baseSource?.time ?? { mode: 'processing_time' }),
      })
    }
    if (data.kind === 'sink') {
      const baseSink = base.sinks?.find((item: any) => item.operator_id === node.id)
      sinks.push({
        ...clone(baseSink ?? {}),
        operator_id: node.id,
        output_type: data.component,
        config: clone(data.config ?? {}),
      })
    }
    let config: unknown
    if (data.kind === 'processor') {
      const processor = clone(data.config ?? {})
      if (usesRegistryProcessor(data.kind, data.operatorKind) && !processor.type)
        processor.type = data.component
      config = processor
    } else {
      config = clone(data.operatorConfig === undefined ? {} : data.operatorConfig)
    }
    return {
      id: node.id,
      kind: data.kind === 'processor' ? data.operatorKind || 'map' : data.kind,
      ...(data.stateful ? { stateful: true } : {}),
      // Partitioned edges use the downstream key even for a stateless operator.
      ...(data.key_field ? { key_field: data.key_field } : {}),
      config,
    }
  })
  return {
    ...clone(base),
    operators,
    edges: edges.map((edge) => ({
      id: edge.id,
      from: edge.source,
      to: edge.target,
      partitioned: (edge.data as any)?.partitioned === true,
    })),
    sources,
    sinks,
  }
}

export function edgeIssue(
  nodes: DagNode[],
  edges: Edge[],
  connection: { source: string | null; target: string | null },
): string | undefined {
  if (!connection.source || !connection.target) return 'dag.edge.endpoints'
  if (connection.source === connection.target) return 'dag.edge.self'
  const source = nodes.find((node) => node.id === connection.source)?.data
  const target = nodes.find((node) => node.id === connection.target)?.data
  if (source?.kind === 'sink') return 'dag.edge.sinkOut'
  if (target?.kind === 'source') return 'dag.edge.sourceIn'
  if (edges.some((edge) => edge.source === connection.source && edge.target === connection.target))
    return 'dag.edge.duplicate'
  const adjacency = new Map<string, string[]>()
  for (const edge of edges) adjacency.set(edge.source, [...(adjacency.get(edge.source) ?? []), edge.target])
  adjacency.set(connection.source, [...(adjacency.get(connection.source) ?? []), connection.target])
  const seen = new Set<string>(),
    stack = new Set<string>()
  const visit = (id: string): boolean => {
    if (stack.has(id)) return true
    if (seen.has(id)) return false
    seen.add(id)
    stack.add(id)
    if ((adjacency.get(id) ?? []).some(visit)) return true
    stack.delete(id)
    return false
  }
  if ([...adjacency.keys()].some(visit)) return 'dag.edge.cycle'
  return undefined
}

export function defaultJobSpec(id = 'new-job'): JobSpec {
  return {
    id,
    version: 1,
    parallelism: 1,
    max_parallelism: 128,
    operators: [],
    edges: [],
    sources: [],
    sinks: [],
    state: { backend: 'embedded_kv', namespace: id, format_version: 1 },
    checkpoint: { interval_ms: 30000, retention: 3, object_store_uri: 's3://arkflow-checkpoints/' },
    recovery: 'latest_checkpoint',
  }
}
