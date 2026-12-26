import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { fireEvent, render, screen } from '@testing-library/react'
import type { ReactFlowProps } from '@xyflow/react'
import { expect, it, vi } from 'vitest'
import { JobEditor } from './features/job-editor'
import { defaultJobSpec } from './features/job-dag'

vi.mock('@xyflow/react', async (load) => {
  const actual = await load<typeof import('@xyflow/react')>()
  return {
    ...actual,
    ReactFlow: ({ edges, onConnect }: ReactFlowProps) => (
      <>
        <button
          onClick={() =>
            onConnect?.({ source: 'site', target: 'a-log', sourceHandle: null, targetHandle: null })
          }
        >
          Connect second branch
        </button>
        <output data-testid="edge-identifiers">
          {JSON.stringify(edges?.map(({ id, source, target }) => [id, source, target]))}
        </output>
      </>
    ),
  }
})

it('assigns a distinct id when a new link would reuse another branch’s edge id', async () => {
  vi.stubGlobal('fetch', vi.fn().mockResolvedValue({ ok: true, json: async () => [] }))
  try {
    const sources = ['site-a', 'site']
    const sinks = ['log', 'a-log']
    const spec = {
      ...defaultJobSpec('sites'),
      operators: [
        ...sources.map((id) => ({ id, kind: 'source' })),
        ...sinks.map((id) => ({ id, kind: 'sink' })),
      ],
      sources: sources.map((operator_id) => ({
        operator_id,
        input_type: 'generate',
        config: { context: '{}', interval: '1s', batch_size: 1 },
        time: { mode: 'processing_time' },
      })),
      sinks: sinks.map((operator_id) => ({ operator_id, output_type: 'drop', config: {} })),
      edges: [
        { id: 'site-a-log', from: 'site-a', to: 'log' },
        { id: 'site-to-log', from: 'site', to: 'log' },
        { id: 'site-a-log-2', from: 'site-a', to: 'a-log' },
      ],
    }
    render(
      <QueryClientProvider client={new QueryClient()}>
        <JobEditor
          mode="create"
          proposalSpec={{ id: 1, spec }}
          nodes={[]}
          busy={false}
          onClose={vi.fn()}
          onError={vi.fn()}
          onSaved={vi.fn()}
          onRefresh={vi.fn()}
          onAction={async (_label, fn) => {
            await fn()
          }}
        />
      </QueryClientProvider>,
    )
    fireEvent.click(await screen.findByText('Connect second branch'))
    const edges: string[][] = JSON.parse(screen.getByTestId('edge-identifiers').textContent!)
    expect(edges.map(([, source, target]) => [source, target])).toContainEqual(['site', 'a-log'])
    expect(new Set(edges.map(([id]) => id)).size).toBe(edges.length)
    expect(edges.slice(0, 3)).toEqual(spec.edges.map(({ id, from, to }) => [id, from, to]))
  } finally {
    vi.unstubAllGlobals()
  }
})
