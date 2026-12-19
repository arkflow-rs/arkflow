import { act, cleanup, render, screen, waitFor, within } from '@testing-library/react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { MemoryRouter } from 'react-router'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { formatTime, type Page, type StreamStatus } from './api'
import { ConfirmProvider } from './features/confirm'
import { Runtime } from './features/runtime'

const key = ['live', 'streams', null]
const stream = (node_id: string, id: string, count: number): StreamStatus => ({
  node_id,
  id,
  state: 'running',
  transition_started_at_ms: 1000,
  metrics: {
    input_batches: 0,
    input_errors: 0,
    input_messages: count,
    input_reconnects: 0,
    output_batches: 0,
    output_errors: 0,
    output_messages: count,
    processing_errors: 0,
    restarts: 7,
  },
})
const snapshot = (a: number, b: number): Page<StreamStatus> => ({
  items: [stream('one:two', 'three', a), stream('one', 'two:three', b)],
  total: 2,
  page: 1,
  page_size: 100,
})

function setup(canOperate: boolean) {
  const client = new QueryClient({
    defaultOptions: { queries: { retry: false, staleTime: Infinity, refetchOnMount: false } },
  })
  client.setQueryData(key, snapshot(10, 100), { updatedAt: 1000 })
  vi.stubGlobal(
    'fetch',
    vi.fn(async () => new Response(JSON.stringify({ items: [], total: 0, page: 1, page_size: 50 }))),
  )
  render(
    <QueryClientProvider client={client}>
      <MemoryRouter>
        <ConfirmProvider>
          <Runtime command={vi.fn()} canOperate={canOperate} />
        </ConfirmProvider>
      </MemoryRouter>
    </QueryClientProvider>,
  )
  return client
}

afterEach(() => {
  cleanup()
  vi.unstubAllGlobals()
})

describe('runtime stream metrics', () => {
  it('samples each successful poll separately for streams whose colon-joined keys would collide', async () => {
    const client = setup(true)
    const rows = within(screen.getByRole('table')).getAllByRole('row').slice(1)
    const cell = (index: number) => within(rows[index]).getAllByRole('cell')[6]
    const sample = (a: number, b: number, updatedAt: number) =>
      act(() => {
        client.setQueryData(key, snapshot(a, b), { updatedAt })
      })

    expect(cell(0)).toHaveTextContent('warming up')
    sample(30, 105, 11000)
    await waitFor(() => expect(cell(0)).toHaveTextContent('2.0/s'))
    expect(cell(1)).toHaveTextContent('0.5/s')

    const prior = client.getQueryData(key)
    sample(30, 105, 21000)
    expect(client.getQueryData(key)).toBe(prior) // TanStack structurally shared the unchanged payload.
    await waitFor(() => expect(cell(0)).toHaveTextContent('0.0/s'))
    expect(cell(1)).toHaveTextContent('0.0/s')

    sample(1, 110, 31000)
    await waitFor(() => expect(cell(0)).toHaveTextContent('warming up'))
    expect(cell(1)).toHaveTextContent('0.5/s')
  })

  it.each([true, false])(
    'matches every metric cell to a header and exposes its value (operator=%s)',
    (canOperate) => {
      setup(canOperate)
      const [header, row] = within(screen.getByRole('table')).getAllByRole('row')
      const headers = within(header).getAllByRole('columnheader')
      const cells = within(row).getAllByRole('cell')
      expect(headers).toHaveLength(canOperate ? 10 : 9)
      expect(cells).toHaveLength(headers.length)
      for (const [index, label, value] of [
        [6, 'Throughput', 'warming up'],
        [7, 'Last change', formatTime(1000)],
        [8, 'Restarts', '7'],
      ] as const) {
        expect(headers[index]).toHaveTextContent(label)
        expect(within(cells[index]).getByText(value).closest('small, [aria-hidden="true"]')).toBeNull()
        expect(cells[index]).toHaveAccessibleName(expect.stringContaining(value))
      }
    },
  )
})
