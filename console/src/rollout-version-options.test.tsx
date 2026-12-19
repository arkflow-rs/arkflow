import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { act, cleanup, fireEvent, render, screen, waitFor } from '@testing-library/react'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { SNAPSHOT_INTERVAL_MS } from './api'
import { Rollouts } from './features/rollouts'

afterEach(() => {
  cleanup()
  vi.useRealTimers()
  vi.unstubAllGlobals()
})

function mount(history: (node: string) => unknown, nodes = ['A', 'B'], canMutate = true) {
  const reads: string[] = []
  const writes: unknown[] = []
  const page = (items: unknown[]) => ({
    items,
    page: 1,
    page_size: 100,
    total: items.length,
  })
  vi.stubGlobal('fetch', async (input: string, init?: RequestInit) => {
    const url = new URL(input, 'http://localhost')
    const path = url.pathname.replace('/api/v1', '')
    if (path === '/nodes') return Response.json(page(nodes.map((id) => ({ id, state: 'online' }))))
    if (path === '/status') return Response.json({ approval_required: false })
    if (path === '/rollouts' && init?.method === 'POST') {
      writes.push(JSON.parse(String(init.body)))
      return Response.json({ rollout_id: 'r1' }, { status: 202 })
    }
    if (path === '/rollouts/r1') {
      return Response.json({ message: 'Still loading' }, { status: 503 })
    }
    const versions = /^\/nodes\/([^/]+)\/configuration\/versions$/.exec(path)
    if (versions) {
      reads.push(path + url.search)
      const local = [{ id: 'agent-only', created_at_ms: 5 }]
      return Response.json(url.searchParams.get('source') === 'hub' ? history(versions[1]) : local)
    }
    return Response.json(page([]))
  })
  const client = new QueryClient({
    defaultOptions: { queries: { retry: false } },
  })
  render(
    <QueryClientProvider client={client}>
      <Rollouts onError={vi.fn()} canMutate={canMutate} />
    </QueryClientProvider>,
  )
  return { reads, writes }
}

const values = () =>
  Array.from(document.querySelectorAll('datalist option'), (el) => el.getAttribute('value'))
const listed = (id: string, applied_at_ms = 1) => ({ id, applied_at_ms })
describe('rollout version suggestions', () => {
  it('suggests only durable Hub IDs and accepts an unlisted published ID', async () => {
    const { reads, writes } = mount((node) =>
      node === 'A'
        ? {
            source: 'hub',
            items: [listed('hub-older'), listed('hub-latest', 10)],
          }
        : [{ id: 'old-agent-id', created_at_ms: 99 }],
    )
    const input = screen.getByRole('combobox', {
      name: 'Configuration version',
    })
    fireEvent.focus(input)
    await waitFor(() => expect(values()).toEqual(['hub-latest', 'hub-older']))
    expect(reads.every((path) => path.endsWith('?source=hub'))).toBe(true)
    fireEvent.change(input, { target: { value: 'hub-unlisted' } })
    fireEvent.click(screen.getByRole('checkbox', { name: /^A/ }))
    fireEvent.click(screen.getByRole('button', { name: 'Create rollout' }))
    await waitFor(() =>
      expect(writes).toEqual([{ config_version: 'hub-unlisted', node_ids: ['A'], batch_size: 1 }]),
    )
  })

  it('refreshes suggestions without SSE, deduplicates publications, and preserves typed input', async () => {
    vi.useFakeTimers()
    let next = false
    mount((node) => ({
      source: 'hub',
      items: node === 'A' ? [listed('same', 2)] : [listed('same', 3), ...(next ? [listed('new', 9)] : [])],
    }))
    const input = screen.getByRole('combobox', {
      name: 'Configuration version',
    })
    fireEvent.focus(input)
    await act(async () => {
      await vi.advanceTimersByTimeAsync(50)
    })
    await act(async () => {
      await vi.advanceTimersByTimeAsync(50)
    })
    expect(values()).toEqual(['same'])
    fireEvent.change(input, { target: { value: 'typed-id' } })
    next = true
    await act(async () => {
      await vi.advanceTimersByTimeAsync(SNAPSHOT_INTERVAL_MS + 50)
    })
    expect(values()).toEqual(['new', 'same'])
    expect(input).toHaveValue('typed-id')
  })

  it('never polls every node; watches at most three and only while the editable input is focused', async () => {
    vi.useFakeTimers()
    const nodes = Array.from({ length: 30 }, (_, index) => 'node-' + index)
    const { reads } = mount((node) => ({ source: 'hub', items: [listed(node)] }), nodes)
    const tick = async (ms: number) => {
      await act(async () => {
        await vi.advanceTimersByTimeAsync(ms)
      })
    }
    await tick(SNAPSHOT_INTERVAL_MS + 10)
    expect(reads).toEqual([])
    const input = screen.getByRole('combobox', { name: 'Configuration version' })
    fireEvent.focus(input)
    await tick(50)
    const expected = nodes.slice(0, 3).map((node) => '/nodes/' + node + '/configuration/versions?source=hub')
    expect(reads).toEqual(expected)
    await tick(SNAPSHOT_INTERVAL_MS + 50)
    expect(reads).toEqual([...expected, ...expected])
    fireEvent.blur(input)
    await tick(SNAPSHOT_INTERVAL_MS * 2)
    expect(reads).toHaveLength(6)
    fireEvent.click(screen.getByRole('checkbox', { name: /^node-29/ }))
    fireEvent.focus(input)
    await tick(50)
    expect(reads.slice(6)).toEqual(['/nodes/node-29/configuration/versions?source=hub'])
  })
  it('does not request version suggestions for a read-only rollout view', async () => {
    const { reads } = mount(() => ({ source: 'hub', items: [] }), ['A'], false)
    await screen.findByRole('checkbox', { name: /^A/ })
    const input = screen.getByRole('combobox', { name: 'Configuration version' })
    expect(input).toBeDisabled()
    fireEvent.focus(input)
    expect(reads).toEqual([])
  })
})
