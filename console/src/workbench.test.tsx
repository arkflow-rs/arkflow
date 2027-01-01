import { cleanup, fireEvent, render, screen, waitFor } from '@testing-library/react'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { BrowserRouter } from 'react-router'
import type { ReactElement } from 'react'
import { Approvals } from './features/approvals'
import { Audit } from './features/audit'
import { Components } from './features/components'
import { Configuration } from './features/configuration'
import { Events } from './features/events'
import { Users } from './features/users'
import { SearchBox } from './features/workbench'
import type { ControlNode } from './api'

const ok = (body: unknown) => Promise.resolve({ ok: true, json: async () => body })
const page = (items: unknown[]) => ({ items, page: 1, page_size: 50, total: items.length })
const renderPage = (ui: ReactElement, url = '/') => {
  window.history.replaceState({}, '', url)
  return render(
    <QueryClientProvider client={new QueryClient({ defaultOptions: { queries: { retry: false } } })}>
      <BrowserRouter>{ui}</BrowserRouter>
    </QueryClientProvider>,
  )
}
afterEach(() => {
  cleanup()
  vi.unstubAllGlobals()
  window.history.replaceState({}, '', '/')
})

describe('Console menu workspaces', () => {
  it('follows a correlation ID within the selected node and resets pagination', async () => {
    vi.stubGlobal(
      'fetch',
      vi.fn(() =>
        ok(
          page([
            {
              event_type: 'stream.started',
              node_id: 'edge-1',
              stream_id: 'orders',
              outcome: 'succeeded',
              correlation_id: 'trace-42',
              occurred_at_ms: 12,
            },
          ]),
        ),
      ),
    )
    renderPage(<Events />, '/events?node_id=edge-1&page=2&page_size=25')
    fireEvent.click(await screen.findByRole('button', { name: 'trace-42' }))
    await waitFor(() => expect(window.location.search).toContain('correlation_id=trace-42'))
    expect(window.location.search).toContain('node_id=edge-1')
    expect(window.location.search).toContain('page_size=25')
    expect(window.location.search).not.toContain('page=2')
  })

  it('does not offer pages from the previous event filter while the new result loads', async () => {
    let finish!: () => void
    const pending = new Promise<void>((resolve) => {
      finish = resolve
    })
    const requests: string[] = []
    vi.stubGlobal(
      'fetch',
      vi.fn(async (url: string) => {
        const query = new URL(url, window.location.origin).searchParams
        const stream = query.get('stream_id')
        const page = Number(query.get('page'))
        requests.push(`${stream ?? 'all'}:${page}`)
        if (stream) await pending
        return ok({
          page,
          page_size: 25,
          total: stream ? 1 : 51,
          items: [
            {
              event_type: stream ? 'matched event' : 'previous event',
              stream_id: stream ?? 'orders',
              outcome: 'succeeded',
              occurred_at_ms: 100,
            },
          ],
        })
      }),
    )
    renderPage(<Events />, '/events?page=2&page_size=25')
    expect(await screen.findByText('Page 2 of 3')).toBeVisible()
    fireEvent.change(screen.getByRole('searchbox', { name: 'Stream ID' }), {
      target: { value: 'orders' },
    })
    try {
      await waitFor(() => expect(requests).toContain('orders:1'))
      expect(screen.queryByRole('button', { name: 'Next' })).not.toBeInTheDocument()
    } finally {
      finish()
    }
    expect(await screen.findByText('matched event')).toBeVisible()
    expect(requests).toEqual(['all:2', 'orders:1'])
    expect(screen.queryByText(/Page .* of/)).not.toBeInTheDocument()
  })

  it('keeps the space between words while typing an exact audit actor filter', async () => {
    const requestedActors: Array<string | null> = []
    vi.stubGlobal(
      'fetch',
      vi.fn((url: string) => {
        const actor = new URL(url, window.location.origin).searchParams.get('actor')
        requestedActors.push(actor)
        return ok(
          page(
            actor === 'Night Shift'
              ? [
                  {
                    event_id: 7,
                    actor,
                    action: 'job.pause',
                    outcome: 'succeeded',
                    resource_type: 'job',
                    resource_id: 'orders',
                    occurred_at_ms: 91,
                  },
                ]
              : [],
          ),
        )
      }),
    )
    renderPage(<Audit onError={vi.fn()} />)
    const input = await screen.findByRole<HTMLInputElement>('searchbox', { name: 'Actor' })
    for (const key of 'Night Shift') {
      fireEvent.change(input, { target: { value: input.value + key } })
    }
    expect(input).toHaveValue('Night Shift')
    expect(await screen.findByText('job.pause')).toBeVisible()
    expect(new URLSearchParams(window.location.search).get('actor')).toBe('Night Shift')
    expect(requestedActors).not.toContain('Night ')

    fireEvent.change(input, { target: { value: '  Night Shift  ' } })
    fireEvent.blur(input)
    expect(input).toHaveValue('Night Shift')
    expect(requestedActors).not.toContain('  Night Shift  ')
    fireEvent.click(screen.getByRole('button', { name: 'Clear filters' }))
    expect(input).toHaveValue('')
  })

  it('does not offer pages from the previous audit filter while the new result loads', async () => {
    let finish!: () => void
    const pending = new Promise<void>((resolve) => {
      finish = resolve
    })
    const requests: string[] = []
    const timestamp = Date.UTC(2025, 0, 2, 3)
    vi.stubGlobal(
      'fetch',
      vi.fn(async (url: string) => {
        const params = new URL(url, window.location.origin).searchParams
        const actor = params.get('actor')
        const page = Number(params.get('page'))
        requests.push(`${actor ?? 'all'}:${page}`)
        if (actor) await pending
        return ok({
          page,
          page_size: 25,
          total: actor ? 0 : 51,
          items: actor
            ? []
            : [
                {
                  event_id: 35,
                  actor: 'operator',
                  action: 'job.pause',
                  resource_type: 'job',
                  occurred_at_ms: timestamp,
                  outcome: 'succeeded',
                },
              ],
        })
      }),
    )
    renderPage(<Audit onError={vi.fn()} />, '/audit?page=2&page_size=25')
    expect(await screen.findByText('Page 2 of 3')).toBeVisible()
    expect(screen.getByRole('time')).toHaveAttribute('datetime', new Date(timestamp).toISOString())
    fireEvent.change(screen.getByRole('searchbox', { name: 'Actor' }), { target: { value: 'operator-b' } })
    try {
      await waitFor(() => expect(requests).toContain('operator-b:1'))
      expect(screen.queryByRole('button', { name: 'Next' })).not.toBeInTheDocument()
    } finally {
      finish()
    }
    expect(await screen.findByText('No matching audit records.')).toBeVisible()
    expect(requests).toEqual(['all:2', 'operator-b:1'])
  })

  it('keeps the next-page control focused while another audit page loads for the same filter', async () => {
    let finish!: () => void
    const pending = new Promise<void>((resolve) => {
      finish = resolve
    })
    const requests: number[] = []
    vi.stubGlobal(
      'fetch',
      vi.fn(async (url: string) => {
        const params = new URL(url, window.location.origin).searchParams
        const page = Number(params.get('page'))
        requests.push(page)
        if (page === 2) await pending
        return ok({
          page,
          page_size: 25,
          total: 76,
          items: [
            {
              event_id: page,
              actor: 'operator',
              action: page === 2 ? 'job.resume' : 'job.pause',
              resource_type: 'job',
              occurred_at_ms: 91,
              outcome: 'succeeded',
            },
          ],
        })
      }),
    )
    const { container } = renderPage(<Audit onError={vi.fn()} />, '/audit?actor=operator&page_size=25')
    expect(await screen.findByText('Page 1 of 4')).toBeVisible()
    const next = screen.getByRole('button', { name: 'Next' })
    next.focus()
    fireEvent.click(next)
    try {
      await waitFor(() => expect(requests).toContain(2))
      expect(next).toBeInTheDocument()
      expect(next).toHaveFocus()
      expect(screen.getByText('Page 2 of 4')).toBeVisible()
      expect(container.querySelector('.skeleton')).toBeInTheDocument()
      expect(screen.queryByText('job.pause')).not.toBeInTheDocument()
    } finally {
      finish()
    }
    expect(await screen.findByText('job.resume')).toBeVisible()
    expect(next).toHaveFocus()
    expect(requests).toEqual([1, 2])
  })

  it('drops an unfinished separator when the committed filter changes away and back', () => {
    const onChange = vi.fn()
    const search = (value: string) => <SearchBox exact label="Actor" value={value} onChange={onChange} />
    const { rerender } = render(search('A'))
    const input = screen.getByRole('searchbox', { name: 'Actor' })
    input.focus()
    fireEvent.change(input, { target: { value: 'A ' } })
    expect(input).toHaveValue('A ')
    expect(onChange).not.toHaveBeenCalled()
    rerender(search('B'))
    expect(input).toHaveValue('B')
    rerender(search('A'))
    expect(input).toHaveValue('A')
    expect(input).toHaveFocus()

    fireEvent.change(input, { target: { value: ' B ' } })
    expect(onChange).toHaveBeenLastCalledWith('B')
    rerender(search('B'))
    expect(input).toHaveValue(' B ')
    fireEvent.blur(input)
    expect(input).toHaveValue('B')
  })

  it('clears all audit filters, including date bounds from shared links, without changing the node', async () => {
    vi.stubGlobal(
      'fetch',
      vi.fn(() => ok(page([]))),
    )
    renderPage(
      <Audit onError={vi.fn()} />,
      '/audit?node_id=edge-1&actor=alice&action=job.start&from_ms=10&to_ms=15&page=3&page_size=25',
    )
    fireEvent.click(await screen.findByRole('button', { name: 'Clear filters' }))
    await waitFor(() => expect(window.location.search).toBe('?node_id=edge-1&page_size=25'))
  })

  it('exposes recorded audit details without fetching another page or mutating anything', async () => {
    const fetch = vi.fn(() =>
      ok(
        page([
          {
            event_id: 35,
            actor: 'operator',
            action: 'job.pause',
            resource_id: 'cart',
            resource_type: 'job',
            correlation_id: 'trace-9',
            outcome: 'failed',
            failure_code: 'missing_checkpoint',
            occurred_at_ms: 91,
          },
        ]),
      ),
    )
    vi.stubGlobal('fetch', fetch)
    renderPage(<Audit onError={vi.fn()} />)
    const action = await screen.findByText('job.pause')
    expect(screen.getByText('missing_checkpoint')).not.toBeVisible()
    fireEvent.click(action.closest('summary')!)
    expect(screen.getByText('missing_checkpoint')).toBeVisible()
    expect(screen.getByText(/trace-9/)).toBeVisible()
    expect(fetch).toHaveBeenCalledTimes(1)
  })

  it('moves keyboard focus with category selection and derives required fields only from the schema', async () => {
    vi.stubGlobal(
      'fetch',
      vi.fn(() =>
        ok([
          { kind: 'input', name: 'generate', schema: { type: 'object' } },
          {
            kind: 'output',
            name: 'sink',
            schema: {
              type: 'object',
              properties: { topic: { type: 'string' }, enabled: { type: 'boolean' } },
              required: ['topic'],
            },
          },
        ]),
      ),
    )
    renderPage(<Components onError={vi.fn()} />)
    const input = await screen.findByRole('tab', { name: 'input' })
    input.focus()
    fireEvent.keyDown(input, { key: 'ArrowLeft' })
    const output = screen.getByRole('tab', { name: 'output' })
    expect(output).toHaveFocus()
    expect(output).toHaveAttribute('aria-selected', 'true')
    expect(await screen.findByText('Required')).toBeInTheDocument()
    expect(screen.getByText('Optional')).toBeInTheDocument()
    fireEvent.keyDown(output, { key: 'Home' })
    expect(input).toHaveFocus()
    expect(screen.queryByText('Required')).not.toBeInTheDocument()
  })

  it('can filter the Hub configuration targets by label without reading any configuration', async () => {
    const fetch = vi.fn((url: string) => {
      if (url.endsWith('/system')) return ok({ id: 'arkflow-control-hub' })
      throw Error('No node selected: ' + url)
    })
    vi.stubGlobal('fetch', fetch)
    const nodes: ControlNode[] = ['east', 'west'].map((region) => ({
      id: 'edge-' + region,
      version: '1',
      state: 'online',
      labels: { zone: region },
      capabilities: [],
      streams_total: 1,
      streams_running: 1,
      streams_failed: 0,
    }))
    const choose = vi.fn()
    renderPage(<Configuration onError={vi.fn()} nodes={nodes} onSelectNode={choose} />)
    fireEvent.change(await screen.findByRole('searchbox'), { target: { value: 'zone=west' } })
    expect(screen.queryByText('edge-east')).not.toBeInTheDocument()
    fireEvent.click(screen.getByRole('button', { name: /edge-west/ }))
    expect(choose).toHaveBeenCalledWith('edge-west')
    expect(fetch).toHaveBeenCalledTimes(1)
  })

  it('does not open an empty legacy draft object as an editable snapshot', async () => {
    vi.stubGlobal(
      'fetch',
      vi.fn((url: string) =>
        ok(url.endsWith('/configuration') ? { streams: [] } : url.endsWith('/versions') ? [] : {}),
      ),
    )
    renderPage(<Configuration onError={vi.fn()} />)
    const editor = await screen.findByLabelText('Configuration editor')
    await waitFor(() => expect(editor).toHaveValue('{\n  "streams": []\n}'))
    expect(editor).toHaveAttribute('readonly')
    expect(screen.getByRole('button', { name: 'Publish' })).toBeDisabled()
    expect(screen.getByRole('button', { name: 'Save draft' })).toBeDisabled()
  })

  it('does not show an empty approval queue while the server is still loading', async () => {
    vi.stubGlobal(
      'fetch',
      vi.fn(() => new Promise(() => undefined)),
    )
    const { container } = renderPage(<Approvals onError={vi.fn()} />)
    expect(container.querySelector('.skeleton')).toBeInTheDocument()
    expect(container.querySelector('.panel-blank')).not.toBeInTheDocument()
  })

  it('searches user roles and names without accessing credentials', async () => {
    const fetch = vi.fn((url: string) => {
      if (url.endsWith('/users'))
        return ok([
          { user_id: 'alice', display_name: 'Operator A', role: 'operator', scopes: [] },
          { user_id: 'alex', display_name: 'Ops B', role: 'viewer', scopes: [] },
        ])
      throw Error('Unrequested read')
    })
    vi.stubGlobal('fetch', fetch)
    renderPage(<Users onError={vi.fn()} />)
    await screen.findByText('alice')
    fireEvent.change(screen.getByLabelText('Filter by role'), { target: { value: 'viewer' } })
    expect(screen.queryByText('alice')).not.toBeInTheDocument()
    expect(screen.getByText('alex')).toBeVisible()
    fireEvent.change(screen.getByRole('searchbox'), { target: { value: 'operator' } })
    expect(screen.queryByText('alex')).not.toBeInTheDocument()
    fireEvent.click(screen.getByRole('button', { name: 'Clear filters' }))
    expect(screen.getByText('alice')).toBeVisible()
    expect(fetch).toHaveBeenCalledTimes(1)
  })
})
