import { act, cleanup, fireEvent, render, screen, waitFor } from '@testing-library/react'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { onlineManager, QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { BrowserRouter, Link } from 'react-router'
import type { ReactElement } from 'react'
import { Events } from './features/events'
import { Audit } from './features/audit'
import { Approvals } from './features/approvals'
import { ConfirmProvider } from './features/confirm'
import { Runtime } from './features/runtime'
import { Configuration } from './features/configuration'
import { ActiveUpgradeCard } from './features/jobs'
import { OperationRow } from './features/shared'

// The server wraps list collections in the standard Page envelope and the
// list hooks page through it (fetchAllPages); mocks emulate that shape.
const pageOf = <T,>(items: T[]) => ({
  items,
  page: 1,
  page_size: Math.max(items.length, 50),
  total: items.length,
})
const pathOf = (url: string) => url.split('?')[0]

afterEach(() => {
  cleanup()
  vi.unstubAllGlobals()
  window.history.replaceState({}, '', '/')
})

const renderWithQueries = (
  ui: ReactElement,
  client = new QueryClient({ defaultOptions: { queries: { retry: false } } }),
) =>
  render(
    <QueryClientProvider client={client}>
      <ConfirmProvider>
        <BrowserRouter>{ui}</BrowserRouter>
      </ConfirmProvider>
    </QueryClientProvider>,
  )

describe('server-side lists and role gating', () => {
  it('paginates events through the server and reflects filters in the URL', async () => {
    const fetchMock = vi.fn((url: string) => {
      if (url.includes('/events?')) {
        const params = new URLSearchParams(url.slice(url.indexOf('?') + 1))
        expect(params.get('page')).toBe('2')
        expect(params.get('event_type')).toBe('stream_changed')
        return Promise.resolve({
          ok: true,
          json: async () => ({
            items: [
              {
                event_id: 2,
                event_type: 'stream_changed',
                stream_id: 's-2',
                outcome: 'success',
                occurred_at_ms: 2,
              },
            ],
            page: 2,
            page_size: 50,
            total: 60,
          }),
        })
      }
      throw new Error(`unexpected fetch: ${url}`)
    })
    vi.stubGlobal('fetch', fetchMock)
    window.history.replaceState({}, '', '/events?page=2&event_type=stream_changed')
    renderWithQueries(<Events />)
    expect(await screen.findByText('stream_changed')).toBeTruthy()
    expect(screen.getByText('Page 2 of 2')).toBeTruthy()
    expect(window.location.search).toContain('event_type=stream_changed')
  })

  it('marks cached events stale on a failed refresh and clears the warning after recovery', async () => {
    const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
    const event = {
      event_type: 'stream.started',
      stream_id: 'orders',
      outcome: 'succeeded',
      occurred_at_ms: 1735689600000,
    }
    const fetch = vi
      .fn()
      .mockResolvedValueOnce(new Response(JSON.stringify(pageOf([event]))))
      .mockRejectedValueOnce(new Error('Event refresh unavailable'))
      .mockResolvedValueOnce(
        new Response(JSON.stringify(pageOf([{ ...event, event_type: 'stream.stopped' }]))),
      )
    vi.stubGlobal('fetch', fetch)
    window.history.replaceState({}, '', '/events?stream_id=orders')
    renderWithQueries(<Events />, client)

    expect(await screen.findByText('stream.started')).toBeVisible()
    const refresh = () => client.refetchQueries({ queryKey: ['live', 'events'] })
    await act(refresh)
    expect(await screen.findByText(/Showing the last known state/)).toBeVisible()
    expect(screen.getByText('stream.started')).toBeVisible()
    await act(refresh)
    expect(await screen.findByText('stream.stopped')).toBeVisible()
    expect(screen.queryByText(/Showing the last known state/)).not.toBeInTheDocument()
    expect(window.location.search).toBe('?stream_id=orders')
  })

  it.each([
    { view: 'events', filter: 'stream_id=s-2', total: 51, last: 2, label: 'stream_changed' },
    { view: 'audit', filter: 'resource_id=job-7', total: 1, last: 1, label: 'job.start' },
  ])(
    'fetches the real last $view page when an old link points beyond it',
    async ({ view, filter, total, last, label }) => {
      const pages: number[] = []
      vi.stubGlobal(
        'fetch',
        vi.fn(async (url: string) => {
          const request = new URL(url, window.location.origin)
          const page = Number(request.searchParams.get('page'))
          expect(request.pathname).toMatch(new RegExp('/' + view + '$'))
          expect(request.searchParams.toString()).toContain(filter)
          pages.push(page)
          const row =
            view === 'audit'
              ? { event_id: 1, action: label, resource_type: 'job', resource_id: 'job-7' }
              : { event_id: 1, event_type: label, stream_id: 's-2' }
          return {
            ok: true,
            json: async () => ({
              items: page === last ? [{ ...row, occurred_at_ms: 10, outcome: 'success' }] : [],
              page,
              page_size: 50,
              total,
            }),
          }
        }),
      )
      window.history.replaceState({}, '', `/${view}?page=9&page_size=50&${filter}#records`)
      const historyLength = window.history.length
      renderWithQueries(view === 'audit' ? <Audit onError={() => {}} /> : <Events />)
      expect(await screen.findByText(label)).toBeTruthy()
      expect(pages).toEqual([9, last])
      const params = new URLSearchParams(window.location.search)
      expect(Number(params.get('page') ?? 1)).toBe(last)
      expect(params.get('page_size')).toBe('50')
      expect(window.location.hash).toBe('#records')
      expect(window.history.length).toBe(historyLength)
    },
  )

  it.each([
    { view: 'events', property: 'event_type', cached: false },
    { view: 'audit', property: 'action', cached: true },
  ])(
    'does not redirect $view using a placeholder or stale total while the new page loads',
    async ({ view, property, cached }) => {
      const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
      const target = { page: 3, page_size: 50 }
      // Audit has the destination cached from when it had only a single page;
      // events will use the one-page source filter as its placeholder instead.
      if (cached) client.setQueryData(['audit', target], { ...target, total: 1, items: [] })
      let release!: () => void
      const pending = new Promise<void>((resolve) => {
        release = resolve
      })
      const requests: string[] = []
      vi.stubGlobal(
        'fetch',
        vi.fn(async (url: string) => {
          const params = new URL(url, window.location.origin).searchParams
          const page = Number(params.get('page'))
          const narrow = params.has(property)
          requests.push(narrow ? 'narrow' : 'all:' + page)
          if (!narrow && page === 3) await pending
          const name = narrow ? 'narrow-result' : 'expanded-result'
          const row =
            view === 'audit'
              ? { event_id: 12, action: name, resource_type: 'job', resource_id: 'job-7' }
              : { event_id: 12, event_type: name, stream_id: 's-2' }
          return {
            ok: true,
            json: async () => ({
              items: [{ ...row, occurred_at_ms: 10, outcome: 'success' }],
              page,
              page_size: 50,
              total: narrow ? 1 : 105,
            }),
          }
        }),
      )
      window.history.replaceState({}, '', `/${view}?${property}=narrow`)
      renderWithQueries(
        <>
          <Link to={`/${view}?page=3`}>Open saved page</Link>
          {view === 'audit' ? <Audit onError={() => {}} /> : <Events />}
        </>,
        client,
      )
      expect(await screen.findByText('narrow-result')).toBeTruthy()
      fireEvent.click(screen.getByRole('link', { name: 'Open saved page' }))
      await waitFor(() => expect(requests).toContain('all:3'))
      release()
      expect(await screen.findByText('expanded-result')).toBeTruthy()
      expect(screen.getByText('Page 3 of 3')).toBeTruthy()
      expect(window.location.search).toBe('?page=3')
      expect(requests).toEqual(['narrow', 'all:3'])
    },
  )

  it.each([{ view: 'events' }, { view: 'audit' }])(
    'keeps the bookmarked $view page while an offline refetch is paused',
    async ({ view }) => {
      const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
      const target = { page: 3, page_size: 50 }
      const key = view === 'audit' ? ['audit', target] : ['live', 'events', target]
      client.setQueryData(key, { ...target, total: 1, items: [] })
      const row =
        view === 'audit'
          ? { event_id: 14, action: 'reconnected-row', resource_type: 'job', resource_id: 'job-7' }
          : { event_id: 14, event_type: 'reconnected-row', stream_id: 's-2' }
      const requests: number[] = []
      vi.stubGlobal(
        'fetch',
        vi.fn(async (url: string) => {
          const page = Number(new URL(url, window.location.origin).searchParams.get('page'))
          requests.push(page)
          return {
            ok: true,
            json: async () => ({
              page,
              page_size: 50,
              total: 105,
              items: page === 3 ? [{ ...row, occurred_at_ms: 10, outcome: 'success' }] : [],
            }),
          }
        }),
      )
      const wasOnline = onlineManager.isOnline()
      onlineManager.setOnline(false)
      try {
        window.history.replaceState({}, '', `/${view}?page=3`)
        renderWithQueries(view === 'audit' ? <Audit onError={() => {}} /> : <Events />, client)
        expect(client.getQueryState(key)?.fetchStatus).toBe('paused')
        expect(window.location.search).toBe('?page=3')
        expect(requests).toEqual([])

        await act(async () => {
          onlineManager.setOnline(true)
        })
        expect(await screen.findByText('reconnected-row')).toBeTruthy()
        expect(screen.getByText('Page 3 of 3')).toBeTruthy()
        expect(window.location.search).toBe('?page=3')
        expect(requests).toEqual([3])
      } finally {
        cleanup()
        onlineManager.setOnline(wasOnline)
      }
    },
  )

  it('normalizes an out-of-range page size onto a supported size', async () => {
    const fetchMock = vi.fn((url: string) => {
      if (url.includes('/events?')) {
        const params = new URLSearchParams(url.slice(url.indexOf('?') + 1))
        // The server clamps page_size to 1..=100: asking for 200 would return
        // 100 rows while the page count below assumed 200.
        expect(params.get('page_size')).toBe('100')
        return Promise.resolve({
          ok: true,
          json: async () => ({ items: [], page: 2, page_size: 100, total: 150 }),
        })
      }
      throw new Error(`unexpected fetch: ${url}`)
    })
    vi.stubGlobal('fetch', fetchMock)
    window.history.replaceState({}, '', '/events?page=2&page_size=200')
    renderWithQueries(<Events />)
    expect(await screen.findByText('Page 2 of 2')).toBeTruthy()
  })

  it('clears event filters without dropping the selected node', async () => {
    const fetchMock = vi.fn((url: string) => {
      if (url.includes('/events?'))
        return Promise.resolve({
          ok: true,
          json: async () => ({ items: [], page: 1, page_size: 50, total: 0 }),
        })
      throw new Error(`unexpected fetch: ${url}`)
    })
    vi.stubGlobal('fetch', fetchMock)
    window.history.replaceState(
      {},
      '',
      '/events?node_id=node-a&event_type=stream_changed&page=2&page_size=50',
    )
    renderWithQueries(<Events />)
    fireEvent.click(await screen.findByText('Clear filters'))
    await waitFor(() => expect(window.location.search).not.toContain('event_type'))
    expect(window.location.search).toContain('node_id=node-a')
    expect(window.location.search).not.toContain('page=')
    expect(window.location.search).toContain('page_size=50')
  })

  it('audits with server-side resource filtering instead of a client text filter', async () => {
    const fetchMock = vi.fn((url: string) => {
      if (url.includes('/audit?')) {
        expect(url).toContain('resource_id=job-7')
        return Promise.resolve({
          ok: true,
          json: async () => ({
            items: [
              {
                event_id: 9,
                actor: 'ops',
                action: 'job.start',
                resource_type: 'job',
                resource_id: 'job-7',
                outcome: 'success',
                occurred_at_ms: 5,
              },
            ],
            page: 1,
            page_size: 50,
            total: 1,
          }),
        })
      }
      throw new Error(`unexpected fetch: ${url}`)
    })
    vi.stubGlobal('fetch', fetchMock)
    window.history.replaceState({}, '', '/audit?resource_id=job-7')
    renderWithQueries(<Audit onError={() => {}} />)
    expect(await screen.findByText('job.start')).toBeTruthy()
    expect(window.location.search).toContain('resource_id=job-7')
  })

  it('gates approvals decide buttons when the principal lacks approve_rollouts', async () => {
    const fetchMock = vi.fn((url: string) => {
      if (url.includes('/config-approvals'))
        return Promise.resolve({
          ok: true,
          json: async () =>
            pageOf([
              {
                request_id: 'approval-x',
                requester_id: 'ops',
                config_version_id: 'v1',
                targets: ['node-a'],
                batch_size: 1,
                status: 'pending',
                created_at_ms: 1,
              },
            ]),
        })
      throw new Error(`unexpected fetch: ${url}`)
    })
    vi.stubGlobal('fetch', fetchMock)
    renderWithQueries(<Approvals onError={() => {}} canMutate={false} />)
    const approve = await screen.findByText('Approve')
    expect((approve as HTMLButtonElement).disabled).toBe(true)
    const reject = screen.getByText('Reject')
    expect((reject as HTMLButtonElement).disabled).toBe(true)
  })

  it('does not replace an unloaded webhook set when saving a new subscription', async () => {
    const existing = {
      id: 'old-hook',
      url: 'https://example.com/old',
      event_types: ['rollout.'],
      enabled: false,
    }
    let finishRead!: () => void
    const firstRead = new Promise<void>((resolve) => {
      finishRead = resolve
    })
    const writes: unknown[] = []
    vi.stubGlobal(
      'fetch',
      vi.fn(async (url: string, init?: RequestInit) => {
        if (url.endsWith('/status')) return { ok: true, json: async () => ({ version: 'v' }) }
        if (!url.endsWith('/webhooks')) throw new Error(`unexpected fetch: ${url}`)
        if (init?.method === 'PUT') writes.push(JSON.parse(String(init.body)))
        else await firstRead
        return { ok: true, json: async () => ({ subscriptions: [{ ...existing, has_secret: true }] }) }
      }),
    )
    const { Settings } = await import('./features/settings')
    renderWithQueries(<Settings hubMode={true} />)
    fireEvent.click(await screen.findByRole('button', { name: 'Add subscription' }))
    fireEvent.change(screen.getByLabelText('ID'), { target: { value: 'new-hook' } })
    fireEvent.change(screen.getByLabelText('Endpoint URL'), { target: { value: 'https://example.com/new' } })
    fireEvent.change(screen.getByLabelText('Event type prefixes'), { target: { value: 'node.' } })
    const save = screen.getByRole('button', { name: 'Save set' }) as HTMLButtonElement
    await act(async () => {
      fireEvent.click(save)
    })
    expect(writes).toEqual([])
    expect(save.disabled).toBe(true)
    await act(async () => {
      finishRead()
    })
    await waitFor(() => expect(save.disabled).toBe(false))
    fireEvent.click(save)
    await waitFor(() =>
      expect(writes).toEqual([
        {
          subscriptions: [
            { ...existing, secret: null },
            {
              id: 'new-hook',
              url: 'https://example.com/new',
              event_types: ['node.'],
              enabled: true,
              secret: null,
            },
          ],
        },
      ]),
    )
  })

  it('keeps the webhook add button disabled without manage_webhooks', async () => {
    const fetchMock = vi.fn((url: string) => {
      if (url.endsWith('/webhooks'))
        return Promise.resolve({ ok: true, json: async () => ({ subscriptions: [] }) })
      if (url.endsWith('/status'))
        return Promise.resolve({
          ok: true,
          json: async () => ({ version: 'v', state: 'running', uptime_seconds: 1 }),
        })
      throw new Error(`unexpected fetch: ${url}`)
    })
    vi.stubGlobal('fetch', fetchMock)
    const { Settings } = await import('./features/settings')
    renderWithQueries(<Settings hubMode={true} canManageWebhooks={false} />)
    const add = await screen.findByText('Add subscription')
    expect((add as HTMLButtonElement).disabled).toBe(true)
  })

  it('disables webhook row actions without manage_webhooks', async () => {
    const fetchMock = vi.fn((url: string) => {
      if (url.endsWith('/webhooks'))
        return Promise.resolve({
          ok: true,
          json: async () => ({
            subscriptions: [
              {
                id: 'hook-1',
                url: 'https://example.com/hook',
                event_types: ['rollout'],
                enabled: true,
                created_by: 'ops',
                created_at_ms: 1,
                has_secret: false,
              },
            ],
          }),
        })
      if (url.endsWith('/status'))
        return Promise.resolve({
          ok: true,
          json: async () => ({ version: 'v', state: 'running', uptime_seconds: 1 }),
        })
      throw new Error(`unexpected fetch: ${url}`)
    })
    vi.stubGlobal('fetch', fetchMock)
    const { Settings } = await import('./features/settings')
    renderWithQueries(<Settings hubMode={true} canManageWebhooks={false} />)
    for (const label of ['Test', 'Pause', 'Edit']) {
      const button = await screen.findByText(label)
      expect((button as HTMLButtonElement).disabled).toBe(true)
      expect(button.getAttribute('title')).toContain('manage_webhooks')
    }
  })

  it('keeps rollout actions visible but disabled without manage_rollouts', async () => {
    const rollout = {
      rollout_id: 'r-1',
      config_version_id: 'v1',
      state: 'running',
      batch_size: 1,
      current_batch: 0,
      total_targets: 1,
      created_at_ms: 1,
      updated_at_ms: 1,
    }
    const fetchMock = vi.fn((url: string) => {
      if (pathOf(url).endsWith('/rollouts'))
        return Promise.resolve({ ok: true, json: async () => pageOf([rollout]) })
      if (url.includes('/rollouts/r-1'))
        return Promise.resolve({
          ok: true,
          json: async () => ({ rollout, targets: [{ node_id: 'node-a', state: 'applying' }] }),
        })
      if (url.includes('/audit?'))
        return Promise.resolve({
          ok: true,
          json: async () => ({ items: [], page: 1, page_size: 50, total: 0 }),
        })
      if (url.includes('/nodes?'))
        return Promise.resolve({
          ok: true,
          json: async () => ({ items: [], page: 1, page_size: 50, total: 0 }),
        })
      if (url.endsWith('/status'))
        return Promise.resolve({
          ok: true,
          json: async () => ({ version: 'v', state: 'running', uptime_seconds: 1 }),
        })
      throw new Error(`unexpected fetch: ${url}`)
    })
    vi.stubGlobal('fetch', fetchMock)
    const { Rollouts } = await import('./features/rollouts')
    renderWithQueries(<Rollouts onError={() => {}} canMutate={false} />)
    fireEvent.click(await screen.findByText('r-1'))
    for (const label of ['Pause', 'Cancel', 'Rollback']) {
      const button = await screen.findByText(label)
      expect((button as HTMLButtonElement).disabled).toBe(true)
      expect(button.getAttribute('title')).toContain('manage_rollouts')
    }
  })

  it('does not report zero active operations before reading the selected scope', async () => {
    let release!: () => void
    const pending = new Promise<void>((resolve) => {
      release = resolve
    })
    vi.stubGlobal(
      'fetch',
      vi.fn(async (url: string) => {
        const { pathname, searchParams } = new URL(url, window.location.origin)
        if (pathname.endsWith('/streams')) return { ok: true, json: async () => pageOf([]) }
        expect(pathname).toMatch(/\/operations$/)
        if (searchParams.get('node_id') === 'unavailable') throw new Error('offline')
        await pending
        return { ok: true, json: async () => pageOf([]) }
      }),
    )
    renderWithQueries(
      <>
        <Link to="/runtime?node_id=unavailable">Change scope</Link>
        <Runtime command={async () => {}} />
      </>,
    )
    expect(screen.queryByText('0 active')).not.toBeInTheDocument()
    release()
    expect(await screen.findByText('0 active')).toBeInTheDocument()
    fireEvent.click(screen.getByText('Change scope'))
    expect(await screen.findByText('Data unavailable')).toBeInTheDocument()
    expect(screen.queryByText('0 active')).not.toBeInTheDocument()
  })

  it.each([
    { total: 1, last: 1 },
    { total: 26, last: 2 },
  ])('recovers an old runtime operation link when its last page is $last', async ({ total, last }) => {
    const pages: number[] = []
    vi.stubGlobal(
      'fetch',
      vi.fn(async (url: string) => {
        const { pathname, searchParams } = new URL(url, window.location.origin)
        if (pathname.endsWith('/streams')) return { ok: true, json: async () => pageOf([]) }
        expect(pathname).toMatch(/\/operations$/)
        expect(searchParams.get('state')).toBe('succeeded')
        const page = Number(searchParams.get('page'))
        pages.push(page)
        const operation = { id: 'op-last', operation: 'stream.restart', state: 'succeeded', progress: 100 }
        return {
          ok: true,
          json: async () => ({ page, page_size: 25, total, items: page === last ? [operation] : [] }),
        }
      }),
    )
    window.history.replaceState({}, '', '/runtime?state=succeeded&page=9&page_size=25#history')
    const historyLength = window.history.length
    renderWithQueries(<Runtime command={async () => {}} />)
    expect(await screen.findByText('stream.restart')).toBeTruthy()
    expect(pages).toEqual([9, last])
    const params = new URLSearchParams(window.location.search)
    expect(params.get('page')).toBe(last === 1 ? null : String(last))
    expect(params.get('state')).toBe('succeeded')
    expect(params.get('page_size')).toBe('25')
    expect(window.location.hash).toBe('#history')
    expect(window.history.length).toBe(historyLength)
  })

  it('does not redirect runtime history using an old count while the requested page refreshes', async () => {
    const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
    const target = { page: 3, page_size: 25 }
    client.setQueryData(['live', 'operations', target], { ...target, total: 1, items: [] })
    let release!: () => void
    const pending = new Promise<void>((resolve) => {
      release = resolve
    })
    const pages: number[] = []
    vi.stubGlobal(
      'fetch',
      vi.fn(async (url: string) => {
        const { pathname, searchParams } = new URL(url, window.location.origin)
        if (pathname.endsWith('/streams')) return { ok: true, json: async () => pageOf([]) }
        expect(pathname).toMatch(/\/operations$/)
        const page = Number(searchParams.get('page'))
        pages.push(page)
        await pending
        const row = { id: 'op-new', operation: 'stream.start', state: 'succeeded', progress: 100 }
        return { ok: true, json: async () => ({ page, page_size: 25, total: 51, items: [row] }) }
      }),
    )
    window.history.replaceState({}, '', '/runtime?page=3&page_size=25')
    renderWithQueries(<Runtime command={async () => {}} />, client)
    await waitFor(() => expect(pages).toContain(3))
    release()
    expect(await screen.findByText('stream.start')).toBeTruthy()
    expect(screen.getByText('Page 3 of 3')).toBeTruthy()
    expect(pages).toEqual([3])
  })

  it('carries operation filters and pagination in the URL', async () => {
    const calls: string[] = []
    const fetchMock = vi.fn((url: string) => {
      calls.push(String(url))
      if (url.includes('/operations?'))
        return Promise.resolve({
          ok: true,
          json: async () => ({
            items: [
              {
                id: 'op-1',
                operation: 'stream.start',
                resource_id: 'orders',
                state: 'running',
                progress: 50,
                created_at_ms: 1,
              },
            ],
            page: 2,
            page_size: 25,
            total: 60,
          }),
        })
      if (url.includes('/streams'))
        return Promise.resolve({
          ok: true,
          json: async () => ({ items: [], page: 1, page_size: 50, total: 0 }),
        })
      if (url.includes('/events'))
        return Promise.resolve({
          ok: true,
          json: async () => ({ items: [], page: 1, page_size: 50, total: 0 }),
        })
      throw new Error(`unexpected fetch: ${url}`)
    })
    vi.stubGlobal('fetch', fetchMock)
    window.history.replaceState(
      {},
      '',
      '/runtime?operation=stream.start&state=running&correlation_id=c-1&page=2&page_size=25',
    )
    renderWithQueries(<Runtime command={async () => {}} />)
    expect(await screen.findByText('Page 2 of 3')).toBeTruthy()
    const operationsCall = calls.find((url) => url.includes('/operations?'))
    expect(operationsCall).toContain('operation=stream.start')
    expect(operationsCall).toContain('state=running')
    expect(operationsCall).toContain('correlation_id=c-1')
    expect(operationsCall).toContain('page=2')
    expect(operationsCall).toContain('page_size=25')
  })

  it('fetches operation history for the selected stream independently', async () => {
    const calls: string[] = []
    const fetchMock = vi.fn((url: string) => {
      calls.push(String(url))
      if (url.includes('/operations?')) {
        const params = new URLSearchParams(url.slice(url.indexOf('?') + 1))
        if (params.get('resource_id') === 'orders')
          return Promise.resolve({
            ok: true,
            json: async () => ({
              items: [
                {
                  id: 'op-detail',
                  operation: 'stream.restart',
                  resource_id: 'orders',
                  state: 'succeeded',
                  progress: 100,
                  created_at_ms: 1,
                },
              ],
              page: 1,
              page_size: 10,
              total: 1,
            }),
          })
        return Promise.resolve({
          ok: true,
          json: async () => ({ items: [], page: 1, page_size: 25, total: 0 }),
        })
      }
      if (url.includes('/streams'))
        return Promise.resolve({
          ok: true,
          json: async () => ({
            items: [
              {
                id: 'orders',
                state: 'running',
                metrics: { input_messages: 0, output_messages: 0 },
              },
            ],
            page: 1,
            page_size: 50,
            total: 1,
          }),
        })
      if (url.includes('/events'))
        return Promise.resolve({
          ok: true,
          json: async () => ({ items: [], page: 1, page_size: 50, total: 0 }),
        })
      throw new Error(`unexpected fetch: ${url}`)
    })
    vi.stubGlobal('fetch', fetchMock)
    window.history.replaceState({}, '', '/runtime')
    renderWithQueries(<Runtime command={async () => {}} />)
    fireEvent.click(await screen.findByText('orders'))
    expect(await screen.findByText('stream.restart')).toBeTruthy()
    expect(calls.some((url) => url.includes('/operations?') && url.includes('resource_id=orders'))).toBe(true)
  })

  it('keeps loaded streams available while a separate operation filter loads', async () => {
    const pending: string[] = []
    let release!: () => void
    const delayed = new Promise<void>((resolve) => {
      release = resolve
    })
    const stream = { id: 'orders', state: 'running', metrics: { input_messages: 3, output_messages: 3 } }
    const operation = {
      id: 'op-1',
      operation: 'stream.start',
      resource_id: 'orders',
      state: 'succeeded',
      progress: 100,
      created_at_ms: 1,
    }
    vi.stubGlobal(
      'fetch',
      vi.fn(async (url: string) => {
        const { pathname, searchParams } = new URL(url, window.location.origin)
        if (pathname.endsWith('/streams')) return { ok: true, json: async () => pageOf([stream]) }
        if (pathname.endsWith('/events')) return { ok: true, json: async () => pageOf([]) }
        expect(pathname).toMatch(/\/operations$/)
        const filter = searchParams.get('operation')
        if (filter) {
          pending.push(filter)
          await delayed
        }
        return {
          ok: true,
          json: async () =>
            filter || searchParams.has('resource_id') ? pageOf([]) : { ...pageOf([operation]), total: 101 },
        }
      }),
    )
    window.history.replaceState({}, '', '/runtime')
    renderWithQueries(<Runtime command={async () => {}} />)
    expect(await screen.findByText('stream.start')).toBeInTheDocument()
    expect(await screen.findByText('orders')).toBeInTheDocument()
    expect(screen.getByText(/101 recorded server-side/)).toBeInTheDocument()
    expect(screen.getByText('Page 1 of 3')).toBeInTheDocument()
    try {
      fireEvent.change(screen.getByLabelText('Operation'), { target: { value: 'stream.stop' } })
      await waitFor(() => expect(pending).toContain('stream.stop'))
      expect(screen.queryByText('stream.start')).not.toBeInTheDocument()
      expect(screen.queryByText(/101 recorded server-side/)).not.toBeInTheDocument()
      expect(screen.queryByText('Page 1 of 3')).not.toBeInTheDocument()
      fireEvent.click(screen.getByRole('button', { name: /^orders/ }))
      expect(screen.getByRole('heading', { name: 'orders', hidden: true })).toBeInTheDocument()
    } finally {
      await act(async () => release())
    }
  })

  it('disables operation cancellation without operate', () => {
    renderWithQueries(
      <OperationRow
        operation={{
          id: 'op-1',
          operation: 'stream.start',
          resource_id: 'orders',
          state: 'running',
          progress: 10,
          created_at_ms: 1,
        }}
        canMutate={false}
      />,
    )
    const cancel = screen.getByText('Cancel')
    expect((cancel as HTMLButtonElement).disabled).toBe(true)
    expect(cancel.getAttribute('title')).toContain('operate')
  })

  it('pushes a history entry when paging events', async () => {
    const fetchMock = vi.fn((url: string) => {
      if (url.includes('/events?'))
        return Promise.resolve({
          ok: true,
          json: async () => ({ items: [], page: 1, page_size: 50, total: 150 }),
        })
      throw new Error(`unexpected fetch: ${url}`)
    })
    vi.stubGlobal('fetch', fetchMock)
    window.history.replaceState({}, '', '/events')
    const push = vi.spyOn(window.history, 'pushState')
    renderWithQueries(<Events />)
    fireEvent.click(await screen.findByText('Next'))
    await waitFor(() => expect(push).toHaveBeenCalled())
    push.mockRestore()
  })

  it('disables the open webhook form when manage_webhooks is revoked', async () => {
    const fetchMock = vi.fn((url: string) => {
      if (url.endsWith('/webhooks'))
        return Promise.resolve({ ok: true, json: async () => ({ subscriptions: [] }) })
      if (url.endsWith('/status'))
        return Promise.resolve({
          ok: true,
          json: async () => ({ version: 'v', state: 'running', uptime_seconds: 1 }),
        })
      throw new Error(`unexpected fetch: ${url}`)
    })
    vi.stubGlobal('fetch', fetchMock)
    const { Settings } = await import('./features/settings')
    const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
    const tree = (canManageWebhooks: boolean) => (
      <QueryClientProvider client={client}>
        <ConfirmProvider>
          <BrowserRouter>
            <Settings hubMode={true} canManageWebhooks={canManageWebhooks} />
          </BrowserRouter>
        </ConfirmProvider>
      </QueryClientProvider>
    )
    const view = render(tree(true))
    fireEvent.click(await screen.findByText('Add subscription'))
    expect((screen.getByText('Save set') as HTMLButtonElement).disabled).toBe(false)
    // Revoked mid-edit: the open form must not keep a mutation enabled.
    view.rerender(tree(false))
    const save = screen.getByText('Save set')
    expect((save as HTMLButtonElement).disabled).toBe(true)
    expect(save.getAttribute('title')).toContain('manage_webhooks')
  })

  it('gates approval resubmission on manage_rollouts instead of approve_rollouts', async () => {
    const fetchMock = vi.fn((url: string) => {
      if (url.includes('/config-approvals'))
        return Promise.resolve({
          ok: true,
          json: async () =>
            pageOf([
              {
                request_id: 'approval-r',
                requester_id: 'ops',
                config_version_id: 'v1',
                targets: ['node-a'],
                batch_size: 1,
                status: 'rejected',
                created_at_ms: 1,
              },
            ]),
        })
      throw new Error(`unexpected fetch: ${url}`)
    })
    vi.stubGlobal('fetch', fetchMock)
    // canMutate (approve_rollouts) is held, but resubmission is a submission
    // the Hub enforces as manage_rollouts: it must gate on that alone.
    renderWithQueries(<Approvals onError={() => {}} canMutate={true} canSubmit={false} />)
    const resubmit = await screen.findByText('Resubmit')
    expect((resubmit as HTMLButtonElement).disabled).toBe(true)
  })
})

describe('denied controls stay visible and name the permission', () => {
  it('renders upgrade lifecycle actions disabled with the required permission instead of hiding them', () => {
    const upgrade = {
      upgrade_id: 'up-1',
      job_id: 'orders',
      from_version: 1,
      to_version: 2,
      phase: 'verifying',
      savepoint_id: 'sp-1',
      phase_deadline_at_ms: 1,
      savepoint_retries: 0,
      verify_timeout_ms: 1,
      actor: null,
    }
    renderWithQueries(
      <ActiveUpgradeCard
        job={{ job_id: 'orders' } as never}
        upgrade={upgrade as never}
        canMutate={false}
        busy={false}
        onAction={vi.fn()}
        onDone={vi.fn()}
      />,
    )
    for (const name of ['Pause', 'Roll back', 'Cancel']) {
      const button = screen.getByRole('button', { name })
      expect(button).toBeDisabled()
      expect(button).toHaveAttribute('title', 'Requires the operate permission')
    }
  })

  it('keeps the publish control disabled with the required permission for a viewer', async () => {
    const fetchMock = vi.fn((url: string) => {
      if (url.endsWith('/configuration/draft'))
        return Promise.resolve({
          ok: true,
          json: async () => ({ format: 'json', content: '{"streams":[]}' }),
        })
      if (url.includes('/configuration/versions')) return Promise.resolve({ ok: true, json: async () => [] })
      if (url.endsWith('/configuration'))
        return Promise.resolve({ ok: true, json: async () => ({ streams: [] }) })
      if (url.endsWith('/system'))
        return Promise.resolve({
          ok: true,
          json: async () => ({ id: 'local', capabilities: [], principal: null }),
        })
      return Promise.resolve({ ok: true, json: async () => [] })
    })
    vi.stubGlobal('fetch', fetchMock)
    renderWithQueries(<Configuration onError={() => {}} canMutate={false} />)
    await screen.findByDisplayValue('{"streams":[]}')
    const publish = screen.getByRole('button', { name: 'Publish' })
    expect(publish).toBeDisabled()
    expect(publish).toHaveAttribute('title', 'Requires the configure permission')
    // Clicking a disabled control dispatches nothing; assert no apply call.
    fireEvent.click(publish)
    expect(fetchMock.mock.calls.some(([url]) => String(url).endsWith('/configuration/apply'))).toBe(false)
  })
})
