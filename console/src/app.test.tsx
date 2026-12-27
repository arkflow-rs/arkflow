import { cleanup, fireEvent, render, screen, waitFor, within } from '@testing-library/react'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { App } from './app'

const fetchMock = vi.fn()
const page = (items: unknown[]) => ({ items, page: 1, page_size: items.length || 50, total: items.length })
beforeEach(() => {
  fetchMock.mockReset()
  globalThis.fetch = fetchMock
  window.history.replaceState(null, '', '/')
  fetchMock.mockImplementation((url: string) =>
    Promise.resolve({
      ok: true,
      json: async () => {
        if (url.endsWith('/system'))
          return {
            version: 'test',
            state: 'running',
            uptime_seconds: 4,
            streams_total: 1,
            streams_running: 1,
            streams_failed: 0,
            capabilities: [],
          }
        if (url.includes('/nodes?'))
          return page([
            {
              id: 'local-node',
              role: 'standalone',
              version: 'test',
              state: 'running',
              capabilities: [],
              streams_total: 1,
              streams_running: 1,
              streams_failed: 0,
            },
          ])
        if (url.includes('/streams'))
          return page([
            {
              id: 'orders',
              state: 'running',
              metrics: { input_messages: 3, output_messages: 2 },
              last_error: undefined,
            },
          ])
        return page([])
      },
    }),
  )
})
afterEach(() => {
  cleanup()
  vi.restoreAllMocks()
})

describe('console application', () => {
  it('keeps a nonempty Hub candidate on cancel and switches only on explicit discard', async () => {
    window.history.replaceState(null, '', '/configuration?node_id=node-a')
    fetchMock.mockImplementation(async (url: string) => ({
      ok: true,
      json: async () => {
        if (url.endsWith('/system')) return { id: 'arkflow-control-hub', capabilities: [] }
        if (url.includes('/nodes?')) return page(['node-a', 'node-b'].map((id) => ({ id, state: 'online' })))
        if (url.includes('/configuration/versions'))
          return url.includes('source=hub') ? { source: 'agent' } : []
        if (url.endsWith('/configuration')) return { streams: [] }
        return page([])
      },
    }))
    render(<App />)
    const select = screen.getByLabelText('Compute node')
    const switchTo = (target: string) => fireEvent.change(select, { target: { value: target } })
    const editor = () => screen.getByLabelText('Configuration editor')
    const open = () => screen.findByRole('button', { name: 'New blank YAML' })
    fireEvent.click(await open())
    const yaml = '# my draft\nstreams: []\n'
    fireEvent.change(editor(), { target: { value: yaml } })
    switchTo('node-b')
    let dialog = await screen.findByRole('alertdialog')
    expect(dialog).toHaveAccessibleName('Discard the unsaved configuration for node-a and switch nodes?')
    expect(window.location.search).toBe('?node_id=node-a')
    fireEvent.click(within(dialog).getByText('Keep editing'))
    expect(editor()).toHaveValue(yaml)
    expect(select).toHaveValue('node-a')
    switchTo('')
    dialog = await screen.findByRole('alertdialog')
    fireEvent.click(within(dialog).getByText('Discard and switch'))
    expect(await screen.findByText('Select a configuration target')).toBeVisible()
    expect(select).toHaveValue('')
    expect(window.location.search).toBe('')
    switchTo('node-b')
    fireEvent.click(await open())
    // An untouched blank candidate has nothing to lose. No extra prompt.
    switchTo('node-a')
    expect(await open()).toBeVisible()
    expect(window.location.search).toBe('?node_id=node-a')
    expect(editor()).not.toHaveValue(yaml)
    expect(screen.queryByRole('alertdialog')).not.toBeInTheDocument()
    expect(fetchMock.mock.calls.every(([, init]) => !init?.method || init.method === 'GET')).toBe(true)
  })

  it('guards dirty sidebar navigation without publishing or persisting the candidate', async () => {
    window.history.replaceState(null, '', '/configuration?node_id=node-a')
    fetchMock.mockImplementation(async (url: string) => ({
      ok: true,
      json: async () => {
        if (url.endsWith('/system')) return { id: 'arkflow-control-hub', capabilities: [] }
        if (url.includes('/nodes?')) return page([{ id: 'node-a', state: 'online' }])
        if (url.includes('/configuration/versions'))
          return url.includes('source=hub') ? { source: 'agent' } : []
        if (url.endsWith('/configuration')) return { streams: [] }
        return page([])
      },
    }))
    render(<App />)
    const newYaml = () => screen.findByRole('button', { name: 'New blank YAML' })
    const editor = () => screen.getByLabelText('Configuration editor')
    const events = () => screen.getByRole('link', { name: 'Events' })
    const unloadIsBlocked = () => !window.dispatchEvent(new Event('beforeunload', { cancelable: true }))
    fireEvent.click(await newYaml())
    expect(unloadIsBlocked()).toBe(false)
    const yaml = '# customer shape\nstreams: []\n'
    fireEvent.change(editor(), { target: { value: yaml } })
    expect(unloadIsBlocked()).toBe(true)
    fireEvent.click(events())
    const dialog = await screen.findByRole('alertdialog')
    expect(dialog).toHaveAccessibleName('Discard the unsaved configuration for node-a and leave this page?')
    fireEvent.click(within(dialog).getByText('Keep editing'))
    expect(editor()).toHaveValue(yaml)
    expect(window.location.pathname).toBe('/configuration')
    fireEvent.click(events())
    fireEvent.click(within(await screen.findByRole('alertdialog')).getByText('Discard and leave'))
    await waitFor(() => expect(window.location.pathname).toBe('/events'))
    expect(window.location.search).toBe('?node_id=node-a')
    expect(unloadIsBlocked()).toBe(false)
    fireEvent.click(screen.getByRole('link', { name: 'Configuration' }))
    fireEvent.click(await newYaml())
    expect(editor()).not.toHaveValue(yaml)
    fireEvent.click(events())
    await waitFor(() => expect(window.location.pathname).toBe('/events'))
    expect(screen.queryByRole('alertdialog')).toBeNull()
    expect(fetchMock.mock.calls.every(([, init]) => !init?.method || init.method === 'GET')).toBe(true)
  })

  it('renders dashboard state and stream metrics', async () => {
    render(<App />)
    expect(await screen.findByText('Fleet health')).toBeInTheDocument()
    expect(fetchMock).toHaveBeenCalledWith(
      expect.stringContaining('/nodes?page=1&page_size=100'),
      expect.objectContaining({
        headers: expect.objectContaining({ 'X-Correlation-ID': expect.any(String) }),
      }),
    )
    fireEvent.click(screen.getByText('Streams', { selector: 'a' }))
    expect(screen.getByText(/3 input messages/)).toBeInTheDocument()
  })

  it('drills into failed streams with the selected node, while read-only users get no lifecycle buttons', async () => {
    window.history.replaceState(null, '', '/?node_id=node-a')
    fetchMock.mockImplementation((url: string) =>
      Promise.resolve({
        ok: true,
        json: async () => {
          if (url.endsWith('/system'))
            return {
              version: 'test',
              state: 'running',
              capabilities: ['fleet_aggregation'],
              principal: { id: 'reader', roles: ['viewer'], actions: ['read'] },
            }
          if (url.includes('/nodes?'))
            return page([
              { id: 'node-a', state: 'online', streams_running: 1, streams_total: 2, streams_failed: 1 },
            ])
          if (url.includes('/streams?'))
            return page([
              { id: 'orders', node_id: 'node-a', state: 'failed', metrics: {} },
              { id: 'normal', node_id: 'node-a', state: 'running', metrics: {} },
            ])
          return page([])
        },
      }),
    )
    render(<App />)
    const link = await screen.findByRole('link', { name: '1 failed' })
    expect(link).toHaveAttribute('href', '/runtime?node_id=node-a&stream_state=failed')
    fireEvent.click(link)
    expect(await screen.findByText('orders')).toBeInTheDocument()
    expect(screen.queryByText('normal')).not.toBeInTheDocument()
    expect(screen.queryByRole('button', { name: 'Start' })).not.toBeInTheDocument()
    expect(screen.getByText('Read only')).toBeInTheDocument()
    fireEvent.change(screen.getByLabelText('Stream state'), { target: { value: 'all' } })
    expect(await screen.findByText('normal')).toBeInTheDocument()
    expect(window.location.search).toBe('?node_id=node-a')
  })

  it('requires confirmation before lifecycle commands', async () => {
    render(<App />)
    fireEvent.click(screen.getByText('Streams', { selector: 'a' }))
    await screen.findByText('orders')
    fireEvent.click(screen.getByRole('button', { name: 'Stop' }))
    const dialog = await screen.findByRole('alertdialog')
    fireEvent.click(within(dialog).getByRole('button', { name: 'Cancel' }))
    await waitFor(() =>
      expect(fetchMock).not.toHaveBeenCalledWith(expect.stringContaining('/stop'), expect.anything()),
    )
  })

  it('keeps redacted configuration values as display-only content', async () => {
    fetchMock.mockImplementation((url: string) =>
      Promise.resolve({
        ok: true,
        json: async () => {
          if (url.endsWith('/system'))
            return {
              version: 'test',
              state: 'running',
              uptime_seconds: 4,
              streams_total: 0,
              streams_running: 0,
              streams_failed: 0,
              capabilities: [],
            }
          if (url.includes('/nodes?')) return page([])
          if (url.includes('/configuration')) return {}
          return page([])
        },
      }),
    )
    render(<App />)
    fireEvent.click(screen.getByText('Configuration', { selector: 'a' }))
    // The page waits for /system to decide local vs Hub mode before loading.
    expect(await screen.findByLabelText('Configuration editor')).toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Publish' })).toBeDisabled()
    expect(screen.queryByText('api_token')).not.toBeInTheDocument()
  })

  it('does not claim a retained or healthy snapshot when the first read fails', async () => {
    fetchMock.mockRejectedValue(new Error('connection refused'))
    render(<App />)
    expect(await screen.findByText('No control plane snapshot yet')).toBeInTheDocument()
    expect(screen.getByText(/connection refused/i)).toBeInTheDocument()
    expect(
      screen.queryByText(/last known state|all nodes healthy|all online|no failures reported/i),
    ).not.toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Try again' })).toBeEnabled()
  })

  it('keeps the initial authentication challenge separate from data failures', async () => {
    fetchMock.mockImplementation((url: string) =>
      Promise.resolve({
        ok: url.endsWith('/auth/oidc/status'),
        status: url.endsWith('/auth/oidc/status') ? 200 : 401,
        headers: new Headers(),
        json: async () =>
          url.endsWith('/auth/oidc/status')
            ? { login_enabled: false, authenticated: false }
            : { code: 'unauthorized', message: 'Authentication required' },
      }),
    )
    render(<App />)
    expect(await screen.findByTestId('runtime-token-prompt')).toBeInTheDocument()
    await waitFor(() => expect(screen.queryByText('Fleet health')).not.toBeInTheDocument())
    expect(screen.queryByText(/last known state|no control plane snapshot/i)).not.toBeInTheDocument()
  })

  it('keeps the visible fleet page when more nodes need attention after a refresh', async () => {
    const fallback = fetchMock.getMockImplementation()!
    let issues = 7
    fetchMock.mockImplementation((url: string, init?: RequestInit) => {
      if (!url.includes('/nodes?')) return fallback(url, init)
      return Promise.resolve({
        ok: true,
        json: async () =>
          page(
            Array.from({ length: 7 }, (_, i) => ({
              id: `node-${i + 1}`,
              state: i < issues ? 'offline' : 'online',
              streams_total: 0,
              streams_running: 0,
              streams_failed: 0,
            })),
          ),
      })
    })
    render(<App />)
    fireEvent.click(await screen.findByRole('button', { name: 'Needs attention 7' }))
    fireEvent.click(screen.getByRole('button', { name: 'Next' }))
    const name = (id: string) => screen.queryByText(id, { selector: '.node-name' })
    expect(name('node-7')).toBeVisible()

    issues = 6
    fireEvent.click(screen.getByRole('button', { name: 'Refresh' }))
    await screen.findByRole('button', { name: 'Needs attention 6' })
    expect(name('node-1')).toBeVisible()
    expect(name('node-7')).toBeNull()

    issues = 7
    fireEvent.click(screen.getByRole('button', { name: 'Refresh' }))
    await screen.findByRole('button', { name: 'Needs attention 7' })
    expect(screen.getByText(/^Page \d+ of 2$/)).toHaveTextContent('Page 1 of 2')
    expect(name('node-1')).toBeVisible()
    expect(name('node-7')).toBeNull()
  })

  it('counts a running standalone node as reachable and avoids Hub-only links', async () => {
    render(<App />)
    expect(await screen.findByText('All online')).toBeInTheDocument()
    expect(screen.queryByRole('link', { name: 'Jobs' })).not.toBeInTheDocument()
    expect(screen.queryByText(/1 need attention/)).not.toBeInTheDocument()
  })

  it('explains a standby Hub instead of the generic stale banner', async () => {
    fetchMock.mockImplementation(() =>
      Promise.resolve({
        ok: false,
        status: 503,
        json: async () => ({
          code: 'hub_standby',
          message: 'This Hub instance is a standby',
          correlation_id: 'c-1',
        }),
      }),
    )
    render(<App />)
    expect(await screen.findByText(/standby and does not hold the control-plane lease/i)).toBeInTheDocument()
    expect(screen.queryByText(/last known state/i)).toBeNull()
  })

  it('shows standalone stream counters without treating the Prometheus scrape endpoint as JSON', async () => {
    const response = (body: unknown) => Response.json(body)
    fetchMock.mockImplementation(async (url: string) => {
      if (url.endsWith('/system'))
        return response({ id: 'arkflow-control-plane', state: 'running', capabilities: ['single_node'] })
      if (url.includes('/metrics'))
        return new Response('arkflow_control_plane_ready 1\n', {
          headers: { 'Content-Type': 'text/plain; version=0.0.4' },
        })
      if (url.includes('/streams?'))
        return response(
          page([
            {
              id: 'orders',
              state: 'running',
              metrics: { input_messages: 3, output_messages: 0, restarts: 2 },
            },
            { id: 'returns', state: 'running', metrics: { input_messages: 4, output_messages: 0 } },
          ]),
        )
      return response(page([]))
    })
    render(<App />)
    const label = await screen.findByTitle('input_messages')
    expect(label.parentElement?.querySelector('strong')).toHaveTextContent(/^7$/)
    expect(screen.getByTitle('output_messages').parentElement?.querySelector('strong')).toHaveTextContent(
      /^0$/,
    )
    expect(screen.queryByTitle('restarts')).toBeNull()
    expect(screen.queryByText(/last known state/i)).toBeNull()
    expect(fetchMock.mock.calls.some(([url]) => String(url).includes('/metrics'))).toBe(false)
  })

  it('renders HA leadership and JSON metrics in Hub mode', async () => {
    fetchMock.mockImplementation((url: string) =>
      Promise.resolve({
        ok: true,
        json: async () => {
          if (url.endsWith('/system'))
            return {
              id: 'arkflow-control-hub',
              version: 'hub',
              state: 'running',
              node_count: 1,
              stream_count: 0,
              active_operations: 0,
              capabilities: [],
              ha: { enabled: true, role: 'leader', epoch: 3, transitions: 1 },
            }
          if (url.endsWith('/status'))
            return {
              version: 'hub',
              state: 'running',
              uptime_seconds: 9,
              streams_total: 2,
              streams_running: 1,
              streams_failed: 1,
            }
          if (url.includes('/metrics'))
            return {
              items: [{ node_id: 'n1', metrics: { input_batches: 5 } }],
              aggregate: { input_batches: 5 },
            }
          if (url.includes('/nodes?'))
            return page([
              {
                id: 'n1',
                version: 'agent',
                state: 'online',
                capabilities: [],
                streams_total: 2,
                streams_running: 1,
                streams_failed: 1,
              },
            ])
          return page([])
        },
      }),
    )
    const { LocaleProvider } = await import('./i18n')
    render(
      <LocaleProvider>
        <App />
      </LocaleProvider>,
    )
    expect(await screen.findByText(/HA: leader · epoch 3/)).toBeInTheDocument()
    expect(await screen.findByText('input batches')).toBeInTheDocument()
    const language = screen.getByRole('combobox', { name: 'Language' })
    fireEvent.change(language, { target: { value: 'zh' } })
    try {
      expect(await screen.findByText('高可用：主 Hub · 纪元 3')).toBeInTheDocument()
    } finally {
      fireEvent.change(language, { target: { value: 'en' } })
    }
    await waitFor(() =>
      expect(fetchMock).toHaveBeenCalledWith(
        expect.stringMatching(/\/metrics/),
        expect.objectContaining({
          headers: expect.objectContaining({ Accept: 'application/json' }),
        }),
      ),
    )
  })

  it('selects a node and disables mutations when its lease is stale', async () => {
    fetchMock.mockImplementation((url: string) =>
      Promise.resolve({
        ok: true,
        json: async () => {
          if (url.endsWith('/system'))
            return { version: 'hub', state: 'running', node_count: 1, capabilities: ['fleet_aggregation'] }
          if (url.includes('/nodes?'))
            return page([
              {
                id: 'node-a',
                state: 'stale',
                capabilities: [],
                last_seen_at_ms: Date.now() - 5000,
                lease_expires_at_ms: Date.now() - 1000,
                streams_total: 1,
                streams_running: 1,
                streams_failed: 0,
              },
            ])
          if (url.includes('/streams'))
            return {
              items: [
                {
                  id: 'orders',
                  node_id: 'node-a',
                  state: 'running',
                  metrics: { input_messages: 0, output_messages: 0 },
                },
              ],
              page: 1,
              page_size: 1,
              total: 1,
            }
          return { items: [], page: 1, page_size: 0, total: 0 }
        },
      }),
    )
    render(<App />)
    const selector = await screen.findByLabelText('Compute node')
    await waitFor(() => {
      const select = screen.getByLabelText('Compute node') as HTMLSelectElement
      expect([...select.options].some((option) => option.value === 'node-a')).toBe(true)
    })
    fireEvent.change(selector, { target: { value: 'node-a' } })
    await waitFor(() => expect(window.location.search).toContain('node_id=node-a'))
    expect(await screen.findByText(/mutating actions are disabled/i)).toBeInTheDocument()
    fireEvent.click(screen.getByText('Streams', { selector: 'a' }))
    expect((await screen.findByRole('button', { name: 'Start' })).hasAttribute('disabled')).toBe(true)
  })

  it('shows fleet-wide audit records on the audit page', async () => {
    fetchMock.mockImplementation((url: string) =>
      Promise.resolve({
        ok: true,
        json: async () => {
          if (url.endsWith('/system'))
            return { version: 'hub', state: 'running', node_count: 1, capabilities: ['fleet_aggregation'] }
          if (url.includes('/nodes?')) return page([])
          if (url.includes('/audit'))
            return {
              items: [
                {
                  event_id: 1,
                  action: 'node.drain',
                  actor: 'operator',
                  resource_type: 'node',
                  resource_id: 'node-a',
                  outcome: 'accepted',
                  occurred_at_ms: 1,
                },
              ],
              page: 1,
              page_size: 50,
              total: 1,
            }
          return page([])
        },
      }),
    )
    render(<App />)
    fireEvent.click(screen.getByText('Audit', { selector: 'a' }))
    expect(await screen.findByText('node.drain')).toBeInTheDocument()
    expect(fetchMock).toHaveBeenCalledWith(
      expect.stringContaining('/audit'),
      expect.objectContaining({
        headers: expect.objectContaining({ 'X-Correlation-ID': expect.any(String) }),
      }),
    )
  })

  it('hides Hub-only navigation on a local plane', async () => {
    render(<App />)
    await screen.findByText('Fleet health')
    // The dashboard heading can render before /system identifies the plane.
    await screen.findByText('Local engine')
    for (const label of ['Jobs', 'Rollouts', 'Approvals', 'Audit'])
      expect(screen.queryByText(label, { selector: 'a' })).not.toBeInTheDocument()
    expect(screen.getByText('Streams', { selector: 'a' })).toBeInTheDocument()
  })

  it('explains a Hub-only page reached by direct URL on a local plane', async () => {
    window.history.replaceState(null, '', '/audit')
    render(<App />)
    expect(await screen.findByTestId('hub-only-explainer')).toBeInTheDocument()
  })

  it('does not mount a Hub-only page before the identity resolves', async () => {
    let releaseSystem: (() => void) | undefined
    const systemGate = new Promise<void>((resolve) => {
      releaseSystem = resolve
    })
    fetchMock.mockImplementation(async (url: string) => {
      if (url.endsWith('/system')) {
        await systemGate
        return {
          ok: true,
          json: async () => ({ version: 'local', state: 'running', node_count: 0, capabilities: [] }),
        }
      }
      if (url.includes('/nodes?')) return { ok: true, json: async () => page([]) }
      if (url.includes('/audit')) return { ok: true, json: async () => page([]) }
      return { ok: true, json: async () => page([]) }
    })
    window.history.replaceState(null, '', '/audit')
    render(<App />)
    await waitFor(() =>
      expect(fetchMock).toHaveBeenCalledWith(expect.stringMatching(/\/system$/), expect.anything()),
    )
    // The identity (and therefore the plane's capabilities) is unresolved:
    // the Hub-only page must not start its own requests yet.
    expect(fetchMock.mock.calls.some(([url]) => String(url).includes('/audit'))).toBe(false)
    releaseSystem?.()
    expect(await screen.findByTestId('hub-only-explainer')).toBeInTheDocument()
    expect(fetchMock.mock.calls.some(([url]) => String(url).includes('/audit'))).toBe(false)
  })

  it('tracks a Hub lifecycle operation to a terminal state', async () => {
    let operationReads = 0
    fetchMock.mockImplementation((url: string, init?: RequestInit) =>
      Promise.resolve({
        ok: true,
        json: async () => {
          if (url.endsWith('/system'))
            return { version: 'hub', state: 'running', node_count: 1, capabilities: ['fleet_aggregation'] }
          if (url.includes('/nodes?'))
            return page([
              {
                id: 'node-a',
                state: 'online',
                capabilities: ['stream_lifecycle'],
                streams_total: 1,
                streams_running: 1,
                streams_failed: 0,
              },
            ])
          if (url.includes('/operations/hop-1')) {
            operationReads += 1
            return {
              id: 'hop-1',
              operation: 'start',
              resource_type: 'stream',
              resource_id: 'orders',
              node_id: 'node-a',
              state: 'succeeded',
              progress: 100,
              created_at_ms: 1,
              correlation_id: 'console-test',
            }
          }
          if (url.includes('/operations?'))
            return page([
              {
                id: 'hop-1',
                operation: 'start',
                resource_type: 'stream',
                resource_id: 'orders',
                node_id: 'node-a',
                state: operationReads ? 'succeeded' : 'queued',
                progress: operationReads ? 100 : 0,
                created_at_ms: 1,
                correlation_id: 'console-test',
              },
            ])
          if (init?.method === 'POST' && url.includes('/nodes/node-a/streams/orders/start'))
            return {
              id: 'hop-1',
              operation: 'start',
              resource_type: 'stream',
              resource_id: 'orders',
              node_id: 'node-a',
              state: 'queued',
              progress: 0,
              created_at_ms: 1,
              correlation_id: 'console-test',
            }
          if (url.includes('/streams'))
            return page([
              {
                id: 'orders',
                node_id: 'node-a',
                state: 'running',
                metrics: { input_messages: 0, output_messages: 0 },
              },
            ])
          return page([])
        },
      }),
    )
    render(<App />)
    const selector = await screen.findByLabelText('Compute node')
    await waitFor(() => {
      const select = screen.getByLabelText('Compute node') as HTMLSelectElement
      expect([...select.options].some((option) => option.value === 'node-a')).toBe(true)
    })
    fireEvent.change(selector, { target: { value: 'node-a' } })
    await waitFor(() => expect(window.location.search).toContain('node_id=node-a'))
    fireEvent.click(screen.getByText('Streams', { selector: 'a' }))
    fireEvent.click(await screen.findByRole('button', { name: 'Start' }))
    fireEvent.click(within(await screen.findByRole('alertdialog')).getByRole('button', { name: 'Start' }))
    expect(await screen.findByText('succeeded')).toBeInTheDocument()
    expect(operationReads).toBeGreaterThan(0)
    expect(fetchMock).toHaveBeenCalledWith(
      expect.stringContaining('/nodes/node-a/streams/orders/start'),
      expect.objectContaining({
        headers: expect.objectContaining({ 'X-Correlation-ID': expect.any(String) }),
      }),
    )
  })

  it('shows a permission failure without retrying the mutation', async () => {
    let systemReads = 0
    fetchMock.mockImplementation((url: string, init?: RequestInit) => {
      if (init?.method === 'POST' && url.includes('/nodes/node-a/streams/orders/start'))
        return Promise.resolve({
          ok: false,
          status: 403,
          headers: new Headers(),
          json: async () => ({ code: 'forbidden', message: 'Operator is not authorized' }),
        })
      if (url.endsWith('/system')) {
        systemReads += 1
        return Promise.resolve({
          ok: true,
          json: async () => ({
            version: 'hub',
            state: 'running',
            node_count: 1,
            capabilities: ['fleet_aggregation'],
          }),
        })
      }
      if (url.includes('/nodes?'))
        return Promise.resolve({
          ok: true,
          json: async () =>
            page([
              {
                id: 'node-a',
                state: 'online',
                capabilities: ['stream_lifecycle'],
                streams_total: 1,
                streams_running: 1,
                streams_failed: 0,
              },
            ]),
        })
      if (url.includes('/streams'))
        return Promise.resolve({
          ok: true,
          json: async () =>
            page([
              {
                id: 'orders',
                node_id: 'node-a',
                state: 'running',
                metrics: { input_messages: 0, output_messages: 0 },
              },
            ]),
        })
      return Promise.resolve({ ok: true, json: async () => page([]) })
    })
    render(<App />)
    const selector = await screen.findByLabelText('Compute node')
    await waitFor(() => {
      const select = screen.getByLabelText('Compute node') as HTMLSelectElement
      expect([...select.options].some((option) => option.value === 'node-a')).toBe(true)
    })
    fireEvent.change(selector, { target: { value: 'node-a' } })
    await waitFor(() => expect(window.location.search).toContain('node_id=node-a'))
    fireEvent.click(screen.getByText('Streams', { selector: 'a' }))
    fireEvent.click(await screen.findByRole('button', { name: 'Start' }))
    fireEvent.click(within(await screen.findByRole('alertdialog')).getByRole('button', { name: 'Start' }))
    expect(await screen.findByText(/not authorized/i)).toBeInTheDocument()
    expect(
      fetchMock.mock.calls.filter(([url, init]) => String(url).includes('/start') && init?.method === 'POST'),
    ).toHaveLength(1)
    // The 403 also refreshes the echoed identity, so stale role gating
    // recovers without a manual reload (control-plane-console spec).
    await waitFor(() => expect(systemReads).toBeGreaterThanOrEqual(2))
  })

  it('reports a Job validation permission failure and refreshes the identity', async () => {
    let systemReads = 0
    fetchMock.mockImplementation((url: string, init?: RequestInit) => {
      if (init?.method === 'POST' && String(url).endsWith('/jobs/validate'))
        return Promise.resolve({
          ok: false,
          status: 403,
          headers: new Headers(),
          json: async () => ({ code: 'forbidden', message: 'Operator is not authorized' }),
        })
      return Promise.resolve({
        ok: true,
        json: async () => {
          if (url.endsWith('/system')) {
            systemReads += 1
            return {
              version: 'hub',
              state: 'running',
              node_count: 1,
              capabilities: ['fleet_aggregation'],
            }
          }
          if (url.includes('/nodes?')) return page([])
          if (url.split('?')[0].endsWith('/jobs'))
            return page([
              {
                job_id: 'perm-job',
                version: 1,
                desired_state: 'stopped',
                observed_state: 'stopped',
                convergence: 'in_sync',
                generation: 1,
                node_ids: [],
                updated_at_ms: 1,
              },
            ])
          return []
        },
      })
    })
    window.history.replaceState(null, '', '/jobs')
    render(<App />)
    // The paginated /jobs mock is pathname-matched: assert the initial list
    // actually loads — with a real row, so a silently failed list request
    // (which would render the empty state anyway) cannot pass.
    expect(await screen.findByText('perm-job')).toBeInTheDocument()
    fireEvent.click(await screen.findByRole('button', { name: 'Create Job' }))
    fireEvent.click(screen.getByRole('button', { name: 'Validate Plan' }))
    expect(await screen.findByText(/not authorized/i)).toBeInTheDocument()
    expect(
      fetchMock.mock.calls.filter(
        ([url, init]) =>
          String(url).endsWith('/jobs/validate') && (init as RequestInit | undefined)?.method === 'POST',
      ),
    ).toHaveLength(1)
    // The 403 also refreshes the echoed identity, as for every other mutation.
    await waitFor(() => expect(systemReads).toBeGreaterThanOrEqual(2))
  })

  it('switches the interface language and persists the choice', async () => {
    const { LOCALE_STORAGE_KEY, LocaleProvider } = await import('./i18n')
    render(
      <LocaleProvider>
        <App />
      </LocaleProvider>,
    )
    expect(await screen.findByText('Fleet health')).toBeInTheDocument()
    fireEvent.change(screen.getByRole('combobox', { name: 'Language' }), { target: { value: 'zh' } })
    expect(await screen.findByText('集群健康')).toBeInTheDocument()
    expect(window.localStorage.getItem(LOCALE_STORAGE_KEY)).toBe('zh')
    cleanup()
    render(
      <LocaleProvider>
        <App />
      </LocaleProvider>,
    )
    expect(await screen.findByText('集群健康')).toBeInTheDocument()
    window.localStorage.removeItem(LOCALE_STORAGE_KEY)
  })

  it('opens the page addressed by the URL path', async () => {
    fetchMock.mockImplementation((url: string) =>
      Promise.resolve({
        ok: true,
        json: async () => {
          if (url.endsWith('/system'))
            return {
              version: 'test',
              state: 'running',
              uptime_seconds: 4,
              streams_total: 0,
              streams_running: 0,
              streams_failed: 0,
              capabilities: ['fleet_aggregation'],
            }
          if (url.split('?')[0].endsWith('/jobs'))
            return page([
              {
                job_id: 'perm-job',
                version: 1,
                desired_state: 'stopped',
                observed_state: 'stopped',
                convergence: 'in_sync',
                generation: 1,
                node_ids: [],
                updated_at_ms: 1,
              },
            ])
          return page([])
        },
      }),
    )
    window.history.replaceState(null, '', '/jobs')
    render(<App />)
    expect(await screen.findByText('perm-job')).toBeInTheDocument()
    expect(screen.getByLabelText('Job filter')).toBeInTheDocument()
    expect(window.location.pathname).toBe('/jobs')
  })

  it('redirects legacy ?page= links to their path, preserving other params', async () => {
    fetchMock.mockImplementation((url: string) =>
      Promise.resolve({
        ok: true,
        json: async () => {
          if (url.endsWith('/system'))
            return {
              version: 'test',
              state: 'running',
              uptime_seconds: 4,
              streams_total: 0,
              streams_running: 0,
              streams_failed: 0,
              capabilities: ['fleet_aggregation'],
            }
          if (url.split('?')[0].endsWith('/jobs'))
            return page([
              {
                job_id: 'perm-job',
                version: 1,
                desired_state: 'stopped',
                observed_state: 'stopped',
                convergence: 'in_sync',
                generation: 1,
                node_ids: [],
                updated_at_ms: 1,
              },
            ])
          return page([])
        },
      }),
    )
    window.history.replaceState(null, '', '/?page=jobs&node_id=node-a')
    render(<App />)
    expect(await screen.findByText('perm-job')).toBeInTheDocument()
    expect(window.location.pathname).toBe('/jobs')
    expect(window.location.search).toBe('?node_id=node-a')
  })

  it('navigates with browser back', async () => {
    render(<App />)
    fireEvent.click(screen.getByText('Streams', { selector: 'a' }))
    expect(window.location.pathname).toBe('/runtime')
    window.history.back()
    expect(await screen.findByText('Fleet health')).toBeInTheDocument()
    expect(window.location.pathname).toBe('/')
  })

  it('refetches node-scoped resources when the node filter changes', async () => {
    render(<App />)
    await screen.findByText('Fleet health')
    fireEvent.click(screen.getByText('Streams', { selector: 'a' }))
    await screen.findByText('orders')
    const scopedCalls = () =>
      fetchMock.mock.calls.filter(([url]) => String(url).includes('/streams?node_id=local-node')).length
    await waitFor(() => {
      const select = screen.getByLabelText('Compute node') as HTMLSelectElement
      expect([...select.options].some((option) => option.value === 'local-node')).toBe(true)
    })
    const selector = screen.getByLabelText('Compute node') as HTMLSelectElement
    fireEvent.change(selector, { target: { value: 'local-node' } })
    await waitFor(() => expect(window.location.search).toContain('node_id=local-node'))
    await waitFor(() => expect(scopedCalls()).toBeGreaterThan(0))
  })

  it('restarts list pagination when the node filter changes', async () => {
    window.history.replaceState(null, '', '/events?page=2')
    render(<App />)
    await waitFor(() => {
      const select = screen.getByLabelText('Compute node') as HTMLSelectElement
      expect([...select.options].some((option) => option.value === 'local-node')).toBe(true)
    })
    fireEvent.change(screen.getByLabelText('Compute node'), { target: { value: 'local-node' } })
    await waitFor(() => expect(window.location.search).toContain('node_id=local-node'))
    expect(window.location.search).not.toContain('page=')
  })

  it('keeps the last snapshot visible behind the stale banner when the API fails', async () => {
    render(<App />)
    await screen.findByText('Fleet health')
    const refreshButton = await screen.findByRole('button', { name: /refresh/i })
    await waitFor(() => expect(refreshButton).toBeEnabled())
    fetchMock.mockRejectedValue(new Error('connection refused'))
    fireEvent.click(refreshButton)
    expect(await screen.findByText(/last known state/i)).toBeInTheDocument()
    expect(screen.getByText('Fleet health')).toBeInTheDocument()
  })

  it('marks the view stale when a page-scoped live query fails while nodes stay healthy', async () => {
    render(<App />)
    fireEvent.click(screen.getByText('Streams', { selector: 'a' }))
    await screen.findByText('orders')
    fetchMock.mockImplementation((url: string) =>
      Promise.resolve({
        ok: url.includes('/nodes?'),
        status: url.includes('/nodes?') ? 200 : 500,
        headers: new Headers(),
        json: async () => {
          if (url.includes('/nodes?'))
            return page([
              {
                id: 'local-node',
                state: 'online',
                version: 'test',
                capabilities: [],
                streams_total: 0,
                streams_running: 0,
                streams_failed: 0,
              },
            ])
          return { code: 'internal', message: 'storage unavailable' }
        },
      }),
    )
    const refreshButton = await screen.findByRole('button', { name: /refresh/i })
    await waitFor(() => expect(refreshButton).toBeEnabled())
    fireEvent.click(refreshButton)
    expect(await screen.findByText(/last known state/i)).toBeInTheDocument()
    expect(screen.getByText('orders')).toBeInTheDocument()
  })

  it('switches the theme, persists it, and updates the document', async () => {
    const { THEME_STORAGE_KEY } = await import('./theme')
    render(<App />)
    await screen.findByText('Fleet health')
    fireEvent.change(screen.getByRole('combobox', { name: 'Theme' }), { target: { value: 'light' } })
    await waitFor(() => expect(document.documentElement.dataset.theme).toBe('light'))
    expect(window.localStorage.getItem(THEME_STORAGE_KEY)).toBe('light')
    window.localStorage.removeItem(THEME_STORAGE_KEY)
  })

  it('renders skeleton rows while data is loading', async () => {
    fetchMock.mockImplementation(() => new Promise(() => undefined))
    render(<App />)
    await waitFor(() => expect(document.querySelector('.skeleton')).toBeInTheDocument())
  })

  it('keeps the configuration draft while live resources refresh', async () => {
    fetchMock.mockImplementation((url: string) =>
      Promise.resolve({
        ok: true,
        json: async () => {
          if (url.endsWith('/configuration/draft')) return null
          if (url.endsWith('/configuration')) return { streams: [] }
          return page([])
        },
      }),
    )
    window.history.replaceState(null, '', '/configuration')
    render(<App />)
    const editor = await screen.findByLabelText('Configuration editor')
    await waitFor(() => expect(editor).toHaveValue('{\n  "streams": []\n}'))
    fireEvent.change(editor, { target: { value: 'streams: [] # my draft' } })
    const configCalls = () =>
      fetchMock.mock.calls.filter(([url]) => String(url).endsWith('/configuration')).length
    fireEvent.click(screen.getByRole('button', { name: /refresh/i }))
    await new Promise((resolve) => setTimeout(resolve, 50))
    expect(configCalls()).toBe(1)
    expect(editor).toHaveValue('streams: [] # my draft')
  })
})
