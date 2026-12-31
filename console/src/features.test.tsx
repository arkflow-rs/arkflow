import { act, cleanup, fireEvent, render, screen, waitFor, within } from '@testing-library/react'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { BrowserRouter } from 'react-router'
import type { ReactElement } from 'react'
import { Components } from './features/components'
import { Configuration, convertConfiguration } from './features/configuration'
import { Overview } from './features/overview'
import { ConfirmProvider } from './features/confirm'
import { Audit } from './features/audit'
import { Jobs } from './features/jobs'
import { JobEditor } from './features/job-editor'
import { defaultJobSpec } from './features/job-dag'
import type { Job, JobCheckpoint } from './api'
import { Rollouts } from './features/rollouts'
import { Approvals } from './features/approvals'

// The server wraps list collections in the standard Page envelope and the
// list hooks page through it (fetchAllPages); mocks emulate that shape.
const pageOf = <T,>(items: T[]) => ({
  items,
  page: 1,
  page_size: Math.max(items.length, 50),
  total: items.length,
})
const pathOf = (url: string) => url.split('?')[0]

afterEach(() => cleanup())

const page = (items: unknown[]) => ({ items, page: 1, page_size: items.length || 50, total: items.length })
const renderWithQueries = (ui: ReactElement) =>
  render(
    <QueryClientProvider client={new QueryClient({ defaultOptions: { queries: { retry: false } } })}>
      <ConfirmProvider>
        <BrowserRouter>{ui}</BrowserRouter>
      </ConfirmProvider>
    </QueryClientProvider>,
  )

describe('configuration workflow', () => {
  it('compares node versions through the Hub dispatch and renders the tracked diff', async () => {
    const fetchMock = vi.fn((url: string, init?: RequestInit) => {
      if (url.endsWith('/system'))
        return Promise.resolve({
          ok: true,
          json: async () => ({
            id: 'arkflow-control-hub',
            version: 'hub',
            state: 'running',
            node_count: 1,
            stream_count: 0,
            active_operations: 0,
            capabilities: [],
          }),
        })
      if (url.includes('/nodes?'))
        return Promise.resolve({
          ok: true,
          json: async () =>
            page([
              {
                id: 'node-a',
                version: 'agent',
                state: 'online',
                capabilities: [],
                streams_total: 0,
                streams_running: 0,
                streams_failed: 0,
              },
            ]),
        })
      if (url.includes('/nodes/node-a/configuration/diff')) {
        // The Hub proxies the comparison as a read-only node command.
        expect(url).toContain('from=v2')
        expect(url).toContain('to=v1')
        expect(init?.method).toBeUndefined()
        return Promise.resolve({
          ok: true,
          status: 202,
          json: async () => ({
            id: 'op-2',
            operation: 'diff_configuration',
            progress: 0,
            state: 'queued',
            created_at_ms: 1,
          }),
        })
      }
      if (url.includes('/operations/op-2'))
        return Promise.resolve({
          ok: true,
          json: async () => ({
            id: 'op-2',
            operation: 'diff_configuration',
            progress: 100,
            state: 'succeeded',
            created_at_ms: 1,
            result: { from: 'v2', to: 'v1', changed: true, from_format: 'json', to_format: 'yaml' },
          }),
        })
      if (url.includes('/nodes/node-a/configuration/versions'))
        return Promise.resolve({
          ok: true,
          json: async () => [
            { id: 'v2', created_at_ms: 2, format: 'json' },
            { id: 'v1', created_at_ms: 1, format: 'yaml' },
          ],
        })
      if (url.includes('/nodes/node-a/configuration'))
        return Promise.resolve({ ok: true, json: async () => ({ streams: [] }) })
      return Promise.resolve({ ok: true, json: async () => page([]) })
    })
    globalThis.fetch = fetchMock as unknown as typeof fetch
    renderWithQueries(<Configuration onError={vi.fn()} nodeId="node-a" />)
    // The active snapshot and its version list render in node-scoped mode.
    await screen.findByText('v2', { selector: 'strong' })
    fireEvent.click(screen.getAllByRole('button', { name: 'Compare' })[0])
    // The Hub-delivered diff renders exactly like the local one.
    expect(await screen.findByText(/Comparing v2 → v1/)).toBeInTheDocument()
    expect(screen.getByText(/Content differs\./)).toBeInTheDocument()
    expect(screen.getByText(/Formats: json → yaml/)).toBeInTheDocument()
  })

  it('converts YAML to JSON and preserves equivalent values', () => {
    expect(JSON.parse(convertConfiguration('streams: []\n', 'yaml', 'json'))).toEqual({ streams: [] })
    expect(convertConfiguration('{"streams":[]}', 'json', 'yaml')).toContain('streams: []')
  })

  it('preserves integer text from JSON to YAML and ordinary numeric types from YAML to JSON', () => {
    expect(convertConfiguration('{"count":9007199254740993}', 'json', 'yaml')).toBe(
      'count: 9007199254740993\n',
    )
    const ordinary = { counts: [0, -4, 23], ratio: 0.5, label: '9007199254740993' }
    expect(JSON.parse(convertConfiguration(JSON.stringify(ordinary), 'yaml', 'json'))).toEqual(ordinary)
  })

  it('waits for a successful publish operation before reloading', async () => {
    const fetchMock = vi.fn((url: string, init?: RequestInit) => {
      if (url.endsWith('/configuration/draft'))
        return Promise.resolve({
          ok: true,
          json: async () => ({ format: 'json', content: '{"streams":[]}' }),
        })
      if (url.endsWith('/configuration'))
        return Promise.resolve({ ok: true, json: async () => ({ streams: [] }) })
      if (url.endsWith('/configuration/versions')) return Promise.resolve({ ok: true, json: async () => [] })
      if (url.endsWith('/configuration/validate'))
        return Promise.resolve({ ok: true, json: async () => ({ valid: true, errors: [] }) })
      if (init?.method === 'POST' && url.endsWith('/configuration/apply'))
        return Promise.resolve({
          ok: true,
          json: async () => ({
            id: 'op-1',
            operation: 'apply_configuration',
            state: 'queued',
            progress: 0,
            created_at_ms: 1,
          }),
        })
      if (url.endsWith('/operations/op-1'))
        return Promise.resolve({
          ok: true,
          json: async () => ({
            id: 'op-1',
            operation: 'apply_configuration',
            state: 'succeeded',
            progress: 100,
            created_at_ms: 1,
          }),
        })
      return Promise.resolve({ ok: true, json: async () => [] })
    })
    globalThis.fetch = fetchMock as unknown as typeof fetch
    renderWithQueries(<Configuration onError={vi.fn()} />)
    await screen.findByDisplayValue('{"streams":[]}')
    fireEvent.click(screen.getByRole('button', { name: 'Validate' }))
    await screen.findByText(/Draft is saved/)
    await waitFor(() => expect(screen.getByRole('button', { name: 'Publish' })).not.toBeDisabled())
    fireEvent.click(screen.getByRole('button', { name: 'Publish' }))
    await waitFor(() =>
      expect(fetchMock).toHaveBeenCalledWith(expect.stringContaining('/operations/op-1'), expect.anything()),
    )
    expect(fetchMock.mock.calls.filter(([url]) => url.endsWith('/configuration')).length).toBeGreaterThan(1)
  })
})

describe('rollout workflow', () => {
  it.each([
    ['pending', 'converged'],
    ['applying', 'paused'],
  ])('updates just the inspected history row from %s to %s without another list fetch', async (from, to) => {
    const rollout = {
      rollout_id: 'r-1',
      config_version_id: 'cfg-1',
      state: from,
      batch_size: 1,
      current_batch: 0,
      total_targets: 1,
      created_at_ms: 1,
      updated_at_ms: 1,
    }
    const fetchMock = vi.fn(async (url: string) => {
      if (pathOf(url).endsWith('/rollouts'))
        return { ok: true, json: async () => pageOf([rollout, { ...rollout, rollout_id: 'r-2' }]) }
      if (url.endsWith('/rollouts/r-1'))
        return {
          ok: true,
          json: async () => ({ rollout: { ...rollout, state: to, updated_at_ms: 2 }, targets: [] }),
        }
      return { ok: true, json: async () => pageOf([]) }
    })
    globalThis.fetch = fetchMock as unknown as typeof fetch
    renderWithQueries(<Rollouts onError={vi.fn()} />)
    const row = await screen.findByRole('button', { name: /r-1/ })
    fireEvent.click(row)
    const detail = await screen.findByRole('region', { name: 'ROLLOUT DETAIL' })
    expect(within(detail).getByTitle(to)).toBeInTheDocument()
    await waitFor(() => expect(within(row).getByTitle(to)).toBeInTheDocument())
    fireEvent.click(within(detail).getByRole('button', { name: 'Close' }))
    expect(within(row).getByTitle(to)).toBeInTheDocument()
    expect(within(screen.getByRole('button', { name: /r-2/ })).getByTitle(from)).toBeInTheDocument()
    expect(fetchMock.mock.calls.filter(([url]) => pathOf(url).endsWith('/rollouts'))).toHaveLength(1)
  })

  it.each([
    ['legacy wall-clock ordering', undefined, undefined, undefined, 3, 4],
    ['durable revision with the same clock time', '1', '2', '3', 1, 1],
    [
      'durable revision after the clock moves backward',
      '9007199254740992',
      '9007199254740993',
      '9007199254740994',
      1,
      0,
    ],
  ])(
    'keeps a newer detail after closing even with a stale history response: %s',
    async (_, beforeRev, latestRev, nextRev, latestMs, nextMs) => {
      const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
      const key = ['live', 'rollouts']
      const pending = {
        rollout_id: 'r-1',
        config_version_id: 'cfg-1',
        state: 'pending',
        batch_size: 1,
        current_batch: 0,
        total_targets: 1,
        created_at_ms: 1,
        updated_at_ms: 1,
        revision: beforeRev,
      }
      const latest = { ...pending, state: 'converged', updated_at_ms: latestMs, revision: latestRev }
      client.setQueryData(key, pageOf([pending, { ...pending, rollout_id: 'r-2' }]))
      let release!: () => void
      const delayed = new Promise<void>((resolve) => {
        release = resolve
      })
      let list = [pending, { ...pending, rollout_id: 'r-3' }]
      globalThis.fetch = vi.fn(async (url: string) => {
        if (pathOf(url).endsWith('/rollouts')) {
          const snapshot = pageOf(list)
          await delayed
          return { ok: true, json: async () => snapshot }
        }
        if (url.endsWith('/rollouts/r-1'))
          return { ok: true, json: async () => ({ rollout: latest, targets: [] }) }
        return { ok: true, json: async () => pageOf([]) }
      }) as unknown as typeof fetch
      render(
        <QueryClientProvider client={client}>
          <ConfirmProvider>
            <Rollouts onError={vi.fn()} />
          </ConfirmProvider>
        </QueryClientProvider>,
      )
      const row = () => screen.getByRole('button', { name: /r-1/ })
      expect(client.isFetching({ queryKey: key })).toBe(1)
      fireEvent.click(row())
      const detail = await screen.findByRole('region', { name: 'ROLLOUT DETAIL' })
      await waitFor(() => expect(within(row()).getByTitle('converged')).toBeInTheDocument())
      fireEvent.click(within(detail).getByRole('button', { name: 'Close' }))

      // The late list still determines membership, not the status of r-1.
      release()
      await screen.findByRole('button', { name: /r-3/ })
      expect(screen.queryByRole('button', { name: /r-2/ })).not.toBeInTheDocument()
      expect(within(row()).getByTitle('converged')).toBeInTheDocument()

      list = [{ ...latest, state: 'rolled_back', updated_at_ms: nextMs, revision: nextRev }]
      await client.invalidateQueries({ queryKey: key })
      await waitFor(() => expect(within(row()).getByTitle('rolled_back')).toBeInTheDocument())

      // An older timestamp from a different rollout identity must not be masked.
      list = [{ ...pending, config_version_id: 'cfg-2' }]
      await client.invalidateQueries({ queryKey: key })
      await waitFor(() => expect(within(row()).getByText('cfg-2')).toBeInTheDocument())
      expect(within(row()).getByTitle('pending')).toBeInTheDocument()
    },
  )

  it('never replaces a newer paused row with a stale successful detail or its actions', () => {
    const client = new QueryClient({ defaultOptions: { queries: { staleTime: Infinity } } })
    const current = {
      rollout_id: 'r-1',
      config_version_id: 'cfg-1',
      state: 'paused',
      batch_size: 1,
      current_batch: 0,
      total_targets: 1,
      created_at_ms: 1,
      updated_at_ms: 4,
    }
    client.setQueryData(['live', 'rollouts'], pageOf([current]))
    client.setQueryData(['live', 'rollout-detail', 'r-1'], {
      rollout: { ...current, state: 'converged', updated_at_ms: 2 },
      targets: [],
    })
    globalThis.fetch = vi.fn(async () => ({
      ok: true,
      json: async () => pageOf([]),
    })) as unknown as typeof fetch
    render(
      <QueryClientProvider client={client}>
        <ConfirmProvider>
          <Rollouts onError={vi.fn()} />
        </ConfirmProvider>
      </QueryClientProvider>,
    )
    const row = screen.getByRole('button', { name: /r-1/ })
    fireEvent.click(row)
    expect(row).toHaveAttribute('aria-expanded', 'true')
    expect(within(row).getByTitle('paused')).toBeInTheDocument()
    expect(screen.queryByTitle('converged')).not.toBeInTheDocument()
  })

  it.each([
    ['equal timestamp, different state', 'converged', 0, 4],
    ['equal timestamp, different batch', 'applying', 1, 4],
    ['detail timestamp behind history', 'converged', 0, 2],
  ])('withholds unconfirmed detail and actions: %s', async (_, state, batch, time) => {
    const client = new QueryClient({ defaultOptions: { queries: { staleTime: Infinity } } })
    const row = {
      rollout_id: 'r-1',
      config_version_id: 'cfg-1',
      state: 'applying',
      batch_size: 1,
      current_batch: 0,
      total_targets: 2,
      created_at_ms: 1,
      updated_at_ms: 4,
    }
    const detailKey = ['live', 'rollout-detail', row.rollout_id]
    client.setQueryData(['live', 'rollouts'], pageOf([row]))
    client.setQueryData(detailKey, {
      rollout: { ...row, state, current_batch: batch, updated_at_ms: time },
      targets: [],
    })
    const fetch = vi.fn(async () => ({ ok: true, json: async () => pageOf([]) }))
    globalThis.fetch = fetch as unknown as typeof globalThis.fetch
    render(
      <QueryClientProvider client={client}>
        <ConfirmProvider>
          <Rollouts onError={vi.fn()} />
        </ConfirmProvider>
      </QueryClientProvider>,
    )
    fireEvent.click(screen.getByRole('button', { name: /r-1/ }))
    expect(screen.getByText(/Cannot confirm the current rollout state/)).toBeInTheDocument()
    expect(screen.queryByRole('region', { name: 'ROLLOUT DETAIL' })).not.toBeInTheDocument()
    // A matching read, not a mutation or reload, makes the detail usable again.
    client.setQueryData(detailKey, { rollout: row, targets: [] })
    const detail = await screen.findByRole('region', { name: 'ROLLOUT DETAIL' })
    expect(within(detail).getByTitle('applying')).toBeInTheDocument()
    expect(screen.queryByText(/Cannot confirm the current rollout state/)).not.toBeInTheDocument()
  })

  it('keeps equal-time reads unconfirmed until a live refresh returns matching history and detail', async () => {
    const client = new QueryClient({ defaultOptions: { queries: { staleTime: Infinity, retry: false } } })
    const before = {
      rollout_id: 'r-1',
      config_version_id: 'cfg-1',
      state: 'pending',
      current_batch: 0,
      batch_size: 1,
      total_targets: 1,
      created_at_ms: 1,
      updated_at_ms: 4,
    }
    const after = { ...before, state: 'applying' }
    client.setQueryData(['live', 'rollouts'], pageOf([before]))
    client.setQueryData(['live', 'rollout-detail', before.rollout_id], { rollout: after, targets: [] })
    let history = before
    let historyReads = 0
    let detailReads = 0
    const fetch = vi.fn(async (url: string, init?: RequestInit) => {
      expect(init?.method ?? 'GET').toBe('GET')
      if (pathOf(url).endsWith('/rollouts')) {
        historyReads++
        return { ok: true, json: async () => pageOf([history]) }
      }
      if (pathOf(url).endsWith('/rollouts/r-1')) {
        detailReads++
        return { ok: true, json: async () => ({ rollout: after, targets: [] }) }
      }
      return { ok: true, json: async () => pageOf([]) }
    })
    globalThis.fetch = fetch as unknown as typeof globalThis.fetch
    render(
      <QueryClientProvider client={client}>
        <ConfirmProvider>
          <Rollouts onError={vi.fn()} />
        </ConfirmProvider>
      </QueryClientProvider>,
    )
    const row = screen.getByRole('button', { name: /r-1/ })
    fireEvent.click(row)
    // This is the same cache invalidation used by the toolbar's read-only refresh.
    const refresh = () =>
      act(async () => {
        await client.invalidateQueries({ queryKey: ['live'] })
      })
    await refresh()
    expect([historyReads, detailReads]).toEqual([1, 1])
    expect(screen.queryByRole('region', { name: 'ROLLOUT DETAIL' })).not.toBeInTheDocument()
    expect(within(row).getByTitle('pending')).toBeInTheDocument()

    // This time the server returns matching reads, without changing the wall clock.
    history = after
    await refresh()
    const detail = await screen.findByRole('region', { name: 'ROLLOUT DETAIL' })
    expect(within(row).getByTitle('applying')).toBeInTheDocument()
    expect(within(detail).getByTitle('applying')).toBeInTheDocument()
    expect([historyReads, detailReads]).toEqual([2, 2])
  })

  it('creates a bounded rollout from selected nodes', async () => {
    const fetchMock = vi.fn((url: string, init?: RequestInit) => {
      if (pathOf(url).endsWith('/rollouts') && init?.method === 'POST')
        return Promise.resolve({
          ok: true,
          json: async () => ({
            rollout_id: 'r-1',
            config_version_id: 'cfg-1',
            state: 'pending',
            batch_size: 1,
            current_batch: 0,
            total_targets: 1,
            created_at_ms: 1,
            updated_at_ms: 1,
          }),
        })
      if (pathOf(url).endsWith('/rollouts'))
        return Promise.resolve({ ok: true, json: async () => pageOf([]) })
      if (url.endsWith('/rollouts/r-1'))
        return Promise.resolve({
          ok: true,
          json: async () => ({
            rollout: {
              rollout_id: 'r-1',
              config_version_id: 'cfg-1',
              state: 'pending',
              batch_size: 1,
              current_batch: 0,
              total_targets: 1,
              created_at_ms: 1,
              updated_at_ms: 1,
            },
            targets: [
              { rollout_id: 'r-1', node_id: 'node-a', ordinal: 0, state: 'pending', updated_at_ms: 1 },
            ],
          }),
        })
      if (url.includes('/nodes?'))
        return Promise.resolve({
          ok: true,
          json: async () =>
            page([
              {
                id: 'node-a',
                state: 'online',
                version: 'test',
                capabilities: [],
                streams_total: 0,
                streams_running: 0,
                streams_failed: 0,
              },
            ]),
        })
      if (url.includes('/audit'))
        return Promise.resolve({
          ok: true,
          json: async () => ({ items: [], page: 1, page_size: 50, total: 0 }),
        })
      return Promise.resolve({ ok: true, json: async () => ({}) })
    })
    globalThis.fetch = fetchMock as unknown as typeof fetch
    renderWithQueries(<Rollouts onError={vi.fn()} />)
    fireEvent.change(await screen.findByLabelText('Configuration version'), { target: { value: 'cfg-1' } })
    fireEvent.click(screen.getByRole('checkbox', { name: /node-a/ }))
    fireEvent.click(screen.getByRole('button', { name: 'Create rollout' }))
    expect(await screen.findByText('r-1')).toBeInTheDocument()
    expect(fetchMock).toHaveBeenCalledWith(
      expect.stringContaining('/rollouts'),
      expect.objectContaining({ method: 'POST' }),
    )
  })

  it('renders rollout state transitions and exposes the next allowed action', async () => {
    let state = 'applying'
    const rollout = () => ({
      rollout_id: 'r-1',
      config_version_id: 'cfg-1',
      state,
      batch_size: 1,
      current_batch: 0,
      total_targets: 1,
      created_at_ms: 1,
      updated_at_ms: 1,
    })
    const fetchMock = vi.fn((url: string, init?: RequestInit) => {
      if (pathOf(url).endsWith('/rollouts') && init?.method === 'POST')
        return Promise.resolve({ ok: true, json: async () => rollout() })
      if (pathOf(url).endsWith('/rollouts'))
        return Promise.resolve({ ok: true, json: async () => pageOf([rollout()]) })
      if (url.endsWith('/rollouts/r-1/actions')) {
        state = 'paused'
        return Promise.resolve({ ok: true, json: async () => rollout() })
      }
      if (url.endsWith('/rollouts/r-1'))
        return Promise.resolve({
          ok: true,
          json: async () => ({
            rollout: rollout(),
            targets: [{ rollout_id: 'r-1', node_id: 'node-a', ordinal: 0, state, updated_at_ms: 1 }],
          }),
        })
      if (url.includes('/nodes?'))
        return Promise.resolve({
          ok: true,
          json: async () =>
            page([
              {
                id: 'node-a',
                state: 'online',
                version: 'test',
                capabilities: [],
                streams_total: 0,
                streams_running: 0,
                streams_failed: 0,
              },
            ]),
        })
      if (url.includes('/audit'))
        return Promise.resolve({
          ok: true,
          json: async () => ({
            items: [{ event_id: 1, action: 'rollout.pause', outcome: 'accepted', occurred_at_ms: 1 }],
            page: 1,
            page_size: 50,
            total: 1,
          }),
        })
      return Promise.resolve({ ok: true, json: async () => ({}) })
    })
    globalThis.fetch = fetchMock as unknown as typeof fetch
    renderWithQueries(<Rollouts onError={vi.fn()} />)
    fireEvent.click(await screen.findByRole('button', { name: /r-1/ }))
    expect(await screen.findByText('applying')).toBeInTheDocument()
    fireEvent.click(await screen.findByRole('button', { name: 'Pause' }))
    expect((await screen.findAllByText('paused')).length).toBeGreaterThan(0)
    expect(screen.getByRole('button', { name: 'Resume' })).toBeInTheDocument()
    expect(fetchMock).toHaveBeenCalledWith(
      expect.stringContaining('/rollouts/r-1/actions'),
      expect.objectContaining({ method: 'POST' }),
    )
  })
})

describe('distributed Job workbench', () => {
  it('validates a Job plan before creating it in stopped state', async () => {
    // The list reload after the create carries the new job, so the test
    // asserts the reload RESULT, not just that the GET requests happened.
    let created = false
    const newJob = {
      job_id: 'new-job',
      version: 1,
      desired_state: 'stopped',
      observed_state: 'validated',
      convergence: 'pending',
      generation: 1,
      node_ids: [],
      updated_at_ms: 1,
    }
    const fetchMock = vi.fn((url: string, init?: RequestInit) => {
      if (url.endsWith('/jobs/validate'))
        return Promise.resolve({
          ok: true,
          json: async () => ({
            valid: true,
            plan: { tasks: [] },
            required_capabilities: [],
            nodes: [],
            warnings: [],
          }),
        })
      if (pathOf(url).endsWith('/jobs') && init?.method === 'POST') {
        created = true
        return Promise.resolve({ ok: true, json: async () => newJob })
      }
      // The list hooks page through the Page envelope: an unmatched GET
      // /jobs must still answer with a valid empty page, or fetchAllPages
      // would reject on `first.items` and the workbench would render its
      // error state instead of the dialog under test. Other collections
      // (/components, ...) keep their plain-array shape.
      if (pathOf(url).endsWith('/jobs') && init?.method !== 'POST')
        return Promise.resolve({ ok: true, json: async () => pageOf(created ? [newJob] : []) })
      return Promise.resolve({ ok: true, json: async () => [] })
    })
    globalThis.fetch = fetchMock as unknown as typeof fetch
    renderWithQueries(<Jobs onError={vi.fn()} />)
    fireEvent.click(screen.getByRole('button', { name: 'Create Job' }))
    fireEvent.click(screen.getByRole('button', { name: 'Validate Plan' }))
    expect(await screen.findByText('Plan is valid')).toBeInTheDocument()
    fireEvent.click(screen.getByRole('button', { name: 'Create stopped' }))
    fireEvent.click(
      within(await screen.findByRole('alertdialog')).getByRole('button', { name: 'Create Job' }),
    )
    await waitFor(() =>
      expect(fetchMock).toHaveBeenCalledWith(
        expect.stringContaining('/jobs'),
        expect.objectContaining({
          method: 'POST',
          headers: expect.objectContaining({ 'X-Correlation-ID': expect.any(String) }),
        }),
      ),
    )
    await waitFor(() =>
      expect(
        fetchMock.mock.calls.filter(
          ([url, init]) =>
            pathOf(String(url)).endsWith('/jobs') && (init as RequestInit | undefined)?.method !== 'POST',
        ).length,
      ).toBeGreaterThanOrEqual(2),
    )
    // The post-create reload succeeds and the list shows the created job.
    expect(await screen.findByText('new-job')).toBeInTheDocument()
  })

  it('requires a fresh validation after Job settings change', async () => {
    const fetchMock = vi.fn((url: string, init?: RequestInit) => {
      if (url.endsWith('/jobs/validate'))
        return Promise.resolve({
          ok: true,
          json: async () => ({ valid: true, plan: {}, required_capabilities: [], nodes: [], warnings: [] }),
        })
      // The Jobs workbench lists through the Page envelope: an unmatched
      // GET /jobs must answer a valid empty page or fetchAllPages rejects.
      // Other collections (/components, ...) keep their plain-array shape.
      if (pathOf(url).endsWith('/jobs') && init?.method !== 'POST')
        return Promise.resolve({ ok: true, json: async () => pageOf([]) })
      return Promise.resolve({ ok: true, json: async () => [] })
    })
    globalThis.fetch = fetchMock as unknown as typeof fetch
    const view = renderWithQueries(<Jobs onError={vi.fn()} />)
    const local = within(view.container)
    fireEvent.click(local.getByRole('button', { name: 'Create Job' }))
    fireEvent.click(local.getByRole('button', { name: 'Validate Plan' }))
    await waitFor(() => expect(local.getByRole('button', { name: 'Create stopped' })).not.toBeDisabled())
    fireEvent.change(local.getByLabelText('Job ID'), { target: { value: 'changed-job' } })
    expect(local.getByRole('button', { name: 'Create stopped' })).toBeDisabled()
  })

  it('renders only measured Job metrics and distinguishes observed tasks', async () => {
    const fetchMock = vi.fn((url: string) => {
      if (pathOf(url).endsWith('/jobs'))
        return Promise.resolve({
          ok: true,
          json: async () =>
            pageOf([
              {
                job_id: 'scoped-job',
                version: 1,
                desired_state: 'running',
                observed_state: 'running',
                convergence: 'in_sync',
                generation: 1,
                node_ids: ['n1'],
                updated_at_ms: 1,
              },
            ]),
        })
      if (url.endsWith('/jobs/scoped-job/detail'))
        return Promise.resolve({
          ok: true,
          json: async () => ({
            job: {
              job_id: 'scoped-job',
              version: 1,
              desired_state: 'running',
              observed_state: 'running',
              convergence: 'in_sync',
              generation: 1,
              node_ids: ['n1'],
              updated_at_ms: 1,
            },
            plan: {},
            nodes: [],
            operations: [],
            checkpoints: [],
            metrics: { watermark_lag_ms: 5, checkpoint_duration_ms: 7, checkpoint_failures: 2 },
            tasks: [
              {
                id: 't1:n1:1',
                job_id: 'scoped-job',
                job_version: 1,
                task_id: 't1',
                generation: 1,
                node_id: 'n1',
                state: 'running',
                observed: true,
                observed_node_id: 'n1',
              },
              {
                id: 't2:n1:1',
                job_id: 'scoped-job',
                job_version: 1,
                task_id: 't2',
                generation: 1,
                node_id: 'n1',
                state: 'queued',
                observed: false,
              },
            ],
          }),
        })
      return Promise.resolve({ ok: true, json: async () => [] })
    })
    globalThis.fetch = fetchMock as unknown as typeof fetch
    renderWithQueries(<Jobs onError={vi.fn()} />)
    fireEvent.click(await screen.findByRole('button', { name: /scoped-job/ }))
    // Only the measured gauges render; the removed always-zero keys never appear.
    await waitFor(() => expect(screen.getByText('watermark lag ms')).toBeInTheDocument())
    expect(screen.getByText('checkpoint duration ms')).toBeInTheDocument()
    expect(screen.getByText('checkpoint failures')).toBeInTheDocument()
    expect(screen.queryByText('state bytes')).toBeNull()
    expect(screen.queryByText('recovery progress')).toBeNull()
    expect(screen.queryByText('task pressure')).toBeNull()
    expect(screen.queryByText('partition health')).toBeNull()
    fireEvent.click(screen.getByRole('button', { name: 'Tasks' }))
    const observedRow = screen.getByText('t1').closest('div.row')
    expect(within(observedRow as HTMLElement).getByText('running')).toBeInTheDocument()
    expect(within(observedRow as HTMLElement).queryByText(/not observed yet/)).toBeNull()
    const fallbackRow = screen.getByText('t2').closest('div.row')
    expect(within(fallbackRow as HTMLElement).getByText(/queued · not observed yet/)).toBeInTheDocument()
  })

  it('shows a retryable component-catalogue failure in the Job palette', async () => {
    const fetchMock = vi.fn((url: string) => {
      if (url.endsWith('/components'))
        return Promise.resolve({
          ok: false,
          status: 503,
          json: async () => ({ message: 'catalogue unavailable' }),
          headers: new Headers(),
        })
      return Promise.resolve({ ok: true, json: async () => [] })
    })
    globalThis.fetch = fetchMock as unknown as typeof fetch
    const view = renderWithQueries(<Jobs onError={vi.fn()} />)
    const local = within(view.container)
    fireEvent.click(local.getByRole('button', { name: 'Create Job' }))
    expect(await local.findByText('Component catalogue could not be loaded.')).toBeInTheDocument()
    expect(local.getByRole('button', { name: 'Retry' })).toBeInTheDocument()
  })

  it('filters the Job palette by component kind and search term', async () => {
    const components = [
      { kind: 'input', name: 'generate', description: 'Generate records' },
      { kind: 'processor', name: 'json_to_arrow', description: 'Decode JSON' },
      { kind: 'output', name: 'stdout', description: 'Write output' },
    ]
    globalThis.fetch = vi.fn((url: string) =>
      Promise.resolve({ ok: true, json: async () => (url.endsWith('/components') ? components : []) }),
    ) as unknown as typeof fetch
    const view = renderWithQueries(<Jobs onError={vi.fn()} />)
    const local = within(view.container)
    fireEvent.click(local.getByRole('button', { name: 'Create Job' }))
    expect(await local.findByText('generate')).toBeInTheDocument()
    expect(local.queryByText('stdout')).not.toBeInTheDocument()
    fireEvent.click(local.getByRole('tab', { name: 'processor' }))
    expect(await local.findByText('json_to_arrow')).toBeInTheDocument()
    fireEvent.change(local.getByLabelText('Component search'), { target: { value: 'missing' } })
    expect(local.getByText('No matching components.')).toBeInTheDocument()
  })
})

describe('component catalogue', () => {
  it('filters entries and shows details only for the selected component', async () => {
    const components = [
      {
        kind: 'input',
        name: 'generate',
        description: 'Generate records',
        schema: { type: 'object' },
        example: { batch_size: 1 },
      },
      {
        kind: 'processor',
        name: 'json_to_arrow',
        description: 'Decode JSON',
        schema: { type: 'object' },
        example: null,
      },
    ]
    globalThis.fetch = vi.fn((url: string) =>
      Promise.resolve({ ok: true, json: async () => (url.endsWith('/components') ? components : {}) }),
    ) as unknown as typeof fetch
    const view = renderWithQueries(<Components onError={vi.fn()} />)
    const local = within(view.container)
    expect(await local.findByText('generate')).toBeInTheDocument()
    expect(local.getAllByText('Generate records')).toHaveLength(2)
    expect(local.getByText('Example', { selector: 'summary' })).toBeVisible()
    fireEvent.click(local.getByRole('tab', { name: 'processor' }))
    expect(local.getAllByText('json_to_arrow')).toHaveLength(2)
    expect(local.queryByText('Generate records')).not.toBeInTheDocument()
    expect(local.queryByText('Example', { selector: 'summary' })).not.toBeInTheDocument()
  })
})

describe('fleet maintenance actions', () => {
  afterEach(() => {
    cleanup()
    vi.restoreAllMocks()
  })

  const fleetNodes = (maintenanceState?: string) =>
    page([
      {
        id: 'node-a',
        state: 'online',
        version: 'test',
        capabilities: [],
        streams_total: 1,
        streams_running: 1,
        streams_failed: 0,
        ...(maintenanceState ? { maintenance_state: maintenanceState } : {}),
      },
    ])

  it('drains a node after confirmation and refreshes the fleet', async () => {
    const fetchMock = vi.fn((url: string, _init?: RequestInit) => {
      if (url.includes('/nodes?')) return Promise.resolve({ ok: true, json: async () => fleetNodes() })
      if (url.includes('/nodes/node-a/drain'))
        return Promise.resolve({
          ok: true,
          json: async () => ({
            id: 'node-a',
            state: 'online',
            maintenance_state: 'draining',
            version: 'test',
            capabilities: [],
            streams_total: 1,
            streams_running: 1,
            streams_failed: 0,
          }),
        })
      return Promise.resolve({ ok: true, json: async () => ({}) })
    })
    globalThis.fetch = fetchMock as unknown as typeof fetch
    renderWithQueries(<Overview onError={vi.fn()} />)
    fireEvent.click(await screen.findByRole('button', { name: 'Drain' }))
    fireEvent.click(within(await screen.findByRole('alertdialog')).getByRole('button', { name: 'Confirm' }))
    await waitFor(() =>
      expect(fetchMock).toHaveBeenCalledWith(
        expect.stringContaining('/nodes/node-a/drain'),
        expect.objectContaining({ method: 'POST' }),
      ),
    )
    await waitFor(() =>
      expect(fetchMock).toHaveBeenCalledWith(expect.stringContaining('/nodes?'), expect.anything()),
    )
  })

  it('does not drain without confirmation', async () => {
    const fetchMock = vi.fn((url: string) =>
      Promise.resolve({
        ok: true,
        json: async () => (url.includes('/nodes?') ? fleetNodes() : {}),
      }),
    )
    globalThis.fetch = fetchMock as unknown as typeof fetch
    renderWithQueries(<Overview onError={vi.fn()} />)
    fireEvent.click(await screen.findByRole('button', { name: 'Drain' }))
    const dialog = await screen.findByRole('alertdialog')
    fireEvent.click(within(dialog).getByRole('button', { name: 'Cancel' }))
    expect(fetchMock).not.toHaveBeenCalledWith(
      expect.stringContaining('/drain'),
      expect.objectContaining({ method: 'POST' }),
    )
  })

  it('offers Resume instead of Drain while a node is draining', async () => {
    const fetchMock = vi.fn((url: string) =>
      Promise.resolve({
        ok: true,
        json: async () => (url.includes('/nodes?') ? fleetNodes('draining') : {}),
      }),
    )
    globalThis.fetch = fetchMock as unknown as typeof fetch
    renderWithQueries(<Overview onError={vi.fn()} />)
    const draining = await screen.findByText('Draining')
    expect(draining).toHaveAttribute('title', 'draining')
    fireEvent.click(draining)
    expect(draining.closest('details')).toHaveAttribute('open')
    expect(screen.queryByRole('button', { name: 'Drain' })).not.toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Resume' })).toBeInTheDocument()
  })

  it('resumes a node out of maintenance with the delete verb', async () => {
    const fetchMock = vi.fn((url: string, _init?: RequestInit) => {
      if (url.includes('/nodes?'))
        return Promise.resolve({ ok: true, json: async () => fleetNodes('maintenance') })
      if (url.includes('/nodes/node-a/maintenance'))
        return Promise.resolve({
          ok: true,
          json: async () => ({
            id: 'node-a',
            state: 'online',
            maintenance_state: 'active',
            version: 'test',
            capabilities: [],
            streams_total: 1,
            streams_running: 1,
            streams_failed: 0,
          }),
        })
      return Promise.resolve({ ok: true, json: async () => ({}) })
    })
    globalThis.fetch = fetchMock as unknown as typeof fetch
    renderWithQueries(<Overview onError={vi.fn()} />)
    fireEvent.click(await screen.findByRole('button', { name: 'Resume' }))
    fireEvent.click(within(await screen.findByRole('alertdialog')).getByRole('button', { name: 'Confirm' }))
    await waitFor(() =>
      expect(fetchMock).toHaveBeenCalledWith(
        expect.stringContaining('/nodes/node-a/maintenance'),
        expect.objectContaining({ method: 'DELETE' }),
      ),
    )
    await waitFor(() =>
      expect(fetchMock).toHaveBeenCalledWith(expect.stringContaining('/nodes?'), expect.anything()),
    )
  })

  it('surfaces a permission failure from the maintenance endpoint', async () => {
    const fetchMock = vi.fn((url: string) => {
      if (url.includes('/nodes?')) return Promise.resolve({ ok: true, json: async () => fleetNodes() })
      return Promise.resolve({
        ok: false,
        status: 403,
        headers: new Headers(),
        json: async () => ({ code: 'forbidden', message: 'Operator is not authorized' }),
      })
    })
    globalThis.fetch = fetchMock as unknown as typeof fetch
    const onError = vi.fn()
    renderWithQueries(<Overview onError={onError} />)
    fireEvent.click(await screen.findByRole('button', { name: 'Maintain' }))
    fireEvent.click(within(await screen.findByRole('alertdialog')).getByRole('button', { name: 'Confirm' }))
    await waitFor(() => expect(onError).toHaveBeenCalledWith(expect.stringContaining('not authorized')))
  })
})

describe('audit history', () => {
  afterEach(() => cleanup())

  it('lists fleet-wide audit records and filters them locally', async () => {
    const fetchMock = vi.fn((url: string) => {
      if (url.includes('/nodes?'))
        return Promise.resolve({
          ok: true,
          json: async () =>
            page([
              {
                id: 'node-a',
                state: 'online',
                version: 'test',
                capabilities: [],
                streams_total: 0,
                streams_running: 0,
                streams_failed: 0,
              },
            ]),
        })
      if (url.includes('/audit'))
        return Promise.resolve({
          ok: true,
          json: async () => ({
            items: [
              {
                event_id: 2,
                action: 'node.drain',
                actor: 'operator',
                resource_type: 'node',
                resource_id: 'node-a',
                outcome: 'accepted',
                occurred_at_ms: 2,
              },
              {
                event_id: 1,
                action: 'job.start',
                actor: 'operator',
                resource_type: 'job',
                resource_id: 'orders',
                node_id: 'node-a',
                correlation_id: 'c-1',
                outcome: 'succeeded',
                occurred_at_ms: 1,
              },
            ],
            page: 1,
            page_size: 50,
            total: 2,
          }),
        })
      return Promise.resolve({ ok: true, json: async () => ({}) })
    })
    globalThis.fetch = fetchMock as unknown as typeof fetch
    renderWithQueries(<Audit onError={vi.fn()} />)
    expect(await screen.findByText('node.drain')).toBeInTheDocument()
    expect(screen.getByText('job.start')).toBeInTheDocument()
    // Filtering is server-side now: typing a resource id re-queries /audit
    // with the resource_id param instead of hiding rows client-side.
    const callsBefore = fetchMock.mock.calls.length
    fireEvent.change(screen.getByLabelText('Resource ID'), { target: { value: 'node-a' } })
    await waitFor(() => {
      const auditCall = fetchMock.mock.calls
        .slice(callsBefore)
        .find(([url]) => url.includes('/audit') && url.includes('resource_id=node-a'))
      expect(auditCall).toBeTruthy()
    })
  })

  it('reports load failures through the error channel', async () => {
    const fetchMock = vi.fn((url: string) => {
      if (url.includes('/nodes?'))
        return Promise.resolve({
          ok: true,
          json: async () =>
            page([
              {
                id: 'node-a',
                state: 'online',
                version: 'test',
                capabilities: [],
                streams_total: 0,
                streams_running: 0,
                streams_failed: 0,
              },
            ]),
        })
      if (url.includes('/audit'))
        return Promise.resolve({
          ok: false,
          status: 401,
          headers: new Headers(),
          json: async () => ({ message: 'A valid operator token is required' }),
        })
      return Promise.resolve({ ok: true, json: async () => ({}) })
    })
    globalThis.fetch = fetchMock as unknown as typeof fetch
    const onError = vi.fn()
    renderWithQueries(<Audit onError={onError} />)
    await waitFor(() => expect(onError).toHaveBeenCalledWith(expect.stringContaining('operator token')))
  })
})

describe('job editor determinism', () => {
  // The editor reports failures through useMutationFailure, which needs a
  // query client even when a test mounts the editor on its own.
  const renderEditor = (ui: ReactElement) =>
    render(
      <QueryClientProvider client={new QueryClient({ defaultOptions: { queries: { retry: false } } })}>
        {ui}
      </QueryClientProvider>,
    )
  const componentCatalogue = [
    { kind: 'input', name: 'generate', description: 'Generate', schema: null, example: {} },
    { kind: 'output', name: 'drop', description: 'Drop', schema: null, example: {} },
  ]
  const editorFetchMock = () =>
    vi.fn((url: string) => {
      if (url.endsWith('/components'))
        return Promise.resolve({ ok: true, json: async () => componentCatalogue })
      if (url.endsWith('/jobs/validate'))
        return Promise.resolve({
          ok: true,
          json: async () => ({
            valid: true,
            warnings: [],
            plan: undefined,
            required_capabilities: [],
            nodes: [],
          }),
        })
      return Promise.resolve({ ok: true, json: async () => [] })
    })

  const upgradeJob = {
    job_id: 'orders',
    version: 3,
    generation: 7,
    desired_state: 'stopped',
    state: 'stopped',
    node_ids: [],
    // The Hub serializes job specs as spec_json only.
    spec_json: JSON.stringify({
      id: 'orders',
      version: 3,
      operators: [{ id: 'kept-source', kind: 'source', component: 'generate', config: {} }],
      sources: [{ operator_id: 'kept-source', input_type: 'generate' }],
      sinks: [],
      edges: [],
    }),
  }

  it('disables editor mutations when the permission is revoked', async () => {
    globalThis.fetch = editorFetchMock() as unknown as typeof fetch
    const view = renderEditor(
      <JobEditor
        mode="create"
        nodes={[]}
        busy={false}
        canMutate={false}
        onClose={vi.fn()}
        onError={vi.fn()}
        onSaved={vi.fn()}
        onRefresh={vi.fn()}
        onAction={async (_label, fn) => {
          await fn()
        }}
      />,
    )
    expect(view.getByRole('button', { name: 'Validate Plan' })).toBeDisabled()
    expect(view.getByRole('button', { name: 'Create stopped' })).toBeDisabled()
    expect(view.getByRole('button', { name: 'Create stopped' }).getAttribute('title')).toContain('configure')
  })

  it('resets the draft when the editor target switches from create to upgrade', async () => {
    globalThis.fetch = editorFetchMock() as unknown as typeof fetch
    const view = renderEditor(
      <JobEditor
        mode="create"
        nodes={[]}
        busy={false}
        onClose={vi.fn()}
        onError={vi.fn()}
        onSaved={vi.fn()}
        onRefresh={vi.fn()}
        onAction={async (_label, fn) => {
          await fn()
        }}
      />,
    )
    await screen.findByText('generate')
    fireEvent.click(view.getByRole('button', { name: /generate/ }))
    await view.findAllByText('generate-1')
    // Switch the same mounted editor to an upgrade target.
    view.rerender(
      <QueryClientProvider client={new QueryClient({ defaultOptions: { queries: { retry: false } } })}>
        <JobEditor
          mode="upgrade"
          job={upgradeJob as unknown as Job}
          savepoint={
            {
              checkpoint_id: 'sp-1',
              kind: 'savepoint',
              status: 'completed',
              job_version: 3,
              format_version: 1,
              created_at_ms: 1,
            } as unknown as JobCheckpoint
          }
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
    // The create draft is gone: the editor shows the target Job's id.
    await view.findByDisplayValue('orders')
    expect(view.queryByText('generate-1')).toBeNull()
    expect(view.getByText(/Recovery: sp-1/)).toBeTruthy()
  })

  it('serializes rescale and per-task resources, and clears them back to absent', async () => {
    const bodies: string[] = []
    const fetchMock = vi.fn((url: string, init?: RequestInit) => {
      if (url.endsWith('/components'))
        return Promise.resolve({ ok: true, json: async () => componentCatalogue })
      if (url.endsWith('/jobs/validate')) {
        bodies.push(String(init?.body))
        return Promise.resolve({
          ok: true,
          json: async () => ({
            valid: true,
            warnings: [],
            plan: undefined,
            required_capabilities: [],
            nodes: [],
          }),
        })
      }
      return Promise.resolve({ ok: true, json: async () => ({}) })
    })
    globalThis.fetch = fetchMock as unknown as typeof fetch
    const view = renderEditor(
      <JobEditor
        mode="create"
        nodes={[]}
        busy={false}
        onClose={vi.fn()}
        onError={vi.fn()}
        onSaved={vi.fn()}
        onRefresh={vi.fn()}
        onAction={async (_label, fn) => {
          await fn()
        }}
      />,
    )
    await screen.findByText('Rescale recovery (redistribute keyed state on parallelism changes)')
    fireEvent.click(view.getByLabelText(/Rescale recovery/))
    fireEvent.change(view.getByLabelText('CPU per task (millicores)'), { target: { value: '500' } })
    fireEvent.change(view.getByLabelText('Memory per task (bytes)'), { target: { value: '1024' } })
    fireEvent.click(screen.getByRole('button', { name: 'Validate Plan' }))
    await waitFor(() => expect(bodies).toHaveLength(1))
    expect(JSON.parse(bodies[0]).spec).toMatchObject({
      rescale: true,
      resources: { cpu_millicores: 500, memory_bytes: 1024 },
    })
    // Clearing the inputs serializes both back to their absent form.
    fireEvent.change(view.getByLabelText('CPU per task (millicores)'), { target: { value: '' } })
    fireEvent.change(view.getByLabelText('Memory per task (bytes)'), { target: { value: '' } })
    fireEvent.click(screen.getByRole('button', { name: 'Validate Plan' }))
    await waitFor(() => expect(bodies).toHaveLength(2))
    const cleared = JSON.parse(bodies[1]).spec
    expect(cleared.rescale).toBe(true)
    expect(cleared.resources).toBeUndefined()
  })

  it('opens the registered processor schema for a persisted map operator', async () => {
    const processor = {
      kind: 'processor',
      name: 'arrow_to_json',
      schema: { type: 'object', properties: { value_field: { type: 'string' } } },
    }
    globalThis.fetch = vi.fn(async () => ({
      ok: true,
      json: async () => [processor],
    })) as unknown as typeof fetch
    const job = {
      ...upgradeJob,
      spec_json: JSON.stringify({
        id: 'orders',
        version: 3,
        operators: [
          { id: 'to-json', kind: 'map', config: { type: 'arrow_to_json', value_field: 'payload' } },
        ],
      }),
    }
    const view = renderEditor(
      <JobEditor
        mode="atomic"
        job={job as unknown as Job}
        nodes={[]}
        busy={false}
        onClose={vi.fn()}
        onError={vi.fn()}
        onSaved={vi.fn()}
        onRefresh={vi.fn()}
        onAction={async (_label, fn) => {
          await fn()
        }}
      />,
    )
    fireEvent.click(view.getByRole('tab', { name: 'processor' }))
    await view.findByRole('button', { name: /arrow_to_json/ })
    fireEvent.click(view.getByText('to-json'))
    expect(view.getByLabelText('Component')).toHaveValue('arrow_to_json')
    expect(view.getByLabelText('Operator kind')).toHaveValue('map')
    expect(view.getByLabelText('value_field')).toHaveValue('payload')
  })

  it('preserves the selected processor and stateless key field when submitting and reopening', async () => {
    const original = {
      id: 'to-json',
      kind: 'map',
      config: { type: 'arrow_to_json', name: 'convert', value_field: 'payload' },
    }
    const oldSpec = { id: 'orders', version: 3, operators: [original] }
    const componentSchema = { type: 'object', properties: { value_field: { type: 'string' } } }
    const components = ['arrow_to_json', 'json_to_arrow'].map((name) => ({
      kind: 'processor',
      name,
      schema: componentSchema,
    }))
    let validatedSpec: typeof oldSpec | undefined
    let submittedSpec: typeof oldSpec | undefined
    globalThis.fetch = vi.fn(async (url: string, init?: RequestInit) => {
      const body = init?.body ? JSON.parse(String(init.body)) : undefined
      if (url.endsWith('/components')) return { ok: true, json: async () => components }
      if (url.endsWith('/jobs/validate')) {
        validatedSpec = body.spec
        return {
          ok: true,
          json: async () => ({ valid: true, warnings: [], required_capabilities: [], nodes: [] }),
        }
      }
      if (url.endsWith('/jobs/orders/upgrades') && init?.method === 'POST') {
        submittedSpec = body.spec
        return { ok: true, json: async () => ({}) }
      }
      return { ok: true, json: async () => ({}) }
    }) as unknown as typeof fetch
    const open = (spec: typeof oldSpec) =>
      renderWithQueries(
        <JobEditor
          mode="atomic"
          job={{ ...upgradeJob, spec_json: JSON.stringify(spec) } as unknown as Job}
          nodes={[]}
          busy={false}
          onClose={vi.fn()}
          onError={vi.fn()}
          onSaved={vi.fn()}
          onRefresh={vi.fn()}
          onAction={async (_label, fn) => {
            await fn()
          }}
        />,
      )
    const view = open(oldSpec)
    fireEvent.click(view.getByRole('tab', { name: 'processor' }))
    await view.findByRole('button', { name: /json_to_arrow/ })
    fireEvent.click(view.getByText(original.id))
    fireEvent.change(view.getByLabelText('Component'), { target: { value: 'json_to_arrow' } })
    expect(view.getByLabelText('Stateful')).not.toBeChecked()
    fireEvent.change(view.getByLabelText('Key field'), { target: { value: 'customer_id' } })
    fireEvent.click(view.getByRole('button', { name: 'Validate Plan' }))
    const submit = view.getByRole('button', { name: 'Submit upgrade' })
    await waitFor(() => expect(submit).toBeEnabled())
    fireEvent.click(submit)
    fireEvent.click(
      within(await screen.findByRole('alertdialog')).getByRole('button', { name: 'Submit upgrade' }),
    )
    await waitFor(() => expect(submittedSpec).toBeDefined())
    const expected = {
      ...original,
      key_field: 'customer_id',
      config: { ...original.config, type: 'json_to_arrow' },
    }
    expect(submittedSpec?.operators).toEqual([expected])
    expect(validatedSpec?.operators).toEqual([expected])
    view.unmount()

    const reopened = open(submittedSpec!)
    fireEvent.click(reopened.getByRole('tab', { name: 'processor' }))
    await reopened.findByRole('button', { name: /json_to_arrow/ })
    fireEvent.click(reopened.getByText(original.id))
    expect(reopened.getByLabelText('Component')).toHaveValue('json_to_arrow')
    expect(reopened.getByLabelText('Operator kind')).toHaveValue('map')
    expect(reopened.getByLabelText('value_field')).toHaveValue('payload')
    expect(reopened.getByLabelText('Key field')).toHaveValue('customer_id')
    expect(reopened.getByLabelText('Stateful')).not.toBeChecked()
  })

  it('shows, edits, and clears the partition key of an existing sink', async () => {
    const spec = {
      ...defaultJobSpec('orders'),
      version: 3,
      parallelism: 2,
      operators: [
        { id: 'input-node', kind: 'source', config: {} },
        { id: 'out-node', kind: 'sink', key_field: 'account_id', config: {} },
      ],
      sources: [
        { operator_id: 'input-node', input_type: 'generate', config: {}, time: { mode: 'processing_time' } },
      ],
      sinks: [{ operator_id: 'out-node', output_type: 'drop', config: {} }],
      edges: [{ id: 'to-out', from: 'input-node', to: 'out-node', partitioned: true }],
    }
    const fetchMock = editorFetchMock()
    globalThis.fetch = fetchMock as unknown as typeof fetch
    const view = renderEditor(
      <JobEditor
        mode="atomic"
        job={{ ...upgradeJob, spec_json: JSON.stringify(spec) } as unknown as Job}
        nodes={[]}
        busy={false}
        onClose={vi.fn()}
        onError={vi.fn()}
        onSaved={vi.fn()}
        onRefresh={vi.fn()}
        onAction={async (_label, fn) => {
          await fn()
        }}
      />,
    )
    fireEvent.click(await view.findByText('input-node'))
    expect(view.queryByLabelText('Key field')).not.toBeInTheDocument()
    fireEvent.click(view.getByText('out-node'))
    const field = view.getByLabelText('Key field')
    expect(field).toHaveValue('account_id')
    expect(view.queryByLabelText('Stateful')).not.toBeInTheDocument()
    const validate = async (index: number) => {
      fireEvent.click(view.getByRole('button', { name: 'Validate Plan' }))
      const requests = () => fetchMock.mock.calls.filter(([url]) => url.endsWith('/jobs/validate'))
      await waitFor(() => expect(requests()).toHaveLength(index + 1))
      const body = JSON.parse((requests()[index].at(1) as RequestInit).body as string)
      return body.spec.operators.find((op: { id: string }) => op.id === 'out-node')
    }
    fireEvent.change(field, { target: { value: 'customer_id' } })
    expect(await validate(0)).toMatchObject({ kind: 'sink', key_field: 'customer_id' })
    fireEvent.change(field, { target: { value: '' } })
    expect(await validate(1)).not.toHaveProperty('key_field')
  })

  it.each([{ type: 'integer', minimum: 1 }, {}])('retains numeric count edits (%j)', async (countSchema) => {
    const payloads: Record<string, unknown>[] = []
    const generate = {
      kind: 'input',
      name: 'generate',
      schema: { type: 'object', properties: { count: countSchema } },
    }
    globalThis.fetch = vi.fn(async (url: string, init?: RequestInit) => {
      if (url.endsWith('/components')) return { ok: true, json: async () => [generate] }
      if (url.endsWith('/jobs/validate')) payloads.push(JSON.parse(String(init?.body)).spec.sources[0].config)
      return {
        ok: true,
        json: async () => ({ valid: true, warnings: [], required_capabilities: [], nodes: [] }),
      }
    }) as unknown as typeof fetch
    const config = { context: 'sample', interval: '1s', count: 5 }
    const spec = {
      ...defaultJobSpec('orders'),
      operators: [{ id: 'sample-source', kind: 'source' }],
      sources: [{ operator_id: 'sample-source', input_type: 'generate', config }],
    }
    const view = renderEditor(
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
      />,
    )
    await view.findByRole('button', { name: /generate input/i })
    fireEvent.click(view.getByText('sample-source'))
    const count = view.getByRole('spinbutton', { name: 'count' })
    const validate = view.getByRole('button', { name: 'Validate Plan' })
    expect(count).toHaveValue(5)
    fireEvent.change(count, { target: { value: '' } })
    fireEvent.click(validate)
    await waitFor(() => expect(payloads).toHaveLength(1))
    expect(payloads[0]).toEqual({ context: 'sample', interval: '1s' })
    expect(view.getByRole('spinbutton', { name: 'count' })).toHaveValue(null)
    fireEvent.change(count, { target: { value: '0' } })
    fireEvent.click(validate)
    await waitFor(() => expect(payloads).toHaveLength(2))
    expect(payloads[1]).toEqual({ context: 'sample', interval: '1s', count: 0 })
  })

  it('does not prefix the next digit with the default after clearing HTTP retries', async () => {
    const payloads: Record<string, unknown>[] = []
    globalThis.fetch = vi.fn(async (url: string, init?: RequestInit) => {
      if (url.endsWith('/components'))
        return {
          ok: true,
          json: async () => [
            {
              kind: 'output',
              name: 'http',
              schema: { properties: { retry_count: { type: 'integer', minimum: 0, default: 3 } } },
            },
          ],
        }
      if (url.endsWith('/jobs/validate')) payloads.push(JSON.parse(String(init?.body)).spec.sinks[0].config)
      return {
        ok: true,
        json: async () => ({ valid: true, warnings: [], required_capabilities: [], nodes: [] }),
      }
    }) as unknown as typeof fetch
    const config = { url: 'http://example.test', timeout_ms: 5000 }
    const spec = {
      ...defaultJobSpec('orders'),
      operators: [{ id: 'http-sink', kind: 'sink' }],
      sinks: [{ operator_id: 'http-sink', output_type: 'http', config }],
    }
    const view = renderEditor(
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
      />,
    )
    fireEvent.click(await view.findByText('http-sink'))
    const retries = (await view.findByRole('spinbutton', { name: 'retry_count' })) as HTMLInputElement
    const validate = async (expected: Record<string, unknown>) => {
      const n = payloads.length
      fireEvent.click(view.getByRole('button', { name: 'Validate Plan' }))
      await waitFor(() => expect(payloads).toHaveLength(n + 1))
      expect(payloads[n]).toEqual(expected)
    }
    expect(retries).toHaveValue(3)
    await validate(config)
    fireEvent.change(retries, { target: { value: '5' } })
    fireEvent.change(retries, { target: { value: '' } })
    await validate(config)
    expect(retries).toHaveValue(null)
    fireEvent.change(retries, { target: { value: retries.value + '7' } })
    await validate({ ...config, retry_count: 7 })
  })

  it('shows an old string-valued integer enum until explicitly corrected or cleared', async () => {
    const spec = {
      ...defaultJobSpec('orders'),
      version: 3,
      operators: [{ id: 'out-node', kind: 'sink', config: {} }],
      sinks: [{ operator_id: 'out-node', output_type: 'mqtt', config: { qos: '1', client_id: 'kept' } }],
    }
    // Mirror the actual registry's schema and the legacy config saved by the old select.
    const fetchMock = vi.fn(async (url: string, init?: RequestInit) => {
      if (url.endsWith('/components'))
        return {
          ok: true,
          json: async () => [
            {
              kind: 'output',
              name: 'mqtt',
              schema: {
                type: 'object',
                properties: { qos: { type: 'integer', enum: [0, 1, 2], default: 0 } },
              },
            },
          ],
        }
      if (url.endsWith('/jobs/validate')) {
        const config = JSON.parse(String(init?.body)).spec.sinks[0].config
        return {
          ok: true,
          json: async () => ({
            valid: config.qos === undefined || typeof config.qos === 'number',
            warnings: [],
            required_capabilities: [],
            nodes: [],
          }),
        }
      }
      return { ok: true, json: async () => [] }
    })
    globalThis.fetch = fetchMock as unknown as typeof fetch
    const open = (config: { qos?: string | number; client_id: string }) =>
      renderEditor(
        <JobEditor
          mode="atomic"
          job={
            {
              ...upgradeJob,
              spec_json: JSON.stringify({ ...spec, sinks: [{ ...spec.sinks[0], config }] }),
            } as unknown as Job
          }
          nodes={[]}
          busy={false}
          onError={vi.fn()}
          onClose={vi.fn()}
          onSaved={vi.fn()}
          onRefresh={vi.fn()}
          onAction={async (_label, fn) => {
            await fn()
          }}
        />,
      )
    const view = open(spec.sinks[0].config)
    fireEvent.click(view.getByRole('tab', { name: /output/i }))
    await view.findByRole('button', { name: /mqtt output/i })
    fireEvent.click(view.getByText('out-node'))
    const select = view.getByRole('combobox', { name: 'qos' })
    const choose = (label: string) => {
      const option = within(select).getByRole('option', { name: label }) as HTMLOptionElement
      fireEvent.change(select, { target: { value: option.value } })
    }
    const readConfig = async () => {
      const requests = () => fetchMock.mock.calls.filter(([url]) => url.endsWith('/jobs/validate'))
      const before = requests().length
      const validate = view.getByRole('button', { name: 'Validate Plan' })
      await waitFor(() => expect(validate).toBeEnabled())
      fireEvent.click(validate)
      await waitFor(() => expect(requests()).toHaveLength(before + 1))
      return JSON.parse(String(requests().at(-1)![1]?.body)).spec.sinks[0].config
    }

    const legacy = within(select).getByRole('option', { name: 'Invalid current value: "1"' })
    expect(legacy).toBeDisabled()
    expect(select).toHaveDisplayValue('Invalid current value: "1"')
    expect(await readConfig()).toEqual({ qos: '1', client_id: 'kept' })
    expect(await view.findByText('Plan needs attention')).toBeVisible()
    expect(view.getByRole('button', { name: 'Submit upgrade' })).toBeDisabled()
    choose('1')
    expect(select).toHaveDisplayValue('1')
    expect(await readConfig()).toEqual({ qos: 1, client_id: 'kept' })
    expect(await view.findByText('Plan is valid')).toBeVisible()
    choose('0')
    expect(select).toHaveDisplayValue('0')
    expect(await readConfig()).toEqual({ qos: 0, client_id: 'kept' })
    choose('Not set')
    expect(select).toHaveDisplayValue('Not set')
    const cleared = await readConfig()
    expect(cleared).toEqual({ client_id: 'kept' })
    view.unmount()

    const reopened = open(cleared)
    fireEvent.click(reopened.getByRole('tab', { name: /output/i }))
    await reopened.findByRole('button', { name: /mqtt output/i })
    fireEvent.click(reopened.getByText('out-node'))
    expect(reopened.getByRole('combobox', { name: 'qos' })).toHaveDisplayValue('Not set')
  })

  it('does not reuse persisted operator ids when adding a component in an upgrade', async () => {
    const fetchMock = editorFetchMock()
    globalThis.fetch = fetchMock as unknown as typeof fetch
    const existingIds = ['generate-1', 'generate-2']
    const job = {
      ...upgradeJob,
      spec_json: JSON.stringify({
        id: 'orders',
        version: 3,
        operators: existingIds.map((id) => ({ id, kind: 'source' })),
        sources: existingIds.map((operator_id) => ({ operator_id, input_type: 'generate' })),
      }),
    }
    const view = renderEditor(
      <JobEditor
        mode="atomic"
        job={job as unknown as Job}
        nodes={[]}
        busy={false}
        onClose={vi.fn()}
        onError={vi.fn()}
        onSaved={vi.fn()}
        onRefresh={vi.fn()}
        onAction={async (_label, fn) => {
          await fn()
        }}
      />,
    )
    fireEvent.click(await view.findByRole('button', { name: /generate/i }))
    fireEvent.click(view.getByRole('button', { name: 'Validate Plan' }))
    await waitFor(() =>
      expect(fetchMock.mock.calls.some(([url]) => url.endsWith('/jobs/validate'))).toBe(true),
    )
    const call = fetchMock.mock.calls.find(([url]) => url.endsWith('/jobs/validate'))
    const { spec } = JSON.parse((call?.at(1) as RequestInit).body as string)
    expect(spec.operators.map((op: { id: string }) => op.id)).toEqual([...existingIds, 'generate-3'])
    expect(spec.sources.map((source: { operator_id: string }) => source.operator_id)).toEqual([
      ...existingIds,
      'generate-3',
    ])
  })

  it('generates collision-free node ids across add/delete/add', async () => {
    const fetchMock = editorFetchMock()
    globalThis.fetch = fetchMock as unknown as typeof fetch
    const view = renderEditor(
      <JobEditor
        mode="create"
        nodes={[]}
        busy={false}
        onClose={vi.fn()}
        onError={vi.fn()}
        onSaved={vi.fn()}
        onRefresh={vi.fn()}
        onAction={async (_label, fn) => {
          await fn()
        }}
      />,
    )
    await screen.findAllByRole('button', { name: /generate/ })
    fireEvent.click(view.getAllByRole('button', { name: /generate/ })[0])
    await view.findByRole('button', { name: 'Delete node' })
    // Delete the only node, then add another: with `length + 1` ids the new
    // node would collide with the deleted `generate-1`.
    fireEvent.click(view.getByRole('button', { name: 'Delete node' }))
    fireEvent.click(view.getAllByRole('button', { name: /generate/ })[0])
    await view.findByRole('button', { name: 'Delete node' })
    fireEvent.click(view.getByRole('button', { name: 'Validate Plan' }))
    await waitFor(() =>
      expect(fetchMock.mock.calls.some(([url]) => url.endsWith('/jobs/validate'))).toBe(true),
    )
    const validateCall = fetchMock.mock.calls.find((call) => call[0].endsWith('/jobs/validate'))
    const body = JSON.parse((validateCall?.at(1) as RequestInit | undefined)?.body as string)
    const operatorIds = body.spec.operators.map((operator: { id: string }) => operator.id)
    expect(new Set(operatorIds).size).toBe(operatorIds.length)
    expect(operatorIds).toContain('generate-2')
    expect(operatorIds).not.toContain('generate-1')
    view.unmount()
  })

  it('does not unlock submission for a graph edited while validating', async () => {
    let releaseValidation: (() => void) | undefined
    const fetchMock = vi.fn((url: string) => {
      if (url.endsWith('/components'))
        return Promise.resolve({ ok: true, json: async () => componentCatalogue })
      if (url.endsWith('/jobs/validate'))
        return new Promise((resolve) => {
          releaseValidation = () =>
            resolve({
              ok: true,
              json: async () => ({ valid: true, warnings: [], required_capabilities: [], nodes: [] }),
            })
        })
      return Promise.resolve({ ok: true, json: async () => [] })
    })
    globalThis.fetch = fetchMock as unknown as typeof fetch
    const view = renderEditor(
      <JobEditor
        mode="create"
        nodes={[]}
        busy={false}
        onClose={vi.fn()}
        onError={vi.fn()}
        onSaved={vi.fn()}
        onRefresh={vi.fn()}
        onAction={async (_label, fn) => {
          await fn()
        }}
      />,
    )
    await screen.findAllByRole('button', { name: /generate/ })
    fireEvent.click(view.getAllByRole('button', { name: /generate/ })[0])
    await view.findByRole('button', { name: 'Delete node' })
    fireEvent.click(view.getByRole('button', { name: 'Validate Plan' }))
    // Edit the graph while the validation request is in flight (a second
    // generate node changes the derived spec)...
    fireEvent.click(view.getAllByRole('button', { name: /generate/ })[0])
    await view.findByRole('button', { name: 'Delete node' })
    // ...then let the stale response arrive.
    releaseValidation?.()
    await waitFor(() =>
      expect(fetchMock.mock.calls.filter(([url]) => url.endsWith('/jobs/validate')).length).toBe(1),
    )
    expect(view.getByRole('button', { name: 'Create stopped' })).toBeDisabled()
  })
})

describe('configuration approvals', () => {
  const pendingRequest = {
    request_id: 'approval-1',
    config_version_id: 'cfg-1',
    targets: ['node-a'],
    batch_size: 1,
    requester_id: 'alice',
    status: 'pending' as const,
    correlation_id: 'approval-1-c',
    expires_at_ms: 9_999_999_999_999,
    created_at_ms: 1,
    updated_at_ms: 1,
  }
  const rejectedRequest = {
    ...pendingRequest,
    request_id: 'approval-2',
    status: 'rejected' as const,
    approver_id: 'bob',
  }

  it('renders pending requests and decides them through the queue', async () => {
    const fetchMock = vi.fn((url: string, init?: RequestInit) => {
      if (url.endsWith('/decide') && init?.method === 'POST')
        return Promise.resolve({ ok: true, json: async () => ({ ...pendingRequest, status: 'approved' }) })
      if (url.includes('/config-approvals?status=pending'))
        return Promise.resolve({ ok: true, json: async () => pageOf([pendingRequest]) })
      if (pathOf(url).endsWith('/config-approvals'))
        return Promise.resolve({ ok: true, json: async () => pageOf([pendingRequest, rejectedRequest]) })
      throw new Error(`unexpected fetch: ${url}`)
    })
    vi.stubGlobal('fetch', fetchMock)
    renderWithQueries(<Approvals onError={() => {}} />)
    expect(await screen.findByText('approval-1')).toBeTruthy()
    fireEvent.click(screen.getByText('Approve'))
    // Approving requires confirmation (it publishes to the fleet): the
    // dialog's danger confirm button carries the same label.
    fireEvent.click(within(await screen.findByRole('alertdialog')).getByRole('button', { name: 'Approve' }))
    await waitFor(() => {
      const decide = fetchMock.mock.calls.find(
        ([url, init]) => url.endsWith('/decide') && init?.method === 'POST',
      )
      expect(decide).toBeTruthy()
      expect(String(decide![1]!.body)).toContain('"decision":"approve"')
    })
    vi.unstubAllGlobals()
  })

  it('resubmits a rejected request with its pinned snapshot', async () => {
    const fetchMock = vi.fn((url: string, init?: RequestInit) => {
      if (pathOf(url).endsWith('/config-approvals') && init?.method === 'POST')
        return Promise.resolve({ ok: true, json: async () => pendingRequest })
      if (pathOf(url) === '/config-approvals' && url.includes('status=pending'))
        return Promise.resolve({ ok: true, json: async () => pageOf([]) })
      if (pathOf(url).endsWith('/config-approvals'))
        return Promise.resolve({ ok: true, json: async () => pageOf([rejectedRequest]) })
      throw new Error(`unexpected fetch: ${url}`)
    })
    vi.stubGlobal('fetch', fetchMock)
    renderWithQueries(<Approvals onError={() => {}} />)
    // Switch to the full list to see the rejected request.
    fireEvent.click(await screen.findByText('All'))
    expect(await screen.findByText('approval-2')).toBeTruthy()
    fireEvent.click(await screen.findByText('Resubmit'))
    await waitFor(() => {
      const submit = fetchMock.mock.calls.find(
        ([url, init]) => pathOf(url).endsWith('/config-approvals') && init?.method === 'POST',
      )
      expect(submit).toBeTruthy()
      expect(String(submit![1]!.body)).toContain('"config_version":"cfg-1"')
    })
    vi.unstubAllGlobals()
  })
})
