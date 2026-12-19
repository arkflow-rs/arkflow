import { cleanup, fireEvent, render, screen, waitFor } from '@testing-library/react'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { BrowserRouter } from 'react-router'
import type { ReactElement } from 'react'
import { Approvals } from './features/approvals'
import { Audit } from './features/audit'
import { Components } from './features/components'
import { Configuration } from './features/configuration'
import { findConfigText } from './config-editor-test-utils'
import { Events } from './features/events'
import { Users } from './features/users'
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

  it('reflects the active audit outcome after navigating to or changing a filter', async () => {
    vi.stubGlobal(
      'fetch',
      vi.fn(() => ok(page([]))),
    )
    renderPage(<Audit onError={vi.fn()} />, '/audit?outcome=failed')
    expect(screen.getByRole('button', { name: 'Failed', pressed: true })).toBeVisible()
    fireEvent.click(screen.getByRole('button', { name: 'All', pressed: false }))
    expect(screen.getByRole('button', { name: 'All', pressed: true })).toBeVisible()
    expect(screen.getByRole('button', { name: 'Failed', pressed: false })).toBeVisible()
    expect(new URLSearchParams(window.location.search).has('outcome')).toBe(false)
  })

  it('announces the aggregate button state as the table opens and closes', async () => {
    vi.stubGlobal(
      'fetch',
      vi.fn((url: string) =>
        ok(
          url.includes('/audit/summary') ? [{ action: 'job.pause', outcome: 'failed', count: 2 }] : page([]),
        ),
      ),
    )
    renderPage(<Audit onError={vi.fn()} />)
    const toggle = await screen.findByRole('button', { name: /Failure aggregate/, expanded: false })
    expect(screen.queryByRole('table')).not.toBeInTheDocument()
    fireEvent.click(toggle)
    expect(toggle).toHaveAttribute('aria-expanded', 'true')
    expect(screen.getByRole('cell', { name: 'job.pause' })).toBeVisible()
    fireEvent.click(toggle)
    expect(toggle).toHaveAttribute('aria-expanded', 'false')
    expect(screen.queryByRole('table')).not.toBeInTheDocument()
  })

  it('exposes recorded audit details without fetching another page or mutating anything', async () => {
    const fetch = vi.fn(() =>
      ok(
        page([
          {
            event_id: 35,
            sample_count: 3,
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
    const row = action.closest('summary')!
    const outcome = screen.getByTitle('failed')
    expect(screen.getByText('3 of the same kind').parentElement).toBe(outcome.parentElement)
    expect(row.children[3]).toBe(outcome.parentElement)
    expect(row.children[4].tagName).toBe('TIME')
    expect(row.children).toHaveLength(6)
    expect(screen.getByText('missing_checkpoint')).not.toBeVisible()
    fireEvent.click(action.closest('summary')!)
    expect(screen.getByText('missing_checkpoint')).toBeVisible()
    expect(screen.getByText(/trace-9/)).toBeVisible()
    // One audit-list call plus one /audit/summary aggregate call (C12,
    // polish-console-fixes): the summary rides the same window without
    // fetching another page of records.
    const auditListCalls = (fetch.mock.calls as unknown as Array<[string]>).filter(([url]) =>
      String(url).includes('/audit?'),
    ).length
    expect(auditListCalls).toBe(1)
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
    expect(await findConfigText(JSON.stringify({ streams: [] }, null, 2))).toHaveAttribute(
      'aria-readonly',
      'true',
    )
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
