import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { cleanup, fireEvent, render, screen } from '@testing-library/react'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { LOCALE_STORAGE_KEY, LocaleProvider } from './i18n'
import { RolloutAuditHistory } from './features/rollout-audit-history'

afterEach(() => {
  cleanup()
  vi.unstubAllGlobals()
  window.localStorage.removeItem(LOCALE_STORAGE_KEY)
})
const event = (i: number) => ({
  event_id: i,
  action: `event-${i}`,
  resource_type: 'rollout',
  outcome: 'accepted',
  occurred_at_ms: i,
})
const page = (ids: number[], page: number, total: number) =>
  Response.json({ items: ids.map(event), page, page_size: 20, total })
const first = Array.from({ length: 20 }, (_, i) => 21 - i)
const fail = () => Response.json({ message: 'Temporary read failure' }, { status: 503 })
function setup(reply: (page: number, resource: string) => Response | Promise<Response>) {
  const requests: { page: number; resource: string }[] = []
  vi.stubGlobal(
    'fetch',
    vi.fn(async (url: string, init?: RequestInit) => {
      const u = new URL(url, 'http://localhost')
      expect(u.pathname).toMatch(/\/audit$/)
      expect(init?.method ?? 'GET').toBe('GET')
      expect(u.searchParams.get('page_size')).toBe('20')
      const req = {
        page: Number(u.searchParams.get('page')),
        resource: u.searchParams.get('resource_id') ?? '',
      }
      requests.push(req)
      return reply(req.page, req.resource)
    }),
  )
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  const at = (id: string) => (
    <QueryClientProvider client={client}>
      <LocaleProvider>
        <RolloutAuditHistory rolloutId={id} />
      </LocaleProvider>
    </QueryClientProvider>
  )
  const result = render(at('r-1'))
  return { requests, select: (id: string) => result.rerender(at(id)) }
}

describe('rollout audit history', () => {
  it('translates a recorded audit outcome in the Chinese rollout detail without changing the action or actor', async () => {
    window.localStorage.setItem(LOCALE_STORAGE_KEY, 'zh')
    setup(() =>
      Response.json({
        items: [{ ...event(1), action: 'rollout.created', actor: 'operator-a' }],
        page: 1,
        page_size: 20,
        total: 1,
      }),
    )
    expect(await screen.findByText('rollout.created')).toBeVisible()
    expect(screen.getByText('已受理 · operator-a')).toBeVisible()
  })

  it('shows the initial 20 of 21, retains them after a next-page error and retries only that read', async () => {
    let retry = false
    const { requests } = setup((n) => (n === 1 ? page(first, 1, 21) : retry ? page([1], 2, 21) : fail()))
    await screen.findByText('Showing 20 of 21 audit events')
    expect(screen.queryByText('event-1')).not.toBeInTheDocument()
    fireEvent.click(screen.getByRole('button', { name: 'Load more audit events' }))
    expect(await screen.findByRole('alert')).toHaveTextContent('Previously loaded events are still shown')
    expect(screen.getByText('Showing 20 of 21 audit events')).toBeVisible()
    expect(screen.getByText('event-21')).toBeVisible()
    retry = true
    fireEvent.click(screen.getByRole('button', { name: 'Try again' }))
    await screen.findByText('Showing 21 of 21 audit events')
    expect(screen.getByText('event-1')).toBeVisible()
    expect(screen.getAllByText(/^event-/)).toHaveLength(21)
    expect(screen.queryByRole('button')).not.toBeInTheDocument()
    expect(requests).toEqual([1, 2, 2].map((page) => ({ page, resource: 'r-1' })))
  })

  it('removes overlapping events and shows when changing offset pages do not account for the total', async () => {
    let phase: 'initial' | 'error' | 'recovered' = 'initial'
    const { requests } = setup((n) => {
      if (phase === 'error') return fail()
      if (n === 1)
        return phase === 'initial'
          ? page(first, 1, 21)
          : page(
              first.map((id) => id + 1),
              1,
              22,
            )
      return page([2, 1], 2, 22)
    })
    fireEvent.click(await screen.findByRole('button', { name: 'Load more audit events' }))
    await screen.findByText('Showing 21 of 22 audit events')
    expect(screen.getAllByText('event-2')).toHaveLength(1)
    phase = 'error'
    fireEvent.click(screen.getByRole('button', { name: 'Refresh audit history' }))
    expect(await screen.findByRole('alert')).toHaveTextContent('Could not refresh audit history')
    expect(screen.getByText('Showing 21 of 22 audit events')).toBeVisible()
    phase = 'recovered'
    fireEvent.click(screen.getByRole('button', { name: 'Refresh audit history' }))
    await screen.findByText('Showing 22 of 22 audit events')
    expect(screen.getAllByText(/^event-/)).toHaveLength(22)
    expect(requests.map((r) => r.page)).toEqual([1, 2, 1, 1, 2])
  })

  it('distinguishes a failed initial read from a successfully empty history', async () => {
    let retry = false
    const { requests } = setup(() => (retry ? page([], 1, 0) : fail()))
    await screen.findByRole('button', { name: 'Try again' })
    expect(screen.queryByText('No audit records.')).not.toBeInTheDocument()
    retry = true
    fireEvent.click(screen.getByRole('button', { name: 'Try again' }))
    expect(await screen.findByText('No audit records.')).toBeVisible()
    expect(screen.getByText('Showing 0 of 0 audit events')).toBeVisible()
    expect(requests.map((r) => r.page)).toEqual([1, 1])
  })

  it('does not show earlier rollout records after the selection changes', async () => {
    const { select, requests } = setup((_, id) => (id === 'r-1' ? page(first, 1, 21) : page([80], 1, 1)))
    await screen.findByText('Showing 20 of 21 audit events')
    select('r-2')
    expect(await screen.findByText('Showing 1 of 1 audit events')).toBeVisible()
    expect(screen.queryByText('event-21')).not.toBeInTheDocument()
    expect(screen.getByText('event-80')).toBeVisible()
    expect(requests.map((r) => r.resource)).toEqual(['r-1', 'r-2'])
  })
})
