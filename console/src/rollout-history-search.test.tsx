import { cleanup, fireEvent, render, screen, waitFor, within } from '@testing-library/react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { Rollouts } from './features/rollouts'
import { ConfirmProvider } from './features/confirm'

const row = (rollout_id: string, config_version_id: string, state: string) => ({
  rollout_id,
  config_version_id,
  state,
  batch_size: 1,
  current_batch: 0,
  total_targets: 1,
  created_at_ms: 1,
  updated_at_ms: 1,
})
const records = [row('batch-a', 'ver-old', 'paused'), row('batch-b', 'ver-new', 'converged')]

function renderRollouts(items: typeof records) {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  const fetchMock = vi.fn(async (url: string) => {
    const path = url.split('?')[0]
    const match = items.find((item) => path.endsWith('/rollouts/' + item.rollout_id))
    const rows = path.endsWith('/rollouts') ? items : []
    return {
      ok: true,
      json: async () =>
        match ? { rollout: match, targets: [] } : { items: rows, page: 1, page_size: 50, total: rows.length },
    }
  })
  vi.stubGlobal('fetch', fetchMock)
  render(
    <QueryClientProvider client={client}>
      <ConfirmProvider>
        <Rollouts canMutate={false} onError={vi.fn()} />
      </ConfirmProvider>
    </QueryClientProvider>,
  )
}
afterEach(() => {
  cleanup()
  vi.unstubAllGlobals()
})

describe('rollout history search', () => {
  it('recovers from a search miss without manually deleting the search', async () => {
    renderRollouts(records)
    await screen.findByRole('button', { name: /batch-a/ })
    const search = screen.getByRole('searchbox', { name: 'Search releases' })
    fireEvent.change(search, { target: { value: 'no-such-rollout' } })
    expect(screen.getByText('No matching results.')).toBeInTheDocument()
    fireEvent.click(screen.getByRole('button', { name: 'Clear filters' }))
    expect(search).toHaveValue('')
    expect(within(screen.getByRole('button', { name: /batch-a/ })).getByTitle('paused')).toBeInTheDocument()
    expect(
      within(screen.getByRole('button', { name: /batch-b/ })).getByTitle('converged'),
    ).toBeInTheDocument()
  })
  it('does not describe whitespace as an active filter on an empty history', async () => {
    renderRollouts([])
    await screen.findByText('No rollouts recorded.')
    fireEvent.change(screen.getByRole('searchbox', { name: 'Search releases' }), { target: { value: '   ' } })
    expect(screen.getByText('No rollouts recorded.')).toBeInTheDocument()
    expect(screen.queryByRole('button', { name: 'Clear filters' })).not.toBeInTheDocument()
  })
  it('matches a version ignoring case and padding, and inspects the matching row', async () => {
    renderRollouts(records)
    await screen.findByRole('button', { name: /batch-a/ })
    fireEvent.change(screen.getByRole('searchbox', { name: 'Search releases' }), {
      target: { value: '  VER-NEW  ' },
    })
    expect(screen.queryByRole('button', { name: /batch-a/ })).not.toBeInTheDocument()
    fireEvent.click(screen.getByRole('button', { name: /batch-b/ }))
    const panel = await screen.findByRole('region', { name: 'ROLLOUT DETAIL' })
    expect(within(panel).getByRole('heading', { name: 'batch-b' })).toBeInTheDocument()
    expect(within(panel).getByTitle('converged')).toBeInTheDocument()
    fireEvent.click(within(panel).getByRole('button', { name: 'Close' }))
    await waitFor(() =>
      expect(screen.queryByRole('region', { name: 'ROLLOUT DETAIL' })).not.toBeInTheDocument(),
    )
  })
})
