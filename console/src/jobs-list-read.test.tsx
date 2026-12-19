import { act, cleanup, fireEvent, render, screen, within } from '@testing-library/react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { MemoryRouter } from 'react-router'
import { afterEach, expect, it, vi } from 'vitest'
import { ConfirmProvider } from './features/confirm'
import { Jobs } from './features/jobs'

const job = {
  job_id: 'meter-stream',
  version: 1,
  generation: 1,
  node_ids: [],
  desired_state: 'running',
  observed_state: 'running',
  convergence: 'converged',
}
const page = (items: unknown[]) => ({ items, page: 1, page_size: 100, total: items.length })
afterEach(() => {
  cleanup()
  vi.unstubAllGlobals()
})

function mount(initialItems: unknown[], initialStatus = 200) {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  let items = initialItems
  let status = initialStatus
  const reads: string[] = []
  const writes: string[] = []
  vi.stubGlobal(
    'fetch',
    vi.fn(async (url: string, init?: RequestInit) => {
      const path = new URL(url, 'http://localhost').pathname
      if ((init?.method ?? 'GET') !== 'GET') writes.push(path)
      reads.push(path)
      if (path.endsWith('/jobs'))
        return Response.json(status === 200 ? page(items) : { message: 'No snapshot' }, { status })
      return Response.json(page([]))
    }),
  )
  render(
    <MemoryRouter>
      <QueryClientProvider client={client}>
        <ConfirmProvider>
          <Jobs onError={vi.fn()} />
        </ConfirmProvider>
      </QueryClientProvider>
    </MemoryRouter>,
  )
  return {
    writes,
    reads,
    reply: (code: number, next = items) => {
      status = code
      items = next
    },
    refresh: () =>
      act(async () => {
        await client.invalidateQueries({ queryKey: ['live', 'jobs'] })
      }),
  }
}

it('offers a read-only retry after a failed first read, then shows a verified empty result', async () => {
  const m = mount([], 503)
  expect(await screen.findByText('The job list could not be loaded.')).toBeVisible()
  expect(screen.queryByText('No jobs registered.')).toBeNull()
  const prior = m.reads.length
  m.reply(200)
  fireEvent.click(screen.getByRole('button', { name: 'Retry job list' }))
  expect(await screen.findByText('No jobs registered.')).toBeVisible()
  expect(m.reads.slice(prior)).toEqual(['/api/v1/jobs'])
  expect(m.writes).toEqual([])
})

it('retains rows after a transient failed GET but only re-enables their controls after a successful read', async () => {
  const m = mount([job])
  const row = () => within(screen.getByText(job.job_id).closest('.work-row') as HTMLElement)
  await screen.findByText(job.job_id)
  expect(row().getByRole('button', { name: 'Pause' })).toBeEnabled()
  m.reply(503)
  await m.refresh()
  expect(await screen.findByText(/Last known rows/)).toBeVisible()
  expect(row().getByRole('button', { name: 'Pause' })).toBeDisabled()
  expect(row().getByRole('button', { name: 'Stop' })).toBeDisabled()
  const prior = m.reads.length
  m.reply(200)
  fireEvent.click(screen.getByRole('button', { name: 'Retry job list' }))
  await vi.waitFor(() => expect(row().getByRole('button', { name: 'Stop' })).toBeEnabled())
  expect(screen.queryByText(/Last known rows/)).toBeNull()
  expect(m.reads.slice(prior)).toEqual(['/api/v1/jobs'])
  expect(m.writes).toEqual([])
})

it('never labels an outdated empty result as a current empty job list', async () => {
  const m = mount([])
  expect(await screen.findByText('No jobs registered.')).toBeVisible()
  m.reply(503)
  await m.refresh()
  expect(await screen.findByText(/Last known rows/)).toBeVisible()
  expect(screen.queryByText('No jobs registered.')).toBeNull()
  expect(screen.getByRole('button', { name: 'Retry job list' })).toBeEnabled()
})

it('does not submit a previously opened confirmation after the list read fails', async () => {
  const m = mount([job])
  await screen.findByText(job.job_id)
  fireEvent.click(screen.getByRole('button', { name: 'Stop' }))
  const dialog = await screen.findByRole('alertdialog')
  m.reply(503)
  await m.refresh()
  await screen.findByText(/Last known rows/)
  fireEvent.click(within(dialog).getByRole('button', { name: 'Stop' }))
  await vi.waitFor(() => expect(dialog).not.toBeInTheDocument())
  expect(m.writes).toEqual([])
})
