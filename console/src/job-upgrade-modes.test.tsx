import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { cleanup, fireEvent, render, screen, within } from '@testing-library/react'
import { afterEach, expect, it, vi } from 'vitest'
import type { Job } from './api'
import { ConfirmProvider } from './features/confirm'
import { JobEditor } from './features/job-editor'

afterEach(() => {
  cleanup()
  vi.unstubAllGlobals()
})

function mountEditor() {
  const job: Job = {
    job_id: 'meter',
    generation: 7,
    version: 1,
    desired_state: 'running',
    observed_state: 'running',
    convergence: 'converged',
    node_ids: ['running-a'],
    updated_at_ms: 0,
  }
  const writes: { path: string; body: Record<string, unknown> }[] = []
  vi.stubGlobal(
    'fetch',
    vi.fn(async (url: string, init?: RequestInit) => {
      const path = new URL(url, 'http://localhost').pathname
      if (!init?.body) return Response.json([])
      writes.push({ path, body: JSON.parse(String(init.body)) })
      if (path.endsWith('/validate'))
        return Response.json({ valid: true, warnings: [], required_capabilities: [], nodes: [] })
      if (path.endsWith('/upgrades')) return Response.json({ job }, { status: 202 })
      return Response.json(job)
    }),
  )
  const client = new QueryClient()
  const onError = vi.fn()
  const view = (mode: 'upgrade' | 'atomic') => (
    <QueryClientProvider client={client}>
      <ConfirmProvider>
        <JobEditor
          mode={mode}
          job={mode === 'atomic' ? job : { ...job, desired_state: 'stopped', observed_state: 'stopped' }}
          savepoint={
            mode === 'upgrade'
              ? {
                  job_id: 'meter',
                  job_version: 1,
                  checkpoint_id: 'sp-1',
                  kind: 'savepoint',
                  status: 'completed',
                  format_version: 1,
                  created_at_ms: 0,
                  updated_at_ms: 0,
                }
              : undefined
          }
          nodes={['running-a', 'other-b'].map((id) => ({
            id,
            version: '1',
            state: 'online',
            capabilities: [],
            streams_total: 0,
            streams_running: 0,
            streams_failed: 0,
          }))}
          busy={false}
          onClose={vi.fn()}
          onError={onError}
          onSaved={vi.fn()}
          onRefresh={vi.fn()}
          onAction={async (_label, run) => {
            await run()
          }}
        />
      </ConfirmProvider>
    </QueryClientProvider>
  )
  const { rerender } = render(view('upgrade'))
  return { writes, switchToAtomic: () => rerender(view('atomic')) }
}

async function validateThenOpenConfirmation() {
  fireEvent.click(screen.getByRole('button', { name: 'Validate Plan' }))
  const submit = screen.getByRole('button', { name: 'Submit upgrade' })
  await vi.waitFor(() => expect(submit).toBeEnabled())
  fireEvent.click(submit)
  return await screen.findByRole('alertdialog')
}

it('uses only the running placement after switching from a stopped upgrade draft to atomic', async () => {
  const { writes, switchToAtomic } = mountEditor()
  fireEvent.click(screen.getByRole('checkbox', { name: /other-b/ }))
  expect(screen.getByRole('checkbox', { name: /other-b/ })).toBeChecked()
  switchToAtomic()
  const running = screen.getByRole('checkbox', { name: /running-a/ })
  const other = screen.getByRole('checkbox', { name: /other-b/ })
  expect(running).toBeDisabled()
  expect(running).toBeChecked()
  expect(other).toBeDisabled()
  expect(other).not.toBeChecked()
  const dialog = await validateThenOpenConfirmation()
  expect(writes[0].body.node_ids).toEqual(['running-a'])
  expect(dialog).not.toHaveTextContent(/selected savepoint/i)
  fireEvent.click(within(dialog).getByRole('button', { name: 'Submit upgrade' }))
  const banner = (await screen.findByText('Atomic upgrade accepted')).parentElement!
  expect(banner).not.toHaveTextContent(/without stopping|stopped and pending recovery/i)
  expect(within(banner).queryByRole('button', { name: /start/i })).toBeNull()
  expect(writes[1].body).toMatchObject({ mode: 'atomic', expected_generation: 7, node_ids: ['running-a'] })
})

it('keeps the chosen savepoint, placement and manual Start action for a stopped upgrade', async () => {
  const { writes } = mountEditor()
  fireEvent.click(screen.getByRole('checkbox', { name: /other-b/ }))
  const dialog = await validateThenOpenConfirmation()
  expect(dialog).toHaveTextContent('sp-1')
  fireEvent.click(within(dialog).getByRole('button', { name: 'Submit upgrade' }))
  const start = await screen.findByRole('button', { name: 'Start meter' })
  expect(writes[1].body).toMatchObject({ savepoint_id: 'sp-1', node_ids: ['running-a', 'other-b'] })
  fireEvent.click(start)
  await vi.waitFor(() =>
    expect(writes.at(-1)).toEqual({
      path: '/api/v1/jobs/meter/desired-state',
      body: { state: 'running' },
    }),
  )
})
