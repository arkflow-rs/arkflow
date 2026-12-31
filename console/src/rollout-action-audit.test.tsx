import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { cleanup, fireEvent, render, screen, within } from '@testing-library/react'
import { afterEach, expect, it, vi } from 'vitest'
import { ConfirmProvider } from './features/confirm'
import { Rollouts } from './features/rollouts'

afterEach(() => {
  cleanup()
  vi.unstubAllGlobals()
})

it('shows the accepted pause in the open rollout audit history without reopening the detail', async () => {
  const id = 'rollout-1'
  let paused = false
  let posts = 0
  const snapshot = () => ({
    rollout_id: id,
    config_version_id: 'v1',
    state: paused ? 'paused' : 'applying',
    current_batch: 0,
    batch_size: 1,
    total_targets: 1,
    created_at_ms: 1,
    updated_at_ms: paused ? 2 : 1,
  })
  const page = (items: unknown[]) => ({ items, page: 1, page_size: 20, total: items.length })
  vi.stubGlobal('fetch', async (input: string, init: RequestInit = {}) => {
    const url = new URL(input, 'http://localhost')
    const path = url.pathname.replace('/api/v1', '')
    if (path === '/rollouts') return Response.json(page([snapshot()]))
    if (path === `/rollouts/${id}`)
      return Response.json({ rollout: snapshot(), targets: [{ node_id: 'n1', state: snapshot().state }] })
    if (path === `/rollouts/${id}/actions` && init.method === 'POST') {
      expect(JSON.parse(String(init.body))).toEqual({ action: 'pause' })
      posts++
      paused = true
      return Response.json(snapshot())
    }
    if (path === '/audit') {
      expect(url.searchParams.get('resource_id')).toBe(id)
      const actions = paused ? ['rollout.pause', 'rollout.create'] : ['rollout.create']
      return Response.json(
        page(
          actions.map((action, i) => ({
            action,
            event_id: actions.length - i,
            outcome: 'accepted',
            occurred_at_ms: actions.length - i,
          })),
        ),
      )
    }
    return Response.json(page([]))
  })
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  render(
    <QueryClientProvider client={client}>
      <ConfirmProvider>
        <Rollouts onError={vi.fn()} />
      </ConfirmProvider>
    </QueryClientProvider>,
  )

  fireEvent.click(await screen.findByRole('button', { name: /rollout-1/ }))
  const detail = within(await screen.findByRole('region', { name: 'ROLLOUT DETAIL' }))
  expect(await detail.findByText('rollout.create')).toBeVisible()
  fireEvent.click(detail.getByRole('button', { name: 'Pause' }))
  expect(await detail.findByRole('button', { name: 'Resume' })).toBeEnabled()
  expect(await detail.findByText('rollout.pause')).toBeVisible()
  expect(detail.getByText('Showing 2 of 2 audit events')).toBeVisible()
  expect(posts).toBe(1)
})
