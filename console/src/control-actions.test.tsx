import { cleanup, fireEvent, render, screen, waitFor, within } from '@testing-library/react'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { App } from './app'
import { changeConfigText, configEditor, configEditorText } from './config-editor-test-utils'

const page = (items: unknown[]) => ({ items, page: 1, page_size: 100, total: items.length })
const ok = (value: unknown, status = 200) => ({ ok: true, status, json: async () => value })
const local = { id: 'arkflow-control-plane', capabilities: ['single_node'] }
const hub = { id: 'arkflow-control-hub', capabilities: ['fleet_aggregation'] }
const version = { id: 'v1', format: 'yaml', created_at_ms: 1 }

// Exercise the shell's routing, confirmation dialog and query refresh, not
// just the API helper. Deliberately use the same node name on both planes.
function mount(url: string, system: unknown, respond: (path: string, init: RequestInit) => unknown) {
  const calls: string[] = []
  vi.stubGlobal('fetch', async (input: string, init: RequestInit = {}) => {
    const path = (input.endsWith('?source=hub') ? input : input.split('?')[0]).replace('/api/v1', '')
    calls.push(`${init.method ?? 'GET'} ${path}`)
    if (path === '/system') return ok(await system)
    if (path === '/nodes') return ok(page([{ id: 'local-node', state: 'online' }]))
    return respond(path, init) ?? ok(page([]))
  })
  window.history.replaceState(null, '', url)
  render(<App />)
  return calls
}

const stream = { id: 'orders', node_id: 'local-node', state: 'running', metrics: {} }
const button = (name: string) => screen.getByRole('button', { name })
async function confirmAction(name: string) {
  await waitFor(() => expect(button(name)).toBeEnabled())
  fireEvent.click(button(name))
  fireEvent.click(within(await screen.findByRole('alertdialog')).getByRole('button', { name }))
}

afterEach(() => {
  cleanup()
  vi.unstubAllGlobals()
  window.history.replaceState(null, '', '/')
})

describe('stream command receipts', () => {
  it.each(['Start', 'Stop', 'Restart'])(
    'uses the standalone route for %s even with a selected node',
    async (action) => {
      const calls = mount('/runtime?node_id=local-node', local, (path, init) => {
        if (path === '/streams') return ok(page([stream]))
        if (init.method === 'POST') return ok({ id: 'op-1', state: 'queued' }, 202)
        if (path === '/operations/op-1') return ok({ id: 'op-1', state: 'succeeded' })
      })
      await confirmAction(action)
      await waitFor(() => expect(calls).toContain('GET /operations/op-1'))
      expect(calls).not.toContain('GET /events/stream')
      expect(calls).not.toContain('GET /auth/oidc/status')
      expect(calls.filter((call) => call.startsWith('POST'))).toEqual([
        `POST /streams/orders/${action.toLowerCase()}`,
      ])
    },
  )

  it('tracks the durable Hub operation, not the restart action or an undefined id', async () => {
    let reads = 0
    const calls = mount('/runtime', { ...hub, capabilities: [] }, (path, init) => {
      if (path === '/streams') return ok(page([stream]))
      if (init.method === 'POST')
        return ok({ operation_id: 'intent-1', action_id: 'restart-1', intent_state: 'accepted' }, 202)
      if (path === '/operations/intent-1') {
        reads++
        return reads === 1
          ? ok({ id: 'intent-1', state: 'queued', intent_state: 'accepted' })
          : ok({ id: 'intent-1', state: 'succeeded', intent_state: 'converged' })
      }
    })
    await confirmAction('Restart')
    expect(calls).toContain('GET /events/stream')
    await waitFor(() => expect(calls.filter((call) => call === 'GET /streams')).toHaveLength(2))
    expect(calls.filter((call) => call.startsWith('POST'))).toEqual([
      'POST /nodes/local-node/streams/orders/restart',
    ])
    expect(calls.filter((call) => call.startsWith('GET /operations/'))).toEqual([
      'GET /operations/intent-1',
      'GET /operations/intent-1',
    ])
  })

  it('reports a blocked intent without replaying the command', async () => {
    const calls = mount('/runtime', hub, (path, init) => {
      if (path === '/streams') return ok(page([stream]))
      if (init.method === 'POST') return ok({ operation_id: 'intent-1' }, 202)
      if (path === '/operations/intent-1')
        return ok({ id: 'intent-1', state: 'failed', intent_state: 'blocked' })
    })
    await confirmAction('Start')
    expect(await screen.findByText('Operation blocked')).toBeInTheDocument()
    expect(calls.filter((call) => call.startsWith('POST'))).toHaveLength(1)
  })

  it('does not poll a missing tracking identifier or infer success from 202', async () => {
    const calls = mount('/runtime', hub, (path, init) => {
      if (path === '/streams') return ok(page([stream]))
      if (init.method === 'POST') return ok({ operation_id: ' ' }, 202)
    })
    await confirmAction('Stop')
    expect(await screen.findByText(/cannot confirm the result/i)).toBeInTheDocument()
    expect(calls.some((call) => call.startsWith('GET /operations/'))).toBe(false)
  })

  it('never falls back to a local mutation for a Hub stream with no target', async () => {
    const calls = mount('/runtime', hub, (path) =>
      path === '/streams' ? ok(page([{ ...stream, node_id: undefined }])) : undefined,
    )
    await confirmAction('Stop')
    expect(await screen.findByText('Node unavailable')).toBeInTheDocument()
    expect(calls.some((call) => call.startsWith('POST'))).toBe(false)
  })

  it('does not guess the endpoint while system identity is pending', async () => {
    let resolve!: (value: unknown) => void
    const system = new Promise((done) => {
      resolve = done
    })
    mount('/runtime', system, (path) => (path === '/streams' ? ok(page([stream])) : undefined))
    expect(await screen.findByRole('button', { name: 'Start' })).toBeDisabled()
    resolve(local)
    await waitFor(() => expect(button('Start')).toBeEnabled())
  })
})

describe('configuration mutation receipts', () => {
  it('opens a fresh local draft explicitly, saves it and publishes only after validation', async () => {
    let draft: unknown
    let applied = false
    const calls = mount('/configuration?node_id=local-node', local, (path, init) => {
      if (path === '/configuration/draft') {
        if (init.method === 'PUT') draft = JSON.parse(String(init.body))
        return draft ? ok(draft) : { ok: true, status: 204 }
      }
      if (path === '/configuration') return ok({ streams: [], secret: '<redacted>' })
      if (path === '/configuration/versions') return ok(applied ? [version] : [])
      if (path === '/configuration/validate') return ok({ valid: true, errors: [] })
      if (path === '/configuration/apply') {
        applied = true
        return ok({ version, affected_streams: [] }, 202)
      }
    })
    await waitFor(() => expect(configEditor()).toHaveAttribute('aria-readonly', 'true'))
    expect(button('Create draft from active config')).toBeDisabled()
    expect(button('Publish')).toBeDisabled()
    fireEvent.click(button('New blank draft'))
    expect(configEditorText()).toBe('')
    expect(button('Save draft')).toBeDisabled()
    expect(calls.some((call) => call.startsWith('PUT'))).toBe(false)
    changeConfigText('streams: []')
    fireEvent.click(button('Save draft'))
    await screen.findByText(/Draft is saved/)
    expect(draft).toEqual({ format: 'yaml', content: 'streams: []' })
    expect(button('Publish')).toBeDisabled()
    fireEvent.click(button('Validate'))
    await waitFor(() => expect(button('Publish')).toBeEnabled())
    await confirmAction('Publish')
    expect(await screen.findByText('v1')).toBeInTheDocument()
    expect(calls.some((call) => /\/operations\/|\/nodes\//.test(call))).toBe(false)
  })

  it('starts from an unmasked active configuration without silently saving it', async () => {
    const calls = mount('/configuration', local, (path) => {
      if (path === '/configuration/draft') return { ok: true, status: 204 }
      if (path === '/configuration') return ok({ streams: [] })
      if (path === '/configuration/versions') return ok([])
    })
    fireEvent.click(await screen.findByRole('button', { name: 'Create draft from active config' }))
    expect(configEditor()).toHaveAttribute('aria-readonly', 'false')
    expect(configEditorText()).toBe(JSON.stringify({ streams: [] }, null, 2))
    expect(button('Save draft')).toBeEnabled()
    expect(calls.some((call) => call.startsWith('PUT'))).toBe(false)
  })

  it('keeps the empty draft read-only without configure access', async () => {
    const calls = mount(
      '/configuration',
      { ...local, principal: { id: 'viewer', roles: ['viewer'], actions: ['read'] } },
      (path) => {
        if (path === '/configuration/draft') return { ok: true, status: 204 }
        if (path === '/configuration') return ok({ streams: [] })
        if (path === '/configuration/versions') return ok([])
      },
    )
    expect(await screen.findByRole('button', { name: 'New blank draft' })).toBeDisabled()
    expect(configEditor()).toHaveAttribute('aria-readonly', 'true')
    expect(button('Save draft')).toBeDisabled()
    expect(button('Publish')).toBeDisabled()
    expect(calls.every((call) => call.startsWith('GET'))).toBe(true)
  })

  it('keeps draft read failures distinct from an empty draft', async () => {
    mount('/configuration', local, (path) => {
      if (path === '/configuration/draft')
        return {
          ok: false,
          status: 503,
          headers: new Headers(),
          json: async () => ({ message: 'Draft temporarily unavailable' }),
        }
      if (path === '/configuration') return ok({ streams: [] })
      if (path === '/configuration/versions') return ok([])
    })
    await screen.findAllByText(/Draft temporarily unavailable/)
    expect(screen.queryByRole('button', { name: 'New blank draft' })).not.toBeInTheDocument()
    expect(screen.queryByLabelText('Configuration editor')).not.toBeInTheDocument()
  })

  it('refreshes synchronous local rollback without polling for an operation', async () => {
    let applied = false
    const calls = mount('/configuration', local, (path) => {
      if (path === '/configuration/draft') return { ok: true, status: 204 }
      if (path === '/configuration') return ok({ streams: [] })
      if (path === '/configuration/versions') return ok(applied ? [{ ...version, id: 'v2' }] : [version])
      if (path === '/configuration/rollback/v1') {
        applied = true
        return ok({ rollback_from: 'v1', version: { ...version, id: 'v2' }, affected_streams: [] }, 202)
      }
    })
    await confirmAction('Rollback')
    expect(await screen.findByText('v2')).toBeInTheDocument()
    expect(calls.some((call) => call.startsWith('GET /operations/'))).toBe(false)
  })

  it('does not report convergence for a different observed configuration version', async () => {
    const rollout = { rollout_id: 'ro-1', config_version_id: 'cfg-1', node_id: 'local-node' }
    const calls = mount('/configuration?node_id=local-node', hub, (path) => {
      if (path.endsWith('/configuration')) return ok({ streams: [] })
      if (path.endsWith('/configuration/versions?source=hub'))
        return ok({ source: 'hub', items: [{ id: 'cfg-1', applied_at_ms: 1 }] })
      if (path.endsWith('/configuration/versions')) return ok([version])
      if (path.endsWith('/configuration/rollback/cfg-1')) return ok({ ...rollout, state: 'pending' }, 202)
      if (path === '/rollouts/ro-1')
        return ok({
          rollout: { ...rollout, state: 'converged' },
          targets: [
            { rollout_id: 'ro-1', node_id: 'local-node', state: 'succeeded', observed_config_version: 'v0' },
          ],
        })
    })
    await confirmAction('Rollback')
    expect(await screen.findByText(/cannot confirm the result/i)).toBeInTheDocument()
    expect(calls.filter((call) => call.endsWith('/configuration/versions'))).toHaveLength(1)
  })

  it.each(['converged', 'paused'])(
    'tracks Hub configuration rollback through the rollout: %s',
    async (state) => {
      const rollout = { rollout_id: 'ro-1', config_version_id: 'cfg-1', node_id: 'local-node' }
      const target = { rollout_id: 'ro-1', node_id: 'local-node', observed_config_version: 'cfg-1' }
      let reads = 0
      const calls = mount('/configuration?node_id=local-node', hub, (path) => {
        if (path.endsWith('/configuration')) return ok({ streams: [] })
        if (path.endsWith('/configuration/versions?source=hub'))
          return ok({ source: 'hub', items: [{ id: 'cfg-1', applied_at_ms: 1 }] })
        if (path.endsWith('/configuration/versions')) return ok([version])
        if (path.endsWith('/configuration/rollback/cfg-1'))
          return ok({ ...rollout, state: 'pending', intent_id: 'ro-1' }, 202)
        if (path === '/rollouts/ro-1') {
          reads++
          if (reads === 1)
            return ok({
              rollout: { ...rollout, state: 'pending' },
              targets: [{ ...target, state: 'applying' }],
            })
          return ok({
            rollout: { ...rollout, state },
            targets: [{ ...target, state: state === 'paused' ? 'failed' : 'succeeded' }],
          })
        }
      })
      await confirmAction('Rollback')
      if (state === 'paused') expect(await screen.findByText(/ro-1.*paused/)).toBeInTheDocument()
      else
        await waitFor(() =>
          expect(calls.filter((call) => call.endsWith('/configuration/versions'))).toHaveLength(2),
        )
      expect(reads).toBe(2)
      expect(calls.filter((call) => call.startsWith('POST'))).toEqual([
        'POST /nodes/local-node/configuration/rollback/cfg-1',
      ])
      expect(calls.some((call) => call.startsWith('GET /operations/'))).toBe(false)
    },
  )
})
