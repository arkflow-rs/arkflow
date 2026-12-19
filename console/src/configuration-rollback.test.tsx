import { cleanup, fireEvent, render, screen, waitFor, within } from '@testing-library/react'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { App } from './app'

const operator = { id: 'qa', roles: ['operator'], actions: ['read', 'configure'] }
const viewer = { id: 'qa-viewer', roles: ['viewer'], actions: ['read'] }
const agentVersions = [{ id: 'local-42', created_at_ms: 42, format: 'json' }]
const publication = { id: 'release-41', applied_at_ms: 41 }
const hubHistory = { source: 'hub', items: [publication] }
const json = (body: unknown, status = 200) => new Response(JSON.stringify(body), { status })
const pages = (items: unknown[]) => ({ items, page: 1, page_size: 100, total: items.length })

function mount(
  history: unknown = hubHistory,
  principal = operator,
  responseVersion = 'release-41',
  status = 202,
) {
  const fetch = vi.fn(async (url: string) => {
    if (url.endsWith('/system'))
      return json({ id: 'arkflow-control-hub', capabilities: ['fleet_aggregation'], principal })
    if (url.includes('/nodes?')) return json(pages(['A', 'B'].map((id) => ({ id, state: 'online' }))))
    if (url.endsWith('/configuration/versions?source=hub'))
      return json(url.includes('/nodes/A/') ? history : { source: 'hub', items: [] })
    if (url.endsWith('/configuration/versions')) return json(agentVersions)
    if (url.endsWith('/configuration')) return json({ streams: [], password: '[REDACTED]' })
    if (url.includes('/configuration/rollback/')) {
      if (status !== 202)
        return json({ code: 'invalid_configuration', message: 'configuration version not found' }, status)
      return json({ rollout_id: 'roll1', config_version_id: responseVersion, node_id: 'A' }, 202)
    }
    if (url.endsWith('/rollouts/roll1'))
      return json({
        rollout: { rollout_id: 'roll1', config_version_id: responseVersion, state: 'converged' },
        targets: [
          { rollout_id: 'roll1', node_id: 'A', state: 'succeeded', observed_config_version: responseVersion },
        ],
      })
    return json(pages([]))
  })
  vi.stubGlobal('fetch', fetch)
  window.history.replaceState(null, '', '/configuration?node_id=A')
  render(<App />)
  return fetch
}

async function confirm() {
  const dialog = await screen.findByRole('alertdialog')
  expect(dialog).toHaveTextContent('Rollback A to release-41?')
  fireEvent.click(within(dialog).getByRole('button', { name: 'Rollback' }))
}

afterEach(() => {
  cleanup()
  vi.unstubAllGlobals()
})

describe('configuration rollback identifiers', () => {
  it('selects the confirmed Hub ID, not the Agent ID; no release from A is actionable on B', async () => {
    const fetch = mount()
    await screen.findByText('local-42')
    await screen.findByText('release-41')
    expect(screen.getByRole('textbox', { name: 'Configuration editor' })).toHaveAttribute(
      'aria-readonly',
      'true',
    )
    const rollback = screen.getByRole('button', { name: 'Rollback' })
    expect(rollback.closest('.version')).toHaveTextContent('release-41')
    fireEvent.click(rollback)
    await confirm()
    await waitFor(() =>
      expect(
        fetch.mock.calls.some(([url]) => url.endsWith('/nodes/A/configuration/rollback/release-41')),
      ).toBe(true),
    )
    await waitFor(() => expect(fetch.mock.calls.some(([url]) => url.endsWith('/rollouts/roll1'))).toBe(true))
    fireEvent.change(screen.getByRole('combobox', { name: 'Compute node' }), { target: { value: 'B' } })
    expect(await screen.findByText('No confirmed releases for this node.')).toBeVisible()
    expect(screen.queryByRole('button', { name: 'Rollback' })).toBeNull()
  })

  it('keeps an older Hub with unknown ID namespace compare-only', async () => {
    const fetch = mount(agentVersions)
    expect(await screen.findByText(/does not report verified release history/)).toBeVisible()
    expect(screen.getByText('local-42')).toBeVisible()
    expect(screen.queryByRole('button', { name: 'Rollback' })).toBeNull()
    expect(fetch.mock.calls.every(([url]) => !url.includes('/rollback/'))).toBe(true)
  })

  it('supports Agent-local rollback only when a volatile Hub explicitly advertises it', async () => {
    mount({ source: 'agent' })
    await screen.findByText('local-42')
    expect((await screen.findByRole('button', { name: 'Rollback' })).closest('.version')).toHaveTextContent(
      'local-42',
    )
  })

  it('keeps rollback permission-gated', async () => {
    const fetch = mount(hubHistory, viewer)
    await screen.findByText('release-41')
    expect(screen.getByRole('button', { name: 'Rollback' })).toBeDisabled()
    expect(fetch.mock.calls.every(([url]) => !url.includes('/rollback/'))).toBe(true)
  })

  it.each([
    ['no longer known to the Hub', 'release-41', 400, /configuration version not found/],
    ['a receipt for another version', 'unexpected-99', 202, /cannot confirm the result/i],
  ])('does not report success for %s', async (_, version, status, message) => {
    const fetch = mount(hubHistory, operator, version, status)
    await screen.findByText('release-41')
    fireEvent.click(screen.getByRole('button', { name: 'Rollback' }))
    await confirm()
    expect(await screen.findByText(message)).toBeVisible()
    expect(fetch.mock.calls.every(([url]) => !url.endsWith('/rollouts/roll1'))).toBe(true)
  })
})
