import { act, cleanup, fireEvent, render, screen, waitFor } from '@testing-library/react'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { App } from './app'

const names = ['A', 'B']
const nodes = names.map((id) => ({
  id,
  state: 'online',
  version: 'lab',
  capabilities: [],
  streams_total: 0,
  streams_running: 0,
  streams_failed: 0,
}))
const response = (data: unknown) => new Response(JSON.stringify(data))
const page = (items: unknown[]) => ({ items, page: 1, page_size: 100, total: items.length })
const versions = (node: string, latest: number) =>
  Array.from({ length: latest }, (_, index) => ({
    id: node + (index + 1),
    created_at_ms: index + 1,
    format: 'json',
  }))

function deferred<T>() {
  let resolve!: (result: T) => void
  let reject!: (error: Error) => void
  const promise = new Promise<T>((ok, err) => {
    resolve = ok
    reject = err
  })
  return { promise, resolve, reject }
}

function hubFixture() {
  const current = { A: 2, B: 2 }
  const fetch = vi.fn(async (url: string) => {
    if (url.endsWith('/system'))
      return response({ id: 'arkflow-control-hub', capabilities: ['fleet_aggregation'] })
    if (url.includes('/events/stream')) return new Response()
    if (url.includes('/nodes?')) return response(page(nodes))
    const config = url.match(/\/nodes\/(A|B)\/configuration(?:\/(versions|diff))?/)
    if (!config) return response(page([]))
    const node = config[1] as keyof typeof current
    if (url.endsWith('/versions?source=hub')) return response({ source: 'hub', items: [] })
    if (config[2] === 'versions') return response(versions(node, current[node]))
    return response({ value: current[node] })
  })
  vi.stubGlobal('fetch', fetch)
  window.history.replaceState(null, '', '/configuration?node_id=A')
  return { current, fetch }
}

const selected = () => screen.getByRole('combobox', { name: 'Compute node' })
const editor = () => screen.getByRole('textbox', { name: 'Configuration editor' })

afterEach(() => {
  cleanup()
  vi.unstubAllGlobals()
})

describe('configuration query scope', () => {
  it('refreshes the Hub snapshot and history for the current node only and re-reads on return', async () => {
    const { current, fetch } = hubFixture()
    const calls = (name: string, versions = false) =>
      fetch.mock.calls.filter(([url]) =>
        url.endsWith('/nodes/' + name + '/configuration' + (versions ? '/versions' : '')),
      ).length
    render(<App />)
    await screen.findByText('A2', { selector: 'strong' })
    // Agent history and active config are separate queries. Seeing a version
    // row does not mean the matching snapshot is already rendered.
    await waitFor(() => expect(editor()).toHaveValue('{\n  "value": 2\n}'))
    current.A = 3
    const ordinary = fetch.getMockImplementation()!
    const delayedSnapshot = deferred<Response>()
    fetch.mockImplementation(async (url) =>
      url.endsWith('/nodes/A/configuration') && current.A === 3 ? delayedSnapshot.promise : ordinary(url),
    )
    const refresh = screen.getByRole('button', { name: /refresh/i })
    await waitFor(() => expect(refresh).toBeEnabled())
    fireEvent.click(refresh)
    await screen.findByText('A3', { selector: 'strong' })
    await act(async () => {
      delayedSnapshot.resolve(response({ value: 3 }))
    })
    await waitFor(() => expect(editor()).toHaveValue('{\n  "value": 3\n}'))
    expect(calls('A')).toBeGreaterThan(1)
    expect(calls('A', true)).toBeGreaterThan(1)
    expect(calls('B')).toBe(0)
    expect(fetch.mock.calls.some(([url]) => url.includes('/configuration/draft'))).toBe(false)

    current.B = 6
    fireEvent.change(selected(), { target: { value: 'B' } })
    await screen.findByText('B6', { selector: 'strong' })
    await waitFor(() => expect(editor()).toHaveValue('{\n  "value": 6\n}'))
    current.A = 4
    fireEvent.change(selected(), { target: { value: 'A' } })
    await screen.findByText('A4', { selector: 'strong' })
    await waitFor(() => expect(editor()).toHaveValue('{\n  "value": 4\n}'))
  })

  it('labels the last known configuration when only the snapshot refresh fails, and recovers on retry', async () => {
    const { current, fetch } = hubFixture()
    const ordinary = fetch.getMockImplementation()!
    let offline = false
    fetch.mockImplementation(async (url) =>
      offline && url.endsWith('/nodes/A/configuration')
        ? new Response('Snapshot temporarily unavailable', { status: 503 })
        : ordinary(url),
    )
    render(<App />)
    await waitFor(() => expect(editor()).toHaveValue('{\n  "value": 2\n}'))

    const refresh = screen.getByRole('button', { name: /refresh/i })
    current.A = 3
    offline = true
    await waitFor(() => expect(refresh).toBeEnabled())
    fireEvent.click(refresh)
    await screen.findByText('A3', { selector: 'strong' })
    expect(await screen.findByText(/last known configuration/i)).toBeInTheDocument()
    expect(editor()).toHaveValue('{\n  "value": 2\n}')
    expect(screen.queryByText(/active configuration is redacted/i)).not.toBeInTheDocument()

    offline = false
    await waitFor(() => expect(refresh).toBeEnabled())
    fireEvent.click(refresh)
    await waitFor(() => expect(editor()).toHaveValue('{\n  "value": 3\n}'))
    expect(screen.queryByText(/last known configuration/i)).not.toBeInTheDocument()
    expect(screen.getByText(/active configuration is redacted/i)).toBeInTheDocument()
  })

  it('ignores late A results after A → B → A, and late B errors after leaving B', async () => {
    const { fetch } = hubFixture()
    const ordinary = fetch.getMockImplementation()!
    const firstA = deferred<Response>()
    const firstB = deferred<Response>()
    const secondA = deferred<Response>()
    let aCount = 0
    fetch.mockImplementation(async (url) => {
      if (url.includes('/nodes/A/configuration/diff')) return aCount++ ? secondA.promise : firstA.promise
      if (url.includes('/nodes/B/configuration/diff')) return firstB.promise
      return ordinary(url)
    })
    render(<App />)
    await screen.findByText('A2', { selector: 'strong' })
    fireEvent.click(screen.getAllByRole('button', { name: 'Compare' })[0])
    fireEvent.change(selected(), { target: { value: 'B' } })
    await screen.findByText('B2', { selector: 'strong' })
    fireEvent.click(screen.getAllByRole('button', { name: 'Compare' })[0])
    fireEvent.change(selected(), { target: { value: 'A' } })
    await screen.findByText('A2', { selector: 'strong' })
    fireEvent.click(screen.getAllByRole('button', { name: 'Compare' })[0])
    await act(async () => {
      secondA.resolve(response({ from: 'A2', to: 'A1', changed: true }))
    })
    expect(await screen.findByText(/Content differs/)).toBeInTheDocument()
    await act(async () => {
      firstB.reject(new Error('obsolete B comparison failed'))
      firstA.resolve(response({ from: 'A2', to: 'A1', changed: false }))
    })
    expect(screen.queryByText(/No content changes|obsolete B comparison failed/)).not.toBeInTheDocument()
    expect(screen.getByText(/Content differs/)).toBeInTheDocument()
  })
})
