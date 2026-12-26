import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { act, cleanup, fireEvent, render, screen, waitFor, within } from '@testing-library/react'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { parse as parseYaml } from 'yaml'
import { Configuration, convertConfiguration } from './features/configuration'
import { ConfirmProvider } from './features/confirm'

const node = '/nodes/edge-a/configuration'
const yaml = 'streams: []\n'
const snapshot = { streams: [], password: '******' }
const ok = (body: unknown, status = 200) => ({ ok: true, status, json: async () => body })
const button = (name: string) => screen.getByRole('button', { name })

function mount(canMutate = true) {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  const onError = vi.fn()
  const requests: string[] = []
  const applied: unknown[] = []
  const rollout = { rollout_id: 'ro', node_id: 'edge-a', config_version_id: 'cfg' }
  const read = vi.fn<() => unknown>(() => ok(snapshot))
  const validate = vi.fn<() => unknown>(() => ok({ valid: true, errors: [] }))
  const apply = vi.fn<() => unknown>(() => ok(rollout, 202))
  vi.stubGlobal('fetch', async (url: string, init: RequestInit = {}) => {
    const path = url.replace('/api/v1', '').split('?')[0]
    requests.push(path)
    if (path === '/system') return ok({ id: 'arkflow-control-hub', capabilities: ['fleet_aggregation'] })
    if (path.endsWith('/configuration')) return read()
    if (url.endsWith('/versions?source=hub'))
      return ok({ source: 'hub', items: [{ id: 'cfg', applied_at_ms: 1 }] })
    if (path === node + '/rollback/cfg') return ok(rollout, 202)
    if (path.endsWith('/versions')) return ok([])
    if (path === node + '/validate') return validate()
    if (path === node + '/apply') {
      applied.push(JSON.parse(String(init.body)))
      return apply()
    }
    if (path === '/rollouts/ro')
      return ok({
        rollout: { ...rollout, state: 'converged' },
        targets: [{ ...rollout, state: 'succeeded', observed_config_version: 'cfg' }],
      })
    return ok({ items: [], total: 0 })
  })
  const view = (id: string, allowed: boolean) => (
    <QueryClientProvider client={client}>
      <ConfirmProvider>
        <Configuration nodeId={id} onError={onError} canMutate={allowed} />
      </ConfirmProvider>
    </QueryClientProvider>
  )
  const { rerender } = render(view('edge-a', canMutate))
  return {
    requests,
    read,
    applied,
    onError,
    validate,
    apply,
    client,
    select: (id: string, allowed = true) => rerender(view(id, allowed)),
  }
}

afterEach(() => {
  cleanup()
  vi.unstubAllGlobals()
})

describe('manual Hub configuration without Copilot', () => {
  it('never silently rounds a large integer when switching the candidate format', async () => {
    const { applied, validate } = mount()
    const editor = await screen.findByDisplayValue(/\*{6}/)
    fireEvent.click(button('New blank YAML'))
    const original = 'streams:\n  - input:\n      count: 9007199254740993\n'
    fireEvent.change(editor, { target: { value: original } })
    const selector = screen.getByRole('combobox', { name: 'Configuration format' })
    fireEvent.change(selector, { target: { value: 'json' } })
    expect(editor).toHaveValue(original)
    expect(selector).toHaveValue('yaml')
    expect(screen.getByText(/Cannot convert configuration/)).toBeVisible()
    expect(validate).not.toHaveBeenCalled()
    expect(applied).toHaveLength(0)
  })

  it('never copies the redacted snapshot into a blank candidate and publishes only confirmed, validated content', async () => {
    const { requests, applied, validate, read } = mount()
    const editor = await screen.findByDisplayValue(/\*{6}/)
    expect(editor).toHaveAttribute('readonly')
    expect(screen.queryByRole('button', { name: 'Save draft' })).not.toBeInTheDocument()
    fireEvent.click(button('New blank YAML'))
    expect(editor).toHaveValue('')
    expect(button('Validate')).toBeDisabled()
    fireEvent.change(editor, { target: { value: 'url: "postgres://user:******@db/orders"' } })
    fireEvent.click(button('Validate'))
    expect(screen.getByText(/Replace redaction markers/)).toBeVisible()
    expect(validate).not.toHaveBeenCalled()
    expect(button('Publish')).toBeDisabled()

    fireEvent.change(editor, { target: { value: yaml } })
    fireEvent.click(button('Preview diff against active snapshot'))
    const preview = screen.getByTestId('copilot-config-diff')
    expect(preview).toHaveTextContent('******')
    expect(preview).toHaveTextContent('streams: []')
    fireEvent.click(button('Validate'))
    await waitFor(() => expect(button('Publish')).toBeEnabled())
    fireEvent.change(editor, { target: { value: yaml + '# ****** operator comment' } })
    expect(button('Publish')).toBeDisabled()
    fireEvent.click(button('Validate'))
    await waitFor(() => expect(button('Publish')).toBeEnabled())
    fireEvent.click(button('Publish'))
    const dialog = await screen.findByRole('alertdialog')
    expect(dialog).toHaveTextContent('edge-a')
    fireEvent.click(within(dialog).getByText('Cancel'))
    expect(applied).toHaveLength(0)
    fireEvent.click(button('Publish'))
    fireEvent.click(within(await screen.findByRole('alertdialog')).getByText('Publish'))
    // Even a successful secret-only change can have an identical redacted readback.
    await waitFor(() => expect(read).toHaveBeenCalledTimes(2))
    const current = await screen.findByDisplayValue(/\*{6}/)
    expect(current).toHaveAttribute('readonly')
    expect(current).toHaveValue(JSON.stringify(snapshot, null, 2))
    expect(applied).toEqual([{ format: 'yaml', content: yaml + '# ****** operator comment' }])
    expect(requests).toContain('/rollouts/ro')
    expect(requests.some((path) => path.startsWith('/configuration') || path.startsWith('/ai/'))).toBe(false)
  })

  it.each(['Publish', 'Rollback'])(
    'never shows the old snapshot after confirmed %s if readback fails; retry only reads',
    async (action) => {
      const { read, requests, onError } = mount()
      const editor = await screen.findByDisplayValue(/\*{6}/)
      if (action === 'Publish') {
        fireEvent.click(button('New blank YAML'))
        fireEvent.change(editor, { target: { value: yaml } })
        fireEvent.click(button('Validate'))
        await waitFor(() => expect(button('Publish')).toBeEnabled())
      }
      let finish!: (value: Response) => void
      read.mockReturnValueOnce(
        new Promise<Response>((resolve) => {
          finish = resolve
        }),
      )
      fireEvent.click(button(action))
      fireEvent.click(within(await screen.findByRole('alertdialog')).getByText(action))
      await waitFor(() => expect(read).toHaveBeenCalledTimes(2))
      expect(screen.queryByText(/Active configuration is redacted/)).not.toBeInTheDocument()
      expect(screen.queryByDisplayValue(/\*{6}/)).not.toBeInTheDocument()
      await act(async () =>
        finish(
          new Response(
            JSON.stringify({
              message: 'Snapshot not ready',
              correlation_id: 'node-read-17',
            }),
            { status: 503 },
          ),
        ),
      )
      expect(await screen.findByText(/Change confirmed/)).toBeVisible()
      expect(screen.getByText(/Snapshot not ready.*node-read-17/)).toBeVisible()
      expect(screen.queryByLabelText('Configuration editor')).not.toBeInTheDocument()
      expect(onError).not.toHaveBeenCalled()
      read.mockReturnValueOnce(ok({ streams: [], revision: 42 }))
      fireEvent.click(button('Try again'))
      expect(await screen.findByDisplayValue(/"revision": 42/)).toHaveAttribute('readonly')
      expect(screen.queryByText(/Change confirmed/)).not.toBeInTheDocument()
      expect(requests.filter((path) => path.endsWith('/apply') || path.includes('/rollback/'))).toEqual([
        node + (action === 'Publish' ? '/apply' : '/rollback/cfg'),
      ])
      expect(read).toHaveBeenCalledTimes(3)
    },
  )

  it('imports a local file, keeps it on refresh, rejects stale validation and discards back to the latest snapshot', async () => {
    const { client, applied } = mount()
    const input = await screen.findByLabelText('Import YAML')
    fireEvent.change(input, { target: { files: [{ size: yaml.length, text: async () => yaml }] } })
    const editor = await screen.findByDisplayValue('streams: []')
    expect(button('Publish')).toBeDisabled()
    fireEvent.click(button('Validate'))
    await waitFor(() => expect(button('Publish')).toBeEnabled())
    act(() => {
      client.setQueryData(['config', 'edge-a'], { ...snapshot, revision: 2 })
    })
    await waitFor(() => expect(button('Publish')).toBeDisabled())
    expect(editor).toHaveValue(yaml)
    fireEvent.click(button('Discard candidate'))
    fireEvent.click(within(await screen.findByRole('alertdialog')).getByText('Discard candidate'))
    await waitFor(() => expect(editor).toHaveAttribute('readonly'))
    expect(editor).toHaveValue(JSON.stringify({ ...snapshot, revision: 2 }, null, 2))
    expect(applied).toHaveLength(0)
  })

  it('ignores a late file read after a node switch and keeps the next node read-only', async () => {
    let finish!: (value: string) => void
    const text = new Promise<string>((resolve) => {
      finish = resolve
    })
    const { select, requests } = mount()
    const input = await screen.findByLabelText('Import YAML')
    fireEvent.change(input, { target: { files: [{ size: 99, text: () => text }] } })
    select('edge-b')
    await screen.findByText('edge-b')
    await act(async () => finish(yaml))
    expect(screen.getByLabelText('Configuration editor')).toHaveAttribute('readonly')
    expect(button('Publish')).toBeDisabled()
    expect(requests.some((path) => path.endsWith('/validate') || path.endsWith('/apply'))).toBe(false)
  })

  it('never treats a failed or malformed validation as valid and respects Hub approval refusal', async () => {
    const { onError, applied, validate, apply } = mount()
    const editor = await screen.findByDisplayValue(/\*{6}/)
    fireEvent.click(button('New blank YAML'))
    fireEvent.change(editor, { target: { value: yaml } })
    fireEvent.click(button('Validate'))
    await waitFor(() => expect(button('Publish')).toBeEnabled())
    validate.mockReturnValueOnce(ok({ valid: true }))
    fireEvent.click(button('Validate'))
    await waitFor(() => expect(onError).toHaveBeenCalledOnce())
    expect(button('Publish')).toBeDisabled()
    validate.mockReturnValueOnce(
      ok({ valid: false, errors: [{ path: 'streams[0]', message: 'Unknown input' }] }),
    )
    fireEvent.click(button('Validate'))
    await screen.findByText(/Unknown input/)
    expect(button('Publish')).toBeDisabled()
    fireEvent.click(button('Validate'))
    await waitFor(() => expect(button('Publish')).toBeEnabled())
    apply.mockReturnValueOnce({
      ok: false,
      status: 422,
      headers: new Headers(),
      json: async () => ({ message: 'Approval required' }),
    })
    fireEvent.click(button('Publish'))
    fireEvent.click(within(await screen.findByRole('alertdialog')).getByText('Publish'))
    await waitFor(() =>
      expect(onError).toHaveBeenCalledWith(expect.stringMatching(/^Approval required \(ref console-/)),
    )
    expect(editor).toHaveValue(yaml)
    expect(applied).toHaveLength(1)
  })

  it('explains that a Hub approval refusal did not submit a request and keeps its reference', async () => {
    const { onError, applied, apply, requests } = mount()
    const editor = await screen.findByDisplayValue(/\*{6}/)
    fireEvent.click(button('New blank YAML'))
    fireEvent.change(editor, { target: { value: yaml } })
    fireEvent.click(button('Validate'))
    await waitFor(() => expect(button('Publish')).toBeEnabled())
    apply.mockReturnValueOnce({
      ok: false,
      status: 422,
      headers: new Headers(),
      json: async () => ({
        code: 'approval_required',
        message: 'POST /config-approvals',
        correlation_id: 'hub-17',
      }),
    })
    fireEvent.click(button('Publish'))
    fireEvent.click(within(await screen.findByRole('alertdialog')).getByText('Publish'))
    await waitFor(() =>
      expect(onError).toHaveBeenCalledWith(
        expect.stringMatching(/Nothing was published or submitted for review.*\(ref hub-17\)$/),
      ),
    )
    expect(editor).toHaveValue(yaml)
    expect(applied).toHaveLength(1)
    expect(requests.some((path) => path.includes('config-approvals'))).toBe(false)
  })

  it('does not open a candidate for an empty, unreadable or oversized upload', async () => {
    const { requests } = mount()
    const input = await screen.findByLabelText('Import YAML')
    const tooLarge = vi.fn()
    for (const file of [
      { size: 4, text: async () => '  \n' },
      {
        size: 6,
        text: async () => {
          throw new Error('read failed')
        },
      },
      { size: 1024 * 1024 + 1, text: tooLarge },
    ]) {
      fireEvent.change(input, { target: { files: [file] } })
      await waitFor(() => expect(button('Import YAML')).toBeEnabled())
      expect(screen.getByLabelText('Configuration editor')).toHaveAttribute('readonly')
    }
    expect(tooLarge).not.toHaveBeenCalled()
    expect(requests.some((path) => path.endsWith('/validate') || path.endsWith('/apply'))).toBe(false)
  })

  it('does not apply if configure permission is lost while the dialog is open', async () => {
    const { select, applied } = mount()
    const editor = await screen.findByDisplayValue(/\*{6}/)
    fireEvent.click(button('New blank YAML'))
    fireEvent.change(editor, { target: { value: yaml } })
    fireEvent.click(button('Validate'))
    await waitFor(() => expect(button('Publish')).toBeEnabled())
    fireEvent.click(button('Publish'))
    const dialog = await screen.findByRole('alertdialog')
    select('edge-a', false)
    await act(async () => {
      fireEvent.click(within(dialog).getByText('Publish'))
    })
    expect(button('Publish')).toBeDisabled()
    expect(applied).toHaveLength(0)
  })

  it('requires configure to open either manual entry point', async () => {
    const { requests } = mount(false)
    await screen.findByDisplayValue(/\*{6}/)
    for (const name of ['New blank YAML', 'Import YAML', 'Publish']) {
      expect(button(name)).toBeDisabled()
      expect(button(name)).toHaveAttribute('title', 'Requires the configure permission')
    }
    expect(screen.getByLabelText('Configuration editor')).toHaveAttribute('readonly')
    expect(requests.some((path) => path.endsWith('/apply'))).toBe(false)
  })
})

describe('configuration editor JSON conversion', () => {
  it('preserves signed zero and exact integers when switching JSON to YAML', () => {
    const input = '{"values":[-0,-0.0,-0e2,0,"-0",9007199254740993]}'
    const converted = convertConfiguration(input, 'json', 'yaml')
    const values = parseYaml(converted).values
    expect(values.slice(0, 3).map((n: number) => Object.is(n, -0))).toEqual([true, true, true])
    expect(Object.is(values[3], 0)).toBe(true)
    expect(values[4]).toBe('-0')
    expect(parseYaml(converted, { intAsBigInt: true }).values[5]).toBe(9007199254740993n)
  })

  it.each([
    ['equivalent numeric keys', 'nested:\n  1: first\n  1.0: second\n'],
    ['numeric and string keys', 'nested:\n  1: first\n  "1": second\n'],
    ['a signed zero value', 'nested: [0, -0]\n'],
  ])('keeps the original candidate when JSON conversion would lose %s', async (_name, original) => {
    const { applied, validate } = mount()
    const editor = await screen.findByDisplayValue(/\*{6}/)
    fireEvent.click(button('New blank YAML'))
    fireEvent.change(editor, { target: { value: original } })
    const selector = screen.getByRole('combobox', { name: 'Configuration format' })
    fireEvent.change(selector, { target: { value: 'json' } })
    expect(selector).toHaveValue('yaml')
    expect(editor).toHaveValue(original)
    expect(screen.getByText(/Cannot convert configuration/)).toBeVisible()
    expect(validate).not.toHaveBeenCalled()
    expect(applied).toHaveLength(0)
  })

  it('converts distinct numeric keys without losing either value', () => {
    expect(JSON.parse(convertConfiguration('1: first\n1.5: second', 'yaml', 'json'))).toEqual({
      '1': 'first',
      '1.5': 'second',
    })
  })

  it('checks aliases and nested maps without treating keys from different maps as duplicates', () => {
    expect(() => convertConfiguration('name: &n 1\nmap: {*n : first, "1": second}', 'yaml', 'json')).toThrow(
      /These mapping keys/,
    )
    expect(() => convertConfiguration('? [left, right]\n: first', 'yaml', 'json')).toThrow()
    expect(JSON.parse(convertConfiguration('a: {1: x}\nb: {1.0: y}', 'yaml', 'json'))).toEqual({
      a: { '1': 'x' },
      b: { '1': 'y' },
    })
  })

  it('keeps YAML 1.1 merge precedence and treats a quoted << as a real property', () => {
    const source = [
      '%YAML 1.1',
      '---',
      'left: &left {mode: fast, retries: 2}',
      'right: &right {mode: slow, retries: 3, enabled: true}',
      'config:',
      '  <<: *left',
      '  <<: *right',
      '  retries: 5',
      '  "<<": literal',
    ].join('\n')
    expect(JSON.parse(convertConfiguration(source, 'yaml', 'json')).config).toEqual({
      mode: 'fast',
      retries: 5,
      enabled: true,
      '<<': 'literal',
    })
  })

  it('uses the most recent preceding scalar anchor when checking alias keys', () => {
    const source = [
      'first: &field alpha',
      'before: {*field : 1, beta: 2}',
      'second: &field beta',
      'after: {*field : 3, alpha: 4}',
    ].join('\n')
    expect(JSON.parse(convertConfiguration(source, 'yaml', 'json'))).toMatchObject({
      before: { alpha: 1, beta: 2 },
      after: { beta: 3, alpha: 4 },
    })
    expect(() => convertConfiguration(source + '\ncollision: {*field : 1, beta: 2}', 'yaml', 'json')).toThrow(
      /These mapping keys/,
    )
  })

  it('converts finite numbers without altering literal null or quoted labels', async () => {
    mount()
    const editor = await screen.findByDisplayValue(/\*{6}/)
    fireEvent.click(button('New blank YAML'))
    fireEvent.change(editor, { target: { value: 'values: [0, -2, 0.5, 1e-3, null, ".nan", ".inf"]' } })
    const selector = screen.getByRole('combobox', { name: 'Configuration format' })
    fireEvent.change(selector, { target: { value: 'json' } })
    expect(selector).toHaveValue('json')
    expect(JSON.parse((editor as HTMLTextAreaElement).value)).toEqual({
      values: [0, -2, 0.5, 0.001, null, '.nan', '.inf'],
    })
  })

  it.each(['.inf', '-.inf', '.nan'])(
    'keeps YAML when JSON would silently replace %s with null',
    async (scalar) => {
      const { applied, validate } = mount()
      const editor = await screen.findByDisplayValue(/\*{6}/)
      fireEvent.click(button('New blank YAML'))
      const original = `limits:\n  values: [0.5, ${scalar}]\n`
      fireEvent.change(editor, { target: { value: original } })
      const selector = screen.getByRole('combobox', { name: 'Configuration format' })
      fireEvent.change(selector, { target: { value: 'json' } })
      expect(editor).toHaveValue(original)
      expect(selector).toHaveValue('yaml')
      expect(screen.getByText(/JSON cannot represent non-finite numbers/)).toBeVisible()
      expect(validate).not.toHaveBeenCalled()
      expect(applied).toHaveLength(0)
    },
  )
})
