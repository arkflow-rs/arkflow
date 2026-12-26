import { act, cleanup, fireEvent, render, screen, within } from '@testing-library/react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { MemoryRouter } from 'react-router'
import { afterEach, expect, it, vi } from 'vitest'
import { CopilotProvider, useCopilot } from './features/copilot'
import { defaultJobSpec } from './features/job-dag'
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

function ImportUpgrade() {
  const { applyProposal } = useCopilot()
  return (
    <button
      onClick={() =>
        applyProposal({
          kind: 'job_spec',
          mode: 'upgrade',
          target_job_id: job.job_id,
          title: 'Upgrade',
          summary: '',
          validated: true,
          spec: {
            ...defaultJobSpec(job.job_id),
            operators: [
              {
                id: 'rename-config',
                kind: 'map',
                config: { before: 'keep', groups: [{ shared: 'first' }, { shared: 'second' }] },
              },
            ],
          },
        })
      }
    >
      Import sample upgrade
    </button>
  )
}

function mount(
  initialItems: unknown[],
  initialStatus = 200,
  retry: number | false = false,
  components: unknown[] = [],
) {
  const client = new QueryClient({ defaultOptions: { queries: { retry, retryDelay: 60_000 } } })
  let detailJob: unknown = job
  let detailStatus = 200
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
      if (path === `/api/v1/jobs/${job.job_id}/detail`) {
        if (detailStatus !== 200)
          return Response.json({ message: 'Detail unavailable' }, { status: detailStatus })
        return Response.json({
          job: detailJob,
          plan: {},
          tasks: [],
          nodes: [],
          operations: [],
          checkpoints: [],
          metrics: {},
        })
      }
      if (path.endsWith('/components')) return Response.json(components)
      if (path.endsWith('/jobs/validate'))
        return Response.json({ valid: true, required_capabilities: [], warnings: [], nodes: [] })
      if (path.endsWith('/jobs'))
        return Response.json(status === 200 ? page(items) : { message: 'No snapshot' }, { status })
      return Response.json(page([]))
    }),
  )
  render(
    <MemoryRouter>
      <QueryClientProvider client={client}>
        <ConfirmProvider>
          <CopilotProvider enabled canConfigure>
            <ImportUpgrade />
            <Jobs onError={vi.fn()} />
          </CopilotProvider>
        </ConfirmProvider>
      </QueryClientProvider>
    </MemoryRouter>,
  )
  return {
    client,
    writes,
    reads,
    setDetail: (value: unknown, code = 200) => {
      detailJob = value
      detailStatus = code
    },
    refreshDetail: () =>
      act(async () => {
        await client.invalidateQueries({ queryKey: ['live', 'job-detail', job.job_id] })
      }),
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
  const lastSuccessfulRead = m.client.getQueryState(['live', 'jobs'])!.dataUpdatedAt
  expect(lastSuccessfulRead).toBeGreaterThan(0)
  m.reply(503)
  await m.refresh()
  expect(m.client.getQueryState(['live', 'jobs'])!.dataUpdatedAt).toBe(lastSuccessfulRead)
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

it('forgets a discarded list snapshot until a new complete read succeeds', async () => {
  const m = mount([job])
  await screen.findByText(job.job_id)
  m.reply(404)
  await m.refresh()
  expect(m.client.getQueryState(['live', 'jobs'])!.dataUpdatedAt).toBe(0)
  await screen.findByText('The job list could not be loaded.')
  m.reply(503)
  await m.refresh()
  expect(screen.queryByText(job.job_id)).toBeNull()
  expect(screen.queryByText(/Last known rows/)).toBeNull()
  m.reply(200, [{ ...job, job_id: 'next-meter' }])
  fireEvent.click(screen.getByRole('button', { name: 'Retry job list' }))
  expect(await screen.findByText('next-meter')).toBeVisible()
  expect(screen.queryByText(job.job_id)).toBeNull()
  expect(m.writes).toEqual([])
})

it('shows a first-read failure during automatic retry without claiming there were previous rows', async () => {
  const m = mount([], 503, 1)
  expect(await screen.findByText('The job list could not be loaded.')).toBeVisible()
  expect(screen.queryByText(/Last known rows/)).toBeNull()
  expect(screen.queryByText('No jobs registered.')).toBeNull()
  expect(screen.getByRole('button', { name: 'Retry job list' })).toBeDisabled()
  await act(() => m.client.cancelQueries({ queryKey: ['live', 'jobs'] }))
})

it('locks stale row actions on the first failed refresh attempt, before automatic retry', async () => {
  const m = mount([job], 200, 1)
  await screen.findByText(job.job_id)
  const stop = screen.getByRole('button', { name: 'Stop' })
  fireEvent.click(stop)
  const dialog = await screen.findByRole('alertdialog')
  m.reply(503)
  act(() => {
    void m.client.invalidateQueries({ queryKey: ['live', 'jobs'] })
  })
  expect(await screen.findByText(/Last known rows/)).toBeVisible()
  expect(stop).toBeDisabled()
  fireEvent.click(within(dialog).getByRole('button', { name: 'Stop' }))
  await vi.waitFor(() => expect(dialog).not.toBeInTheDocument())
  expect(m.writes).toEqual([])
  await act(() => m.client.cancelQueries({ queryKey: ['live', 'jobs'] }))
})

it('defers an upgrade with a missing target and opens only an upgrade when the target is listed', async () => {
  const m = mount([])
  await screen.findByText('No jobs registered.')
  fireEvent.click(screen.getByRole('button', { name: 'Import sample upgrade' }))
  expect(await screen.findByText(/Upgrade proposal not opened/)).toBeVisible()
  expect(screen.queryByRole('button', { name: 'Create stopped' })).toBeNull()
  m.reply(200, [job])
  await m.refresh()
  expect(await screen.findByRole('button', { name: 'Submit upgrade' })).toBeVisible()
  expect(screen.queryByRole('button', { name: 'Create stopped' })).toBeNull()
  expect(m.writes).toEqual([])
})

it('keeps existing-job editor writes locked after a list failure, even with an open confirmation', async () => {
  const m = mount([job])
  await screen.findByText(job.job_id)
  fireEvent.click(screen.getByRole('button', { name: 'Import sample upgrade' }))
  const submit = await screen.findByRole('button', { name: 'Submit upgrade' })
  fireEvent.click(screen.getByRole('button', { name: 'Validate Plan' }))
  await vi.waitFor(() => expect(submit).toBeEnabled())
  fireEvent.click(submit)
  const dialog = await screen.findByRole('alertdialog')
  m.reply(503)
  await m.refresh()
  await screen.findByText(/Last known rows/)
  expect(submit).toBeDisabled()
  fireEvent.click(within(dialog).getByRole('button', { name: 'Submit upgrade' }))
  await vi.waitFor(() => expect(dialog).not.toBeInTheDocument())
  expect(m.writes).toEqual(['/api/v1/jobs/validate'])
  fireEvent.click(screen.getByRole('button', { name: 'Create Job' }))
  expect(await screen.findByRole('button', { name: 'Create stopped' })).toBeVisible()
  expect(screen.getByRole('button', { name: 'Validate Plan' })).toBeEnabled()
})

it('requires a successful list read before starting the upgraded job', async () => {
  const m = mount([job])
  await screen.findByText(job.job_id)
  fireEvent.click(screen.getByRole('button', { name: 'Import sample upgrade' }))
  const submit = await screen.findByRole('button', { name: 'Submit upgrade' })
  fireEvent.click(screen.getByRole('button', { name: 'Validate Plan' }))
  await vi.waitFor(() => expect(submit).toBeEnabled())
  fireEvent.click(submit)
  fireEvent.click(
    within(await screen.findByRole('alertdialog')).getByRole('button', { name: 'Submit upgrade' }),
  )
  const start = await screen.findByRole('button', { name: 'Start meter-stream' })
  m.reply(503)
  await m.refresh()
  await screen.findByText(/Last known rows/)
  expect(start).toBeDisabled()
  expect(m.writes).toEqual(['/api/v1/jobs/validate', '/api/v1/jobs/meter-stream/upgrades'])
  m.reply(200, [])
  await m.refresh()
  expect(await screen.findByText(/Upgrade draft paused/)).toBeVisible()
  expect(screen.queryByRole('button', { name: 'Start meter-stream' })).toBeNull()
  m.reply(200, [job])
  await m.refresh()
  const resumedStart = await screen.findByRole('button', { name: 'Start meter-stream' })
  expect(resumedStart).toBeEnabled()
  fireEvent.click(resumedStart)
  await vi.waitFor(() => expect(m.writes.at(-1)).toBe('/api/v1/jobs/meter-stream/desired-state'))
})

it.each(['row', 'detail'])(
  'binds a %s confirmation to a job still present in the refreshed list',
  async (source) => {
    const m = mount([job])
    const name = await screen.findByText(job.job_id)
    let controls = name.closest('.work-row') as HTMLElement
    if (source === 'detail') {
      fireEvent.click(name)
      controls = await screen.findByRole('region', { name: 'JOB DETAIL' })
    }
    fireEvent.click(within(controls).getByRole('button', { name: 'Pause' }))
    const dialog = await screen.findByRole('alertdialog')
    m.reply(200, [{ ...job, job_id: 'replacement-job' }])
    await m.refresh()
    await screen.findByText('replacement-job')
    fireEvent.click(within(dialog).getByRole('button', { name: 'Pause' }))
    await vi.waitFor(() => expect(dialog).not.toBeInTheDocument())
    expect(m.writes).toEqual([])
  },
)

it('resumes the unsubmitted draft after its target returns to the list', async () => {
  const m = mount([job])
  await screen.findByText(job.job_id)
  fireEvent.click(screen.getByRole('button', { name: 'Import sample upgrade' }))
  const version = await screen.findByRole('spinbutton', { name: 'Version' })
  fireEvent.change(version, { target: { value: '8' } })
  fireEvent.click(await screen.findByText('rename-config'))
  const configKey = screen.getByRole('textbox', { name: 'Key before' })
  fireEvent.change(configKey, { target: { value: 'rename-draft' } })
  m.reply(200, [])
  await m.refresh()
  expect(await screen.findByText(/Upgrade draft paused/)).toBeVisible()
  expect(screen.queryByRole('spinbutton', { name: 'Version' })).toBeNull()
  expect(screen.queryByRole('button', { name: 'Submit upgrade' })).toBeNull()
  expect(screen.queryByLabelText('Key before')).not.toBeInTheDocument()
  m.reply(200, [job])
  await m.refresh()
  expect(await screen.findByRole('spinbutton', { name: 'Version' })).toHaveValue(8)
  const resumedKey = screen.getByRole('textbox', { name: 'Key before' })
  expect(resumedKey).toHaveValue('rename-draft')
  fireEvent.keyDown(resumedKey, { key: 'Enter' })
  expect(screen.getByRole('textbox', { name: 'Value rename-draft' })).toHaveValue('keep')
  expect(screen.getByRole('button', { name: 'Validate Plan' })).toBeEnabled()
  expect(m.writes).toEqual([])
})

it('adds independent config properties without clearing existing values', async () => {
  const m = mount([job])
  await screen.findByText(job.job_id)
  fireEvent.click(screen.getByRole('button', { name: 'Import sample upgrade' }))
  fireEvent.click(await screen.findByText('rename-config'))
  const add = screen.getByRole('button', { name: 'Add property' })
  fireEvent.click(add)
  fireEvent.change(screen.getByRole('textbox', { name: 'Value key' }), { target: { value: 'retained' } })
  fireEvent.click(add)
  expect(screen.getByRole('textbox', { name: 'Value key' })).toHaveValue('retained')
  fireEvent.change(screen.getByRole('textbox', { name: 'Value key2' }), { target: { value: 'second' } })
  fireEvent.click(add)
  expect(screen.getByRole('textbox', { name: 'Value key3' })).toHaveValue('')
  fireEvent.click(screen.getByRole('button', { name: 'Validate Plan' }))
  await vi.waitFor(() => expect(m.writes).toContain('/api/v1/jobs/validate'))
  const request = vi.mocked(fetch).mock.calls.find(([url]) => String(url).endsWith('/jobs/validate'))!
  const { spec } = JSON.parse(String(request[1]?.body))
  expect(spec.operators[0].config).toMatchObject({
    before: 'keep',
    key: 'retained',
    key2: 'second',
    key3: '',
  })
})

it('does not carry an uncommitted key to another item when array rows shift', async () => {
  mount([job], 200, false, [
    {
      name: 'map',
      kind: 'processor',
      schema: {
        type: 'object',
        properties: { groups: { type: 'array', items: { type: 'object', additionalProperties: true } } },
      },
    },
  ])
  await screen.findByText(job.job_id)
  fireEvent.click(screen.getByRole('button', { name: 'Import sample upgrade' }))
  fireEvent.click(await screen.findByText('rename-config'))
  const key = screen.getAllByRole('textbox', { name: 'Key shared' })[0]
  const row = key.closest('.array-fields')!.firstElementChild as HTMLElement
  fireEvent.change(key, { target: { value: 'first-only-draft' } })
  fireEvent.click(within(row).getAllByRole('button', { name: 'Remove' }).at(-1)!)
  expect(screen.getByRole('textbox', { name: 'Key shared' })).toHaveValue('shared')
  expect(screen.getByRole('textbox', { name: 'Value shared' })).toHaveValue('second')
})

it('retains the last failed-read marker on cancellation and clears it on a fresh success', async () => {
  const m = mount([job], 200, 1)
  await screen.findByText(job.job_id)
  m.reply(503)
  act(() => {
    void m.client.invalidateQueries({ queryKey: ['live', 'jobs'] })
  })
  expect(await screen.findByText(/Last known rows/)).toBeVisible()
  await act(() => m.client.cancelQueries({ queryKey: ['live', 'jobs'] }))
  await vi.waitFor(() => expect(screen.getByRole('button', { name: 'Retry job list' })).toBeEnabled())
  expect(screen.getByRole('button', { name: 'Pause' })).toBeDisabled()
  m.reply(200)
  await m.refresh()
  await vi.waitFor(() => expect(screen.getByRole('button', { name: 'Pause' })).toBeEnabled())
  expect(screen.queryByText(/Last known rows/)).toBeNull()
  expect(m.writes).toEqual([])
})

it('switches a Kafka output topic from a literal to an expression and validates the new value', async () => {
  // Match the tagged ValueProvider branches published by the Kafka output registry.
  const topicOption = (tag: string) => ({
    type: 'object',
    properties: { type: { const: tag }, [tag]: { type: 'string' } },
    required: ['type', tag],
    additionalProperties: false,
  })
  const m = mount([], 200, false, [
    {
      kind: 'output',
      name: 'kafka',
      schema: {
        type: 'object',
        properties: { topic: { oneOf: [topicOption('value'), topicOption('expr')] } },
      },
      example: { topic: { type: 'value', value: 'events' } },
    },
  ])
  await screen.findByText('No jobs registered.')
  fireEvent.click(screen.getByRole('button', { name: 'Create Job' }))
  fireEvent.click(screen.getByRole('tab', { name: /output/i }))
  fireEvent.click(await screen.findByRole('button', { name: /kafka output/i }))
  const fields = within(document.querySelector('.node-properties .schema-fields') as HTMLElement)
  const variant = fields.getByRole('combobox')
  expect(variant).toHaveValue('0')
  fireEvent.change(variant, { target: { value: '1' } })
  expect(variant).toHaveValue('1')
  expect(within(variant).getByRole('option', { name: 'expr' })).toBeVisible()
  fireEvent.change(fields.getByRole('textbox', { name: 'expr' }), { target: { value: 'topic_name' } })
  fireEvent.click(screen.getByRole('button', { name: 'Validate Plan' }))
  await vi.waitFor(() => expect(m.writes).toContain('/api/v1/jobs/validate'))
  const request = vi.mocked(fetch).mock.calls.find(([url]) => String(url).endsWith('/jobs/validate'))!
  const { spec } = JSON.parse(String(request[1]?.body))
  expect(
    spec.sinks.find((sink: { output_type: string }) => sink.output_type === 'kafka').config.topic,
  ).toEqual({
    type: 'expr',
    expr: 'topic_name',
  })
})

it.each([
  { component: 'mqtt', field: 'qos', schema: { type: 'integer', enum: [0, 1, 2], default: 0 }, choice: 1 },
  { component: 'kafka', field: 'acks', schema: { type: 'string', enum: ['0', '1', 'all'] }, choice: '1' },
])(
  'preserves the registry enum type when editing $component ($field)',
  async ({ component, field, schema, choice }) => {
    mount([], 200, false, [
      { kind: 'output', name: component, schema: { type: 'object', properties: { [field]: schema } } },
    ])
    await screen.findByText('No jobs registered.')
    fireEvent.click(screen.getByRole('button', { name: 'Create Job' }))
    fireEvent.click(screen.getByRole('tab', { name: /output/i }))
    fireEvent.click(await screen.findByRole('button', { name: new RegExp(component + ' output', 'i') }))
    const select = screen.getByRole('combobox', { name: field })
    const initialDisplay = (select as HTMLSelectElement).selectedOptions[0].textContent
    const option = within(select).getByRole('option', { name: String(choice) }) as HTMLOptionElement
    const validateConfig = async () => {
      const requests = () =>
        vi.mocked(fetch).mock.calls.filter(([url]) => String(url).endsWith('/jobs/validate'))
      const before = requests().length
      const validate = screen.getByRole('button', { name: 'Validate Plan' })
      await vi.waitFor(() => expect(validate).toBeEnabled())
      fireEvent.click(validate)
      await vi.waitFor(() => expect(requests()).toHaveLength(before + 1))
      const { spec } = JSON.parse(String(requests().at(-1)![1]?.body))
      return spec.sinks.find((sink: { output_type: string }) => sink.output_type === component).config
    }
    expect(await validateConfig()).not.toHaveProperty(field)
    fireEvent.change(select, { target: { value: option.value } })
    expect((await validateConfig())[field]).toBe(choice)
    fireEvent.change(select, { target: { value: '' } })
    expect(await validateConfig()).not.toHaveProperty(field)
    expect(select).toHaveDisplayValue('Not set')
    expect(initialDisplay).toBe('Not set')
    fireEvent.change(select, { target: { value: option.value } })
    expect(select).toHaveDisplayValue(String(choice))
    expect((await validateConfig())[field]).toBe(choice)
  },
)

it.each(['row', 'detail'])(
  'requires a new %s Stop confirmation when the same job becomes paused',
  async (source) => {
    const m = mount([job])
    const name = await screen.findByText(job.job_id)
    let controls = name.closest('.work-row') as HTMLElement
    if (source === 'detail') {
      fireEvent.click(name)
      controls = await screen.findByRole('region', { name: 'JOB DETAIL' })
    }
    fireEvent.click(within(controls).getByRole('button', { name: 'Stop' }))
    const dialog = await screen.findByRole('alertdialog')
    expect(within(dialog).queryByText(/clears the pause state/)).toBeNull()

    m.reply(200, [
      { ...job, generation: 2, desired_state: 'paused', observed_state: 'stopped', pause_phase: 'paused' },
    ])
    await m.refresh()
    const row = within(name.closest('.work-row') as HTMLElement)
    expect(await row.findByText('Paused')).toBeInTheDocument()
    fireEvent.click(within(dialog).getByRole('button', { name: 'Stop' }))
    await vi.waitFor(() => expect(dialog).not.toBeInTheDocument())
    expect(m.writes).toEqual([])

    fireEvent.click(row.getByRole('button', { name: 'Stop' }))
    const current = await screen.findByRole('alertdialog')
    expect(within(current).getByText(/clears the pause state/)).toBeVisible()
    fireEvent.click(within(current).getByRole('button', { name: 'Stop' }))
    await vi.waitFor(() => expect(m.writes).toEqual(['/api/v1/jobs/meter-stream/desired-state']))
  },
)

const pausedJob = {
  ...job,
  generation: 2,
  desired_state: 'paused',
  observed_state: 'stopped',
  pause_phase: 'paused',
}

it.each(['row', 'detail'])(
  'rechecks the active detail before a %s Stop when only the detail has refreshed',
  async (source) => {
    const m = mount([job])
    const name = await screen.findByText(job.job_id)
    fireEvent.click(name)
    const detail = await screen.findByRole('region', { name: 'JOB DETAIL' })
    const row = name.closest('.work-row') as HTMLElement
    fireEvent.click(within(source === 'detail' ? detail : row).getByRole('button', { name: 'Stop' }))
    const dialog = await screen.findByRole('alertdialog')
    expect(within(dialog).queryByText(/clears the pause state/)).toBeNull()
    m.setDetail(pausedJob)
    await m.refreshDetail()
    await vi.waitFor(() => expect(within(detail).getByText('Resume', { selector: 'button' })).toBeEnabled())
    expect(within(row).getByText('Pause', { selector: 'button' })).toBeEnabled()
    fireEvent.click(within(dialog).getByRole('button', { name: 'Stop' }))
    await vi.waitFor(() => expect(dialog).not.toBeInTheDocument())
    expect(m.writes).toEqual([])
    // The fresh detail can be acted on immediately, even before the list catches up.
    fireEvent.click(within(detail).getByRole('button', { name: 'Stop' }))
    const fresh = await screen.findByRole('alertdialog')
    expect(within(fresh).getByText(/clears the pause state/)).toBeVisible()
    fireEvent.click(within(fresh).getByRole('button', { name: 'Stop' }))
    await vi.waitFor(() => expect(m.writes).toEqual(['/api/v1/jobs/meter-stream/desired-state']))
  },
)

it.each(['row', 'detail'])('allows fresh %s confirmations for Pause, Resume and Stop', async (source) => {
  const m = mount([job])
  const name = await screen.findByText(job.job_id)
  fireEvent.click(name)
  const detail = await screen.findByRole('region', { name: 'JOB DETAIL' })
  const row = name.closest('.work-row') as HTMLElement
  const scope = within(source === 'detail' ? detail : row)
  const confirmAction = async (name: string) => {
    await vi.waitFor(() => expect(scope.getByRole('button', { name })).toBeEnabled())
    fireEvent.click(scope.getByRole('button', { name }))
    const dlg = await screen.findByRole('alertdialog')
    fireEvent.click(within(dlg).getByRole('button', { name }))
    await vi.waitFor(() => expect(dlg).not.toBeInTheDocument())
  }
  await confirmAction('Pause')
  await vi.waitFor(() => expect(m.writes).toEqual(['/api/v1/jobs/meter-stream/actions/pause']))
  m.setDetail(pausedJob)
  m.reply(200, [pausedJob])
  await m.refresh()
  await m.refreshDetail()
  await vi.waitFor(() => expect(scope.getByRole('button', { name: 'Resume' })).toBeEnabled())
  await confirmAction('Resume')
  await vi.waitFor(() => expect(m.writes.at(-1)).toBe('/api/v1/jobs/meter-stream/actions/resume'))
  await confirmAction('Stop')
  await vi.waitFor(() => expect(m.writes.at(-1)).toBe('/api/v1/jobs/meter-stream/desired-state'))
})

it.each([true, false])(
  'requires a fresh Stop when same-generation detail has progressed (same timestamp: %s)',
  async (sameTime) => {
    const baseline = { ...job, updated_at_ms: 100 }
    const m = mount([baseline])
    m.setDetail(baseline)
    fireEvent.click(await screen.findByText(job.job_id))
    const detail = await screen.findByRole('region', { name: 'JOB DETAIL' })
    fireEvent.click(within(detail).getByRole('button', { name: 'Stop' }))
    const dlg = await screen.findByRole('alertdialog')
    m.setDetail({ ...baseline, pause_phase: 'capturing', updated_at_ms: sameTime ? 100 : 101 })
    await m.refreshDetail()
    fireEvent.click(within(dlg).getByRole('button', { name: 'Stop' }))
    await vi.waitFor(() => expect(dlg).not.toBeInTheDocument())
    expect(m.writes).toEqual([])
  },
)

it.each(['closed', 'refresh failed'])(
  'retains the last observed detail revision after the panel is %s',
  async (state) => {
    const m = mount([job])
    m.setDetail(pausedJob)
    const name = await screen.findByText(job.job_id)
    const row = within(name.closest('.work-row') as HTMLElement)
    fireEvent.click(name)
    const panel = await screen.findByRole('region', { name: 'JOB DETAIL' })
    expect(within(panel).getByRole('button', { name: 'Resume' })).toBeEnabled()
    if (state === 'closed') {
      fireEvent.click(within(panel).getByRole('button', { name: 'Close' }))
      await vi.waitFor(() => expect(panel).not.toBeInTheDocument())
    } else {
      m.setDetail(pausedJob, 503)
      await m.refreshDetail()
      expect(await within(panel).findByText(/Detail unavailable/)).toBeVisible()
    }
    fireEvent.click(row.getByRole('button', { name: 'Stop' }))
    const dlg = await screen.findByRole('alertdialog')
    expect(within(dlg).queryByText(/clears the pause state/)).toBeNull()
    fireEvent.click(within(dlg).getByRole('button', { name: 'Stop' }))
    await vi.waitFor(() => expect(dlg).not.toBeInTheDocument())
    expect(m.writes).toEqual([])

    // A subsequent list revision supersedes the retained detail.
    m.reply(200, [{ ...job, generation: 3 }])
    await m.refresh()
    expect(await row.findByText(/generation 3/)).toBeVisible()
    fireEvent.click(row.getByRole('button', { name: 'Stop' }))
    const current = await screen.findByRole('alertdialog')
    fireEvent.click(within(current).getByRole('button', { name: 'Stop' }))
    await vi.waitFor(() => expect(m.writes).toEqual(['/api/v1/jobs/meter-stream/desired-state']))
  },
)

it('accepts the displayed detail confirmation when a refresh fails without changing its revision', async () => {
  const m = mount([job])
  m.setDetail(pausedJob)
  fireEvent.click(await screen.findByText(job.job_id))
  const panel = await screen.findByRole('region', { name: 'JOB DETAIL' })
  fireEvent.click(within(panel).getByRole('button', { name: 'Stop' }))
  const dlg = await screen.findByRole('alertdialog')
  expect(within(dlg).getByText(/clears the pause state/)).toBeVisible()
  m.setDetail(pausedJob, 503)
  await m.refreshDetail()
  expect(await within(panel).findByText(/Detail unavailable/)).toBeVisible()
  fireEvent.click(within(dlg).getByRole('button', { name: 'Stop' }))
  await vi.waitFor(() => expect(m.writes).toEqual(['/api/v1/jobs/meter-stream/desired-state']))
})
