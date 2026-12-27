import { cleanup, fireEvent, render, screen, waitFor, within } from '@testing-library/react'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { BrowserRouter } from 'react-router'
import { type Job, type JobOverview, type JobTimelineEvent, type JobDetail, api } from './api'
import { ConfirmProvider } from './features/confirm'
import { Jobs } from './features/jobs'
import { LOCALE_STORAGE_KEY, LocaleProvider } from './i18n'

const job: Job = {
  job_id: 'orders',
  version: 2,
  generation: 5,
  node_ids: ['edge-a', 'edge-b'],
  desired_state: 'running',
  observed_state: 'running',
  convergence: 'converged',
  updated_at_ms: 2000,
  checkpoint_id: 'pointer-only',
}
const tasks = [
  { task_id: 'source', node_id: 'edge-a' },
  { task_id: 'count', node_id: 'edge-b' },
]
const detail: JobDetail = {
  job,
  nodes: [],
  plan: {},
  checkpoints: [],
  operations: [],
  metrics: {}, // An idle job can be ready without any throughput readings.
  tasks: tasks.map((task) => ({
    ...task,
    id: task.task_id,
    job_id: job.job_id,
    job_version: job.version,
    generation: job.generation,
    state: 'running',
    observed: true,
  })),
}
const event: JobTimelineEvent = {
  id: 'start-5',
  at_ms: 1800,
  generation: 5,
  kind: 'job_start',
  node_id: 'edge-a',
  checkpoint_id: 'cp-2',
  state: 'succeeded',
}
const snapshot: JobOverview = {
  job_id: job.job_id,
  version: 2,
  generation: 5,
  desired_state: 'running',
  as_of_ms: 2000,
  status: 'recovering',
  reason: 'restoring_checkpoint',
  expected_tasks: 2,
  observed_tasks: 1,
  confirmed_tasks: [tasks[0]],
  pending_tasks: [tasks[1]],
  latest_checkpoint: { checkpoint_id: 'cp-2', kind: 'checkpoint', completed_at_ms: 1500 },
  timeline: [
    event,
    { ...event, id: 'restart-4', generation: 4, kind: 'recovery_required', state: 'failed', at_ms: 1700 },
    {
      ...event,
      id: 'checkpoint',
      generation: null,
      kind: 'checkpoint_completed',
      state: 'completed',
      node_id: null,
      at_ms: 1500,
    },
    { ...event, id: 'initial', generation: 4, checkpoint_id: null, at_ms: 1000 },
  ],
  timeline_truncated: true,
}
const ready: JobOverview = {
  ...snapshot,
  status: 'running',
  reason: 'tasks_confirmed',
  observed_tasks: 2,
  confirmed_tasks: tasks,
  pending_tasks: [],
}

const ok = (payload: unknown, status = 200) => new Response(JSON.stringify(payload), { status })
function setup(
  overview: () => Response | Promise<Response>,
  {
    url = '/jobs?job_id=orders',
    jobs = [job],
    current = detail,
    locale = 'en',
    canMutate = false,
  }: { url?: string; jobs?: Job[]; current?: JobDetail; locale?: string; canMutate?: boolean } = {},
) {
  window.history.replaceState({}, '', url)
  window.localStorage.setItem(LOCALE_STORAGE_KEY, locale)
  const read = vi.fn(overview)
  const fetch = vi.fn(async (url: string, _init?: RequestInit) => {
    const path = url.split('?')[0]
    if (path.endsWith('/jobs')) return ok({ items: jobs, total: jobs.length, page: 1, page_size: 100 })
    if (path.endsWith('/nodes')) return ok({ items: [], total: 0, page: 1, page_size: 100 })
    if (path.endsWith('/detail')) {
      const id = decodeURIComponent(path.split('/').at(-2)!)
      return ok(
        id === current.job.job_id ? current : { ...current, job: jobs.find((item) => item.job_id === id) },
      )
    }
    if (path.endsWith('/versions'))
      return ok([
        { version: 2, created_at_ms: 1900, plan_json: '{"version":2}' },
        { version: 1, created_at_ms: 1000, plan_json: '{"version":1}' },
      ])
    if (path.endsWith('/overview')) return read()
    throw new Error(`Unexpected request: ${url}`)
  })
  vi.stubGlobal('fetch', fetch)
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  render(
    <LocaleProvider>
      <QueryClientProvider client={client}>
        <BrowserRouter>
          <ConfirmProvider>
            <Jobs onError={vi.fn()} canMutate={canMutate} />
          </ConfirmProvider>
        </BrowserRouter>
      </QueryClientProvider>
    </LocaleProvider>,
  )
  return { read, fetch, client }
}
afterEach(() => {
  cleanup()
  vi.unstubAllGlobals()
  window.localStorage.removeItem(LOCALE_STORAGE_KEY)
  window.history.replaceState({}, '', '/')
})

describe('Hub job overview', () => {
  it.each([
    { locale: 'zh', checkpoint: '检查点', savepoint: '保存点', completed: '已完成', pending: '等待中' },
    {
      locale: 'en',
      checkpoint: 'Checkpoint',
      savepoint: 'Savepoint',
      completed: 'Completed',
      pending: 'Pending',
    },
  ])('localizes recovery history labels in $locale without changing artifact IDs', async (labels) => {
    const artifact = {
      job_id: job.job_id,
      job_version: 2,
      format_version: 1,
      created_at_ms: 1500,
      updated_at_ms: 1600,
    }
    setup(() => ok(ready), {
      url: '/jobs?job_id=orders&job_tab=recovery',
      locale: labels.locale,
      current: {
        ...detail,
        checkpoints: [
          { ...artifact, checkpoint_id: 'cp-42', kind: 'checkpoint', status: 'completed' },
          { ...artifact, checkpoint_id: 'sp-43', kind: 'savepoint', status: 'pending' },
          { ...artifact, checkpoint_id: 'other-44', kind: 'future_kind', status: 'future_status' },
        ],
      },
    })
    for (const [id, kind, status] of [
      ['cp-42', labels.checkpoint, labels.completed],
      ['sp-43', labels.savepoint, labels.pending],
      ['other-44', 'future_kind', 'future_status'],
    ]) {
      const row = (await screen.findByText(id)).closest<HTMLElement>('.version')!
      expect(row).toHaveTextContent(kind)
      expect(within(row).getByText(status)).toBeVisible()
    }
  })

  it('labels each saved plan with the selected version, not the current job version', async () => {
    setup(() => ok(ready), { url: '/jobs?job_id=orders&job_tab=versions' })
    for (const version of [1, 2]) {
      const label = await screen.findByText(`v${version}`, { selector: '.version strong' })
      const row = label.closest<HTMLElement>('.version')!
      fireEvent.click(within(row).getByRole('button', { name: 'View plan' }))
      const dialog = await screen.findByRole('dialog')
      expect(within(dialog).getByText(`{"version":${version}}`)).toBeVisible()
      expect(dialog).toHaveAccessibleName(`Plan · orders v${version}`)
      fireEvent.click(within(dialog).getByRole('button', { name: 'Close' }))
    }
  })

  it('keeps configured job placement separate from the live node inventory', async () => {
    const paused: Job = {
      ...job,
      desired_state: 'paused',
      observed_state: 'stopped',
      pause_phase: 'paused',
      pause_artifact_id: 'pause-5',
      paused_at_ms: 2000,
      node_ids: ['edge-b', 'edge-a'],
    }
    setup(
      () =>
        ok({
          ...snapshot,
          desired_state: 'paused',
          status: 'paused',
          reason: 'pause_confirmed',
          expected_tasks: 0,
          observed_tasks: 0,
          confirmed_tasks: [],
          pending_tasks: [],
        }),
      { jobs: [paused], current: { ...detail, job: paused, nodes: [], tasks: [] } },
    )
    await screen.findByText('Paused', { selector: '.health-verdict' })
    const overview = document.querySelector('.job-inspect .detail-grid')!
    expect(overview).toHaveTextContent('edge-b, edge-a')
    expect(overview).not.toHaveTextContent('automatic placement')
    expect(screen.getByText('No assigned nodes.')).toBeVisible()
  })

  it('shows automatic placement without hiding the available execution node', async () => {
    const automatic = { ...job, node_ids: [] }
    const node = {
      id: 'edge-a',
      state: 'online',
      version: '1',
      capabilities: [],
      streams_total: 0,
      streams_running: 0,
      streams_failed: 0,
    }
    setup(() => ok({ ...ready, confirmed_tasks: tasks.map((task) => ({ ...task, node_id: node.id })) }), {
      jobs: [automatic],
      current: {
        ...detail,
        job: automatic,
        nodes: [node],
        tasks: detail.tasks.map((task) => ({ ...task, node_id: node.id })),
      },
    })
    await screen.findByText('Tasks ready')
    const overview = document.querySelector('.job-inspect .detail-grid')!
    expect(overview).toHaveTextContent('automatic placement')
    expect(overview).not.toHaveTextContent(node.id)
    expect(document.querySelector('.job-inspect .version')).toHaveTextContent(node.id)
  })

  it('shows original unavailable nodes separately from the current stop receipts', async () => {
    const stoppingJob = { ...job, generation: 6, desired_state: 'stopped', convergence: 'reconciling' }
    setup(
      () =>
        ok({
          ...snapshot,
          generation: 6,
          desired_state: 'stopped',
          status: 'stopping',
          reason: 'stop_waiting_for_node',
          expected_tasks: 0,
          observed_tasks: 0,
          confirmed_tasks: [],
          pending_tasks: [],
          stop_confirmation: {
            confirmed: { node_ids: ['edge-b', 'edge-c'], total: 2 },
            awaiting_ack: { node_ids: [], total: 0 },
            awaiting_node: { node_ids: ['edge-a'], total: 1 },
          },
        }),
      { jobs: [stoppingJob], current: { ...detail, job: stoppingJob, tasks: [] }, canMutate: true },
    )
    const health = within(await screen.findByRole('region', { name: 'Job readiness' }))
    expect(await health.findByRole('status')).toHaveTextContent('Stopping')
    expect(health.getByRole('status')).toHaveTextContent('Reconnect the unavailable execution nodes')
    expect(screen.getByRole('button', { name: 'Waiting for stop confirmation' })).toBeDisabled()
    expect(screen.queryByRole('button', { name: 'Start' })).not.toBeInTheDocument()
    const receipts = within(health.getByLabelText('Stop confirmations'))
    const group = (name: string) => within(receipts.getByText(name).parentElement!)
    expect(group('Stop confirmed').getByText('edge-b')).toBeInTheDocument()
    expect(group('Stop confirmed').getByText('edge-c')).toBeInTheDocument()
    expect(group('Awaiting stop acknowledgment').getByText('—')).toBeInTheDocument()
    expect(group('Waiting for execution node').getByText('edge-a')).toBeInTheDocument()
    expect(health.queryByRole('progressbar')).not.toBeInTheDocument()
  })

  it.each([
    [1, 'validated', 'pending'],
    [6, 'stopped', 'converged'],
    [7, 'stopped', 'pending_recovery'],
  ] as const)(
    'allows Start for eligible stopped generation %i (%s/%s)',
    async (generation, observed_state, convergence) => {
      const startable: Job = { ...job, generation, desired_state: 'stopped', observed_state, convergence }
      setup(
        () =>
          ok({
            ...snapshot,
            generation,
            desired_state: 'stopped',
            status: 'stopped',
            reason: 'stop_confirmed',
            observed_tasks: 0,
            confirmed_tasks: [],
            pending_tasks: [],
            expected_tasks: 0,
          }),
        { jobs: [startable], current: { ...detail, job: startable, tasks: [] }, canMutate: true },
      )
      expect(await screen.findByRole('button', { name: 'Start' })).toBeEnabled()
      expect(screen.queryByRole('button', { name: 'Waiting for stop confirmation' })).not.toBeInTheDocument()
    },
  )

  it.each([true, false])('locks Restore only while the stop is unconfirmed: %s', async (pending) => {
    const selected = {
      ...job,
      desired_state: 'stopped',
      observed_state: pending ? 'running' : 'stopped',
      convergence: pending ? 'reconciling' : 'converged',
    }
    setup(
      () =>
        ok({
          ...snapshot,
          status: pending ? 'stopping' : 'stopped',
          desired_state: 'stopped',
          reason: pending ? 'stop_in_progress' : 'stop_confirmed',
        }),
      {
        url: '/jobs?job_id=orders&job_tab=versions',
        jobs: [selected],
        current: { ...detail, job: selected },
        canMutate: true,
      },
    )
    const restore = await screen.findByRole('button', { name: /^Restore$/ })
    if (pending) {
      expect(restore).toBeDisabled()
      expect(screen.getByText(/Wait for the previous stop to be confirmed/)).toBeVisible()
    } else {
      expect(restore).toBeEnabled()
      expect(screen.queryByText(/Wait for the previous stop to be confirmed/)).not.toBeInTheDocument()
    }
  })

  it('does not fan out across jobs and keeps node scope when sharing, switching tabs or closing', async () => {
    const { read } = setup(() => ok(snapshot), {
      url: '/jobs?node_id=edge-a',
      jobs: [job, { ...job, job_id: 'billing' }],
    })
    expect(await screen.findByText('billing')).toBeInTheDocument()
    expect(read).not.toHaveBeenCalled()
    expect(document.querySelector('.job-list .state.running')).toBeNull()
    fireEvent.click(screen.getByText('orders'))
    expect(await screen.findByText('Recovering')).toBeInTheDocument()
    expect(read).toHaveBeenCalledOnce()
    expect(window.location.search).toContain('job_id=orders')
    expect(screen.getByRole('button', { name: 'Checkpoint' })).toBeDisabled()
    const history = within(screen.getByRole('region', { name: 'Recovery timeline' }))
    expect(history.getAllByRole('listitem')).toHaveLength(3)
    expect(history.getByText('generation 5')).toBeInTheDocument()
    expect(history.getByText('generation 4')).toBeInTheDocument()
    expect(history.getByText('Generation unknown')).toBeInTheDocument()
    expect(history.getByText(/Older records omitted/)).toBeInTheDocument()
    fireEvent.click(history.getByRole('button', { name: 'View 4 records' }))
    expect(window.location.search).toContain('job_tab=recovery')
    expect(history.getAllByRole('listitem')).toHaveLength(4)
    expect(history.getByText('initial')).toBeInTheDocument()
    fireEvent.click(screen.getByRole('button', { name: 'Close' }))
    expect(window.location.search).toBe('?node_id=edge-a')
  })

  it('distinguishes same-millisecond operations without shortening IDs in the summary', async () => {
    const ids = ['hop-1234567890', 'hop-1234567891']
    setup(() => ok({ ...snapshot, timeline: ids.map((id) => ({ ...event, id })) }))
    const history = within(await screen.findByRole('region', { name: 'Recovery timeline' }))
    const rows = history.getAllByRole('listitem')
    expect(rows).toHaveLength(2)
    ids.forEach((id, index) => expect(within(rows[index]).getByText(id)).toBeInTheDocument())
  })

  it('keeps successful commands separate from current owner evidence and the configured pointer', async () => {
    setup(() => ok(snapshot))
    const health = within(await screen.findByRole('region', { name: 'Job readiness' }))
    expect(health.getByText('1 / 2')).toBeInTheDocument()
    expect(health.getByText('count')).toBeInTheDocument()
    expect(health.getByText('cp-2')).toBeInTheDocument()
    expect(health.queryByText('pointer-only')).not.toBeInTheDocument()
    expect(screen.queryByText('Tasks ready')).toBeNull()
    expect(screen.getByText('Succeeded')).toBeInTheDocument()
    fireEvent.click(screen.getByRole('button', { name: 'Tasks' }))
    expect(screen.getAllByText('Ready')).toHaveLength(1)
    expect(screen.getByText('Unconfirmed')).toBeInTheDocument()
  })

  it.each([
    ['accepted', 'awaiting_dispatch', 'Command accepted'],
    ['starting', 'awaiting_task_reports', 'Starting'],
    ['stale', 'generation_mismatch', 'Stale'],
    ['degraded', 'node_unavailable', 'Degraded'],
    ['unknown', 'unversioned_report', 'Unknown'],
    ['future', 'new_report_kind', 'Unknown'],
  ])('renders %s from the Hub even when the old job detail says running', async (status, reason, label) => {
    setup(() => ok({ ...snapshot, status, reason }))
    expect(await screen.findByText(label, { selector: '.health-verdict' })).toBeInTheDocument()
    expect(document.querySelector('.health-verdict.ready')).toBeNull()
  })

  it.each([
    ['report_expired', '任务上报已过期。'],
    ['generation_mismatch', '上报信息与当前代次不一致。'],
  ])('does not claim the node disconnected on a stale %s report', async (reason, message) => {
    setup(() => ok({ ...snapshot, status: 'stale', reason }), { locale: 'zh' })
    const health = within(await screen.findByRole('region', { name: '作业就绪状态' }))
    expect(health.getByText('任务证据已失效')).toBeInTheDocument()
    expect(health.getByText(message)).toBeInTheDocument()
    expect(health.queryByText('失联')).toBeNull()
  })

  it('renders an idle, confirmed generation without guessing output correctness from a restart', async () => {
    setup(() =>
      ok({
        ...ready,
        reason: 'recovery_confirmed',
        latest_checkpoint: null,
        timeline: [],
        timeline_truncated: false,
      }),
    )
    expect(await screen.findByText('Tasks ready')).toBeInTheDocument()
    expect(screen.getByText(/State and output still need verification/)).toBeInTheDocument()
    expect(screen.getByText('No retained recovery records.')).toBeInTheDocument()
    expect(screen.getByText('None retained for this version')).toBeInTheDocument()
  })

  it.each([{ job_id: 'another' }, { version: 1 }, { generation: 4 }, { desired_state: 'stopped' }])(
    'rejects a snapshot for a different identity or intent: %j',
    async (partial) => {
      setup(() => ok({ ...ready, ...partial }))
      expect(await screen.findByText(/out of sync/)).toBeInTheDocument()
      expect(screen.queryByText('Tasks ready')).toBeNull()
      expect(screen.queryByText('cp-2')).toBeNull()
    },
  )

  it('withdraws readiness if the list sees a same-generation pause before the detail poll', async () => {
    const jobs = [job]
    const { client } = setup(() => ok(ready), { jobs })
    await screen.findByText('Tasks ready')
    jobs[0] = { ...job, desired_state: 'paused' }
    await client.invalidateQueries({ queryKey: ['live', 'jobs'] })
    expect(await screen.findByText(/out of sync/)).toBeInTheDocument()
    expect(screen.queryByText('Tasks ready')).toBeNull()
    expect(screen.queryByText('cp-2')).toBeNull()
  })

  it('does not mark tasks ready on a different owner or generation', async () => {
    setup(() => ok(ready), {
      current: {
        ...detail,
        tasks: [
          { ...detail.tasks[0], node_id: 'other', observed_node_id: 'edge-a' },
          { ...detail.tasks[1], generation: 4 },
        ],
      },
    })
    await screen.findByText('Tasks ready')
    fireEvent.click(screen.getByRole('button', { name: 'Tasks' }))
    expect(screen.getAllByText('Unconfirmed')).toHaveLength(2)
    expect(screen.getByText('node other')).toBeInTheDocument()
  })

  it('hides the last positive snapshot after a failed refresh and recovers on retry', async () => {
    const responses = [ok(ready), ok({ message: 'store offline' }, 503), ok(snapshot)]
    setup(() => responses.shift()!)
    await screen.findByText('Tasks ready')
    const refresh = screen.getByRole('button', { name: 'Refresh job status' })
    fireEvent.click(refresh)
    expect(await screen.findByText(/store offline/)).toBeInTheDocument()
    expect(screen.queryByText('Tasks ready')).toBeNull()
    expect(screen.queryByText('cp-2')).toBeNull()
    fireEvent.click(refresh)
    expect(await screen.findByText('Recovering')).toBeInTheDocument()
  })

  it('does not treat 404 on older Hubs as current evidence or a global outage', async () => {
    const { client } = setup(() => ok({}, 404))
    await screen.findByText(/did not return a readiness snapshot/)
    expect(screen.getByRole('button', { name: 'Refresh job status' })).toHaveTextContent('Refresh job status')
    expect(
      client
        .getQueryCache()
        .getAll()
        .some((query) => query.state.status === 'error'),
    ).toBe(false)
    expect(screen.queryByText('Tasks ready')).toBeNull()
    expect(screen.getByText('pointer-only')).toBeInTheDocument()
  })

  it('reports actual missing jobs and read failures instead of claiming the Hub is old', async () => {
    const responses = [
      ok({ code: 'job_not_found', message: 'gone' }, 404),
      ok({ code: 'forbidden', message: 'not in scope' }, 403),
    ]
    setup(() => responses.shift()!)
    await screen.findByText(/gone/)
    fireEvent.click(screen.getByRole('button', { name: 'Refresh job status' }))
    await screen.findByText(/not in scope/)
    expect(screen.queryByText(/did not return a readiness snapshot/)).toBeNull()
  })

  it('fails closed on invalid evidence and distinguishes unavailable from empty history', async () => {
    const responses = [ok({ ...ready, observed_tasks: 0 }), ok({ ...snapshot, timeline: null })]
    setup(() => responses.shift()!)
    await screen.findByText(/incomplete task evidence/)
    expect(screen.queryByText('Tasks ready')).toBeNull()
    fireEvent.click(screen.getByRole('button', { name: 'Refresh job status' }))
    await screen.findByText('Recovery history is unavailable.')
    expect(screen.queryByText('No retained recovery records.')).toBeNull()
  })

  it('does not fetch detail or overview for a missing deep link', async () => {
    const { fetch } = setup(() => ok(snapshot), { jobs: [] })
    await screen.findByText('No jobs registered.')
    expect(screen.getByText('This job is not in the current list.')).toBeInTheDocument()
    expect(fetch.mock.calls.some(([url]) => /\/(overview|detail)$/.test(url))).toBe(false)
  })

  it('encodes the job ID as one segment and allows cancellation', async () => {
    const fetch = vi.fn(async () => ok(snapshot))
    vi.stubGlobal('fetch', fetch)
    await api.jobOverview('a/b #1', new AbortController().signal)
    expect(fetch).toHaveBeenCalledWith(
      '/api/v1/jobs/a%2Fb%20%231/overview',
      expect.objectContaining({ signal: expect.anything(), cache: 'no-store' }),
    )
  })

  it('cancels the previous job request when the operator selects another job', async () => {
    let release!: (value: Response) => void
    const delayed = new Promise<Response>((resolve) => {
      release = resolve
    })
    let calls = 0
    const { fetch, read } = setup(() => (++calls === 1 ? delayed : ok({ ...snapshot, job_id: 'billing' })), {
      jobs: [job, { ...job, job_id: 'billing' }],
    })
    await waitFor(() => expect(read).toHaveBeenCalledOnce())
    const signal = fetch.mock.calls.find(([url]) => url.endsWith('/orders/overview'))?.[1]?.signal
    fireEvent.click(screen.getByText('billing'))
    expect(await screen.findByText('Recovering')).toBeInTheDocument()
    expect(signal?.aborted).toBe(true)
    release(ok(ready))
    expect(screen.queryByText('Tasks ready')).toBeNull()
    expect(window.location.search).toContain('job_id=billing')
  })

  it('never combines a newer list generation with a ready verdict from older detail', async () => {
    setup(() => ok(ready), { jobs: [{ ...job, generation: 6 }] })
    await screen.findByText(/out of sync/)
    expect(screen.queryByText('Tasks ready')).toBeNull()
  })

  it('withdraws the readiness badge while invalidated evidence is being refreshed', async () => {
    let release!: (value: Response) => void
    const delayed = new Promise<Response>((resolve) => {
      release = resolve
    })
    let calls = 0
    setup(() => (++calls === 1 ? ok(ready) : delayed))
    await screen.findByText('Tasks ready')
    fireEvent.click(screen.getByRole('button', { name: 'Refresh job status' }))
    await screen.findByText('Showing the previous snapshot.')
    expect(screen.queryByText('Tasks ready')).toBeNull()
    expect(screen.getByText('Recovery timeline')).toBeInTheDocument()
    release(ok(snapshot))
    expect(await screen.findByText('Recovering')).toBeInTheDocument()
  })

  it('can expand every pending assignment even if the old detail API lists none', async () => {
    const pending_tasks = Array.from({ length: 5 }, (_, i) => ({ task_id: 'queue-' + i, node_id: null }))
    setup(
      () => ok({ ...snapshot, confirmed_tasks: [], observed_tasks: 0, expected_tasks: 5, pending_tasks }),
      { current: { ...detail, tasks: [] } },
    )
    const more = await screen.findByText('2 more pending')
    fireEvent.click(more)
    expect(more.closest('details')).toHaveAttribute('open')
    expect(screen.getByText('queue-4')).toBeInTheDocument()
  })

  it('never exposes ready with a duplicate task, even if the total count is correct', async () => {
    setup(() => ok({ ...ready, confirmed_tasks: [tasks[0], tasks[0]] }))
    await screen.findByText(/incomplete task evidence/)
    expect(screen.queryByText('Tasks ready')).toBeNull()
  })

  it('opens Chinese recovery deep links and keeps older generations explicit', async () => {
    setup(() => ok(snapshot), { locale: 'zh', url: '/jobs?job_id=orders&job_tab=recovery' })
    expect(await screen.findByText('恢复中', { selector: '.health-verdict' })).toBeInTheDocument()
    expect(screen.getByText('恢复时间线')).toBeInTheDocument()
    expect(screen.getByText('initial')).toBeInTheDocument()
  })
})
