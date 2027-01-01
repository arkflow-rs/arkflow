import { useEffect, useMemo, useState } from 'react'
import { useQueryClient } from '@tanstack/react-query'
import { useSearchParams } from 'react-router'
import { JobHealth, RecoveryTimeline, useJobHealth } from './job-overview'
import { toast } from 'sonner'
import {
  api,
  ControlNode,
  errorMessage,
  formatTime,
  isPermissionError,
  Job,
  JobCheckpoint,
  JobDetail,
  type JobVersion,
} from '../api'
import { currentLocale, intlLocale, useT } from '../i18n'
import { useConfirm } from './confirm'
import { Blank, displayName, SkeletonRows, StateBadge, TimeStamp } from './shared'
import { Glyph } from './console-icons'
import { PaneTitle, SearchBox, useReveal } from './workbench'
import {
  JOBS_KEY,
  type JobsSnapshot,
  useJobDetail,
  useJobVersions,
  useJobs,
  useMutationFailure,
  useNodes,
  useRollbackJobUpgrade,
} from '../queries'
import { JobEditor as VisualJobEditor } from './job-editor'
import { useCopilot } from './copilot'
import type { JobSpec } from './job-dag'

type JobsProps = {
  onError: (message: string) => void
  canMutate?: boolean
}

const pretty = (value: unknown) => JSON.stringify(value, null, 2)

/** Pause phases, mapped to their operator-facing dictionary keys so the en/zh
 * wording stays in the i18n tables rather than in this component. */
const PAUSE_PHASE_KEYS = {
  capturing: 'jobs.pausePhase.capturing',
  stopping: 'jobs.pausePhase.stopping',
  paused: 'jobs.pausePhase.paused',
  resuming: 'jobs.pausePhase.resuming',
} as const

/** A Job may only be paused once it is fully running and converged; pausing a
 * stopped/transitional Job is a 409 `job_not_running`. */
const canPauseJob = (job: Job) =>
  !job.pause_phase &&
  job.desired_state === 'running' &&
  job.observed_state === 'running' &&
  job.convergence === 'converged'

function sameLifecycle(a: Job, b: Job) {
  return (
    a.generation === b.generation &&
    a.version === b.version &&
    a.desired_state === b.desired_state &&
    a.observed_state === b.observed_state &&
    a.convergence === b.convergence &&
    a.pause_phase === b.pause_phase
  )
}

// Detail and list poll independently. Compare server revisions, not arrival order;
// a slow response can describe an older generation. On an ambiguous tie both
// sources must agree with what the operator confirmed.
function confirmationStillCurrent(confirmed: Job, listed: Job, detail?: Job) {
  if (!detail || detail.job_id !== listed.job_id) return sameLifecycle(confirmed, listed)
  const order = detail.generation - listed.generation || detail.updated_at_ms - listed.updated_at_ms || 0
  if (order > 0) return sameLifecycle(confirmed, detail)
  if (order < 0) return sameLifecycle(confirmed, listed)
  return sameLifecycle(confirmed, listed) && sameLifecycle(confirmed, detail)
}

/** Keep the same stopped-generation fence as Hub. A newly saved Job that
 * has never run may start normally; no older execution can still be live. */
const stopNeedsConfirmation = (job: Job) =>
  job.desired_state === 'stopped' &&
  !(
    job.observed_state === 'stopped' &&
    (job.convergence === 'converged' || job.convergence === 'pending_recovery')
  ) &&
  !(job.generation === 1 && job.observed_state === 'validated' && job.convergence === 'pending')

/** Surface the server problem code verbatim (a 409 `pause_conflict`, for
 * example) so operators can act on the exact contract code. */
function jobMutationError(cause: unknown): string {
  const code = (cause as { code?: unknown } | null)?.code
  const message = errorMessage(cause)
  return typeof code === 'string' && code !== '' && code !== 'request_failed'
    ? `${code}: ${message}`
    : message
}

/** Badge for the durable pause state machine; nothing renders for a Job that
 * was never paused (`pause_phase` is additive/optional on the wire). */
function PausePhaseBadge({ job }: { job: Job }) {
  const t = useT()
  const phase = job.pause_phase
  if (!phase) return null
  return (
    <span className={`state ${phase === 'paused' ? 'paused' : 'applying'}`}>
      {t(PAUSE_PHASE_KEYS[phase])}
    </span>
  )
}

/** The single pause/resume control: a settled pause offers Resume; an
 * in-flight pause or resume stays disabled until the state machine settles; a
 * plain Job offers Pause only when it is running and converged. */
function PauseResumeAction({
  job,
  canMutate,
  busy,
  onPause,
  onResume,
}: {
  job: Job
  canMutate: boolean
  busy: boolean
  onPause: () => void
  onResume: () => void
}) {
  const t = useT()
  const denied = !canMutate ? t('perm.requires', { action: 'operate' }) : undefined
  if (job.pause_phase === 'paused') {
    return (
      <button disabled={!canMutate || busy} title={denied} onClick={onResume}>
        {t('jobs.resume')}
      </button>
    )
  }
  if (job.pause_phase === 'resuming') {
    return (
      <button disabled title={t('jobs.resumeInProgress')}>
        {t('jobs.resume')}
      </button>
    )
  }
  if (job.pause_phase) {
    return (
      <button disabled title={t('jobs.pauseInProgress')}>
        {t('jobs.pause')}
      </button>
    )
  }
  const pausable = canPauseJob(job)
  return (
    <button
      disabled={!canMutate || busy || !pausable}
      title={denied ?? (pausable ? undefined : t('jobs.pauseNotRunning'))}
      onClick={onPause}
    >
      {t('jobs.pause')}
    </button>
  )
}

export function Jobs({ onError, canMutate = true }: JobsProps) {
  const t = useT()
  const queryClient = useQueryClient()
  const reportMutationFailure = useMutationFailure()
  const confirm = useConfirm()
  const copilot = useCopilot()
  const jobsQuery = useJobs()
  const listData = jobsQuery.data
  const jobs = useMemo(() => listData?.items ?? [], [listData])
  // failureCount includes the first failed attempt while automatic retry
  // is pending; isError alone only reflects an exhausted retry budget.
  const listFailed =
    jobsQuery.isError || jobsQuery.failureCount > 0 || listData === null || listData?.readFailed === true
  const nodes = useNodes().data?.items ?? []
  const [params, setParams] = useSearchParams()
  const selectedJobId = params.get('job_id') || undefined
  const setSelectedJobId = (id?: string) => {
    const next = new URLSearchParams(params)
    if (id) next.set('job_id', id)
    else next.delete('job_id')
    next.delete('job_tab')
    setParams(next)
  }
  // Only inspect an authorized list entry. A stale bookmark must not leave
  // the last selection's controls or snapshots on screen.
  const listed = jobs.find((job) => job.job_id === selectedJobId)
  const detailQuery = useJobDetail(listed?.job_id)
  // The detail query keeps the PREVIOUS job as placeholder while a new
  // selection loads; rendering it would expose stop/pause/savepoint/upgrade
  // actions against the previous job under the new selection.
  const inaccessible = [401, 403, 404].includes(
    (detailQuery.error as { status?: number } | null)?.status ?? 0,
  )
  const selected =
    listed && !inaccessible && detailQuery.data?.job?.job_id === selectedJobId ? detailQuery.data : undefined
  const pollError = detailQuery.isError
    ? errorMessage(detailQuery.error)
    : listed &&
        selected &&
        (listed.generation > selected.job.generation ||
          (listed.generation === selected.job.generation &&
            listed.desired_state !== selected.job.desired_state))
      ? t('health.mismatch')
      : ''
  const [filter, setFilter] = useState('')
  const [state, setState] = useState('all')
  const [plan, setPlan] = useState<{ jobId: string; version: number; planJson: string }>()
  const [editor, setEditor] = useState<
    ({ mode: 'create'; job?: undefined } | { mode: 'upgrade' | 'atomic'; job: Job }) & {
      savepoint?: JobCheckpoint
      proposalSpec?: { id: number; spec: JobSpec }
    }
  >()
  const [busy, setBusy] = useState('')
  const pendingJobProposal = copilot.pendingJobProposal
  const isUpgradeProposal = pendingJobProposal?.proposal.mode === 'upgrade'
  const proposalTarget = isUpgradeProposal
    ? jobs.find((item) => item.job_id === pendingJobProposal?.proposal.target_job_id)
    : undefined
  const deferUpgrade = isUpgradeProposal && (listFailed || !proposalTarget)
  useEffect(() => {
    if (!pendingJobProposal || deferUpgrade) return
    // eslint-disable-next-line react-hooks/set-state-in-effect -- opening VisualJobEditor from an explicit Copilot JobSpec proposal
    setEditor({
      ...(proposalTarget ? { mode: 'atomic' as const, job: proposalTarget } : { mode: 'create' as const }),
      proposalSpec: {
        id: pendingJobProposal.id,
        spec: pendingJobProposal.proposal.spec as unknown as JobSpec,
      },
    })
  }, [pendingJobProposal, deferUpgrade, isUpgradeProposal, proposalTarget])
  const invalidateJobs = () => {
    void queryClient.invalidateQueries({ queryKey: ['live', 'jobs'] })
    void queryClient.invalidateQueries({ queryKey: ['live', 'job-detail'] })
  }
  const visible = useMemo(
    () =>
      jobs.filter(
        (job) =>
          (!filter ||
            `${job.job_id} ${job.node_ids.join(' ')}`.toLowerCase().includes(filter.toLowerCase())) &&
          (state === 'all' ||
            job.observed_state === state ||
            job.convergence === state ||
            (state === 'paused' && job.pause_phase === 'paused')),
      ),
    [jobs, filter, state],
  )
  const reportJobFailure = (cause: unknown) =>
    isPermissionError(cause) ? reportMutationFailure(onError, cause) : onError(jobMutationError(cause))
  const action = async (label: string, fn: () => Promise<unknown>) => {
    try {
      setBusy(label)
      await fn()
      setBusy('')
      invalidateJobs()
    } catch (cause) {
      setBusy('')
      reportJobFailure(cause)
    }
  }
  // A confirmation dialog may outlive the last successful list read.
  // Recheck the query at submission rather than trusting that render's row.
  const actionFromJob = async (target: string | Job, label: string, fn: () => Promise<unknown>) => {
    const snapshot = queryClient.getQueryState<JobsSnapshot>(JOBS_KEY)
    const current = snapshot?.data?.items.find(
      (item) => item.job_id === (typeof target === 'string' ? target : target.job_id),
    )
    if (
      snapshot?.status !== 'success' ||
      snapshot.fetchFailureCount > 0 ||
      !snapshot.data ||
      snapshot.data.readFailed ||
      !current
    ) {
      toast.warning(t('jobs.refreshBeforeAction'))
      return
    }
    // A successful refresh may retain the ID but change the lifecycle action
    // or its consequences, e.g. ordinary Stop versus settling a paused Job.
    if (typeof target !== 'string') {
      // Closing the panel or a failed refetch does not invalidate the last
      // detail revision we observed. A newer list revision still wins.
      const detail = queryClient.getQueryData<JobDetail>(['live', 'job-detail', current.job_id])
      if (!confirmationStillCurrent(target, current, detail?.job)) {
        toast.warning(t('jobs.changedBeforeAction'))
        return
      }
    }
    await action(label, fn)
  }
  const setStateFor = async (job: Job) => {
    if (stopNeedsConfirmation(job)) return
    const stopping = job.desired_state === 'running'
    if (
      !(await confirm({
        title: t(stopping ? 'jobs.confirmStop' : 'jobs.confirmStart', { jobId: job.job_id }),
        confirmLabel: stopping ? t('jobs.stop') : t('jobs.start'),
      }))
    )
      return
    void actionFromJob(job, t(stopping ? 'jobs.stopping' : 'jobs.starting'), async () => {
      await api.setJobState(job.job_id, stopping ? 'stopped' : 'running')
      toast.success(t('toast.accepted'))
    })
  }
  const pauseFor = async (job: Job) => {
    if (
      !(await confirm({
        title: t('jobs.confirmPause', { jobId: job.job_id }),
        body: t('jobs.confirmPauseBody'),
        confirmLabel: t('jobs.pause'),
      }))
    )
      return
    void actionFromJob(job, t('jobs.pausing'), async () => {
      await api.pauseJob(job.job_id)
      toast.success(t('toast.accepted'))
    })
  }
  const resumeFor = async (job: Job) => {
    if (
      !(await confirm({
        title: t('jobs.confirmResume', { jobId: job.job_id }),
        body: t('jobs.confirmResumeBody'),
        confirmLabel: t('jobs.resume'),
      }))
    )
      return
    void actionFromJob(job, t('jobs.resuming'), async () => {
      await api.resumeJob(job.job_id)
      toast.success(t('toast.accepted'))
    })
  }
  const stopPausedFor = async (job: Job) => {
    if (
      !(await confirm({
        title: t('jobs.confirmStop', { jobId: job.job_id }),
        body: t('jobs.confirmStopPausedBody'),
        confirmLabel: t('jobs.stop'),
      }))
    )
      return
    void actionFromJob(job, t('jobs.stopping'), async () => {
      await api.setJobState(job.job_id, 'stopped')
      toast.success(t('toast.accepted'))
    })
  }

  return (
    <>
      <section className="panel work-pane job-list">
        <PaneTitle
          title={t('jobs.title')}
          count={
            listData ? t('jobs.countSummary', { visible: visible.length, total: jobs.length }) : undefined
          }
        >
          <div className="actions">
            {copilot.enabled && (
              <button
                type="button"
                disabled={!canMutate}
                title={!canMutate ? t('copilot.requiresConfigure') : undefined}
                onClick={() => copilot.openWithContext({ page: '/jobs' })}
              >
                {t('copilot.aiBuildDag')}
              </button>
            )}
            <button
              className="primary-action"
              disabled={!canMutate}
              title={!canMutate ? t('perm.requires', { action: 'operate' }) : undefined}
              onClick={() => setEditor({ mode: 'create' })}
            >
              <Glyph name="plus" size={16} />
              {t('jobs.createJob')}
            </button>
          </div>
        </PaneTitle>
        <div className="work-tools">
          <SearchBox
            label={t('jobs.filterLabel')}
            placeholder={t('jobs.filterPlaceholder')}
            value={filter}
            onChange={setFilter}
          />
          <select
            aria-label={t('jobs.stateFilterLabel')}
            value={state}
            onChange={(event) => setState(event.target.value)}
          >
            <option value="all">{t('jobs.allStates')}</option>
            <option value="running">{t('jobs.state.running')}</option>
            <option value="stopped">{t('jobs.state.stopped')}</option>
            <option value="paused">{t('jobs.state.paused')}</option>
            <option value="failed">{t('jobs.state.failed')}</option>
            <option value="degraded">{t('jobs.state.degraded')}</option>
          </select>
          {(filter || state !== 'all') && (
            <button
              className="reset-filter"
              onClick={() => {
                setFilter('')
                setState('all')
              }}
            >
              {t('common.clearFilters')}
            </button>
          )}
        </div>
        {listFailed && (
          <div className="warning" role="status">
            <span>{t(listData ? 'jobs.listRefreshFailed' : 'jobs.listLoadFailed')}</span>{' '}
            <button
              type="button"
              disabled={jobsQuery.isFetching}
              onClick={() => void jobsQuery.refetch({ cancelRefetch: false })}
            >
              {t('jobs.retryList')}
            </button>
          </div>
        )}
        {jobsQuery.isPending && !listFailed ? (
          <SkeletonRows rows={4} />
        ) : listFailed && !visible.length ? null : visible.length === 0 ? (
          <Blank icon="jobs" text={jobs.length ? t('jobs.empty') : t('work.noJobs')} />
        ) : (
          <div className="job-rows">
            <div className="work-columns job-columns" aria-hidden="true">
              <span>{t('work.jobs')}</span>
              <span>{t('work.placement')}</span>
              <span>{t('work.observed')}</span>
              <span>{t('work.updated')}</span>
              <span>{t('work.controls')}</span>
            </div>
            {visible.map((job) => (
              <div
                className={`row work-row job-columns ${selectedJobId === job.job_id ? 'selected' : ''}`}
                key={job.job_id}
              >
                <button
                  className="link-button job-open"
                  aria-expanded={selectedJobId === job.job_id}
                  title={t('work.selectJob', { id: job.job_id })}
                  onClick={() => setSelectedJobId(selectedJobId === job.job_id ? undefined : job.job_id)}
                >
                  <strong>{job.job_id}</strong>
                  <small>
                    {t('jobs.versionGeneration', { version: job.version, generation: job.generation })}
                  </small>
                </button>
                <div className="job-placement">
                  {job.node_ids.length
                    ? job.node_ids.map((node) => (
                        <span key={node}>
                          <Glyph name="node" size={14} />
                          {node}
                        </span>
                      ))
                    : t('jobs.automaticPlacement')}
                </div>
                <div className="job-state">
                  <div>
                    {job.observed_state === 'running' ? (
                      <span className="state state-dot">
                        {t('health.reported', { state: t('console.running') })}
                      </span>
                    ) : (
                      <StateBadge state={job.observed_state} />
                    )}
                    <PausePhaseBadge job={job} />
                  </div>
                  <small>
                    {t('jobs.desiredSummary', {
                      desired: displayName(t, 'console', job.desired_state).toLowerCase(),
                      convergence: displayName(t, 'console', job.convergence).toLowerCase(),
                    })}
                  </small>
                  {job.last_error && <small className="error-text">{job.last_error}</small>}
                </div>
                <TimeStamp value={job.updated_at_ms} />
                <div className="actions">
                  {copilot.enabled && (
                    <button
                      type="button"
                      onClick={() =>
                        copilot.openWithContext(
                          {
                            page: '/jobs',
                            job_id: job.job_id,
                            error_summary: job.last_error ?? undefined,
                          },
                          t('copilot.promptDiagnoseJob', { jobId: job.job_id }),
                        )
                      }
                    >
                      {t('copilot.aiDiagnose')}
                    </button>
                  )}
                  <PauseResumeAction
                    job={job}
                    canMutate={canMutate}
                    busy={!!busy || listFailed}
                    onPause={() => void pauseFor(job)}
                    onResume={() => void resumeFor(job)}
                  />
                  {stopNeedsConfirmation(job) && !job.pause_phase ? (
                    <button disabled title={t('jobs.startBlockedByStop')}>
                      {t('jobs.startWaitingForStop')}
                    </button>
                  ) : (
                    <button
                      disabled={!canMutate || !!busy || listFailed}
                      onClick={() => (job.pause_phase ? void stopPausedFor(job) : void setStateFor(job))}
                    >
                      {job.pause_phase || job.desired_state === 'running' ? t('jobs.stop') : t('jobs.start')}
                    </button>
                  )}
                </div>
              </div>
            ))}
          </div>
        )}
      </section>
      {selectedJobId && !selected && !jobsQuery.isPending && (
        <section className="panel" aria-live="polite">
          {pollError || !listed || (!detailQuery.isFetching && !detailQuery.isPending) ? (
            <>
              <button onClick={() => setSelectedJobId()}>{t('jobs.close')}</button>
              <Blank
                icon="offline"
                text={pollError || (listFailed || listed ? t('shell.unavailable') : t('health.notListed'))}
              />
            </>
          ) : (
            <SkeletonRows rows={3} />
          )}
        </section>
      )}
      {selected && (
        <JobDetailPanel
          key={selected.job.job_id}
          detail={selected}
          pollError={pollError}
          nodes={nodes}
          canMutate={canMutate && !pollError}
          busy={!!busy || listFailed}
          onClose={() => setSelectedJobId(undefined)}
          onError={onError}
          onRefresh={invalidateJobs}
          onAction={(label, fn, confirmedJob) =>
            actionFromJob(confirmedJob ?? selected.job.job_id, label, fn)
          }
          onUpgrade={(savepoint) => setEditor({ mode: 'upgrade', job: selected.job, savepoint })}
          onAtomicUpgrade={() => setEditor({ mode: 'atomic', job: selected.job })}
          onViewPlan={({ version, plan_json }) =>
            setPlan({ jobId: selected.job.job_id, version, planJson: plan_json })
          }
        />
      )}
      {pendingJobProposal && deferUpgrade && !jobsQuery.isPending && (
        <div className="warning" role="status">
          {t('jobs.upgradeTargetUnavailable')}{' '}
          <button type="button" onClick={() => copilot.consumeJobProposal(pendingJobProposal.id)}>
            {t('jobs.close')}
          </button>
        </div>
      )}
      {editor && (
        <VisualJobEditor
          key={`${editor.mode}:${editor.job?.job_id ?? ''}:${editor.savepoint?.checkpoint_id ?? ''}:${editor.proposalSpec?.id ?? ''}`}
          mode={editor.mode}
          targetUnavailable={
            editor.mode !== 'create' && !jobs.some((item) => item.job_id === editor.job.job_id)
          }
          job={editor.job}
          savepoint={editor.savepoint}
          nodes={nodes}
          busy={!!busy || (editor.mode !== 'create' && listFailed)}
          canMutate={canMutate}
          proposalSpec={editor.proposalSpec}
          onProposalConsumed={copilot.consumeJobProposal}
          onClose={() => setEditor(undefined)}
          onError={onError}
          onSaved={() => {
            setEditor(undefined)
            invalidateJobs()
          }}
          onRefresh={invalidateJobs}
          onAction={
            editor.mode === 'create' ? action : (label, fn) => actionFromJob(editor.job.job_id, label, fn)
          }
        />
      )}
      {plan && jobs.some((item) => item.job_id === plan.jobId) && (
        <PlanModal
          title={t('jobs.planTitle', { jobId: plan.jobId, version: plan.version })}
          content={plan.planJson}
          onClose={() => setPlan(undefined)}
        />
      )}
    </>
  )
}

export function ActiveUpgradeCard({
  job,
  upgrade,
  canMutate,
  busy,
  onAction,
  onDone,
}: {
  job: Job
  upgrade: NonNullable<JobDetail['active_upgrade']>
  canMutate: boolean
  busy: boolean
  onAction: (label: string, fn: () => Promise<unknown>) => Promise<void>
  onDone: () => void
}) {
  const t = useT()
  // `upgrade` is captured at render time: the parent polls `detail` every few
  // seconds and the orchestration may reach a terminal state between render
  // and click, so the handlers re-check instead of trusting it.
  const run = (label: string, action: 'pause' | 'resume' | 'cancel' | 'rollback') =>
    upgrade &&
    onAction(label, async () => {
      await api.jobUpgradeAction(job.job_id, upgrade.upgrade_id, action)
      onDone()
    })
  return (
    <div className="upgrade-progress">
      <h4>{t('jobs.upgradeProgressTitle')}</h4>
      <div className="version">
        <span>
          <strong>{upgrade.phase}</strong> ·{' '}
          {t('jobs.upgradeProgressVersions', { from: upgrade.from_version, to: upgrade.to_version })}
        </span>
        <span>
          {upgrade.savepoint_id
            ? t('jobs.upgradeSavepoint', { id: upgrade.savepoint_id })
            : t('jobs.upgradeSavepointPending')}
        </span>
        <span className="actions">
          {upgrade.phase === 'paused' ? (
            <button
              disabled={!canMutate || busy}
              title={!canMutate ? t('perm.requires', { action: 'operate' }) : undefined}
              onClick={() => void run(t('jobs.resumingUpgrade'), 'resume')}
            >
              {t('jobs.resumeUpgrade')}
            </button>
          ) : (
            <button
              disabled={!canMutate || busy}
              title={!canMutate ? t('perm.requires', { action: 'operate' }) : undefined}
              onClick={() => void run(t('jobs.pausingUpgrade'), 'pause')}
            >
              {t('jobs.pauseUpgrade')}
            </button>
          )}
          {upgrade.phase === 'verifying' && (
            <button
              disabled={!canMutate || busy}
              title={!canMutate ? t('perm.requires', { action: 'operate' }) : undefined}
              onClick={() => void run(t('jobs.rollingBackUpgrade'), 'rollback')}
            >
              {t('jobs.rollbackUpgrade')}
            </button>
          )}
          <button
            disabled={!canMutate || busy}
            title={!canMutate ? t('perm.requires', { action: 'operate' }) : undefined}
            onClick={() => void run(t('jobs.cancellingUpgrade'), 'cancel')}
          >
            {t('jobs.cancelUpgrade')}
          </button>
        </span>
      </div>
      {upgrade.last_error && <div className="error-row">{upgrade.last_error}</div>}
      <p>
        <small>{t('jobs.upgradeReplayNote')}</small>
      </p>
    </div>
  )
}

function JobDetailPanel({
  detail,
  pollError,
  canMutate,
  busy,
  onClose,
  onError,
  onRefresh,
  onAction,
  onUpgrade,
  onAtomicUpgrade,
  onViewPlan,
}: {
  detail: JobDetail
  pollError: string
  nodes: ControlNode[]
  canMutate: boolean
  busy: boolean
  onClose: () => void
  onError: (message: string) => void
  onRefresh: () => void
  onAction: (label: string, fn: () => Promise<unknown>, confirmedJob?: Job) => Promise<void>
  onUpgrade: (savepoint: JobCheckpoint) => void
  onAtomicUpgrade: () => void
  onViewPlan: (version: JobVersion) => void
}) {
  const t = useT()
  const confirm = useConfirm()
  const [params, setParams] = useSearchParams()
  const tabs = ['overview', 'plan', 'tasks', 'recovery', 'versions'] as const
  const tab = tabs.find((value) => value === params.get('job_tab')) ?? 'overview'
  const setTab = (value: (typeof tabs)[number]) => {
    const next = new URLSearchParams(params)
    if (value === 'overview') next.delete('job_tab')
    else next.set('job_tab', value)
    setParams(next, { replace: true })
  }
  const health = useJobHealth(detail.job, Boolean(pollError))
  const pane = useReveal<HTMLElement>(detail.job.job_id)
  const checkpoints = detail.checkpoints ?? []
  const pausing = Boolean(detail.job.pause_phase)
  const runArtifact = (kind: 'checkpoint' | 'savepoint') =>
    void onAction(kind === 'checkpoint' ? t('jobs.checkpointing') : t('jobs.creatingSavepoint'), async () => {
      if (kind === 'checkpoint') await api.checkpoint(detail.job.job_id)
      else await api.savepoint(detail.job.job_id)
      onRefresh()
    })
  const pauseJob = async () => {
    if (
      !(await confirm({
        title: t('jobs.confirmPause', { jobId: detail.job.job_id }),
        body: t('jobs.confirmPauseBody'),
        confirmLabel: t('jobs.pause'),
      }))
    )
      return
    void onAction(
      t('jobs.pausing'),
      async () => {
        await api.pauseJob(detail.job.job_id)
        toast.success(t('toast.accepted'))
      },
      detail.job,
    )
  }
  const resumeJob = async () => {
    if (
      !(await confirm({
        title: t('jobs.confirmResume', { jobId: detail.job.job_id }),
        body: t('jobs.confirmResumeBody'),
        confirmLabel: t('jobs.resume'),
      }))
    )
      return
    void onAction(
      t('jobs.resuming'),
      async () => {
        await api.resumeJob(detail.job.job_id)
        toast.success(t('toast.accepted'))
      },
      detail.job,
    )
  }
  const stopJob = async () => {
    if (
      !(await confirm({
        title: t('jobs.confirmStop', { jobId: detail.job.job_id }),
        body: pausing ? t('jobs.confirmStopPausedBody') : undefined,
        confirmLabel: t('jobs.stop'),
      }))
    )
      return
    void onAction(
      t('jobs.stopping'),
      async () => {
        await api.setJobState(detail.job.job_id, 'stopped')
        onRefresh()
      },
      detail.job,
    )
  }
  const tabLabels = {
    overview: t('jobs.tabOverview'),
    plan: t('jobs.tabPlan'),
    tasks: t('jobs.tabTasks'),
    recovery: t('jobs.tabRecovery'),
    versions: t('jobs.tabVersions'),
  }
  return (
    <section
      className="panel detail work-pane job-inspect"
      ref={pane}
      tabIndex={-1}
      aria-label={t('jobs.detailEyebrow')}
    >
      <div className="panel-title">
        <div>
          <span className="eyebrow">{t('jobs.detailEyebrow')}</span>
          <h3>{detail.job.job_id}</h3>
          <small>
            {t('jobs.versionGeneration', { version: detail.job.version, generation: detail.job.generation })}
          </small>
        </div>
        <div className="actions">
          <button onClick={onClose}>{t('jobs.close')}</button>
          <button disabled={!canMutate || busy} onClick={() => runArtifact('checkpoint')}>
            {t('jobs.checkpoint')}
          </button>
          <button disabled={!canMutate || busy} onClick={() => runArtifact('savepoint')}>
            {t('jobs.savepoint')}
          </button>
          <PauseResumeAction
            job={detail.job}
            canMutate={canMutate}
            busy={busy}
            onPause={() => void pauseJob()}
            onResume={() => void resumeJob()}
          />
          {detail.job.desired_state === 'running' && !pausing && (
            <button disabled={!canMutate || busy} onClick={onAtomicUpgrade}>
              {t('jobs.atomicUpgrade')}
            </button>
          )}
          {(detail.job.desired_state === 'running' || pausing) && (
            <button disabled={!canMutate || busy} onClick={() => void stopJob()}>
              {t('jobs.stop')}
            </button>
          )}
        </div>
      </div>
      {pollError && <div className="warning">{t('jobs.livePaused', { error: pollError })}</div>}
      <div className="job-tabs">
        {tabs.map((value) => (
          <button
            aria-pressed={tab === value}
            className={tab === value ? 'active' : ''}
            key={value}
            onClick={() => setTab(value)}
          >
            {tabLabels[value]}
          </button>
        ))}
      </div>
      {(tab === 'overview' || tab === 'recovery') && (
        <>
          <JobHealth health={health} onRefresh={onRefresh} />
          {health.snapshot && (
            <RecoveryTimeline
              snapshot={health.snapshot}
              showAll={tab === 'overview' ? () => setTab('recovery') : undefined}
            />
          )}
        </>
      )}
      {tab === 'overview' && (
        <>
          <div className="detail-grid">
            <div>
              {health.snapshot?.status !== 'paused' && <PausePhaseBadge job={detail.job} />}
              <p>
                {t('jobs.desiredLabel')}{' '}
                <strong>{displayName(t, 'console', detail.job.desired_state).toLowerCase()}</strong>
              </p>
              {detail.job.pause_phase && (
                <>
                  <p>
                    {t('jobs.pauseArtifactLabel')}{' '}
                    <strong>{detail.job.pause_artifact_id ?? t('jobs.noneValue')}</strong>
                  </p>
                  <p>
                    {t('jobs.pausedAtLabel')} <strong>{formatTime(detail.job.paused_at_ms)}</strong>
                    {detail.job.paused_by ? ` · ${t('jobs.pausedByLabel')} ${detail.job.paused_by}` : ''}
                  </p>
                </>
              )}
              <p>
                {t('jobs.placementLabel')}{' '}
                <strong>{detail.job.node_ids.join(', ') || t('jobs.automaticPlacement')}</strong>
              </p>
              {detail.job.checkpoint_id && (
                <p>
                  {t('health.pointer')} <strong>{detail.job.checkpoint_id}</strong>
                </p>
              )}
              {detail.job.last_error && <div className="error-row">{detail.job.last_error}</div>}
            </div>
            <div className="metric-list">
              {Object.entries(detail.metrics ?? {}).length ? (
                Object.entries(detail.metrics ?? {}).map(([key, value]) => (
                  <div className="metric" key={key}>
                    <span>{displayName(t, 'metric', key)}</span>
                    <strong>
                      {typeof value === 'number'
                        ? value.toLocaleString(intlLocale(currentLocale()))
                        : String(value)}
                    </strong>
                  </div>
                ))
              ) : (
                <p className="empty">{t('jobs.noMeasuredMetrics')}</p>
              )}
            </div>
          </div>
          {detail.active_upgrade && (
            <ActiveUpgradeCard
              job={detail.job}
              upgrade={detail.active_upgrade}
              canMutate={canMutate}
              busy={busy}
              onAction={onAction}
              onDone={onRefresh}
            />
          )}
          <h4>{t('jobs.nodeCompatibility')}</h4>
          {detail.nodes.length ? (
            detail.nodes.map((node) => (
              <div className="version" key={node.id}>
                <span>
                  <strong>{node.id}</strong> <StateBadge state={node.state} />
                </span>
                <small>{node.capabilities.join(' · ')}</small>
              </div>
            ))
          ) : (
            <p className="empty">{t('jobs.noAssignedNodes')}</p>
          )}
        </>
      )}
      {tab === 'plan' && <pre className="schema job-plan">{pretty(detail.plan)}</pre>}
      {tab === 'tasks' && (
        <div className="table">
          {detail.tasks.length ? (
            detail.tasks.map((task, index) => (
              <div className="row" key={task.id || task.task_id || index}>
                <div>
                  <strong>{task.task_id || `task-${index}`}</strong>
                  <small>
                    {t('jobs.taskPlacement', {
                      node: task.node_id ?? t('jobs.unassignedValue'),
                    })}
                  </small>
                </div>
                {pausing ? (
                  <span className="state paused">{t('jobs.taskNotObservedDuringPause')}</span>
                ) : health.isConfirmed(task) ? (
                  <span className="state running">{t('console.ready')}</span>
                ) : health.snapshot ? (
                  <span className="state">{t('health.taskPending')}</span>
                ) : task.state === 'running' ? (
                  <span className="state">
                    {t('health.legacyTask')} ·{' '}
                    <span>{displayName(t, 'console', task.state).toLowerCase()}</span>
                  </span>
                ) : (
                  <span className={`state ${task.state ?? 'queued'}`}>
                    {task.state ?? 'queued'}
                    {task.observed === false && ` · ${t('jobs.taskNotObserved')}`}
                  </span>
                )}
                <small>
                  {t('jobs.taskGeneration', { generation: String(task.generation ?? detail.job.generation) })}
                </small>
              </div>
            ))
          ) : (
            <p className="empty">{t('jobs.noTasks')}</p>
          )}
        </div>
      )}
      {tab === 'recovery' && (
        <>
          <div className="actions recovery-actions">
            <button disabled={!canMutate || busy} onClick={() => runArtifact('checkpoint')}>
              {t('jobs.createCheckpoint')}
            </button>
            <button disabled={!canMutate || busy} onClick={() => runArtifact('savepoint')}>
              {t('jobs.createSavepoint')}
            </button>
          </div>
          {checkpoints.length ? (
            checkpoints.map((checkpoint) => (
              <div className="version" key={checkpoint.checkpoint_id}>
                <span>
                  <strong>{checkpoint.checkpoint_id}</strong> ·{' '}
                  {checkpoint.kind === 'checkpoint' || checkpoint.kind === 'savepoint'
                    ? t(`jobs.${checkpoint.kind}`)
                    : checkpoint.kind}{' '}
                  · v{checkpoint.job_version}
                  <small>{formatTime(checkpoint.updated_at_ms)}</small>
                </span>
                <div className="actions">
                  <span className={`state ${checkpoint.status}`}>
                    {checkpoint.status === 'pending' ||
                    checkpoint.status === 'completed' ||
                    checkpoint.status === 'failed'
                      ? t(`console.${checkpoint.status}`)
                      : checkpoint.status}
                  </span>
                  {checkpoint.kind === 'savepoint' && checkpoint.status === 'completed' && (
                    <button
                      disabled={!canMutate || busy || stopNeedsConfirmation(detail.job)}
                      onClick={() => onUpgrade(checkpoint)}
                    >
                      {t('jobs.upgradeFromSavepoint')}
                    </button>
                  )}
                </div>
              </div>
            ))
          ) : (
            <p className="empty">
              {t(health.snapshot?.latest_checkpoint ? 'health.detailBehind' : 'jobs.noCheckpoints')}
            </p>
          )}
        </>
      )}
      {tab === 'versions' && (
        <JobVersions
          jobId={detail.job.job_id}
          currentVersion={detail.job.version}
          stopPending={stopNeedsConfirmation(detail.job)}
          canMutate={canMutate}
          busy={busy}
          onError={onError}
          onRefresh={onRefresh}
          onAction={onAction}
          onViewPlan={onViewPlan}
        />
      )}
    </section>
  )
}

function JobVersions({
  jobId,
  currentVersion,
  stopPending,
  canMutate,
  busy,
  onError,
  onRefresh,
  onAction,
  onViewPlan,
}: {
  jobId: string
  currentVersion: number
  stopPending: boolean
  canMutate: boolean
  busy: boolean
  onError: (message: string) => void
  onRefresh: () => void
  onAction: (label: string, fn: () => Promise<unknown>) => Promise<void>
  onViewPlan: (version: JobVersion) => void
}) {
  const t = useT()
  const versionsQuery = useJobVersions(jobId)
  const rollback = useRollbackJobUpgrade(jobId)
  const versions = versionsQuery.data ?? []
  useEffect(() => {
    if (versionsQuery.isError) onError(errorMessage(versionsQuery.error))
  }, [versionsQuery.isError, versionsQuery.error, onError])
  return (
    <div>
      {stopPending && <p className="warning">{t('jobs.restoreBlockedByStop')}</p>}
      {versionsQuery.isPending || versionsQuery.isPlaceholderData ? (
        <SkeletonRows />
      ) : versionsQuery.isError ? (
        <Blank icon="offline" text={t('shell.unavailable')} />
      ) : versions.length ? (
        versions.map((version) => (
          <div className="version" key={version.version}>
            <span>
              <strong>v{version.version}</strong> · {formatTime(version.created_at_ms)}
              <small>
                {version.version === currentVersion ? t('jobs.versionCurrent') : t('jobs.versionAvailable')}
              </small>
            </span>
            <div className="actions">
              <button onClick={() => onViewPlan(version)}>{t('jobs.viewPlan')}</button>
              {version.version < currentVersion && (
                <button
                  disabled={!canMutate || busy || stopPending}
                  onClick={() =>
                    void onAction(t('jobs.restoring'), async () => {
                      await rollback.mutateAsync(`restore-v${version.version}`)
                      onRefresh()
                    })
                  }
                >
                  {t('jobs.restore')}
                </button>
              )}
            </div>
          </div>
        ))
      ) : (
        <p className="empty">{t('jobs.noVersions')}</p>
      )}
    </div>
  )
}

function PlanModal({ title, content, onClose }: { title: string; content: string; onClose: () => void }) {
  const t = useT()
  useEffect(() => {
    const onKey = (event: KeyboardEvent) => {
      if (event.key === 'Escape') onClose()
    }
    window.addEventListener('keydown', onKey)
    return () => window.removeEventListener('keydown', onKey)
  }, [onClose])
  return (
    <div className="modal-overlay" role="presentation" onClick={onClose}>
      <div
        className="modal"
        role="dialog"
        aria-modal="true"
        aria-label={title}
        onClick={(event) => event.stopPropagation()}
      >
        <div className="panel-title">
          <h3>{title}</h3>
          <button onClick={onClose}>{t('jobs.close')}</button>
        </div>
        <pre className="schema job-plan">{content}</pre>
      </div>
    </div>
  )
}
