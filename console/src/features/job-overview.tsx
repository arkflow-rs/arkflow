import {
  type Job,
  type JobOverview,
  type JobStopNodeGroup,
  type JobTask,
  type JobTimelineEvent,
  errorMessage,
  formatTime,
} from '../api'
import { dictionaries, type TKey, useT } from '../i18n'
import { useJobOverview } from '../queries'
import { Glyph } from './console-icons'
import { displayName, SkeletonRows, TimeStamp } from './shared'
import './job-overview.css'

// Translate Hub verdicts; never infer job health from operation success,
// throughput, the desired state, or a task sighting alone.
const states = {
  accepted: ['health.accepted', 'pending'],
  starting: ['console.starting', 'pending'],
  recovering: ['health.recovering', 'pending'],
  running: ['health.ready', 'ready'],
  stale: ['health.stale', 'warning'],
  degraded: ['console.degraded', 'danger'],
  failed: ['console.failed', 'danger'],
  stopping: ['console.stopping', 'pending'],
  stopped: ['console.stopped', 'neutral'],
  pausing: ['health.pausing', 'pending'],
  paused: ['console.paused', 'neutral'],
  unknown: ['console.unknown', 'neutral'],
} as const satisfies Record<string, readonly [TKey, string]>

const count = (value: number) => Number.isSafeInteger(value) && value >= 0
const time = (value: number) => count(value) && value > 0 && Number.isFinite(new Date(value).getTime())

function validStopGroup(group: JobStopNodeGroup) {
  return (
    group &&
    count(group.total) &&
    Array.isArray(group.node_ids) &&
    group.node_ids.length <= 16 &&
    group.node_ids.length <= group.total &&
    group.node_ids.every((id) => typeof id === 'string')
  )
}

function validEvidence(data: JobOverview) {
  return (
    time(data.as_of_ms) &&
    count(data.expected_tasks) &&
    count(data.observed_tasks) &&
    typeof data.status === 'string' &&
    typeof data.reason === 'string' &&
    (data.stop_confirmation === undefined ||
      (data.stop_confirmation &&
        validStopGroup(data.stop_confirmation.confirmed) &&
        validStopGroup(data.stop_confirmation.awaiting_ack) &&
        validStopGroup(data.stop_confirmation.awaiting_node))) &&
    Array.isArray(data.pending_tasks) &&
    data.pending_tasks.every(
      (task) =>
        typeof task?.task_id === 'string' && (task.node_id === null || typeof task.node_id === 'string'),
    ) &&
    Array.isArray(data.confirmed_tasks) &&
    data.confirmed_tasks.every(
      (task) => typeof task?.task_id === 'string' && typeof task.node_id === 'string',
    ) &&
    data.confirmed_tasks.length === data.observed_tasks &&
    data.observed_tasks + data.pending_tasks.length === data.expected_tasks &&
    new Set([...data.confirmed_tasks, ...data.pending_tasks].map((task) => task.task_id)).size ===
      data.expected_tasks &&
    (data.status !== 'running' ||
      (data.expected_tasks > 0 &&
        data.observed_tasks === data.expected_tasks &&
        !data.pending_tasks.length &&
        (data.reason === 'tasks_confirmed' || data.reason === 'recovery_confirmed')))
  )
}

export function useJobHealth(job: Job, detailFailed: boolean) {
  const t = useT()
  const query = useJobOverview(job)
  const data = query.data
  const mismatch =
    data &&
    (data.job_id !== job.job_id ||
      data.version !== job.version ||
      data.generation !== job.generation ||
      data.desired_state !== job.desired_state)
  let notice = ''
  if (query.isError) notice = errorMessage(query.error)
  else if (query.isPaused || detailFailed) notice = t('health.pausedRefresh')
  else if (data === null) notice = t('health.unsupported')
  else if (mismatch) notice = t('health.mismatch')
  else if (data && !validEvidence(data)) notice = t('health.invalid')
  else if (data && query.isStale && !query.isFetching) notice = t('health.pausedRefresh')

  const snapshot = notice || !data ? undefined : data
  // SSE and mutations invalidate the shared detail prefix. Keep the previous
  // evidence visible during refresh, but withdraw positive badges immediately.
  const checking = Boolean(snapshot && query.isStale)
  const confirmed = new Map(snapshot?.confirmed_tasks.map((task) => [task.task_id, task.node_id]))
  return {
    snapshot,
    notice,
    refreshing: query.isFetching,
    checking,
    isConfirmed: (task: JobTask) =>
      snapshot &&
      !checking &&
      task.job_id === snapshot.job_id &&
      task.job_version === snapshot.version &&
      task.generation === snapshot.generation &&
      typeof task.node_id === 'string' &&
      confirmed.get(task.task_id) === task.node_id,
  }
}

type Health = ReturnType<typeof useJobHealth>

function RecoveryPoint({ point }: { point: JobOverview['latest_checkpoint'] }) {
  const t = useT()
  if (point === null) return <span>{t('health.noCheckpoint')}</span>
  if (
    !point ||
    typeof point.checkpoint_id !== 'string' ||
    !time(point.completed_at_ms) ||
    (point.kind !== 'checkpoint' && point.kind !== 'savepoint')
  )
    return <span>{t('shell.unavailable')}</span>
  return (
    <>
      <strong>{point.checkpoint_id}</strong>
      <small>
        {t(point.kind === 'savepoint' ? 'jobs.savepoint' : 'jobs.checkpoint')} ·{' '}
        {formatTime(point.completed_at_ms)}
      </small>
    </>
  )
}

function PendingTasks({ tasks }: { tasks: JobOverview['pending_tasks'] }) {
  const t = useT()
  const row = ({ task_id, node_id }: JobOverview['pending_tasks'][number]) => (
    <span className="health-task" key={task_id}>
      <strong>{task_id}</strong> · {node_id ?? t('jobs.unassignedValue')}
    </span>
  )
  return (
    <>
      {tasks.slice(0, 3).map(row)}
      {tasks.length > 3 && (
        <details>
          <summary>{t('health.allTasks', { count: tasks.length - 3 })}</summary>
          {tasks.slice(3).map(row)}
        </details>
      )}
    </>
  )
}

function StopGroup({ label, group }: { label: string; group: JobStopNodeGroup }) {
  const t = useT()
  const hidden = group.total - group.node_ids.length
  return (
    <div>
      <dt>{label}</dt>
      <dd>
        {group.total === 0 ? (
          '—'
        ) : (
          <>
            <strong>{group.total}</strong>
            {group.node_ids.map((node) => (
              <span key={node} className="health-stop-node">
                {node}
              </span>
            ))}
            {hidden > 0 && <small>{t('health.stop.moreNodes', { count: hidden })}</small>}
          </>
        )}
      </dd>
    </div>
  )
}

export function JobHealth({ health, onRefresh }: { health: Health; onRefresh: () => void }) {
  const t = useT()
  const { snapshot, notice, refreshing, checking } = health
  if (!snapshot && !notice) return <SkeletonRows rows={2} />
  const state =
    snapshot && !checking && Object.hasOwn(states, snapshot.status)
      ? (snapshot.status as keyof typeof states)
      : 'unknown'
  const stop = checking ? undefined : snapshot?.stop_confirmation
  const [label, tone] = states[state]
  const reasonKey = `health.reason.${snapshot?.reason}` as TKey
  const reason =
    snapshot && Object.hasOwn(states, snapshot.status) && Object.hasOwn(dictionaries.en, reasonKey)
      ? t(reasonKey)
      : t('health.unrecognized')
  return (
    <section className="job-health" aria-label={t('health.title')}>
      <div className="health-heading">
        <div role="status">
          <span className={`health-verdict ${tone}`}>{checking ? t('header.refreshing') : t(label)}</span>
          <span className="health-reason">{notice || (checking ? t('health.previous') : reason)}</span>
        </div>
        <div>
          {snapshot && (
            <small>
              {t('health.asOf')} <TimeStamp value={snapshot.as_of_ms} />
            </small>
          )}
          <button
            type="button"
            aria-label={t('health.refresh')}
            title={t('health.refresh')}
            disabled={refreshing}
            onClick={onRefresh}
          >
            <Glyph name="refresh" size={15} />
            {!snapshot && t('health.refresh')}
          </button>
        </div>
      </div>
      {stop ? (
        <dl className="health-evidence health-stop-evidence" aria-label={t('health.stop.title')}>
          <StopGroup label={t('health.stop.confirmed')} group={stop.confirmed} />
          <StopGroup label={t('health.stop.awaitingAck')} group={stop.awaiting_ack} />
          <StopGroup label={t('health.stop.awaitingNode')} group={stop.awaiting_node} />
        </dl>
      ) : (
        snapshot && (
          <dl className="health-evidence">
            <div>
              <dt>{t('health.coverage')}</dt>
              <dd>
                {snapshot.expected_tasks > 0 ? (
                  <>
                    <strong>
                      {snapshot.observed_tasks} / {snapshot.expected_tasks}
                    </strong>
                    <progress
                      aria-label={t('health.coverage')}
                      max={snapshot.expected_tasks}
                      value={snapshot.observed_tasks}
                    />
                  </>
                ) : (
                  t('health.noAssignments')
                )}
              </dd>
            </div>
            <div>
              <dt>{t('health.unconfirmed')}</dt>
              <dd>
                {snapshot.pending_tasks.length ? (
                  <PendingTasks tasks={snapshot.pending_tasks} />
                ) : snapshot.expected_tasks > 0 ? (
                  t('health.noPending')
                ) : (
                  '—'
                )}
              </dd>
            </div>
            <div>
              <dt>{t('health.latest')}</dt>
              <dd>
                <RecoveryPoint point={snapshot.latest_checkpoint} />
              </dd>
            </div>
          </dl>
        )
      )}
    </section>
  )
}

function validEvent(item: JobTimelineEvent) {
  return (
    typeof item?.id === 'string' &&
    time(item.at_ms) &&
    (item.generation === null || count(item.generation)) &&
    typeof item.kind === 'string' &&
    typeof item.state === 'string' &&
    (item.node_id === null || typeof item.node_id === 'string') &&
    (item.checkpoint_id === null || typeof item.checkpoint_id === 'string')
  )
}

export function RecoveryTimeline({ snapshot, showAll }: { snapshot: JobOverview; showAll?: () => void }) {
  const t = useT()
  const { timeline, timeline_truncated, generation } = snapshot
  const available =
    Array.isArray(timeline) &&
    timeline.length <= 40 &&
    timeline.every(validEvent) &&
    typeof timeline_truncated === 'boolean'
  const events = available ? timeline.slice(0, showAll ? 3 : undefined) : []
  return (
    <section className="job-history" aria-label={t('health.history')}>
      <div>
        <h4>
          <Glyph name="history" size={16} />
          {t('health.history')}
        </h4>
        {showAll && available && events.length < timeline.length && (
          <button className="link-button" onClick={showAll}>
            {t('health.allEvents', { count: timeline.length })}
            <Glyph name="arrow" size={14} />
          </button>
        )}
      </div>
      {events.length ? (
        <ol>
          {events.map((event) => {
            const restoring =
              event.checkpoint_id && (event.kind === 'job_start' || event.kind === 'job_restart')
            const eventKey = restoring ? 'health.event.restore' : (`health.event.${event.kind}` as TKey)
            return (
              <li key={event.id}>
                <time className="history-time" dateTime={new Date(event.at_ms).toISOString()}>
                  {formatTime(event.at_ms)}
                </time>
                <div>
                  <strong>{Object.hasOwn(dictionaries.en, eventKey) ? t(eventKey) : event.kind}</strong>
                  <span className={`history-generation${event.generation === generation ? ' current' : ''}`}>
                    {event.generation === null
                      ? t('health.unknownGeneration')
                      : t('jobs.taskGeneration', { generation: event.generation })}
                  </span>
                </div>
                <div className="history-meta">
                  {event.node_id && (
                    <span>
                      <Glyph name="node" size={14} />
                      {event.node_id}
                    </span>
                  )}
                  {showAll && event.node_id && <code>{event.id}</code>}
                  {event.checkpoint_id && <span>{event.checkpoint_id}</span>}
                  {!showAll && <small>{event.id}</small>}
                </div>
                <span
                  className={`state${['failed', 'node_unavailable', 'timed_out'].includes(event.state) ? ' failed' : ''}`}
                >
                  {displayName(t, 'console', event.state)}
                </span>
              </li>
            )
          })}
        </ol>
      ) : (
        <p>{t(available ? 'health.noHistory' : 'health.missingHistory')}</p>
      )}
      {available && events.length > 0 && (
        <p>{t(timeline_truncated ? 'health.truncated' : 'health.retained')}</p>
      )}
    </section>
  )
}
