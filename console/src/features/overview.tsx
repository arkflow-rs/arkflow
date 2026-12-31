import * as AlertDialog from '@radix-ui/react-alert-dialog'
import { useState, type ReactNode } from 'react'
import { Link, useSearchParams } from 'react-router'
import { useQueryClient } from '@tanstack/react-query'
import { toast } from 'sonner'
import { api } from '../api'
import type { ControlNode, Page, StreamMetrics, StreamStatus } from '../api'
import { hubModeFor } from '../permissions'
import { useT } from '../i18n'
import {
  useEvents,
  useMetrics,
  useMutationFailure,
  useNodes,
  useOperations,
  useStreams,
  useSystem,
} from '../queries'
import { useConfirm } from './confirm'
import {
  Blank,
  EventRow,
  SkeletonRows,
  active,
  number,
  displayName,
  StateBadge,
  TimeStamp,
  Pagination,
} from './shared'
import { Glyph, type GlyphName } from './console-icons'

export function Overview({
  onError,
  canManageNodes = true,
}: {
  onError?: (message: string) => void
  canManageNodes?: boolean
}) {
  const t = useT()
  const nodeActionTitle = canManageNodes ? undefined : t('perm.requires', { action: 'manage_nodes' })
  const queryClient = useQueryClient()
  const reportMutationFailure = useMutationFailure()
  const confirm = useConfirm()
  const [searchParams] = useSearchParams()
  const nodeId = searchParams.get('node_id') ?? undefined
  const systemQuery = useSystem()
  const nodesQuery = useNodes()
  const streamsQuery = useStreams(nodeId)
  const operationsQuery = useOperations({ node_id: nodeId })
  const eventsQuery = useEvents({ node_id: nodeId })
  const hubMode = hubModeFor(systemQuery.data)
  const metricsQuery = useMetrics(nodeId, hubMode === true)
  const system = systemQuery.data ?? null
  const nodes = nodesQuery.data?.items ?? []
  const streams = streamsQuery.data?.items ?? []
  const operations = operationsQuery.data?.items ?? []
  const events = eventsQuery.data?.items ?? []
  // Only the Hub negotiates JSON on /metrics. Standalone exposes the same
  // per-stream counters in the already-loaded, paginated stream snapshot.
  const metricsSource = hubMode === undefined ? systemQuery : hubMode ? metricsQuery : streamsQuery
  const metrics = hubMode === false ? localCounters(streamsQuery.data) : (metricsQuery.data?.aggregate ?? {})
  const setMaintenance = async (node: ControlNode, action: 'drain' | 'maintain' | 'resume') => {
    const confirmKey =
      action === 'drain'
        ? 'overview.confirmDrain'
        : action === 'maintain'
          ? 'overview.confirmMaintain'
          : 'overview.confirmResume'
    if (
      !(await confirm({
        title: t(confirmKey, { id: node.id }),
        confirmLabel: t('common.confirm'),
      }))
    )
      return
    const call =
      action === 'drain' ? api.drainNode : action === 'maintain' ? api.maintainNode : api.resumeNode
    call(node.id)
      .then(() => {
        void queryClient.invalidateQueries({ queryKey: ['live', 'nodes'] })
        toast.success(t('toast.accepted'))
      })
      .catch((cause) => reportMutationFailure(onError, cause))
  }
  const [editingLabels, setEditingLabels] = useState<ControlNode | null>(null)
  const scoped = nodeId ? nodes.filter((n) => n.id === nodeId) : nodes
  const running = streams.filter((s) => s.state === 'running').length
  const failed = streams.filter((s) => s.state === 'failed').length
  const online = scoped.filter(connected).length
  const attention = scoped.filter(needsAttention).length
  const streamPending = streamsQuery.isPending || streamsQuery.isPlaceholderData
  const nodesPending = nodesQuery.isPending
  const activeFleet = !nodeId ? system?.active_operations : undefined
  const activeOperations =
    activeFleet ?? (operationsQuery.data ? operations.filter((o) => active(o.state)).length : undefined)
  const streamsUrl = (state?: string) => {
    const params = new URLSearchParams()
    if (nodeId) params.set('node_id', nodeId)
    if (state) params.set('stream_state', state)
    return '/runtime' + (params.size ? '?' + params.toString() : '')
  }
  const metricEntries = Object.entries(metrics).sort(
    ([a], [b]) => (priority.get(a) ?? 99) - (priority.get(b) ?? 99),
  )
  const renderMetric = ([key, value]: [string, number]) => (
    <div className="metric" key={key}>
      <span title={key}>{displayName(t, 'metric', key)}</span>
      <strong>{number(value)}</strong>
    </div>
  )
  return (
    <>
      <section className="health-summary panel" aria-label={t('nav.overview')}>
        <HealthStat
          icon="plane"
          label={t('overview.cardControlPlane')}
          pending={systemQuery.isPending}
          value={
            system?.state && (
              <span className={`service-state ${system.state}`}>
                {displayName(t, 'console', system.state)}
              </span>
            )
          }
          hint={
            system?.ha?.enabled ? (
              <span
                title={t('overview.haHint', { transitions: system.ha.transitions, version: system.version })}
              >
                {t('overview.haRole', {
                  role: displayName(t, 'console', system.ha.role),
                  epoch: system.ha.epoch,
                })}
              </span>
            ) : (
              system?.version
            )
          }
        />
        <HealthStat
          icon="node"
          label={t('overview.cardNodesOnline')}
          pending={nodesPending}
          value={
            nodesQuery.data && (
              <>
                {online}
                <small> / {scoped.length}</small>
              </>
            )
          }
          hint={
            scoped.length === 0 ? (
              t('overview.notReporting')
            ) : attention ? (
              <span className="stat-warn">{t('overview.nodesNeedAttention', { count: attention })}</span>
            ) : (
              t('overview.noIssues')
            )
          }
        />
        <HealthStat
          icon="runtime"
          label={t('overview.cardStreamsRunning')}
          pending={streamPending}
          value={
            streamsQuery.data && (
              <>
                {running}
                <small> / {streams.length}</small>
              </>
            )
          }
          hint={
            !streams.length ? (
              t('overview.noStreams')
            ) : failed ? (
              <Link className="stat-danger" to={streamsUrl('failed')}>
                {t('overview.failureCount', { count: failed })} <Glyph name="arrow" size={13} />
              </Link>
            ) : (
              t('overview.noFailures')
            )
          }
        />
        <HealthStat
          icon="clock"
          label={t('overview.cardActiveOperations')}
          pending={
            activeFleet === undefined && (operationsQuery.isPending || operationsQuery.isPlaceholderData)
          }
          value={activeOperations}
          hint={
            activeFleet === undefined && (operationsQuery.data?.total ?? 0) > operations.length
              ? t('overview.recentOps')
              : t('overview.queuedAndRunning')
          }
        />
      </section>
      <div className="overview-grid">
        <FleetPanel
          key={nodeId}
          nodes={scoped}
          pending={nodesPending}
          missing={!nodesQuery.data}
          canManageNodes={canManageNodes}
          nodeActionTitle={nodeActionTitle}
          edit={setEditingLabels}
          maintenance={setMaintenance}
        />
        <section className="panel overview-panel distribution">
          <div className="panel-title">
            <h3>{t('overview.distribution')}</h3>
            <Link className="more-link" to={streamsUrl()}>
              {t('overview.seeStreams')}
              <Glyph name="arrow" size={14} />
            </Link>
          </div>
          {streamPending ? (
            <SkeletonRows rows={4} />
          ) : !streamsQuery.data || !streams.length ? (
            <Blank
              icon="runtime"
              text={!streamsQuery.data ? t('shell.unavailable') : t('overview.noStreams')}
            />
          ) : (
            <StreamRing streams={streams} url={streamsUrl} />
          )}
        </section>
        <section className="panel overview-panel recent">
          <div className="panel-title">
            <h3>{t('overview.recentActivity')}</h3>
            <Link
              className="more-link"
              to={nodeId ? '/events?node_id=' + encodeURIComponent(nodeId) : '/events'}
            >
              {t('overview.seeEvents')}
              <Glyph name="arrow" size={14} />
            </Link>
          </div>
          {eventsQuery.isPending || eventsQuery.isPlaceholderData ? (
            <SkeletonRows rows={3} />
          ) : events.length ? (
            events
              .slice(0, 5)
              .map((event, index) => <EventRow key={`${event.occurred_at_ms}-${index}`} event={event} />)
          ) : (
            <Blank
              icon="events"
              text={!eventsQuery.data ? t('shell.unavailable') : t('overview.noRecentEvents')}
            />
          )}
        </section>
        <section className="panel overview-panel counter-summary">
          <div className="panel-title">
            <h3>{t('overview.aggregateMetrics')}</h3>
            <span>{t('overview.reported')}</span>
          </div>
          {metricsSource.isPending || metricsSource.isPlaceholderData ? (
            <SkeletonRows rows={3} />
          ) : metricEntries.length ? (
            <>
              {metricEntries.slice(0, 4).map(renderMetric)}
              {metricEntries.length > 4 && (
                <details>
                  <summary>{t('overview.allMetrics', { count: metricEntries.length - 4 })}</summary>
                  {metricEntries.slice(4).map(renderMetric)}
                </details>
              )}
            </>
          ) : (
            <Blank
              icon="metrics"
              text={
                metricsSource.isError && !metricsSource.data
                  ? t('shell.unavailable')
                  : t('overview.noMetrics')
              }
            />
          )}
        </section>
      </div>
      {editingLabels && (
        <LabelsEditor
          node={editingLabels}
          onClose={() => setEditingLabels(null)}
          onSaved={() => {
            setEditingLabels(null)
            void queryClient.invalidateQueries({ queryKey: ['live', 'nodes'] })
            toast.success(t('toast.accepted'))
          }}
          onError={(message) => onError?.(message)}
        />
      )}
    </>
  )
}

// Only these StreamMetrics fields are additive. An omitted measurement, or
// a partial listing, must not be rendered as a reported zero/partial total.
const counterKeys = [
  'input_messages',
  'output_messages',
  'processing_errors',
  'restarts',
  'input_batches',
  'output_batches',
  'input_errors',
  'input_reconnects',
  'output_errors',
] as const satisfies readonly (keyof StreamMetrics)[]

function localCounters(page?: Page<StreamStatus>): Record<string, number> {
  if (!page?.items.length || page.items.length !== page.total) return {}
  const totals: Record<string, number> = {}
  for (const key of counterKeys) {
    if (page.items.every((stream) => Number.isFinite(stream.metrics?.[key]))) {
      totals[key] = page.items.reduce((sum, stream) => sum + stream.metrics[key], 0)
    }
  }
  return totals
}

const priority = new Map(
  ['input_messages', 'output_messages', 'processing_errors', 'restarts'].map((k, i) => [k, i]),
)
const connected = (node: ControlNode) => ['online', 'running'].includes(node.state)
const needsAttention = (node: ControlNode) => !connected(node) || node.streams_failed > 0

function HealthStat({
  icon,
  label,
  pending,
  value,
  hint,
}: {
  icon: GlyphName
  label: string
  pending: boolean
  value: ReactNode
  hint: ReactNode
}) {
  const t = useT()
  return (
    <div className="health-stat" aria-busy={pending}>
      <span>
        <Glyph name={icon} size={16} />
        {label}
      </span>
      {pending ? (
        <div className="skeleton stat-loading" />
      ) : (
        <>
          <strong>{value ?? '—'}</strong>
          <div className="stat-caption">{value == null ? t('shell.unavailable') : hint}</div>
        </>
      )}
    </div>
  )
}

function FleetPanel({
  nodes,
  pending,
  missing,
  canManageNodes,
  nodeActionTitle,
  edit,
  maintenance,
}: {
  nodes: ControlNode[]
  pending: boolean
  missing: boolean
  canManageNodes: boolean
  nodeActionTitle?: string
  edit: (node: ControlNode) => void
  maintenance: (node: ControlNode, action: 'drain' | 'maintain' | 'resume') => Promise<void>
}) {
  const t = useT()
  const [issues, setIssues] = useState(false)
  const [page, setPage] = useState(1)
  const attention = nodes.filter(needsAttention)
  const sorted = issues ? attention : [...attention, ...nodes.filter((n) => !needsAttention(n))]
  const pageSize = 6
  const pages = Math.max(1, Math.ceil(sorted.length / pageSize))
  const displayPage = Math.min(page, pages)
  // Remember the fallback page so a later fleet refresh cannot jump the operator back.
  if (page !== displayPage) setPage(displayPage)
  const visible = sorted.slice((displayPage - 1) * pageSize, displayPage * pageSize)
  return (
    <section className="panel overview-panel fleet">
      <div className="panel-title">
        <h3>{t('overview.fleetHealth')}</h3>
        {nodes.length > 0 && (
          <div className="segmented">
            {([false, true] as const).map((only) => (
              <button
                type="button"
                key={String(only)}
                aria-pressed={issues === only}
                onClick={() => {
                  setIssues(only)
                  setPage(1)
                }}
              >
                {t(only ? 'overview.filterIssues' : 'overview.allNodes')}{' '}
                <b>{only ? attention.length : nodes.length}</b>
              </button>
            ))}
          </div>
        )}
      </div>
      {pending ? (
        <SkeletonRows rows={4} />
      ) : !nodes.length ? (
        <Blank
          icon="node"
          text={missing ? t('shell.unavailable') : t('overview.noNodes')}
          hint={!missing ? t('overview.fleetEmpty') : undefined}
        />
      ) : !visible.length ? (
        <Blank icon="check" text={t('overview.noNodeIssues')} />
      ) : (
        <>
          <div className="fleet-head fleet-columns" aria-hidden="true">
            <span>{t('runtime.node')}</span>
            <span>{t('runtime.status')}</span>
            <span>{t('overview.nodeStreams')}</span>
            <span>{t('overview.lastReport')}</span>
          </div>
          {visible.map((node) => {
            const maintained = node.maintenance_state && node.maintenance_state !== 'active'
            const total = node.streams_total
            return (
              <details key={node.id} className="node-record">
                <summary className="fleet-columns" title={t('overview.nodeInfo', { id: node.id })}>
                  <strong className="node-name">{node.id}</strong>
                  <span className="node-state">
                    <StateBadge state={node.state} />
                    {maintained && node.maintenance_state && <StateBadge state={node.maintenance_state} />}
                  </span>
                  <span
                    className="workload"
                    title={t('overview.failureCount', { count: node.streams_failed })}
                  >
                    <span className="capacity" aria-hidden="true">
                      {total > 0 && (
                        <>
                          <i style={{ width: (node.streams_running / total) * 100 + '%' }} />
                          <i
                            className="failed"
                            style={{ width: (node.streams_failed / total) * 100 + '%' }}
                          />
                        </>
                      )}
                    </span>
                    <span>
                      {node.streams_running}
                      <small> / {total}</small>
                    </span>
                    {node.streams_failed > 0 && (
                      <span className="failed-text">
                        {t('overview.failureCount', { count: node.streams_failed })}
                      </span>
                    )}
                  </span>
                  <TimeStamp value={node.last_seen_at_ms} />
                  <Glyph name="chevron" size={15} />
                </summary>
                <div className="node-info">
                  <div>
                    {t('overview.version')}: {node.version} · {t('overview.protocol')}:{' '}
                    {node.protocol_version ?? t('common.unknown')} · {t('overview.capabilities')}:{' '}
                    {(node.capabilities ?? []).join(' · ') || t('overview.noCapabilities')}
                  </div>
                  {Object.keys(node.labels ?? {}).length > 0 && (
                    <div className="labels">
                      {Object.entries(node.labels ?? {}).map(([k, v]) => (
                        <span key={k} className="label-chip">
                          {k}={v}
                        </span>
                      ))}
                    </div>
                  )}
                  <div className="actions">
                    <Link className="more-link" to={'/runtime?node_id=' + encodeURIComponent(node.id)}>
                      {t('overview.inspect')}
                      <Glyph name="arrow" size={14} />
                    </Link>
                    <button disabled={!canManageNodes} title={nodeActionTitle} onClick={() => edit(node)}>
                      {t('overview.labels')}
                    </button>
                    {(maintained ? (['resume'] as const) : (['drain', 'maintain'] as const)).map((action) => (
                      <button
                        key={action}
                        disabled={!canManageNodes}
                        title={nodeActionTitle}
                        onClick={() => void maintenance(node, action)}
                      >
                        {t(`overview.${action}`)}
                      </button>
                    ))}
                  </div>
                </div>
              </details>
            )
          })}
          <Pagination page={displayPage} pages={pages} onChange={setPage} />
        </>
      )}
    </section>
  )
}

function StreamRing({ streams, url }: { streams: StreamStatus[]; url: (state: string) => string }) {
  const t = useT()
  const counts = new Map<string, number>()
  for (const stream of streams) counts.set(stream.state, (counts.get(stream.state) ?? 0) + 1)
  const order = ['running', 'starting', 'restarting', 'created', 'stopping', 'stopped', 'failed']
  const slices = []
  let start = 0
  for (const [state, count] of Array.from(counts).sort(([a], [b]) => order.indexOf(a) - order.indexOf(b))) {
    const size = (100 * count) / streams.length
    const gap = counts.size === 1 ? 0 : Math.min(0.8, size / 4)
    slices.push({ state, count, start, size, gap })
    start += size
  }
  return (
    <div className="stream-breakdown">
      <div className="state-ring">
        <svg viewBox="0 0 124 124" aria-hidden="true">
          {slices.map((s) => (
            <circle
              key={s.state}
              className={`segment ${s.state}`}
              cx="62"
              cy="62"
              r="54"
              pathLength="100"
              fill="none"
              strokeWidth="13"
              stroke="currentColor"
              strokeDasharray={`${s.size - s.gap} ${100 - s.size + s.gap}`}
              strokeDashoffset={-s.start}
              transform="rotate(-90 62 62)"
            />
          ))}
        </svg>
        <div>
          <strong>{number(streams.length)}</strong>
          <small>{t('overview.streamCount')}</small>
        </div>
      </div>
      <div className="stream-legend">
        {slices.map(({ state, count }) => (
          <Link key={state} to={url(state)}>
            <i className={`segment ${state}`} />
            {displayName(t, 'console', state)}
            <strong>{number(count)}</strong>
            <Glyph name="chevron" size={13} />
          </Link>
        ))}
      </div>
    </div>
  )
}

/// Full-replacement label editor: one `key=value` per line. The submitted
/// map becomes the node's complete label set (see the node-labels capability).
function LabelsEditor({
  node,
  onClose,
  onSaved,
  onError,
}: {
  node: ControlNode
  onClose: () => void
  onSaved: () => void
  onError: (message: string) => void
}) {
  const t = useT()
  const reportMutationFailure = useMutationFailure()
  const [draft, setDraft] = useState(
    Object.entries(node.labels ?? {})
      .map(([key, value]) => `${key}=${value}`)
      .join('\n'),
  )
  const [busy, setBusy] = useState(false)
  const save = async () => {
    const labels: Record<string, string> = {}
    for (const line of draft.split('\n')) {
      const trimmed = line.trim()
      if (!trimmed) continue
      const separator = trimmed.indexOf('=')
      const key = separator > 0 ? trimmed.slice(0, separator) : ''
      const value = separator > 0 ? trimmed.slice(separator + 1) : ''
      if (!key || !value || trimmed.includes('=', separator + 1)) {
        toast.error(t('overview.labelsBadLine', { line: trimmed }))
        return
      }
      labels[key] = value
    }
    try {
      setBusy(true)
      await api.replaceNodeLabels(node.id, labels)
      setBusy(false)
      onSaved()
    } catch (cause) {
      setBusy(false)
      reportMutationFailure(onError, cause)
    }
  }
  return (
    <AlertDialog.Root open onOpenChange={(open) => !open && onClose()}>
      <AlertDialog.Portal>
        <AlertDialog.Overlay className="dialog-overlay" />
        <AlertDialog.Content className="dialog">
          <AlertDialog.Title asChild>
            <h3>{t('overview.labelsEditorTitle', { id: node.id })}</h3>
          </AlertDialog.Title>
          <AlertDialog.Description asChild>
            <p>{t('overview.labelsEditorHint')}</p>
          </AlertDialog.Description>
          <textarea
            className="dialog-input"
            rows={6}
            value={draft}
            placeholder={'env=prod\ntier=edge'}
            onChange={(event) => setDraft(event.target.value)}
          />
          <div className="dialog-actions">
            <AlertDialog.Cancel asChild>
              <button type="button">{t('common.cancel')}</button>
            </AlertDialog.Cancel>
            <AlertDialog.Action asChild>
              <button type="button" disabled={busy} onClick={() => void save()}>
                {t('common.confirm')}
              </button>
            </AlertDialog.Action>
          </div>
        </AlertDialog.Content>
      </AlertDialog.Portal>
    </AlertDialog.Root>
  )
}
