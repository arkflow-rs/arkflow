import { useEffect, useLayoutEffect, useMemo, useRef, useState } from 'react'
import { Link, useSearchParams } from 'react-router'
import { useConfirm } from './confirm'
import { formatTime } from '../api'
import type { StreamStatus } from '../api'
import { Glyph } from './console-icons'
import { useT } from '../i18n'
import { useEvents, useOperations, useStreams } from '../queries'
import {
  Blank,
  displayName,
  StateBadge,
  EventRow,
  OperationRow,
  PAGE_SIZES,
  Pagination,
  SkeletonRows,
  active,
  number,
  pageParam,
  pageSizeParam,
} from './shared'
import type { Command } from './types'

const EMPTY_STREAMS: StreamStatus[] = []
const OPERATION_STATES = ['queued', 'running', 'succeeded', 'failed', 'cancelled', 'timed_out'] as const

/**
 * C7 (polish-console-fixes): per-stream throughput rate over the snapshot
 * interval. Keeps the previous poll's message counters keyed by stream id and
 * derives messages/second from the two samples; unknown while only one
 * sample exists (first render after mount).
 */
function useThroughputRates(streams: StreamStatus[]): Map<string, number> {
  const previous = useRef<Map<string, { messages: number; at: number }>>(new Map())
  const [rates, setRates] = useState<Map<string, number>>(new Map())
  useEffect(() => {
    // All timing/measurement happens post-commit: sampling is an effect, not
    // render work (react-hooks/purity).
    const now = Date.now()
    const next = new Map<string, number>()
    const fresh = new Map<string, { messages: number; at: number }>()
    for (const stream of streams) {
      const key = `${stream.node_id ?? ''}:${stream.id}`
      fresh.set(key, { messages: stream.metrics.input_messages, at: now })
      const prior = previous.current.get(key)
      if (prior && now > prior.at && stream.metrics.input_messages >= prior.messages) {
        next.set(key, (stream.metrics.input_messages - prior.messages) / ((now - prior.at) / 1000))
      }
    }
    previous.current = fresh
    // eslint-disable-next-line react-hooks/set-state-in-effect -- derived from the new snapshot, not render state
    setRates(next)
  }, [streams])
  return rates
}

// The fetched fleet can span many server pages. Reuse the filtered result
// when the shell refreshes or the operator opens a detail pane.
function useFilteredStreams(streams: StreamStatus[], filter: string, state: string) {
  return useMemo(() => {
    const needle = filter.toLowerCase()
    return streams.filter(
      (stream) =>
        (state === 'all' || stream.state === state) &&
        (!needle ||
          stream.id.toLowerCase().includes(needle) ||
          (stream.node_id ?? '').toLowerCase().includes(needle)),
    )
  }, [streams, filter, state])
}

export function Runtime({
  command,
  canMutate = true,
  canOperate = true,
  onError,
}: {
  command: Command
  canMutate?: boolean
  canOperate?: boolean
  onError?: (message: string) => void
}) {
  const t = useT()
  const confirm = useConfirm()
  // Operation history is server-paginated: its filters and page live in the
  // URL so a link reproduces the exact query, matching the events/audit lists.
  const [searchParams, setSearchParams] = useSearchParams()
  const nodeId = searchParams.get('node_id') ?? undefined
  const operationName = searchParams.get('operation') ?? undefined
  const operationState = searchParams.get('state') ?? undefined
  const correlationId = searchParams.get('correlation_id') ?? undefined
  const operationPage = pageParam(searchParams)
  const operationPageSize = pageSizeParam(searchParams)
  const streamsQuery = useStreams(nodeId)
  const operationsQuery = useOperations({
    node_id: nodeId,
    operation: operationName,
    state: operationState,
    correlation_id: correlationId,
    page: operationPage,
    page_size: operationPageSize,
  })
  // While a node-scoped refetch is pending, placeholder rows still belong to
  // the previously selected node — hide them so commands can never be sent
  // against the wrong node.
  const staleScope = streamsQuery.isPlaceholderData || operationsQuery.isPlaceholderData
  const streams = staleScope ? EMPTY_STREAMS : (streamsQuery.data?.items ?? EMPTY_STREAMS)
  // C7: per-stream throughput over the snapshot interval.
  const throughput = useThroughputRates(streams)
  const operations = staleScope ? [] : (operationsQuery.data?.items ?? [])
  const streamTotal = streamsQuery.data?.total
  const operationTotal = operationsQuery.data?.total
  const operationPages = Math.max(1, Math.ceil((operationTotal ?? 0) / operationPageSize))
  const setOperationParam = (key: string, value: string) => {
    const next = new URLSearchParams(searchParams)
    if (value) next.set(key, value)
    else next.delete(key)
    if (key !== 'page') next.delete('page') // any filter change restarts at page 1
    // Page changes stack in history so Back returns to the previous page;
    // filter typing replaces instead of flooding the history.
    setSearchParams(next, { replace: key !== 'page' })
  }
  const [filter, setFilter] = useState('')
  const [streamPage, setStreamPage] = useState(1)
  const state = searchParams.get('stream_state') || 'all'
  const streamStates = [
    ...new Set([
      'running',
      'failed',
      'stopped',
      'starting',
      'restarting',
      'stopping',
      'created',
      ...streams.map((s) => s.state),
      ...(state === 'all' ? [] : [state]),
    ]),
  ]
  const changeState = (value: string) => {
    const next = new URLSearchParams(searchParams)
    if (value === 'all') next.delete('stream_state')
    else next.set('stream_state', value)
    setSearchParams(next, { replace: true })
    setStreamPage(1)
  }
  // Row identity includes the NODE: two nodes may run a stream with the same
  // id, and a node-less key selected the first match, mislabeling the detail
  // and mixing both nodes' events into one history.
  const streamKey = (stream: StreamStatus) => JSON.stringify([stream.node_id, stream.id])
  const [selected, setSelected] = useState<string>()
  const filtered = useFilteredStreams(streams, filter, state)
  const pageSize = 8
  const pages = Math.max(1, Math.ceil(filtered.length / pageSize))
  const currentPage = Math.min(streamPage, pages)
  const visible = filtered.slice((currentPage - 1) * pageSize, currentPage * pageSize)
  const detail = streams.find((stream) => streamKey(stream) === selected)
  return (
    <>
      <section className="panel stream-list">
        <div className="panel-title">
          <div className="stream-title">
            <h3>{t('runtime.title')}</h3>
            {streamsQuery.data && !staleScope && (
              <span>
                {t('runtime.streamCount', { count: filtered.length })}
                {streamTotal !== undefined && streamTotal > streams.length
                  ? t('runtime.registeredServerSide', { count: streamTotal })
                  : ''}
              </span>
            )}
          </div>
          <div className="stream-controls">
            <label className="stream-search">
              <Glyph name="search" size={16} />
              <input
                type="search"
                aria-label={t('runtime.filterLabel')}
                placeholder={t('runtime.search')}
                value={filter}
                onChange={(event) => {
                  setFilter(event.target.value)
                  setStreamPage(1)
                }}
              />
            </label>
            <select
              aria-label={t('runtime.stateLabel')}
              value={state}
              onChange={(event) => changeState(event.target.value)}
            >
              <option value="all">{t('runtime.allStates')}</option>
              {streamStates.map((value) => (
                <option key={value} value={value}>
                  {displayName(t, 'console', value)}
                </option>
              ))}
            </select>
          </div>
        </div>
        {streamsQuery.isPending || staleScope ? (
          <SkeletonRows rows={4} />
        ) : !streamsQuery.data ? (
          <Blank icon="offline" text={t('shell.unavailable')} />
        ) : !streams.length ? (
          <Blank icon="runtime" text={t('runtime.noStreams')} />
        ) : !visible.length ? (
          <div className="panel-blank">
            <Glyph name="search" size={24} />
            <p>{t('runtime.noMatches')}</p>
            <button
              onClick={() => {
                setFilter('')
                changeState('all')
              }}
            >
              {t('common.clearFilters')}
            </button>
          </div>
        ) : (
          <div
            className={`stream-table ${canOperate ? 'operator-table' : ''}`}
            role="table"
            aria-label={t('runtime.title')}
          >
            <div className="stream-row column-head" role="row">
              <span role="columnheader">{t('runtime.nodeScope')}</span>
              <span role="columnheader">{t('runtime.status')}</span>
              <span role="columnheader">{t('runtime.convergenceLabel')}</span>
              <span role="columnheader">{t('runtime.metricInput')}</span>
              <span role="columnheader">{t('runtime.metricOutput')}</span>
              <span role="columnheader">{t('runtime.metricErrors')}</span>
              {canOperate && <span role="columnheader">{t('runtime.actions')}</span>}
            </div>
            {visible.map((stream) => (
              <div className="stream-row" role="row" key={streamKey(stream)}>
                <div role="cell" className="stream-name">
                  <button
                    className="link-button"
                    aria-haspopup="dialog"
                    onClick={() => setSelected(streamKey(stream))}
                  >
                    <strong>{stream.id}</strong>
                    <small>{stream.node_id ?? t('common.localNode')}</small>
                    <Glyph name="chevron" size={14} />
                  </button>
                </div>
                <div
                  role="cell"
                  className="stream-state"
                  // C8 (polish-console-fixes): spell the expected-vs-observed
                  // semantics out on hover instead of two bare state words.
                  title={t('runtime.stateHint', {
                    state: stream.state,
                    desired: stream.desired_state ?? t('common.unknown'),
                  })}
                >
                  <StateBadge state={stream.state} />
                </div>
                <div role="cell" className="convergence">
                  <span>{displayName(t, 'console', stream.convergence ?? 'unknown')}</span>
                  <small>
                    {t('common.generation', { value: stream.observed_generation ?? '—' })} /{' '}
                    {stream.desired_generation ?? '—'}
                  </small>
                </div>
                <div role="cell" className="counter input-counter">
                  <small>{t('runtime.metricInput')}</small>
                  <span aria-hidden="true">{number(stream.metrics.input_messages)}</span>
                  <span className="sr-only">
                    {t('runtime.inputMessages', { count: number(stream.metrics.input_messages) })}
                  </span>
                </div>
                <div role="cell" className="counter output-counter">
                  <small>{t('runtime.metricOutput')}</small>
                  <span aria-hidden="true">{number(stream.metrics.output_messages)}</span>
                  <span className="sr-only">
                    {t('runtime.outputMessages', { count: number(stream.metrics.output_messages) })}
                  </span>
                </div>
                <div
                  role="cell"
                  className={`counter error-counter ${stream.metrics.processing_errors ? 'failed-text' : ''}`}
                >
                  <small>{t('runtime.metricErrors')}</small>
                  {number(stream.metrics.processing_errors)}
                </div>
                {/* C7 (polish-console-fixes): throughput / last change /
                    restarts — the three operator columns for wide screens. */}
                <div role="cell" className="counter" title={t('runtime.throughputHint')}>
                  <small>
                    {t('runtime.throughput', {
                      value:
                        throughput.get(streamKey(stream)) !== undefined
                          ? `${(throughput.get(streamKey(stream)) ?? 0).toFixed(1)}/s`
                          : t('runtime.warmingUp'),
                    })}
                  </small>
                  <span aria-hidden="true">
                    {throughput.get(streamKey(stream)) !== undefined
                      ? (throughput.get(streamKey(stream)) ?? 0).toFixed(1)
                      : '·'}
                  </span>
                </div>
                <div role="cell" className="counter" title={t('runtime.lastChangeHint')}>
                  <small>
                    {stream.transition_started_at_ms !== undefined
                      ? t('runtime.lastChange', { value: formatTime(stream.transition_started_at_ms) })
                      : t('runtime.lastChange', { value: t('runtime.noTransitions') })}
                  </small>
                </div>
                <div role="cell" className="counter" title={t('runtime.restartsHint')}>
                  <small>{t('runtime.restarts', { count: number(stream.metrics.restarts) })}</small>
                  <span aria-hidden="true">{number(stream.metrics.restarts)}</span>
                </div>
                {canOperate && (
                  <div role="cell" className="stream-actions">
                    {(['start', 'stop', 'restart'] as const).map((action) => (
                      <button
                        className="icon-button"
                        disabled={!canMutate}
                        key={action}
                        title={canMutate ? t(`common.${action}`) : t('runtime.nodeReadOnly')}
                        aria-label={t(`common.${action}`)}
                        onClick={() => {
                          void confirm({
                            title: t('runtime.confirmAction', {
                              action: t(`common.${action}`),
                              id: stream.id,
                            }),
                            // C10 (polish-console-fixes): stopping a stream
                            // must spell out the consequence first.
                            body:
                              action === 'stop'
                                ? t('runtime.stopConsequence')
                                : stream.node_id
                                  ? t('runtime.node') + ': ' + stream.node_id
                                  : undefined,
                            confirmLabel: t(`common.${action}`),
                          }).then((accepted) => {
                            if (accepted) void command(stream.id, action, stream.node_id)
                          })
                        }}
                      >
                        <Glyph
                          name={action === 'start' ? 'play' : action === 'stop' ? 'stop' : 'refresh'}
                          size={15}
                        />
                      </button>
                    ))}
                  </div>
                )}
              </div>
            ))}
          </div>
        )}
        <Pagination page={currentPage} pages={pages} onChange={setStreamPage} />
      </section>
      {detail && (
        <RuntimeDetail
          key={streamKey(detail)}
          stream={detail}
          onError={onError}
          canOperate={canOperate}
          onClose={() => setSelected(undefined)}
        />
      )}
      <section className="panel operations-panel">
        <div className="panel-title">
          <h3>{t('runtime.adminOperations')}</h3>
          <span>
            {t('runtime.activeCount', {
              count: operations.filter((operation) => active(operation.state)).length,
            })}
            {operationTotal !== undefined && operationTotal > operations.length
              ? t('runtime.recordedServerSide', { count: operationTotal })
              : ''}
          </span>
        </div>
        <div className="toolbar">
          <input
            aria-label={t('runtime.operationFilter')}
            placeholder={t('runtime.operationFilter')}
            value={operationName ?? ''}
            onChange={(event) => setOperationParam('operation', event.target.value.trim())}
          />
          <select
            aria-label={t('runtime.operationState')}
            value={operationState ?? 'all'}
            onChange={(event) =>
              setOperationParam('state', event.target.value === 'all' ? '' : event.target.value)
            }
          >
            <option value="all">{t('runtime.allStates')}</option>
            {OPERATION_STATES.map((value) => (
              <option key={value}>{value}</option>
            ))}
          </select>
          <input
            aria-label={t('runtime.correlationFilter')}
            placeholder={t('runtime.correlationFilter')}
            value={correlationId ?? ''}
            onChange={(event) => setOperationParam('correlation_id', event.target.value.trim())}
          />
          <select
            aria-label={t('list.pageSize')}
            value={operationPageSize}
            onChange={(event) => setOperationParam('page_size', event.target.value)}
          >
            {PAGE_SIZES.map((value) => (
              <option key={value} value={value}>
                {t('list.pageSize')}: {value}
              </option>
            ))}
          </select>
        </div>
        {operationsQuery.isPending || operationsQuery.isPlaceholderData ? (
          <SkeletonRows rows={2} />
        ) : !operationsQuery.data ? (
          <p className="empty">{t('shell.unavailable')}</p>
        ) : operations.length ? (
          operations.map((operation) => (
            <OperationRow operation={operation} onError={onError} canMutate={canOperate} key={operation.id} />
          ))
        ) : (
          <p className="empty">{t('runtime.noOperations')}</p>
        )}
        <Pagination
          page={operationPage}
          pages={operationPages}
          onChange={(next) => setOperationParam('page', String(next))}
        />
      </section>
    </>
  )
}

function RuntimeDetail({
  stream,
  onClose,
  onError,
  canOperate,
}: {
  stream: StreamStatus
  onClose: () => void
  onError?: (message: string) => void
  canOperate: boolean
}) {
  const t = useT()
  // The detail's history is its own stream-scoped query: the global list is
  // filtered and paginated, so deriving history from it would show "none"
  // whenever the stream's operations sit on another page or fail a filter.
  const detailPageSize = 10
  const [operationPage, setOperationPage] = useState(1)
  const operationsQuery = useOperations({
    node_id: stream.node_id,
    resource_id: stream.id,
    page: operationPage,
    page_size: detailPageSize,
  })
  const operations = operationsQuery.data?.items ?? []
  const operationTotal = operationsQuery.data?.total
  const operationPages = Math.max(1, Math.ceil((operationTotal ?? 0) / detailPageSize))
  const pane = useRef<HTMLDialogElement>(null)
  useLayoutEffect(() => {
    const element = pane.current
    element?.showModal?.()
    return () => element?.close?.()
  }, [])
  // Request a stream's own event window, not just matches in the fleet's first page.
  const eventQuery = useEvents({ node_id: stream.node_id, stream_id: stream.id })
  const events = (eventQuery.data?.items ?? []).filter(
    (e) => e.stream_id === stream.id && (stream.node_id === undefined || e.node_id === stream.node_id),
  )
  const eventParams = new URLSearchParams({ stream_id: stream.id })
  if (stream.node_id) eventParams.set('node_id', stream.node_id)
  const fields = [
    [
      t('runtime.desiredLabel'),
      displayName(t, 'console', stream.desired_state ?? 'unknown') +
        ' · ' +
        t('common.generation', { value: stream.desired_generation ?? '—' }),
    ],
    [
      t('runtime.observedLabel'),
      displayName(t, 'console', stream.state) +
        ' · ' +
        t('common.generation', { value: stream.observed_generation ?? '—' }),
    ],
    [t('runtime.convergenceLabel'), displayName(t, 'console', stream.convergence ?? 'unknown')],
    [
      t('runtime.config'),
      (stream.desired_config_version ?? t('common.none')) +
        ' → ' +
        (stream.observed_config_version ?? t('common.unknown')),
    ],
    [
      t('runtime.retry'),
      String(stream.retry_count ?? 0) +
        (stream.next_retry_at_ms
          ? t('runtime.nextRetry', { time: formatTime(stream.next_retry_at_ms) })
          : ''),
    ],
    [t('runtime.activeOperation'), stream.active_operation_id ?? t('common.none')],
  ]
  return (
    <dialog
      ref={pane}
      className="stream-pane"
      aria-labelledby="stream-pane-title"
      onCancel={onClose}
      onClick={(e) => {
        if (e.target === e.currentTarget) onClose()
      }}
    >
      <div className="pane-body">
        <div className="pane-head">
          <div>
            <span className="eyebrow">
              {t('runtime.detailEyebrow')} · {stream.node_id ?? t('common.localNode')}
            </span>
            <h3 id="stream-pane-title">{stream.id}</h3>
          </div>
          <button type="button" className="icon-button" aria-label={t('common.close')} onClick={onClose}>
            <Glyph name="close" size={19} />
          </button>
        </div>
        <div className="detail-state">
          <StateBadge state={stream.state} />
          <Link className="more-link" to={'/events?' + eventParams.toString()}>
            {t('runtime.scopedEvents')}
            <Glyph name="arrow" size={14} />
          </Link>
        </div>
        {stream.last_error && (
          <div className="failure-note">
            <strong>
              <Glyph name="alert" size={16} /> {t('runtime.error')} · {stream.last_error.stage}
            </strong>
            <p>{stream.last_error.message}</p>
            <small>{formatTime(stream.last_error.occurred_at_ms)}</small>
          </div>
        )}
        <div className="pane-metrics">
          <div>
            <small>{t('runtime.metricInput')}</small>
            <strong>{number(stream.metrics.input_messages)}</strong>
          </div>
          <div>
            <small>{t('runtime.metricOutput')}</small>
            <strong>{number(stream.metrics.output_messages)}</strong>
          </div>
          <div>
            <small>{t('runtime.metricErrors')}</small>
            <strong className={stream.metrics.processing_errors ? 'failed-text' : ''}>
              {number(stream.metrics.processing_errors)}
            </strong>
          </div>
        </div>
        <h4>{t('runtime.overview')}</h4>
        <dl>
          {fields.map(([label, value]) => (
            <div key={label}>
              <dt>{label}</dt>
              <dd>{value}</dd>
            </div>
          ))}
        </dl>
        <h4>{t('runtime.operationHistory')}</h4>
        {operationsQuery.isPending || operationsQuery.isPlaceholderData ? (
          <SkeletonRows rows={2} />
        ) : !operationsQuery.data ? (
          <p className="empty">{t('shell.unavailable')}</p>
        ) : operations.length ? (
          <>
            {operations.map((operation) => (
              <OperationRow
                operation={operation}
                onError={onError}
                canMutate={canOperate}
                key={operation.id}
              />
            ))}
            <Pagination page={operationPage} pages={operationPages} onChange={setOperationPage} />
          </>
        ) : (
          <p className="empty">{t('runtime.noOperationHistory')}</p>
        )}
        <h4>{t('runtime.relatedEvents')}</h4>
        {eventQuery.isPending || eventQuery.isPlaceholderData ? (
          <SkeletonRows rows={2} />
        ) : !eventQuery.data ? (
          <p className="empty">{t('runtime.eventError')}</p>
        ) : events.length ? (
          events.map((event, index) => <EventRow event={event} key={`${event.occurred_at_ms}-${index}`} />)
        ) : (
          <p className="empty">{t('runtime.noRelatedEvents')}</p>
        )}
      </div>
    </dialog>
  )
}
