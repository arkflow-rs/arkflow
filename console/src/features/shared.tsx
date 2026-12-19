import { useQueryClient } from '@tanstack/react-query'
import { api, formatTime } from '../api'
import type { ControlEvent, Operation } from '../api'
import { currentLocale, intlLocale, useLocale, useT, dictionaries, type TKey } from '../i18n'
import { Glyph, type GlyphName } from './console-icons'
import { useMutationFailure } from '../queries'
import { useCopilot } from './copilot'

export const number = (value: number | undefined) =>
  value === undefined ? '—' : new Intl.NumberFormat(intlLocale(currentLocale())).format(value)
export const active = (state: Operation['state']) =>
  ['queued', 'dispatched', 'acknowledged', 'running'].includes(state)

export function OperationRow({
  operation,
  onError,
  canMutate = true,
}: {
  operation: Operation
  onError?: (message: string) => void
  canMutate?: boolean
}) {
  const t = useT()
  const queryClient = useQueryClient()
  const reportMutationFailure = useMutationFailure()
  return (
    <div className="operation-row">
      <div>
        <strong>{operation.operation}</strong>
        <small>
          {operation.node_id ?? t('common.localNode')} · {operation.resource_id} ·{' '}
          {t('common.generation', { value: operation.generation ?? '—' })} · {operation.id}
          {operation.correlation_id ? ` · ${operation.correlation_id}` : ''}
        </small>
      </div>
      <div className={`progress-wrap ${operation.state}`}>
        <span className={`state ${operation.convergence_state ?? operation.state}`}>
          {displayName(t, 'console', operation.intent_state ?? operation.state)}
        </span>
        <progress max="100" value={operation.progress} />
        <small>
          {operation.progress}%
          {operation.retry_count ? t('common.retryCount', { count: operation.retry_count }) : ''}
        </small>
      </div>
      <div>
        {active(operation.state) && (
          <button
            disabled={!canMutate}
            title={!canMutate ? t('perm.requires', { action: 'operate' }) : undefined}
            onClick={() =>
              void api
                .cancel(operation.id)
                .then(() => queryClient.invalidateQueries({ queryKey: ['live', 'operations'] }))
                .catch((cause) => reportMutationFailure(onError, cause))
            }
          >
            {t('common.cancel')}
          </button>
        )}
        {operation.failure_class && <small className="error-text">{operation.failure_class}</small>}
        {operation.error && <small className="error-text">{operation.error}</small>}
      </div>
    </div>
  )
}
export function EventRow({ event, onTrace }: { event: ControlEvent; onTrace?: (id: string) => void }) {
  const t = useT()
  const copilot = useCopilot()
  const correlationId = event.correlation_id
  const diagnosable = event.outcome !== 'succeeded' || Boolean(event.message)
  return (
    <div className="event-row">
      {onTrace ? (
        <>
          <div className="timeline-kind">
            <strong>{event.event_type}</strong>
            <StateBadge state={event.outcome} />
          </div>
          <TimeStamp value={event.occurred_at_ms} />
          <div className="timeline-meta">
            <span>
              <Glyph name="runtime" size={15} />
              {event.stream_id ?? t('common.system')}
            </span>
            {event.node_id && (
              <span>
                <Glyph name="node" size={14} />
                {event.node_id}
              </span>
            )}
            {event.operation_id && (
              <small>
                {t('work.op')} · {event.operation_id}
              </small>
            )}
            {correlationId && (
              <button title={t('work.trace')} onClick={() => onTrace(correlationId)}>
                <Glyph name="filter" size={14} />
                {correlationId}
              </button>
            )}
          </div>
        </>
      ) : (
        <>
          <strong>{event.event_type}</strong>
          <span title={event.node_id}>{event.stream_id ?? t('common.system')}</span>
          <StateBadge state={event.outcome} />
          <TimeStamp value={event.occurred_at_ms} />
          {event.operation_id && <small>{event.operation_id}</small>}
        </>
      )}
      {event.message && <p>{event.message}</p>}
      {copilot.enabled && diagnosable && (
        <div className="actions">
          <button
            type="button"
            onClick={() =>
              copilot.openWithContext(
                {
                  page: '/events',
                  node_id: event.node_id,
                  stream_id: event.stream_id,
                  error_summary: event.message ?? event.event_type,
                },
                t('copilot.promptDiagnoseEvent', { type: event.event_type }),
              )
            }
          >
            {t('copilot.aiDiagnose')}
          </button>
        </div>
      )}
    </div>
  )
}
/** Page sizes the server accepts and the selects render: the Hub clamps
 * `page_size` to 1..=100, so an arbitrary URL value must be snapped onto
 * one of these or the page count and the returned rows diverge. */
export const PAGE_SIZES = [25, 50, 100]

/** The page size a list should request and paginate by: a URL-supplied
 * value outside the supported set is snapped to the nearest supported size
 * (missing/invalid values fall back to 50). */
export function pageSizeParam(searchParams: URLSearchParams): number {
  const requested = Number(searchParams.get('page_size')) || 50
  return PAGE_SIZES.reduce((closest, size) =>
    Math.abs(size - requested) < Math.abs(closest - requested) ? size : closest,
  )
}

/** Parse a URL page number, rejecting fractions, Infinity and unsafe values
 *  before they reach the API (Option<usize> rejects them with a query error). */
export function pageParam(searchParams: URLSearchParams): number {
  const requested = Number(searchParams.get('page') ?? '1')
  return Number.isSafeInteger(requested) && requested >= 1 ? requested : 1
}
export function Pagination({
  page,
  pages,
  onChange,
}: {
  page: number
  pages: number
  onChange: (page: number) => void
}) {
  const t = useT()
  return pages <= 1 ? null : (
    <div className="pagination">
      <button disabled={page === 1} onClick={() => onChange(page - 1)}>
        {t('common.previous')}
      </button>
      <span>{t('common.pageOf', { page, pages })}</span>
      <button disabled={page === pages} onClick={() => onChange(page + 1)}>
        {t('common.next')}
      </button>
    </div>
  )
}
export function SkeletonRows({ rows = 3 }: { rows?: number }) {
  return (
    <div>
      {Array.from({ length: rows }, (_, index) => (
        <div key={index} className="skeleton" style={{ height: 32, marginBottom: 10 }} />
      ))}
    </div>
  )
}
// Preserve the original value for capabilities/metrics added by newer servers.
export function displayName(t: ReturnType<typeof useT>, group: 'console' | 'metric', value: string) {
  const key = `${group}.${value}` as TKey
  return key in dictionaries.en ? t(key) : value.replaceAll('_', ' ')
}
export function StateBadge({ state }: { state: string }) {
  const t = useT()
  return (
    <span title={state} className={`state state-dot ${state}`}>
      {displayName(t, 'console', state)}
    </span>
  )
}

export function TimeStamp({ value }: { value?: number }) {
  const locale = useLocale()
  if (!value) return <time>—</time>
  const date = new Date(value)
  if (!Number.isFinite(date.valueOf())) return <time>—</time>
  const today = new Date().toDateString() === date.toDateString()
  const stamp = today
    ? date.toLocaleTimeString(intlLocale(locale), { hour12: false })
    : date.toLocaleDateString(intlLocale(locale), {
        month: 'short',
        day: 'numeric',
        year: date.getFullYear() !== new Date().getFullYear() ? 'numeric' : undefined,
      })
  return (
    <time dateTime={date.toISOString()} title={formatTime(value)}>
      {stamp}
    </time>
  )
}

export function Blank({ icon, text, hint }: { icon: GlyphName; text: string; hint?: string }) {
  return (
    <div className="panel-blank">
      <Glyph name={icon} size={24} />
      <p>{text}</p>
      {hint && <small>{hint}</small>}
    </div>
  )
}

/**
 * C9/D2 (polish-console-fixes): a minimal line-level unified diff for the
 * pre-publish preview and version comparisons. Pure LCS over lines; each
 * entry is prefixed ` `/`-`/`+` like the unified format. Inputs beyond the
 * cap degrade to a summary entry instead of an O(n·m) blowup.
 */
export function unifiedDiff(before: string, after: string, cap = 1500): string[] {
  const a = before.split('\n')
  const b = after.split('\n')
  if (a.length > cap || b.length > cap) {
    // Kept locale-neutral: sizes are data, not prose.
    return [`± (${a.length} / ${b.length} lines — too large for a line diff)`]
  }
  // LCS table (len(a)+1) × (len(b)+1).
  const table: number[][] = Array.from({ length: a.length + 1 }, () => new Array(b.length + 1).fill(0))
  for (let i = a.length - 1; i >= 0; i--) {
    for (let j = b.length - 1; j >= 0; j--) {
      table[i][j] = a[i] === b[j] ? table[i + 1][j + 1] + 1 : Math.max(table[i + 1][j], table[i][j + 1])
    }
  }
  const lines: string[] = []
  let i = 0
  let j = 0
  while (i < a.length && j < b.length) {
    if (a[i] === b[j]) {
      lines.push(` ${a[i]}`)
      i++
      j++
    } else if (table[i + 1][j] >= table[i][j + 1]) {
      lines.push(`-${a[i]}`)
      i++
    } else {
      lines.push(`+${b[j]}`)
      j++
    }
  }
  while (i < a.length) lines.push(`-${a[i++]}`)
  while (j < b.length) lines.push(`+${b[j++]}`)
  return lines
}
