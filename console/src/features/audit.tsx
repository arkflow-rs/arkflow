import { useEffect, useState } from 'react'
import { useSearchParams } from 'react-router'
import { type AuditRecord, errorMessage, formatTime } from '../api'
import { useAudit } from '../queries'
import { useT } from '../i18n'
import { useQuery } from '@tanstack/react-query'
import { type AuditSummaryRow, api, SNAPSHOT_INTERVAL_MS } from '../api'
import { Blank, Pagination, SkeletonRows, StateBadge, TimeStamp, pageParam, pageSizeParam } from './shared'
import { Glyph } from './console-icons'
import { PaneTitle, RecordFilters } from './workbench'

export function Audit({ onError }: { onError: (message: string) => void }) {
  const t = useT()
  // Server-side pagination and resource filtering: the URL carries the whole
  // view state, replacing the old fetch-once + client text filter.
  const [searchParams, setSearchParams] = useSearchParams()
  const resourceId = searchParams.get('resource_id') ?? undefined
  const actor = searchParams.get('actor') ?? undefined
  const action = searchParams.get('action') ?? undefined
  // C12 (polish-console-fixes): outcome filter as a chip row.
  const outcome = searchParams.get('outcome') ?? ''
  const fromMs = Number(searchParams.get('from_ms')) || undefined
  const toMs = Number(searchParams.get('to_ms')) || undefined
  const page = pageParam(searchParams)
  const pageSize = pageSizeParam(searchParams)
  const auditQuery = useAudit({
    resource_id: resourceId,
    actor,
    action,
    outcome: outcome || undefined,
    from_ms: fromMs,
    to_ms: toMs,
    page,
    page_size: pageSize,
  })
  // C12 query side: the aggregate view rides the same time window.
  const summaryQuery = useQuery({
    queryKey: ['audit-summary', fromMs ?? null, toMs ?? null],
    queryFn: () => api.auditSummary({ from_ms: fromMs, to_ms: toMs }),
    staleTime: SNAPSHOT_INTERVAL_MS,
  })
  const records = auditQuery.data?.items ?? []
  const total = auditQuery.data?.total
  const pages = Math.max(1, Math.ceil((total ?? 0) / pageSize))

  useEffect(() => {
    if (auditQuery.isError) onError(errorMessage(auditQuery.error))
  }, [auditQuery.isError, auditQuery.error, onError])

  // Render the effective last page for an out-of-range link instead of
  // navigating from an effect.
  const displayPage = Math.min(page, pages)

  const setParam = (key: string, value: string) => {
    const next = new URLSearchParams(searchParams)
    if (value) next.set(key, value)
    else next.delete(key)
    if (key !== 'page') next.delete('page')
    // Page changes stack in history so Back returns to the previous page;
    // filter typing replaces instead of flooding the history.
    setSearchParams(next, { replace: key !== 'page' })
  }

  const hasFilter = Boolean(resourceId || actor || action || fromMs || toMs)
  const clear = () => {
    const next = new URLSearchParams(searchParams)
    for (const key of ['resource_id', 'actor', 'action', 'from_ms', 'to_ms', 'page']) next.delete(key)
    setSearchParams(next)
  }
  return (
    <section className="panel work-pane audit-log">
      <PaneTitle
        title={t('audit.title')}
        count={
          total !== undefined && !auditQuery.isPlaceholderData ? t('list.total', { count: total }) : undefined
        }
      >
        <small>{t('work.exact')}</small>
      </PaneTitle>
      <RecordFilters
        fields={[
          { key: 'resource_id', label: t('list.filterResourceId'), value: resourceId },
          { key: 'actor', label: t('work.actor'), value: actor },
          { key: 'action', label: t('work.action'), value: action },
        ]}
        pageSize={pageSize}
        onChange={setParam}
        onClear={hasFilter ? clear : undefined}
      />
      {/* C12 (polish-console-fixes): one-click outcome chips. */}
      <div className="chip-row" role="group" aria-label={t('audit.outcomeFilter')}>
        {(['', 'failed', 'succeeded', 'rejected'] as const).map((value) => {
          const label = value
            ? ({
                failed: t('audit.outcome.failed'),
                succeeded: t('audit.outcome.succeeded'),
                rejected: t('audit.outcome.rejected'),
              }[value] ?? value)
            : t('audit.outcome.all')
          return (
            <button
              key={value || 'all'}
              type="button"
              className={`chip ${outcome === value ? 'active' : ''} ${value === 'failed' ? 'chip-failed' : ''}`}
              aria-pressed={outcome === value}
              onClick={() => setParam('outcome', value)}
            >
              {label}
            </button>
          )
        })}
      </div>
      {(fromMs || toMs) && (
        <p className="active-range">
          {t('work.range')}: {formatTime(fromMs)} – {formatTime(toMs)}
        </p>
      )}
      {auditQuery.isPending || auditQuery.isPlaceholderData ? (
        <SkeletonRows rows={5} />
      ) : auditQuery.isError ? (
        <Blank icon="offline" text={errorMessage(auditQuery.error)} />
      ) : records.length ? (
        <>
          <div className="audit-columns work-columns" aria-hidden="true">
            <span>{t('work.action')}</span>
            <span>{t('work.resource')}</span>
            <span>{t('work.actor')}</span>
            <span>{t('work.result')}</span>
            <span>{t('work.time')}</span>
          </div>
          {records.map((record) => (
            <AuditRow key={record.event_id} record={record} />
          ))}
        </>
      ) : (
        <Blank icon="audit" text={t('audit.noMatching')} />
      )}
      <Pagination page={displayPage} pages={pages} onChange={(next) => setParam('page', String(next))} />
      <AuditSummary rows={summaryQuery.data ?? []} />
    </section>
  )
}

/// C12: the aggregate「同类失败」view — GROUP BY (action, outcome,
/// failure_code) counts so a storm of sampled rows reads as one number.
function AuditSummary({ rows }: { rows: AuditSummaryRow[] }) {
  const t = useT()
  const [open, setOpen] = useState(false)
  // Older planes (and test doubles) may serve a non-array for the summary
  // route; degrade to "no aggregate" rather than crashing the audit page.
  const list = Array.isArray(rows) ? rows : []
  if (list.length === 0) return null
  const failedTotal = list.filter((row) => row.outcome === 'failed').reduce((sum, row) => sum + row.count, 0)
  return (
    <div className="audit-summary" data-testid="audit-summary">
      <button
        type="button"
        className="link-button"
        aria-expanded={open}
        onClick={() => setOpen((value) => !value)}
      >
        {t('audit.summaryToggle', { count: failedTotal })}
      </button>
      {open && (
        <table className="summary-table">
          <thead>
            <tr>
              <th>{t('audit.summaryAction')}</th>
              <th>{t('audit.summaryOutcome')}</th>
              <th>{t('audit.summaryFailureCode')}</th>
              <th>{t('audit.summaryCount')}</th>
            </tr>
          </thead>
          <tbody>
            {list.map((row, index) => (
              <tr key={index}>
                <td>{row.action}</td>
                <td className={`summary-outcome ${row.outcome}`}>{row.outcome}</td>
                <td>{row.failure_code ?? '—'}</td>
                <td>{row.count}</td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
    </div>
  )
}

function AuditRow({ record }: { record: AuditRecord }) {
  const t = useT()
  return (
    <details className="audit-line">
      <summary className="audit-columns work-row">
        <strong>{record.action}</strong>
        <span className="audit-resource">{record.resource_id ?? record.resource_type}</span>
        <span className="audit-actor">
          <Glyph name="users" size={14} />
          {record.actor ?? t('audit.unknownActor')}
        </span>
        <span className="audit-result">
          <StateBadge state={record.outcome} />
          {(record.sample_count ?? 1) > 1 && (
            <span
              className="sample-badge"
              title={t('audit.sampledCount', { count: record.sample_count ?? 1 })}
            >
              {t('audit.sampledCount', { count: record.sample_count ?? 1 })}
            </span>
          )}
        </span>
        <TimeStamp value={record.occurred_at_ms} />
        <Glyph name="chevron" size={15} />
      </summary>
      <div className="audit-receipt">
        <div className="receipt-meta">
          <span>#{record.event_id}</span>
          <span>{formatTime(record.occurred_at_ms)}</span>
          <span>
            {t('work.type')}: {record.resource_type}
          </span>
          {record.node_id && (
            <span>
              {t('work.node')}: {record.node_id}
            </span>
          )}
          {record.stream_id && (
            <span>
              {t('events.filterStreamId')}: {record.stream_id}
            </span>
          )}
          {record.correlation_id && (
            <span>
              {t('events.filterCorrelationId')}: {record.correlation_id}
            </span>
          )}
        </div>
        {(record.failure_code || record.message) && (
          <p>
            {record.failure_code && <code>{record.failure_code}</code>} {record.message}
          </p>
        )}
      </div>
    </details>
  )
}
