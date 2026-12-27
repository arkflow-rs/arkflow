import { useEffect } from 'react'
import { useSearchParams } from 'react-router'
import { type AuditRecord, errorMessage, formatTime } from '../api'
import { useAudit } from '../queries'
import { useT } from '../i18n'
import {
  Blank,
  LastPageRedirect,
  Pagination,
  SkeletonRows,
  StateBadge,
  TimeStamp,
  pageParam,
  pageSizeParam,
} from './shared'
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
  const fromMs = Number(searchParams.get('from_ms')) || undefined
  const toMs = Number(searchParams.get('to_ms')) || undefined
  const page = pageParam(searchParams)
  const pageSize = pageSizeParam(searchParams)
  const auditQuery = useAudit({
    resource_id: resourceId,
    actor,
    action,
    from_ms: fromMs,
    to_ms: toMs,
    page,
    page_size: pageSize,
  })
  const records = auditQuery.data?.items ?? []
  // A previous filter's placeholder cannot tell us how many pages the new filter has.
  const total = auditQuery.isPlaceholderData ? undefined : auditQuery.data?.total
  const pages = Math.max(1, Math.ceil((total ?? 0) / pageSize))
  const waitingForPageCount = page > pages && auditQuery.fetchStatus !== 'idle'

  useEffect(() => {
    if (auditQuery.isError) onError(errorMessage(auditQuery.error))
  }, [auditQuery.isError, auditQuery.error, onError])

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
        count={total !== undefined ? t('list.total', { count: total }) : undefined}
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
      {(fromMs || toMs) && (
        <p className="active-range">
          {t('work.range')}: {formatTime(fromMs)} – {formatTime(toMs)}
        </p>
      )}
      {auditQuery.isPending || auditQuery.isPlaceholderData || waitingForPageCount ? (
        <SkeletonRows rows={5} />
      ) : auditQuery.isError ? (
        <Blank icon="offline" text={errorMessage(auditQuery.error)} />
      ) : total !== undefined && page > pages ? (
        <LastPageRedirect page={pages} />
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
      <Pagination
        page={Math.min(page, pages)}
        pages={pages}
        onChange={(next) => setParam('page', String(next))}
      />
    </section>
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
        <StateBadge state={record.outcome} />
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
