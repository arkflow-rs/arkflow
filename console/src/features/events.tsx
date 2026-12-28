import { useSearchParams } from 'react-router'
import { errorMessage } from '../api'
import { useT } from '../i18n'
import { useEvents } from '../queries'
import {
  Blank,
  EventRow,
  LastPageRedirect,
  Pagination,
  SkeletonRows,
  pageParam,
  pageSizeParam,
} from './shared'
import { PaneTitle, RecordFilters } from './workbench'

export function Events() {
  const t = useT()
  // Filter and pagination state lives in the URL: the backend params are the
  // only filtering vocabulary, so a shareable link reproduces the exact view.
  const [searchParams, setSearchParams] = useSearchParams()
  const nodeId = searchParams.get('node_id') ?? undefined
  const eventType = searchParams.get('event_type') ?? undefined
  const streamId = searchParams.get('stream_id') ?? undefined
  const correlationId = searchParams.get('correlation_id') ?? undefined
  const page = pageParam(searchParams)
  const pageSize = pageSizeParam(searchParams)

  const eventsQuery = useEvents({
    node_id: nodeId,
    event_type: eventType,
    stream_id: streamId,
    correlation_id: correlationId,
    page,
    page_size: pageSize,
  })
  const events = eventsQuery.data?.items ?? []
  // A placeholder is the previous query, not a page count for the current filters.
  const total = eventsQuery.isPlaceholderData ? undefined : eventsQuery.data?.total
  const pages = Math.max(1, Math.ceil((total ?? 0) / pageSize))
  const waitingForPageCount = page > pages && eventsQuery.fetchStatus !== 'idle'
  const hasFilter = Boolean(eventType || streamId || correlationId)
  const setParam = (key: string, value: string) => {
    const next = new URLSearchParams(searchParams)
    if (value) next.set(key, value)
    else next.delete(key)
    if (key !== 'page') next.delete('page') // any filter change restarts at page 1
    // Page changes stack in history so Back returns to the previous page;
    // filter typing replaces instead of flooding the history.
    setSearchParams(next, { replace: key !== 'page' })
  }

  const clear = () => {
    const next = new URLSearchParams(searchParams)
    for (const key of ['event_type', 'stream_id', 'correlation_id', 'page']) next.delete(key)
    setSearchParams(next)
  }

  return (
    <section className="panel work-pane event-log">
      <PaneTitle
        title={t('work.events')}
        count={total !== undefined ? t('list.total', { count: total }) : undefined}
      >
        <small>{t('work.exact')}</small>
      </PaneTitle>
      <RecordFilters
        fields={[
          { key: 'event_type', label: t('events.filterEventType'), value: eventType },
          { key: 'stream_id', label: t('events.filterStreamId'), value: streamId },
          { key: 'correlation_id', label: t('events.filterCorrelationId'), value: correlationId },
        ]}
        pageSize={pageSize}
        onChange={setParam}
        onClear={hasFilter ? clear : undefined}
      />
      {eventsQuery.isRefetchError && (
        <div className="warning" role="status">
          {t('warning.staleState')}
        </div>
      )}
      {eventsQuery.isPending || eventsQuery.isPlaceholderData || waitingForPageCount ? (
        <SkeletonRows rows={5} />
      ) : eventsQuery.isError && !eventsQuery.data ? (
        <Blank icon="offline" text={errorMessage(eventsQuery.error)} />
      ) : !eventsQuery.isError && total !== undefined && page > pages ? (
        <LastPageRedirect page={pages} />
      ) : events.length ? (
        <div className="timeline">
          {events.map((event, index) => (
            <EventRow
              event={event}
              key={`${event.occurred_at_ms}-${event.event_type}-${index}`}
              onTrace={(id) => setParam('correlation_id', id)}
            />
          ))}
        </div>
      ) : (
        <Blank icon="events" text={t('events.noMatches')} />
      )}
      <Pagination
        page={Math.min(page, pages)}
        pages={pages}
        onChange={(next) => setParam('page', String(next))}
      />
    </section>
  )
}
