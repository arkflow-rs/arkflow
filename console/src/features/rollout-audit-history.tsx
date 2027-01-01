import { useInfiniteQuery } from '@tanstack/react-query'
import { api, formatTime } from '../api'
import { useT } from '../i18n'
import { Blank, displayName, SkeletonRows } from './shared'

const PAGE_SIZE = 20

export function RolloutAuditHistory({ rolloutId }: { rolloutId: string }) {
  const t = useT()
  const audit = useInfiniteQuery({
    queryKey: ['rollout-audit-history', rolloutId],
    initialPageParam: 1,
    queryFn: ({ pageParam }) => api.audit({ resource_id: rolloutId, page: pageParam, page_size: PAGE_SIZE }),
    getNextPageParam: (page) => (page.page * page.page_size < page.total ? page.page + 1 : undefined),
    retry: false,
    refetchOnWindowFocus: false,
    refetchOnReconnect: false,
    gcTime: 0,
  })
  const pages = audit.data?.pages
  const last = pages?.at(-1)
  // Offset pages may overlap when a new event arrives. Keep the first
  // occurrence in server order and count records, not fetched slots.
  const seen = new Set<number>()
  const records =
    pages?.flatMap((page) =>
      page.items.filter((item) => {
        if (seen.has(item.event_id)) return false
        seen.add(item.event_id)
        return true
      }),
    ) ?? []
  const changed = !!last && !audit.hasNextPage && records.length !== last.total
  return (
    <section aria-label={t('rollouts.auditHistory')}>
      <h4>{t('rollouts.auditHistory')}</h4>
      {!last ? (
        audit.isError ? (
          <>
            <Blank icon="offline" text={t('shell.unavailable')} />
            <button disabled={audit.isFetching} onClick={() => void audit.refetch()}>
              {t('shell.retry')}
            </button>
          </>
        ) : (
          <SkeletonRows rows={2} />
        )
      ) : (
        <>
          <p aria-live="polite">{t('rollouts.auditCount', { shown: records.length, total: last.total })}</p>
          {records.map((item) => (
            <div className="event-row" key={item.event_id}>
              <strong>{item.action}</strong>
              <span>
                {displayName(t, 'console', item.outcome)} · {item.actor ?? t('rollouts.unknownActor')}
              </span>
              <small>{formatTime(item.occurred_at_ms)}</small>
            </div>
          ))}
          {!records.length && !last.total && <p className="empty">{t('rollouts.noAuditRecords')}</p>}
          {audit.isFetchNextPageError && <p role="alert">{t('rollouts.auditPageFailed')}</p>}
          {audit.isRefetchError && <p role="alert">{t('rollouts.auditRefreshFailed')}</p>}
          {audit.hasNextPage && (
            <button
              disabled={audit.isFetching}
              onClick={() => void audit.fetchNextPage({ cancelRefetch: false })}
            >
              {t(
                audit.isFetchingNextPage
                  ? 'common.loading'
                  : audit.isFetchNextPageError
                    ? 'shell.retry'
                    : 'rollouts.auditMore',
              )}
            </button>
          )}
          {changed && (
            <>
              <p className="warning">{t('rollouts.auditChanged')}</p>
              <button disabled={audit.isFetching} onClick={() => void audit.refetch()}>
                {t('rollouts.auditRefresh')}
              </button>
            </>
          )}
        </>
      )}
    </section>
  )
}
