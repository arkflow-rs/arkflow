import { useCallback, useEffect, useState } from 'react'
import {
  hashKey,
  keepPreviousData,
  replaceEqualDeep,
  useMutation,
  useQuery,
  useQueryClient,
  type QueryState,
} from '@tanstack/react-query'
import {
  api,
  errorMessage,
  isPermissionError,
  type AuditListQuery,
  type ConfigApproval,
  type ControlNode,
  type EventListQuery,
  type Job,
  type OperationListQuery,
  type Page,
  type Rollout,
  type RolloutDetail,
  type StreamStatus,
  JOB_DETAIL_INTERVAL_MS,
  ROLLOUT_DETAIL_INTERVAL_MS,
  SNAPSHOT_INTERVAL_MS,
} from './api'
import { compareRolloutObservations, sameRolloutIdentity } from './rollout-observation'

// The last error raised by any mounted ['live', ...] query, or null while all
// live resources are healthy. Lets the shell mark the view stale even when the
// failure is in a page-scoped query (e.g. streams) while nodes stays healthy.
export function useLiveFailure(): QueryState | null {
  const queryClient = useQueryClient()
  const [failure, setFailure] = useState<QueryState | null>(null)
  useEffect(() => {
    const cache = queryClient.getQueryCache()
    const recompute = () => {
      const failed = cache
        .getAll()
        .find(
          (query) =>
            Array.isArray(query.queryKey) &&
            query.queryKey[0] === 'live' &&
            query.isActive() &&
            query.state.status === 'error' &&
            query.state.fetchStatus !== 'fetching' &&
            query.state.error != null,
        )
      // dataUpdatedAt distinguishes a failed first read from a failed refresh:
      // only the latter leaves a useful last-known snapshot on screen.
      setFailure(failed?.state ?? null)
    }
    recompute()
    return cache.subscribe(recompute)
  }, [queryClient])
  return failure
}

// Shared mutation failure path: report the message, and on a 403 despite an
// enabled control refresh the echoed identity — the action list went stale
// (role changed mid-session), and role gating must recover without a manual
// reload. The mutation itself is never retried.
export function useMutationFailure(): (
  onError: ((message: string) => void) | undefined,
  cause: unknown,
) => void {
  const queryClient = useQueryClient()
  return useCallback(
    (onError, cause) => {
      if (isPermissionError(cause)) {
        void queryClient.invalidateQueries({ queryKey: ['live', 'system'] })
      }
      onError?.(errorMessage(cause))
    },
    [queryClient],
  )
}

// Live resources refetch on the snapshot cadence and keep the previous payload
// visible on refetch failure so the UI can show a stale banner over the last
// safe snapshot. Key prefix `['live', ...]` marks the resources the SSE-driven
// invalidation in app.tsx refreshes.
const live = {
  refetchInterval: SNAPSHOT_INTERVAL_MS,
  placeholderData: keepPreviousData,
}

export function useSystem() {
  return useQuery({ queryKey: ['live', 'system'], queryFn: api.system, ...live })
}

export function useStatus() {
  return useQuery({ queryKey: ['live', 'status'], queryFn: api.status, ...live })
}

// The server clamps page_size to 100; fleet-wide views page at the cap.
const FLEET_PAGE_SIZE = 100

/// Fetch every page of a list endpoint. Fleet-wide counts (overview
/// failures/health) must not be derived from the FIRST page: a failure
/// beyond it would read as "no failures" while the denominator shows the
/// server's total. The assembled `Page` keeps the consumers' shape.
async function fetchAllPages<T>(fetchPage: (page: number) => Promise<Page<T>>): Promise<Page<T>> {
  const first = await fetchPage(1)
  const items = [...first.items]
  const pageSize = Math.max(1, first.page_size)
  const pages = Math.min(1000, Math.ceil(first.total / pageSize))
  for (let page = 2; page <= pages; page += 1) {
    items.push(...(await fetchPage(page)).items)
  }
  return { items, page: 1, page_size: items.length || pageSize, total: first.total }
}

// Webhook subscriptions change only through this page's own mutations —
// not 'live': refreshed by invalidation, not on the snapshot cadence.
export function useWebhooks() {
  return useQuery({ queryKey: ['webhooks'], queryFn: api.webhooks })
}

// The user directory is Hub-only and changes through this page's mutations;
// like webhooks it refreshes by invalidation rather than on the live cadence.
export function useUsers(enabled = true) {
  return useQuery({ queryKey: ['users'], queryFn: api.users, enabled })
}

// Credential metadata for the selected user; plaintext tokens never appear in
// this response, so caching the list cannot leak a secret.
export function useUserCredentials(userId: string | undefined) {
  return useQuery({
    queryKey: ['user-credentials', userId ?? null],
    queryFn: () => api.userCredentials(userId!),
    enabled: Boolean(userId),
  })
}

export function useNodes(label?: string) {
  return useQuery<Page<ControlNode>>({
    queryKey: ['live', 'nodes', label ?? null],
    queryFn: () => fetchAllPages<ControlNode>((page) => api.nodes(page, FLEET_PAGE_SIZE, label)),
    ...live,
  })
}

export function useStreams(nodeId?: string) {
  return useQuery<Page<StreamStatus>>({
    queryKey: ['live', 'streams', nodeId ?? null],
    queryFn: () => fetchAllPages<StreamStatus>((page) => api.streams(nodeId, page, FLEET_PAGE_SIZE)),
    ...live,
  })
}

export const JOBS_KEY = ['live', 'jobs'] as const

// A failed attempt remains part of the cached snapshot across fetch cancellation.
// Only a complete successful list read returns a page with no readFailed marker.
export type JobsSnapshot = (Page<Job> & { readFailed?: true }) | null

export function useJobs() {
  const client = useQueryClient()
  return useQuery<JobsSnapshot>({
    queryKey: JOBS_KEY,
    queryFn: async ({ signal }) => {
      try {
        return await fetchAllPages<Job>((page) => api.jobs(page, FLEET_PAGE_SIZE))
      } catch (cause) {
        // A denied/missing list invalidates the old snapshot, not just this
        // attempt. Only another successful GET may populate it again.
        const status = (cause as { status?: number } | null)?.status
        if (!signal.aborted) {
          const discard = [401, 403, 404].includes(status ?? 0)
          const previous = client.getQueryState<JobsSnapshot>(JOBS_KEY)
          const retained = discard ? null : previous?.data
          client.setQueryData<JobsSnapshot>(
            JOBS_KEY,
            () => (retained ? { ...retained, readFailed: true } : null),
            // Recording a failure must not make retained rows look freshly read
            // or make the shell classify them as having never loaded.
            { updatedAt: retained ? (previous?.dataUpdatedAt ?? 0) : 0 },
          )
        }
        throw cause
      }
    },
    ...live,
  })
}

export function useJobDetail(jobId: string | undefined) {
  return useQuery({
    queryKey: ['live', 'job-detail', jobId ?? null],
    queryFn: () => api.jobDetail(jobId!),
    enabled: Boolean(jobId),
    refetchInterval: JOB_DETAIL_INTERVAL_MS,
    placeholderData: keepPreviousData,
  })
}

export function useJobOverview(job: Job) {
  return useQuery({
    // Job mutations already invalidate the detail prefix. Never carry readiness
    // over to another job, version, generation or desired state.
    queryKey: ['live', 'job-detail', job.job_id, 'overview', job.version, job.generation, job.desired_state],
    queryFn: ({ signal }) => api.jobOverview(job.job_id, signal),
    staleTime: JOB_DETAIL_INTERVAL_MS * 2,
    refetchInterval: (query) => (query.state.data === null ? false : JOB_DETAIL_INTERVAL_MS),
    refetchOnWindowFocus: true,
    gcTime: 0,
    retry: false,
  })
}
export function useOperations(query: OperationListQuery = {}) {
  return useQuery({
    queryKey: ['live', 'operations', query],
    queryFn: () => api.operations(query),
    ...live,
  })
}

export function useEvents(query: EventListQuery = {}) {
  return useQuery({
    queryKey: ['live', 'events', query],
    queryFn: () => api.events(query),
    ...live,
  })
}

export function useMetrics(nodeId?: string, enabled = true) {
  return useQuery({
    queryKey: ['live', 'metrics', nodeId ?? null],
    queryFn: () => api.metrics(nodeId).then((metrics) => metrics ?? null),
    enabled,
    ...live,
  })
}

export function useRollouts() {
  return useQuery<Page<Rollout>>({
    queryKey: ['live', 'rollouts'],
    queryFn: () => fetchAllPages<Rollout>((page) => api.rollouts(page, FLEET_PAGE_SIZE)),
    // A detail poll may have advanced a row while the list was in flight.
    // Compare at cache write time, but keep the server's membership and order.
    structuralSharing: (previous, incoming) => {
      if (!previous) return incoming
      const cached = new Map((previous as Page<Rollout>).items.map((row) => [row.rollout_id, row]))
      const page = incoming as Page<Rollout>
      const items = page.items.map((row) => {
        const known = cached.get(row.rollout_id)
        return known && sameRolloutIdentity(known, row) && compareRolloutObservations(known, row) > 0
          ? known
          : row
      })
      return replaceEqualDeep(previous, { ...page, items })
    },
    ...live,
  })
}

// Audit history is append-only and paged server-side: not 'live' (no SSE
// invalidation or snapshot polling), but every distinct page/filter is its
// own cache entry so paging never serves a stale first page forever.
export function useAudit(query: AuditListQuery = {}) {
  return useQuery({
    queryKey: ['audit', query] as const,
    queryFn: () => api.audit(query),
    // Keep the pager mounted between pages of the same result set, but never
    // reuse a count for different filters or page sizes.
    placeholderData: (previousData, previousQuery) => {
      const previousParams = previousQuery?.queryKey[1]
      if (!previousParams) return undefined
      const { page: _previousPage, ...previousFilters } = previousParams
      const { page: _page, ...filters } = query
      return hashKey([previousFilters]) === hashKey([filters]) ? previousData : undefined
    },
  })
}

export function useConfigApprovals(status?: string) {
  return useQuery<Page<ConfigApproval>>({
    queryKey: ['live', 'config-approvals', status ?? null],
    queryFn: () =>
      fetchAllPages<ConfigApproval>((page) => api.configApprovals(status, page, FLEET_PAGE_SIZE)),
    ...live,
  })
}

export function useRolloutDetail(rolloutId: string | undefined) {
  return useQuery<RolloutDetail>({
    queryKey: ['live', 'rollout-detail', rolloutId ?? null],
    queryFn: () => api.rollout(rolloutId!),
    enabled: Boolean(rolloutId),
    refetchInterval: ROLLOUT_DETAIL_INTERVAL_MS,
    structuralSharing: (previous, incoming) => {
      const known = previous as RolloutDetail | undefined
      const detail = incoming as RolloutDetail
      if (
        known &&
        sameRolloutIdentity(known.rollout, detail.rollout) &&
        compareRolloutObservations(known.rollout, detail.rollout) > 0
      )
        return known
      return replaceEqualDeep(previous, incoming)
    },
    placeholderData: keepPreviousData,
  })
}

// Version history for one Job: fetched through the shared query cache so a
// rollback can invalidate it alongside the job detail.
export function useJobVersions(jobId: string) {
  return useQuery({
    queryKey: ['job-versions', jobId],
    queryFn: () => api.jobVersions(jobId),
    placeholderData: keepPreviousData,
  })
}

// Rollback a Job to a stored version; the version list refetches so the
// restored entry reflects the new current version.
export function useRollbackJobUpgrade(jobId: string) {
  const queryClient = useQueryClient()
  return useMutation({
    mutationFn: (operation: string) => api.rollbackJobUpgrade(jobId, operation),
    onSuccess: () => {
      void queryClient.invalidateQueries({ queryKey: ['job-versions', jobId] })
    },
  })
}
