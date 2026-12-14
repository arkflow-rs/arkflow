import { useEffect, useState } from 'react'
import { useQuery, useQueryClient } from '@tanstack/react-query'
import { toast } from 'sonner'
import {
  api,
  AuditRecord,
  errorMessage,
  formatTime,
  Rollout,
  RolloutDetail,
  SNAPSHOT_INTERVAL_MS,
} from '../api'
import { useLocale, useT } from '../i18n'
import { Blank, displayName, SkeletonRows, StateBadge, TimeStamp } from './shared'
import { Glyph } from './console-icons'
import { Note, PaneTitle, SearchBox, useReveal } from './workbench'
import { usePrompt } from './confirm'
import { useNodes, useMutationFailure, useRolloutDetail, useRollouts } from '../queries'
import { useStatus } from '../queries'

type RolloutsProps = { onError: (message: string) => void; canMutate?: boolean }

export function Rollouts({ onError, canMutate = true }: RolloutsProps) {
  const t = useT()
  const queryClient = useQueryClient()
  const reportMutationFailure = useMutationFailure()
  const prompt = usePrompt()
  const nodesQuery = useNodes()
  const nodes = nodesQuery.data?.items ?? []
  const releasesQuery = useRollouts()
  const rollouts = releasesQuery.data?.items ?? []
  const [search, setSearch] = useState('')
  const visible = rollouts.filter((item) =>
    `${item.rollout_id} ${item.config_version_id}`.toLowerCase().includes(search.trim().toLowerCase()),
  )
  const approvalRequired = useStatus().data?.approval_required ?? false
  const [selectedId, setSelectedId] = useState<string>()
  const detailQuery = useRolloutDetail(selectedId)
  // The detail query keeps the PREVIOUS rollout as placeholder data while a
  // new selection loads; rendering that placeholder would expose pause /
  // cancel / rollback actions targeting the previous rollout's id under the
  // new selection. Treat a mismatched identity as "still loading".
  const selected =
    detailQuery.data && detailQuery.data.rollout.rollout_id === selectedId ? detailQuery.data : undefined
  const pollError = detailQuery.isError ? errorMessage(detailQuery.error) : ''
  const [version, setVersion] = useState('')
  // C11 (polish-console-fixes): the configuration version is picked from a
  // dropdown fed by the same /versions source the configuration page uses —
  // the union of every node's reported versions. Falls back to the free-text
  // input when no node has reported versions yet.
  const versionOptions = useQuery({
    queryKey: ['live', 'rollout-version-options', nodes.map((node) => node.id).join(',')],
    queryFn: async () => {
      const perNode = await Promise.all(nodes.map((node) => api.versions(node.id).catch(() => [])))
      const newest = new Map<string, { id: string; created_at_ms: number }>()
      for (const list of perNode) {
        for (const entry of list) {
          const known = newest.get(entry.id)
          if (!known || known.created_at_ms < entry.created_at_ms) newest.set(entry.id, entry)
        }
      }
      return [...newest.values()].sort((a, b) => b.created_at_ms - a.created_at_ms)
    },
    enabled: nodes.length > 0,
    staleTime: SNAPSHOT_INTERVAL_MS,
  })
  const [targets, setTargets] = useState<string[]>([])
  const [targetMode, setTargetMode] = useState<'nodes' | 'labels'>('nodes')
  const [labelSelector, setLabelSelector] = useState('')
  const selectorPreview = useNodes(
    targetMode === 'labels' && labelSelector.trim() ? labelSelector.trim() : undefined,
  )
  const [batch, setBatch] = useState(1)
  const [busy, setBusy] = useState(false)

  const invalidate = () => {
    void queryClient.invalidateQueries({ queryKey: ['live', 'rollouts'] })
    void queryClient.invalidateQueries({ queryKey: ['live', 'rollout-detail'] })
  }
  const parseSelector = (): Record<string, string> | null => {
    const selector: Record<string, string> = {}
    for (const term of labelSelector.split(',')) {
      const trimmed = term.trim()
      if (!trimmed) continue
      const separator = trimmed.indexOf('=')
      const key = separator > 0 ? trimmed.slice(0, separator) : ''
      const value = separator > 0 ? trimmed.slice(separator + 1) : ''
      if (!key || !value) {
        onError(t('rollouts.badSelectorTerm', { term: trimmed }))
        return null
      }
      selector[key] = value
    }
    return Object.keys(selector).length ? selector : null
  }
  const create = async () => {
    if (!version.trim()) return
    if (targetMode === 'labels') {
      const selector = parseSelector()
      if (!selector) return
      try {
        setBusy(true)
        if (approvalRequired) {
          await api.submitConfigApproval(version.trim(), [], batch, selector)
          toast.success(t('approvals.submitted'))
        } else {
          const rollout = await api.createRollout(version.trim(), [], batch, selector)
          setSelectedId(rollout.rollout_id)
        }
        setBusy(false)
        invalidate()
        void queryClient.invalidateQueries({ queryKey: ['live', 'config-approvals'] })
      } catch (cause) {
        setBusy(false)
        reportMutationFailure(onError, cause)
      }
      return
    }
    if (targets.length === 0) return
    try {
      setBusy(true)
      if (approvalRequired) {
        // The approval policy is enabled: the direct creation route rejects
        // submissions, so publish through the approval queue instead.
        await api.submitConfigApproval(version.trim(), targets, batch)
        toast.success(t('approvals.submitted'))
      } else {
        const rollout = await api.createRollout(version.trim(), targets, batch)
        setSelectedId(rollout.rollout_id)
      }
      setBusy(false)
      invalidate()
      void queryClient.invalidateQueries({ queryKey: ['live', 'config-approvals'] })
    } catch (cause) {
      setBusy(false)
      reportMutationFailure(onError, cause)
    }
  }
  const action = async (id: string, operation: 'pause' | 'resume' | 'cancel' | 'rollback') => {
    const rollbackVersion =
      operation === 'rollback'
        ? ((await prompt({
            title: t('rollouts.rollbackPrompt'),
            label: t('rollouts.configurationVersion'),
            confirmLabel: t('rollouts.rollback'),
          })) ?? undefined)
        : undefined
    if (operation === 'rollback' && !rollbackVersion) return
    try {
      setBusy(true)
      const rollout = await api.rolloutAction(id, operation, rollbackVersion)
      setSelectedId(rollout.rollout_id)
      setBusy(false)
      invalidate()
      toast.success(t('toast.accepted'))
    } catch (cause) {
      setBusy(false)
      reportMutationFailure(onError, cause)
    }
  }
  return (
    <>
      <section className="panel work-pane release-compose">
        <PaneTitle title={t('rollouts.title')}>
          {targetMode === 'nodes' && <small>{t('work.selectTargets', { count: targets.length })}</small>}
        </PaneTitle>
        <div className="release-options">
          {(versionOptions.data?.length ?? 0) > 0 ? (
            <select
              aria-label={t('rollouts.configurationVersion')}
              value={version}
              onChange={(event) => setVersion(event.target.value)}
            >
              <option value="">{t('rollouts.pickVersion')}</option>
              {versionOptions.data?.map((entry) => (
                <option key={entry.id} value={entry.id}>
                  {entry.id}
                </option>
              ))}
            </select>
          ) : (
            <input
              aria-label={t('rollouts.configurationVersion')}
              placeholder={t('rollouts.configurationVersion')}
              value={version}
              onChange={(event) => setVersion(event.target.value)}
            />
          )}
          <select
            aria-label={t('rollouts.batchSizeLabel')}
            value={batch}
            onChange={(event) => setBatch(Number(event.target.value))}
          >
            {[1, 2, 5, 10].map((value) => (
              <option key={value} value={value}>
                {t('rollouts.perBatch', { value })}
              </option>
            ))}
          </select>
          <button
            className="primary-action"
            disabled={
              !canMutate ||
              busy ||
              !version.trim() ||
              (targetMode === 'nodes' ? targets.length === 0 : !labelSelector.trim())
            }
            title={!canMutate ? t('perm.requires', { action: 'manage_rollouts' }) : undefined}
            onClick={() => void create()}
          >
            {approvalRequired ? t('rollouts.submitForApproval') : t('rollouts.create')}
          </button>
        </div>
        <div className="target-tools">
          <select
            aria-label={t('rollouts.targetMode')}
            value={targetMode}
            onChange={(event) => setTargetMode(event.target.value as 'nodes' | 'labels')}
          >
            <option value="nodes">{t('rollouts.targetByNodes')}</option>
            <option value="labels">{t('rollouts.targetByLabels')}</option>
          </select>
          {targetMode === 'nodes' &&
            (nodesQuery.isPending ? (
              <small>{t('common.loading')}</small>
            ) : !nodes.length ? (
              <small>{t(nodesQuery.isError ? 'shell.unavailable' : 'work.noTargets')}</small>
            ) : (
              <div className="node-picker">
                {nodes.map((node) => (
                  <label key={node.id}>
                    <input
                      type="checkbox"
                      checked={targets.includes(node.id)}
                      onChange={(event) =>
                        setTargets((current) =>
                          event.target.checked
                            ? [...current, node.id]
                            : current.filter((id) => id !== node.id),
                        )
                      }
                    />
                    {node.id}
                    <span
                      className={`node-signal ${node.state}`}
                      title={displayName(t, 'console', node.state)}
                    >
                      {displayName(t, 'console', node.state)}
                    </span>
                  </label>
                ))}
              </div>
            ))}
          {targetMode === 'labels' && (
            <>
              <input
                aria-label={t('rollouts.labelSelector')}
                placeholder={t('rollouts.labelSelectorPlaceholder')}
                value={labelSelector}
                onChange={(event) => setLabelSelector(event.target.value)}
              />
              <span>
                {!labelSelector.trim()
                  ? t('rollouts.selectorEmpty')
                  : selectorPreview.isPending || selectorPreview.isPlaceholderData
                    ? t('common.loading')
                    : selectorPreview.isError
                      ? t('shell.unavailable')
                      : t('rollouts.matchedNodes', { count: selectorPreview.data?.items.length ?? 0 })}
              </span>
            </>
          )}
        </div>
        {targetMode === 'labels' && <Note icon="alert">{t('rollouts.selectorResolvedAtCreation')}</Note>}
        {approvalRequired && <Note icon="approvals">{t('approvals.gateEnabled')}</Note>}
      </section>
      <section className="panel work-pane release-history">
        <PaneTitle
          title={t('work.history')}
          count={releasesQuery.data ? t('rollouts.recorded', { count: rollouts.length }) : undefined}
        >
          <SearchBox
            label={t('work.releaseSearch')}
            placeholder={t('work.searchReleases')}
            value={search}
            onChange={setSearch}
          />
        </PaneTitle>
        {releasesQuery.isPending ? (
          <SkeletonRows rows={4} />
        ) : releasesQuery.isError && !releasesQuery.data ? (
          <Blank icon="offline" text={t('shell.unavailable')} />
        ) : visible.length === 0 ? (
          <Blank icon="rollouts" text={t(search ? 'work.noMatch' : 'rollouts.empty')} />
        ) : (
          <>
            <div className="work-columns release-columns" aria-hidden="true">
              <span>{t('work.rollout')}</span>
              <span>{t('work.batches')}</span>
              <span>{t('users.status')}</span>
              <span>{t('work.actor')}</span>
              <span>{t('work.updated')}</span>
            </div>
            {visible.map((item) => (
              <button
                className="release-columns work-row"
                key={item.rollout_id}
                aria-expanded={selectedId === item.rollout_id}
                onClick={() => setSelectedId(selectedId === item.rollout_id ? undefined : item.rollout_id)}
              >
                <span className="release-name">
                  <strong>{item.rollout_id}</strong>
                  <small>{item.config_version_id}</small>
                </span>
                <BatchPosition item={item} />
                <StateBadge state={item.state} />
                <span className="release-actor">{item.actor ?? t('rollouts.unknownActor')}</span>
                <TimeStamp value={item.updated_at_ms} />
                <Glyph name="chevron" size={15} />
              </button>
            ))}
          </>
        )}
      </section>
      {selectedId && !selected && (
        <section className="panel" aria-live="polite">
          {pollError ? <Blank icon="offline" text={pollError} /> : <SkeletonRows rows={3} />}
        </section>
      )}
      {selected && (
        <RolloutDetailPanel
          key={selected.rollout.rollout_id}
          canMutate={canMutate}
          detail={selected}
          pollError={pollError}
          busy={busy}
          onAction={action}
          onClose={() => setSelectedId(undefined)}
        />
      )}
    </>
  )
}

// This shows the ordinal batch, never an inferred percentage of healthy nodes.
function BatchPosition({ item }: { item: Rollout }) {
  const t = useT()
  // C11 (polish-console-fixes): prefer the server-derived denominator
  // (total_batches); the ceil fallback keeps older planes rendering.
  const total =
    item.total_batches ?? (item.batch_size > 0 ? Math.ceil(item.total_targets / item.batch_size) : 0)
  const current = Math.min(total, Math.max(1, item.current_batch + 1))
  return (
    <span className="batch-position">
      <span>
        {total ? t('rollouts.batches', { current, total }) : '—'}{' '}
        <small>{t('work.targetCount', { count: item.total_targets })}</small>
      </span>
      {total > 0 && total <= 16 && (
        <span aria-hidden="true" className={`batch-track ${item.state}`}>
          {Array.from({ length: total }, (_, i) => (
            <i key={i} className={i < current ? 'reached' : ''} />
          ))}
        </span>
      )}
    </span>
  )
}

function RolloutDetailPanel({
  detail,
  pollError,
  busy,
  canMutate,
  onAction,
  onClose,
}: {
  detail: RolloutDetail
  pollError: string
  busy: boolean
  canMutate: boolean
  onAction: (id: string, action: 'pause' | 'resume' | 'cancel' | 'rollback') => void
  onClose: () => void
}) {
  const t = useT()
  const locale = useLocale()
  const pane = useReveal<HTMLElement>(detail.rollout.rollout_id)
  const [audit, setAudit] = useState<AuditRecord[]>()
  const [auditError, setAuditError] = useState(false)
  useEffect(() => {
    let current = true
    void api
      .audit({ resource_id: detail.rollout.rollout_id })
      .then((page) => {
        if (current) setAudit(page.items)
      })
      .catch(() => {
        if (current) setAuditError(true)
      })
    return () => {
      current = false
    }
  }, [detail.rollout.rollout_id])
  // Role gating disables actions; it never hides them (control-plane-console
  // spec: unauthorized entries stay visible with their permission named).
  // Only a terminal rollout has no actions to show at all.
  const terminal = ['converged', 'cancelled', 'rolled_back'].includes(detail.rollout.state)
  const gatedTitle = !canMutate ? t('perm.requires', { action: 'manage_rollouts' }) : undefined
  return (
    <section
      className="panel detail work-pane release-inspect"
      tabIndex={-1}
      ref={pane}
      aria-label={t('rollouts.detailEyebrow')}
    >
      <div className="panel-title">
        <div>
          <span className="eyebrow">{t('rollouts.detailEyebrow')}</span>
          <h3>{detail.rollout.rollout_id}</h3>
        </div>
        <div className="actions">
          <button onClick={onClose}>{t('rollouts.close')}</button>
          {!terminal && (
            <button
              disabled={!canMutate || busy}
              title={gatedTitle}
              onClick={() =>
                onAction(detail.rollout.rollout_id, detail.rollout.state === 'paused' ? 'resume' : 'pause')
              }
            >
              {detail.rollout.state === 'paused' ? t('rollouts.resume') : t('rollouts.pause')}
            </button>
          )}
          {!terminal && (
            <button
              disabled={!canMutate || busy}
              title={gatedTitle}
              onClick={() => onAction(detail.rollout.rollout_id, 'cancel')}
            >
              {t('rollouts.cancel')}
            </button>
          )}
          {!terminal && (
            <button
              disabled={!canMutate || busy}
              title={gatedTitle}
              onClick={() => onAction(detail.rollout.rollout_id, 'rollback')}
            >
              {t('rollouts.rollback')}
            </button>
          )}
        </div>
      </div>
      {pollError && <div className="warning">{t('rollouts.liveProgressPaused', { error: pollError })}</div>}
      <p>
        <strong>{detail.rollout.config_version_id}</strong> ·{' '}
        {t('rollouts.batchSize', { size: detail.rollout.batch_size })} ·{' '}
        <StateBadge state={detail.rollout.state} />
      </p>
      <div className="table">
        {detail.targets.map((target) => (
          <div className="rollout-target" key={target.node_id}>
            <strong>{target.node_id}</strong>
            <span className={`state state-dot ${target.state}`}>
              {locale === 'en' ? target.state : displayName(t, 'console', target.state)}
            </span>
            <small>
              {target.observed_config_version ?? t('rollouts.targetNotObserved')}
              {/* C11 (polish-console-fixes): failed targets fold their full
                  error behind a details panel with a link into that node's
                  complete event history. */}
              {target.error && (
                <details className="target-error">
                  <summary>{t('rollouts.targetFailed')}</summary>
                  <pre>{target.error}</pre>
                  <a href={`/events?node_id=${encodeURIComponent(target.node_id)}`}>
                    {t('rollouts.openEvents')}
                  </a>
                </details>
              )}
            </small>
          </div>
        ))}
      </div>
      <h4>{t('rollouts.auditHistory')}</h4>
      {auditError ? (
        <Blank icon="offline" text={t('shell.unavailable')} />
      ) : !audit ? (
        <SkeletonRows rows={2} />
      ) : audit.length ? (
        audit.map((item) => (
          <div className="event-row" key={item.event_id}>
            <strong>{item.action}</strong>
            <span>
              {item.outcome} · {item.actor ?? t('rollouts.unknownActor')}
            </span>
            <small>{formatTime(item.occurred_at_ms)}</small>
          </div>
        ))
      ) : (
        <p className="empty">{t('rollouts.noAuditRecords')}</p>
      )}
    </section>
  )
}
