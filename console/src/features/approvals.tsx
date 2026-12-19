import { useState } from 'react'
import { useQueryClient } from '@tanstack/react-query'
import { toast } from 'sonner'
import { api, ConfigApproval, formatTime } from '../api'
import { useT } from '../i18n'
import { useConfirm, usePrompt } from './confirm'
import { useConfigApprovals, useMutationFailure } from '../queries'
import { Blank, SkeletonRows, StateBadge } from './shared'
import { Glyph } from './console-icons'
import { PaneTitle } from './workbench'

/// The approval queue: pending requests first with approve/reject actions,
/// decided/expired history below. Resubmission of a rejected request
/// pre-fills the rollouts page state through a URL hand-off (the new
/// request gets a fresh id; the old record is immutable).
type ApprovalsProps = {
  onError: (message: string) => void
  /** Decide pending requests, enforced as `approve_rollouts`. */
  canMutate?: boolean
  /** Resubmit a rejected request: a submission, which the Hub enforces as
   * `manage_rollouts` (not the approval decision's `approve_rollouts`). */
  canSubmit?: boolean
}

export function Approvals({ onError, canMutate = true, canSubmit = true }: ApprovalsProps) {
  const t = useT()
  const queryClient = useQueryClient()
  const reportMutationFailure = useMutationFailure()
  const confirm = useConfirm()
  const prompt = usePrompt()
  const pending = useConfigApprovals('pending')
  const all = useConfigApprovals()
  const [busy, setBusy] = useState(false)
  const [filter, setFilter] = useState<'pending' | 'all'>('pending')
  const current = filter === 'pending' ? pending : all
  const shown = current.data?.items ?? []
  const invalidate = () => {
    void queryClient.invalidateQueries({ queryKey: ['live', 'config-approvals'] })
    void queryClient.invalidateQueries({ queryKey: ['live', 'rollouts'] })
  }
  const decide = async (id: string, decision: 'approve' | 'reject') => {
    // Approving publishes the pinned configuration to the fleet: confirm
    // before acting. Rejecting asks for a reason recorded in the audit.
    const confirmed =
      decision === 'approve'
        ? await confirm({
            title: t('approvals.approveConfirmTitle', { id }),
            body: t('approvals.approveConfirmBody'),
            confirmLabel: t('approvals.approve'),
          })
        : true
    if (!confirmed) return
    const note =
      decision === 'reject'
        ? ((await prompt({
            title: t('approvals.rejectPromptTitle', { id }),
            label: t('approvals.rejectNoteLabel'),
            confirmLabel: t('approvals.reject'),
          })) ?? undefined)
        : undefined
    if (decision === 'reject' && note === undefined) return
    try {
      setBusy(true)
      await api.decideConfigApproval(id, decision, note)
      setBusy(false)
      invalidate()
      toast.success(t('toast.accepted'))
    } catch (cause) {
      setBusy(false)
      reportMutationFailure(onError, cause)
    }
  }
  const resubmit = async (request: ConfigApproval) => {
    try {
      setBusy(true)
      await api.submitConfigApproval(request.config_version_id, request.targets, request.batch_size)
      setBusy(false)
      invalidate()
      toast.success(t('approvals.submitted'))
    } catch (cause) {
      setBusy(false)
      reportMutationFailure(onError, cause)
    }
  }
  return (
    <section className="panel work-pane approvals">
      <PaneTitle
        title={t('approvals.title')}
        count={current.data ? t('list.total', { count: shown.length }) : undefined}
      >
        <div className="work-switch">
          <button aria-pressed={filter === 'pending'} onClick={() => setFilter('pending')}>
            {t('approvals.pending')}
          </button>
          <button aria-pressed={filter === 'all'} onClick={() => setFilter('all')}>
            {t('approvals.all')}
          </button>
        </div>
      </PaneTitle>
      {current.isPending ? (
        <SkeletonRows rows={4} />
      ) : current.isError && !current.data ? (
        <Blank icon="offline" text={t('shell.unavailable')} />
      ) : shown.length === 0 ? (
        <Blank icon="approvals" text={t('approvals.empty')} />
      ) : (
        <div className="review-list">
          {shown.map((request) => (
            <article className="review-card" key={request.request_id}>
              <div className="review-main">
                <div className="review-name">
                  <span className="review-icon">
                    <Glyph name="approvals" />
                  </span>
                  <strong>{request.config_version_id}</strong>
                  <small>{request.request_id}</small>
                  {request.status === 'pending' ? (
                    <span className="state state-dot pending">{t('work.reviewPending')}</span>
                  ) : (
                    <StateBadge state={request.status} />
                  )}{' '}
                </div>
                <div className="review-who">
                  <span>
                    <Glyph name="users" size={14} />
                    {t('work.requester')} · {request.requester_id}
                  </span>
                  <span>
                    <Glyph name="clock" size={14} />
                    {formatTime(request.created_at_ms)}
                  </span>
                  {request.status === 'pending' && request.expires_at_ms > 0 && (
                    <span>{t('approvals.expires', { time: formatTime(request.expires_at_ms) })}</span>
                  )}
                </div>
                <div className="review-targets">
                  <small>
                    {t('work.targets')} · {request.targets.length}
                  </small>
                  {request.targets.map((node) => (
                    <code key={node}>{node}</code>
                  ))}
                  <small>{t('rollouts.batchSize', { size: request.batch_size })}</small>
                </div>
                {request.failure_note && (
                  <small className="error-text">
                    {t('approvals.failureNote', { note: request.failure_note })}
                  </small>
                )}
                {(request.correlation_id || request.approver_id || request.decided_at_ms) && (
                  <details>
                    <summary>{t('work.requestTrace')}</summary>
                    <div className="receipt-meta">
                      {request.approver_id && (
                        <span>{t('work.approvedBy', { actor: request.approver_id })}</span>
                      )}
                      {request.decided_at_ms && <span>{formatTime(request.decided_at_ms)}</span>}
                      {request.correlation_id && (
                        <span>
                          {t('events.filterCorrelationId')}: {request.correlation_id}
                        </span>
                      )}
                    </div>
                  </details>
                )}
              </div>
              {request.status === 'pending' && (
                <div className="actions">
                  <button
                    className="primary-action"
                    disabled={!canMutate || busy}
                    title={!canMutate ? t('perm.requires', { action: 'approve_rollouts' }) : undefined}
                    onClick={() => void decide(request.request_id, 'approve')}
                  >
                    {t('approvals.approve')}
                  </button>
                  <button
                    disabled={!canMutate || busy}
                    title={!canMutate ? t('perm.requires', { action: 'approve_rollouts' }) : undefined}
                    onClick={() => void decide(request.request_id, 'reject')}
                  >
                    {t('approvals.reject')}
                  </button>
                </div>
              )}
              {request.status === 'rejected' && (
                <div className="actions">
                  <button
                    disabled={!canSubmit || busy}
                    title={!canSubmit ? t('perm.requires', { action: 'manage_rollouts' }) : undefined}
                    onClick={() => void resubmit(request)}
                  >
                    {t('approvals.resubmit')}
                  </button>
                </div>
              )}
              {request.status === 'approved' && request.rollout_id && (
                <small>{t('approvals.createdRollout', { id: request.rollout_id })}</small>
              )}
            </article>
          ))}
        </div>
      )}
    </section>
  )
}
