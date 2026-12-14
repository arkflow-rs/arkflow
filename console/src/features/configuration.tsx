import { useEffect, useRef, useState } from 'react'
import { useQuery, useQueryClient } from '@tanstack/react-query'
import { toast } from 'sonner'
import { parse as parseYaml, stringify as stringifyYaml } from 'yaml'
import { api, errorMessage, formatTime, resolveDiff, resolveValidation, waitForOperation } from '../api'
import type { ConfigCandidate, ConfigDiff, ConfigIssue, ControlNode } from '../api'
import { Glyph } from './console-icons'
import { Blank, SkeletonRows, StateBadge, TimeStamp } from './shared'
import { Note, PaneTitle, SearchBox } from './workbench'
import { useT } from '../i18n'
import { useMutationFailure, useSystem } from '../queries'
import { useConfirm } from './confirm'
import { useCopilot } from './copilot'
import { ConfigEditor } from './config-editor'
import { unifiedDiff } from './shared'

export function convertConfiguration(
  content: string,
  from: ConfigCandidate['format'],
  to: ConfigCandidate['format'],
): string {
  if (from === to) return content
  if (from !== 'yaml' && from !== 'json')
    throw new Error(`${from.toUpperCase()} conversion is not available in the console`)
  const value = parseYaml(content)
  if (to === 'json') return JSON.stringify(value, null, 2)
  return stringifyYaml(value)
}

export function Configuration({
  onError,
  nodeId,
  nodes = [],
  nodesPending = false,
  nodesUnavailable = false,
  onSelectNode,
  canMutate = true,
}: {
  onError: (message: string) => void
  nodeId?: string
  nodes?: ControlNode[]
  nodesPending?: boolean
  nodesUnavailable?: boolean
  onSelectNode?: (id: string) => void
  canMutate?: boolean
}) {
  const t = useT()
  const queryClient = useQueryClient()
  const reportMutationFailure = useMutationFailure()
  const confirm = useConfirm()
  const copilot = useCopilot()
  // Hub deployments manage configuration per node; there is no fleet-wide
  // draft or active config to load until a node is selected. The mode stays
  // undetermined until /system settles, so a slow first load cannot briefly
  // fire the local-mode (fleet-global) endpoints against a Hub.
  const systemQuery = useSystem()
  const systemKnown = !systemQuery.isPending
  const isHub = systemQuery.data?.id === 'arkflow-control-hub'
  const fleetMode = systemKnown && Boolean(isHub) && !nodeId
  // Static config resources: never polled and never invalidated by the SSE
  // live-key sweep, so an open draft is only re-synced on nodeId change or
  // after an explicit publish/rollback.
  const draftQuery = useQuery({
    queryKey: ['config-draft', nodeId ?? null],
    // C3 (polish-console-fixes): a 204 (no draft yet) is a NORMAL empty
    // state, not an error — React Query rejects `undefined` data, so the
    // query normalizes it to `null` and the UI renders「尚无草稿」instead of
    // surfacing an internal error banner on a fresh install.
    queryFn: async () => (await api.draft()) ?? null,
    staleTime: Infinity,
    enabled: systemKnown && !nodeId && !isHub,
  })
  const configQuery = useQuery({
    queryKey: ['config', nodeId ?? null],
    queryFn: () => api.config(nodeId),
    staleTime: Infinity,
    enabled: systemKnown && !fleetMode,
  })
  const versionsQuery = useQuery({
    queryKey: ['config-versions', nodeId ?? null],
    queryFn: () => api.versions(nodeId),
    staleTime: Infinity,
    enabled: systemKnown && !fleetMode,
  })
  const [nodeFilter, setNodeFilter] = useState('')
  const [content, setContent] = useState('streams: []\n')
  const [format, setFormat] = useState<ConfigCandidate['format']>('yaml')
  const [issues, setIssues] = useState<ConfigIssue[]>([])
  const [validatedCandidate, setValidatedCandidate] = useState<string>()
  const [saved, setSaved] = useState('')
  const [savedFormat, setSavedFormat] = useState<ConfigCandidate['format']>('yaml')
  const [busy, setBusy] = useState('')
  const [validating, setValidating] = useState(false)
  const [diff, setDiff] = useState<ConfigDiff>()
  const [editable, setEditable] = useState(false)
  const [activeSnapshot, setActiveSnapshot] = useState(false)
  const [showProposalDiff, setShowProposalDiff] = useState(false)
  const proposalLoadedForNodeRef = useRef<string | null>(null)
  const validationTokenRef = useRef({ nodeId: nodeId ?? '', generation: 0 })
  useEffect(() => {
    proposalLoadedForNodeRef.current = null
    validationTokenRef.current = {
      nodeId: nodeId ?? '',
      generation: validationTokenRef.current.generation + 1,
    }
    // eslint-disable-next-line react-hooks/set-state-in-effect -- clear prior node edits and validation before new node snapshot/proposal hydrates
    setBusy('')
    setValidating(false)
    setEditable(false)
    setShowProposalDiff(false)
    setIssues([])
    setValidatedCandidate(undefined)
    setDiff(undefined)
  }, [nodeId])
  const versions = versionsQuery.data ?? []
  const candidate = { format, content }
  const identity = `${format}\u0000${content}`
  const dirty = content !== saved || format !== savedFormat
  const validated = editable && (isHub || !dirty) && validatedCandidate === identity && issues.length === 0
  useEffect(() => {
    if (configQuery.data === undefined) return
    // A global draft loads independently of the config; wait for it to settle
    // so its arrival cannot be transiently treated as "no draft", and report
    // a draft-load failure instead of silently showing the active snapshot.
    const draftRelevant = !nodeId && !isHub
    if (draftRelevant && draftQuery.isPending) return
    if (draftRelevant && draftQuery.isError) {
      onError(errorMessage(draftQuery.error))
      return
    }
    // Older engines can return an empty object for “no draft”. Never turn
    // that into an editable candidate or label it as saved content.
    const draft =
      draftRelevant &&
      typeof draftQuery.data?.content === 'string' &&
      ['yaml', 'json', 'toml'].includes(draftQuery.data.format)
        ? draftQuery.data
        : undefined
    const next = draft ?? { format: 'json' as const, content: JSON.stringify(configQuery.data, null, 2) }
    // If a Copilot proposal already hydrated the editor for this node before
    // the active snapshot request settled, keep the proposal candidate intact
    // and only update the saved baseline used for diff comparison.
    // eslint-disable-next-line react-hooks/set-state-in-effect
    setSaved(next.content)
    setSavedFormat(next.format)
    const pendingMatchesNode =
      Boolean(copilot.pendingConfigProposal) &&
      (!copilot.pendingConfigProposal?.proposal.node_id ||
        copilot.pendingConfigProposal.proposal.node_id === (nodeId ?? ''))
    if (proposalLoadedForNodeRef.current === (nodeId ?? '') || pendingMatchesNode) {
      return
    }
    validationTokenRef.current = {
      nodeId: nodeId ?? '',
      generation: validationTokenRef.current.generation + 1,
    }
    setContent(next.content)
    setFormat(next.format)
    setEditable(Boolean(draft))
    setActiveSnapshot(!draft)
    setShowProposalDiff(false)
    setIssues([])
    setValidatedCandidate(undefined)
  }, [
    configQuery.data,
    draftQuery.data,
    draftQuery.isPending,
    draftQuery.isError,
    draftQuery.error,
    isHub,
    nodeId,
    onError,
    copilot.pendingConfigProposal,
  ])

  const pendingProposal = copilot.pendingConfigProposal
  useEffect(() => {
    if (!pendingProposal || !systemKnown || fleetMode) return
    const targetNode = pendingProposal.proposal.node_id
    if (targetNode && targetNode !== (nodeId ?? '')) return
    proposalLoadedForNodeRef.current = nodeId ?? ''
    validationTokenRef.current = {
      nodeId: nodeId ?? '',
      generation: validationTokenRef.current.generation + 1,
    }
    // eslint-disable-next-line react-hooks/set-state-in-effect -- consuming an explicit Copilot proposal into local candidate state
    setFormat(pendingProposal.proposal.format)
    setContent(pendingProposal.proposal.content)
    setEditable(true)
    setActiveSnapshot(false)
    setShowProposalDiff(true)
    setIssues([])
    setValidatedCandidate(undefined)
    setValidating(false)
    toast.success(t('copilot.proposalLoaded'))
    copilot.consumeConfigProposal(pendingProposal.id)
  }, [pendingProposal, systemKnown, fleetMode, nodeId, copilot, t])
  const reload = async () => {
    proposalLoadedForNodeRef.current = null
    await queryClient.invalidateQueries({ queryKey: ['config'] })
    await queryClient.invalidateQueries({ queryKey: ['config-draft'] })
    await queryClient.invalidateQueries({ queryKey: ['config-versions'] })
  }
  const run = async (label: string, action: () => Promise<unknown>) => {
    try {
      setBusy(label)
      await action()
      setBusy('')
      return true
    } catch (cause) {
      setBusy('')
      reportMutationFailure(onError, cause)
      return false
    }
  }
  const validate = () => {
    const reqNode = nodeId ?? ''
    const reqGen = validationTokenRef.current.generation
    const isCurrent = () =>
      validationTokenRef.current.nodeId === reqNode && validationTokenRef.current.generation === reqGen
    void (async () => {
      try {
        setValidating(true)
        const report = await resolveValidation(candidate, nodeId)
        if (!isCurrent()) return
        setIssues(report.errors)
        setValidatedCandidate(report.valid ? identity : undefined)
        setValidating(false)
      } catch (cause) {
        if (!isCurrent()) return
        setValidating(false)
        reportMutationFailure(onError, cause)
      }
    })()
  }
  const busyLabel = validating ? t('config.busyValidating') : busy
  const isBusy = Boolean(busy || validating)
  const saveDraft = () =>
    void run(t('config.busySavingDraft'), async () => {
      await api.saveDraft(candidate)
      setSaved(content)
      setSavedFormat(format)
      setEditable(true)
      setActiveSnapshot(false)
      setValidatedCandidate(undefined)
    })
  // C9 (polish-console-fixes):「发布」is the only primary button and it
  // ALWAYS passes through a diff preview against the running active config
  // before the apply request is sent.
  const [publishPreview, setPublishPreview] = useState<string[] | null>(null)
  const publish = () => {
    if (!canMutate) return
    try {
      const before = JSON.stringify(configQuery.data ?? {}, null, 2)
      const after = format === 'json' ? content : convertConfiguration(content, format, 'json')
      setPublishPreview(unifiedDiff(before, after))
    } catch (cause) {
      onError(
        t('common.actionFailed', { object: t('config.title'), action: t('config.diffPreview') }) +
          ` · ${cause instanceof Error ? cause.message : String(cause)}`,
      )
    }
  }
  const confirmPublish = () =>
    void run(t('config.busyPublishing'), async () => {
      if (!canMutate) return
      const operation = await api.applyConfig(candidate, nodeId)
      await waitForOperation(operation.id)
      await reload()
      toast.success(t('toast.accepted'))
    })
  const rollback = async (id: string) => {
    if (!canMutate) return
    if (
      !(await confirm({
        title: t('config.confirmRollback', { id }),
        confirmLabel: t('config.rollback'),
      }))
    )
      return
    await run(t('config.busyRollingBack'), async () => {
      const operation = await api.rollback(id, nodeId)
      await waitForOperation(operation.id)
      await reload()
      toast.success(t('toast.accepted'))
    })
  }
  // Newest-first ordering with a deterministic tiebreaker; the default diff
  // baseline of a version is its DIRECT predecessor, not an arbitrary other
  // version. Guarded against non-array payloads (paged/error shapes).
  const orderedVersions = (Array.isArray(versions) ? [...versions] : []).sort(
    (a, b) => b.created_at_ms - a.created_at_ms || (a.id < b.id ? 1 : -1),
  )
  const predecessorOf = (id: string): string | undefined => {
    const index = orderedVersions.findIndex((version) => version.id === id)
    // Not found (-1) has no predecessor — falling through would index [0]
    // and diff against the NEWEST version.
    if (index < 0) return undefined
    return orderedVersions[index + 1]?.id
  }
  const compare = async (id: string) => {
    const to = predecessorOf(id)
    if (!to) return
    await run(t('config.busyComparing'), async () => setDiff(await resolveDiff(id, to, nodeId)))
  }
  const changeFormat = (next: ConfigCandidate['format']) => {
    if (next === format) return
    try {
      const converted = convertConfiguration(content, format, next)
      validationTokenRef.current = {
        nodeId: nodeId ?? '',
        generation: validationTokenRef.current.generation + 1,
      }
      setFormat(next)
      setContent(converted)
      setIssues([])
      setValidatedCandidate(undefined)
    } catch (cause) {
      setIssues([
        {
          path: 'document',
          message: t('config.cannotConvert', {
            message: cause instanceof Error ? cause.message : String(cause),
          }),
        },
      ])
    }
  }
  // Mode undetermined (first /system fetch): hold the neutral state rather
  // than flashing an editable local-mode draft against a Hub.
  if (!systemKnown) {
    return (
      <section className="panel config">
        <div className="panel-title">
          <div>
            <h3>{t('config.title')}</h3>
            <small>{t('common.loading')}</small>
          </div>
        </div>
        <p className="empty">{t('common.loading')}</p>
      </section>
    )
  }
  // Hub mode without a selected node: configuration is node-scoped, so say
  // so instead of surfacing the fleet-wide 404s as load errors.
  if (fleetMode) {
    const matches = nodes.filter((node) =>
      [node.id, ...Object.entries(node.labels ?? {}).map(([key, value]) => key + '=' + value)]
        .join(' ')
        .toLowerCase()
        .includes(nodeFilter.trim().toLowerCase()),
    )
    return (
      <section className="panel work-pane config-choice">
        <PaneTitle
          title={t('work.chooseNode')}
          count={!nodesPending && !nodesUnavailable ? t('list.total', { count: matches.length }) : undefined}
        >
          {onSelectNode && (
            <SearchBox label={t('work.nodeSearch')} value={nodeFilter} onChange={setNodeFilter} />
          )}
        </PaneTitle>
        <Note icon="configuration">
          {pendingProposal ? t('copilot.selectNodeFirst') : t('config.hubFleetNotice')}
        </Note>
        {!onSelectNode ? (
          <p className="empty">{t('config.hubSelectNode')}</p>
        ) : nodesPending ? (
          <SkeletonRows rows={4} />
        ) : nodesUnavailable ? (
          <Blank icon="offline" text={t('shell.unavailable')} />
        ) : !matches.length ? (
          <Blank icon="node" text={t(nodes.length ? 'work.noMatch' : 'work.noNodes')} />
        ) : (
          <>
            <div className="work-columns node-columns" aria-hidden="true">
              <span>{t('work.node')}</span>
              <span>{t('users.status')}</span>
              <span>{t('work.streams')}</span>
              <span>{t('work.lastSeen')}</span>
              <span>{t('work.readConfig')}</span>
            </div>
            {matches.map((node) => (
              <button key={node.id} className="work-row node-columns" onClick={() => onSelectNode(node.id)}>
                <span className="config-node">
                  <Glyph name="node" size={19} />
                  <span>
                    <strong>{node.id}</strong>
                    <small>{node.version}</small>
                  </span>
                </span>
                <StateBadge state={node.state} />
                <span className="config-streams">
                  {t('work.streams')} · {node.streams_total}
                </span>
                <TimeStamp value={node.last_seen_at_ms} />
                <span className="inspect-link">
                  {t('work.readConfig')} <Glyph name="chevron" size={15} />
                </span>
              </button>
            ))}
          </>
        )}
      </section>
    )
  }
  const usesDraft = !isHub && !nodeId
  const loading = configQuery.isPending || (usesDraft && draftQuery.isPending)
  const unavailable = (configQuery.isError && !configQuery.data) || (usesDraft && draftQuery.isError)
  if ((loading || unavailable) && !showProposalDiff) {
    return (
      <section className="panel work-pane config">
        <PaneTitle title={t('config.title')} />
        {loading ? (
          <SkeletonRows rows={5} />
        ) : (
          <Blank
            icon="offline"
            text={t('shell.unavailable')}
            hint={errorMessage(configQuery.error ?? draftQuery.error)}
          />
        )}
      </section>
    )
  }
  return (
    <section className="panel work-pane config config-space">
      <div className="panel-title pane-title">
        <div className="pane-name">
          <h3>{nodeId || t('work.document')}</h3>
          {activeSnapshot && (
            <small className="read-only">
              <Glyph name="lock" size={13} />
              {t('config.activeRedacted')} · {t('config.noDraft')}
            </small>
          )}
        </div>
        <div className="actions">
          {copilot.enabled && (
            <button
              type="button"
              disabled={!canMutate || isBusy}
              title={!canMutate ? t('copilot.requiresConfigure') : undefined}
              onClick={() =>
                copilot.openWithContext({
                  page: '/configuration',
                  node_id: nodeId,
                  draft_format: format,
                  draft_content: content,
                  error_summary: issues.length
                    ? issues.map((i) => `${i.path}: ${i.message}`).join('\n')
                    : undefined,
                })
              }
            >
              {t('copilot.aiGenerate')}
            </button>
          )}
          <select
            aria-label={t('config.formatLabel')}
            value={format}
            disabled={!editable || isBusy}
            onChange={(event) => changeFormat(event.target.value as ConfigCandidate['format'])}
          >
            <option value="yaml">YAML</option>
            <option value="json">JSON</option>
          </select>
          {/* C3 (polish-console-fixes): one action unlocks a fresh install —
              the hydrated active config becomes the draft, editable = true. */}
          {activeSnapshot && !isHub && (
            <button disabled={!canMutate || isBusy} onClick={saveDraft} data-testid="create-draft">
              {t('config.createFromActive')}
            </button>
          )}
          <button disabled={!editable || !dirty || isBusy || isHub} onClick={saveDraft}>
            {t('config.saveDraft')}
          </button>
          <button disabled={!editable || isBusy} onClick={validate}>
            {t('config.validate')}
          </button>
          <button
            className="primary-action"
            disabled={!validated || !canMutate || isBusy}
            title={!canMutate ? t('perm.requires', { action: 'configure' }) : undefined}
            onClick={publish}
          >
            {t('config.publish')}
          </button>
        </div>
      </div>
      {isHub && editable && (
        <div className="copilot-diff-bar">
          <button type="button" onClick={() => setShowProposalDiff((prev) => !prev)}>
            {showProposalDiff ? t('copilot.hideDiff') : t('copilot.configPreviewDiff')}
          </button>
          {showProposalDiff && (
            <div className="copilot-diff-grid" data-testid="copilot-config-diff">
              <pre>{saved}</pre>
              <pre>{content}</pre>
            </div>
          )}
        </div>
      )}
      {publishPreview && (
        <div className="publish-preview" data-testid="publish-preview" role="dialog" aria-modal="true">
          <h4>{t('config.publishPreviewTitle')}</h4>
          <pre className="unified-diff">
            {publishPreview.map((line, index) => (
              <div
                key={index}
                className={line.startsWith('+') ? 'diff-add' : line.startsWith('-') ? 'diff-del' : 'diff-ctx'}
              >
                {line}
              </div>
            ))}
          </pre>
          <div className="actions">
            <button onClick={() => setPublishPreview(null)}>{t('common.cancel')}</button>
            <button className="primary" disabled={isBusy} onClick={confirmPublish}>
              {t('config.publish')}
            </button>
          </div>
        </div>
      )}
      <div className="config-grid">
        <div className="config-code">
          <div className="file-caption">
            <span>
              <Glyph name="code" /> {format.toUpperCase()}
            </span>
            <small>{t('work.lines', { count: content.split('\n').length })}</small>
          </div>
          {/* C9 (polish-console-fixes): CodeMirror 6 — syntax highlighting,
              line numbers, undo history; theme rides the console tokens. */}
          <ConfigEditor
            value={content}
            format={format}
            readOnly={!editable || isBusy}
            onChange={(next) => {
              validationTokenRef.current = {
                nodeId: nodeId ?? '',
                generation: validationTokenRef.current.generation + 1,
              }
              setContent(next)
              setIssues([])
              setValidatedCandidate(undefined)
            }}
          />
          {!activeSnapshot && (
            <div className="config-status" role="status">
              {dirty ? t('config.unsavedDraft') : t('config.draftSaved')}
              {busyLabel
                ? ' · ' + busyLabel
                : validated
                  ? ' · ' + t('work.ready')
                  : t('config.validateBeforePublish')}
            </div>
          )}
        </div>
        <div className="config-versions">
          <h4>
            <Glyph name="history" size={16} />
            {t('config.versionHistory')}
          </h4>
          {versionsQuery.isPending ? (
            <SkeletonRows rows={3} />
          ) : versionsQuery.isError ? (
            <Blank icon="offline" text={t('shell.unavailable')} />
          ) : orderedVersions.length === 0 ? (
            <Blank icon="history" text={t('work.noHistory')} />
          ) : (
            orderedVersions.map((version) => (
              <div className="version" key={version.id}>
                <span>
                  <strong>{version.id}</strong>
                  <span className="file-format">{version.format?.toUpperCase() ?? '—'}</span>
                  <small>{formatTime(version.created_at_ms)}</small>
                </span>
                <div className="actions">
                  <button
                    disabled={!predecessorOf(version.id) || isBusy}
                    title={!predecessorOf(version.id) ? t('config.noPredecessor') : undefined}
                    onClick={() => void compare(version.id)}
                  >
                    {t('config.compare')}
                  </button>
                  <button
                    disabled={!canMutate || isBusy}
                    title={!canMutate ? t('perm.requires', { action: 'configure' }) : undefined}
                    onClick={() => void rollback(version.id)}
                  >
                    {t('config.rollback')}
                  </button>
                </div>
              </div>
            ))
          )}
        </div>
      </div>
      {issues.length > 0 && (
        <div className="validation">
          <strong>{t('config.validationIssues', { count: issues.length })}</strong>
          {issues.map((issue, index) => (
            <p key={index}>
              <strong>{issue.path || t('config.document')}</strong>: {issue.message}
            </p>
          ))}
        </div>
      )}
      {diff && (
        <div className="validation">
          <strong>{t('config.comparing', { from: diff.from, to: diff.to })}</strong>
          <p>
            {diff.changed ? t('config.contentDiffers') : t('config.noContentChanges')}{' '}
            {t('config.formats', {
              from: diff.from_format ?? t('common.unknown'),
              to: diff.to_format ?? t('common.unknown'),
            })}
          </p>
          <button onClick={() => setDiff(undefined)}>{t('common.close')}</button>
        </div>
      )}
    </section>
  )
}
