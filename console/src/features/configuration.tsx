import { useEffect, useRef, useState } from 'react'
import { useQuery, useQueryClient } from '@tanstack/react-query'
import { toast } from 'sonner'
import { isAlias, isMap, isScalar, parseDocument, stringify as stringifyYaml, visit } from 'yaml'
import type { Node, YAMLMap } from 'yaml'
import { api, errorMessage, formatTime, resolveDiff, resolveValidation, waitForConfigChange } from '../api'
import type { ApiError, ConfigCandidate, ConfigDiff, ConfigIssue, ControlNode } from '../api'
import { Glyph } from './console-icons'
import { Blank, SkeletonRows, StateBadge, TimeStamp } from './shared'
import { Note, PaneTitle, SearchBox } from './workbench'
import { currentLocale, translate, useT } from '../i18n'
import { useMutationFailure, useSystem } from '../queries'
import { hubModeFor } from '../permissions'
import { useConfirm } from './confirm'
import { useCopilot } from './copilot'
import { HubCandidateActions } from './config-candidate'
import { candidateRedactionIssue } from './config-redaction'

export function convertConfiguration(
  content: string,
  from: ConfigCandidate['format'],
  to: ConfigCandidate['format'],
): string {
  if (from === to) return content
  if (from !== 'yaml' && from !== 'json')
    throw new Error(`${from.toUpperCase()} conversion is not available in the console`)
  // Keep integer scalars exact until their destination format is known.
  const document = parseDocument(content, { intAsBigInt: true })
  if (document.errors.length) throw document.errors[0]
  const anchors = new Map<string, Node>()
  const keysByMap = new WeakMap<YAMLMap, Set<string>>()
  visit(document, {
    Value(_key, node) {
      // BigInt has no signed zero. Recover it from the original integer token.
      if (isScalar(node) && node.value === 0n && node.source?.startsWith('-')) node.value = -0
      // YAML aliases refer to the most recent preceding declaration of that name.
      if (to === 'json' && node.anchor) anchors.set(node.anchor, node)
    },
    Pair(_key, pair, path) {
      if (to !== 'json') return
      const map = path[path.length - 1]
      if (!isMap(map)) return
      // YAML's merge directive inserts defaults, not a destination property.
      // The parser sets this hook on the directive, but not on a quoted "<<".
      if (isScalar(pair.key) && pair.key.addToJSMap) return
      const key = isAlias(pair.key) ? anchors.get(pair.key.source) : pair.key
      if (key !== null && !isScalar(key)) throw new Error(translate(currentLocale(), 'config.invalidJsonKey'))
      const name = String(key?.value ?? '')
      const keys = keysByMap.get(map)
      if (!keys) keysByMap.set(map, new Set([name]))
      else {
        if (keys.has(name)) throw new Error(translate(currentLocale(), 'config.invalidJsonKey'))
        keys.add(name)
      }
    },
  })
  const value = document.toJS()
  if (to === 'json') {
    return JSON.stringify(
      value,
      (_key, item: unknown) => {
        if (Object.is(item, -0)) throw new Error(translate(currentLocale(), 'config.negativeZero'))
        if (typeof item === 'number' && !Number.isFinite(item))
          throw new Error(translate(currentLocale(), 'config.nonFiniteNumber'))
        if (typeof item !== 'bigint') return item
        const number = Number(item)
        if (!Number.isSafeInteger(number)) throw new Error(translate(currentLocale(), 'config.unsafeInteger'))
        return number
      },
      2,
    )
  }
  return stringifyYaml(value)
}

type ConfigurationProps = {
  onError: (message: string) => void
  nodeId?: string
  nodes?: ControlNode[]
  nodesPending?: boolean
  nodesUnavailable?: boolean
  onSelectNode?: (id: string) => void
  onUnsavedNodeCandidate?: (node: string | null) => void
  canMutate?: boolean
}

export function Configuration(props: ConfigurationProps) {
  // Each visit gets its own editor and in-flight state. A request started on
  // A must not render under B, or under a new visit to A after A → B → A.
  return <ConfigurationPane key={props.nodeId ?? ''} {...props} />
}

function ConfigurationPane({
  onError,
  nodeId,
  nodes = [],
  nodesPending = false,
  nodesUnavailable = false,
  onSelectNode,
  onUnsavedNodeCandidate,
  canMutate = true,
}: ConfigurationProps) {
  const t = useT()
  const queryClient = useQueryClient()
  const reportMutationFailure = useMutationFailure()
  const confirm = useConfirm()
  const copilot = useCopilot()
  const editor = useRef<HTMLTextAreaElement>(null)
  const publishButton = useRef<HTMLButtonElement>(null)
  // Hub deployments manage configuration per node; there is no fleet-wide
  // draft or active config to load until a node is selected. The mode stays
  // undetermined until /system settles, so a slow first load cannot briefly
  // fire the local-mode (fleet-global) endpoints against a Hub.
  const systemQuery = useSystem()
  const systemKnown = Boolean(systemQuery.data)
  const isHub = hubModeFor(systemQuery.data)
  const fleetMode = systemKnown && Boolean(isHub) && !nodeId
  // Configuration is not polled by SSE. Re-read when revisiting a Hub node
  // or when the user explicitly refreshes; never refetch the local draft on
  // a fleet refresh.
  const draftQuery = useQuery({
    queryKey: ['config-draft', nodeId ?? null],
    queryFn: api.draft,
    staleTime: Infinity,
    enabled: systemKnown && !nodeId && !isHub,
  })
  const configQuery = useQuery({
    queryKey: ['config', nodeId ?? null],
    queryFn: () => api.config(nodeId),
    staleTime: Infinity,
    refetchOnMount: nodeId ? 'always' : undefined,
    enabled: systemKnown && !fleetMode,
  })
  const versionsQuery = useQuery({
    queryKey: ['config-versions', nodeId ?? null],
    queryFn: () => api.versions(nodeId),
    staleTime: Infinity,
    refetchOnMount: nodeId ? 'always' : undefined,
    enabled: systemKnown && !fleetMode,
  })
  const publicationsQuery = useQuery({
    queryKey: ['config-publications', nodeId ?? null],
    queryFn: () => api.configRollbackHistory(nodeId!),
    staleTime: Infinity,
    refetchOnMount: 'always',
    enabled: systemKnown && Boolean(isHub && nodeId),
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
  const [awaitingReadback, setAwaitingReadback] = useState(false)
  const [showProposalDiff, setShowProposalDiff] = useState(false)
  const proposalLoadedForNodeRef = useRef<string | null>(null)
  const validationTokenRef = useRef({ nodeId: nodeId ?? '', generation: 0 })
  const active = useRef(true)
  useEffect(() => {
    active.current = true
    return () => {
      active.current = false
    }
  }, [])
  const versions = versionsQuery.data ?? []
  const candidate = { format, content }
  const identity = `${format}\u0000${content}`
  const dirty =
    content !== saved || format !== savedFormat || (!isHub && editable && !draftQuery.data?.content)
  const hubCandidate = isHub && editable
  // Expose only the candidate's scope, never its YAML. Clearing on unmount
  // prevents a later page or node from inheriting this editor's prompt.
  const protectedNode = hubCandidate && content.trim() ? nodeId : undefined
  useEffect(() => {
    if (!protectedNode || !onUnsavedNodeCandidate) return
    onUnsavedNodeCandidate(protectedNode)
    const onUnload = (event: BeforeUnloadEvent) => {
      event.preventDefault()
      event.returnValue = true
    }
    window.addEventListener('beforeunload', onUnload)
    return () => {
      window.removeEventListener('beforeunload', onUnload)
      onUnsavedNodeCandidate(null)
    }
  }, [protectedNode, onUnsavedNodeCandidate])
  const validationKey = isHub ? `${nodeId}\u0000${saved}\u0000${identity}` : identity
  const validated =
    editable && (isHub || !dirty) && validatedCandidate === validationKey && issues.length === 0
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
    // Snapshot refreshes update the preview without replacing a manual or Copilot candidate.
    // eslint-disable-next-line react-hooks/set-state-in-effect
    setSaved(next.content)
    setSavedFormat(next.format)
    // Keep the old editor hidden until this snapshot has hydrated, even if
    // the redacted value happens to be identical to the previous one.
    if (awaitingReadback) setAwaitingReadback(false)
    const pendingMatchesNode =
      Boolean(copilot.pendingConfigProposal) &&
      (!copilot.pendingConfigProposal?.proposal.node_id ||
        copilot.pendingConfigProposal.proposal.node_id === (nodeId ?? ''))
    if (hubCandidate || proposalLoadedForNodeRef.current === (nodeId ?? '') || pendingMatchesNode) {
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
    awaitingReadback,
    draftQuery.data,
    draftQuery.isPending,
    draftQuery.isError,
    draftQuery.error,
    hubCandidate,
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
  const reload = async (resetCandidate = true) => {
    if (resetCandidate) proposalLoadedForNodeRef.current = null
    const scope = nodeId ?? null
    const snapshotKey = ['config', scope]
    if (isHub) {
      setAwaitingReadback(true)
      setValidatedCandidate(undefined)
    }
    await Promise.all([
      // A confirmed change invalidates the old snapshot itself, not just its
      // freshness. A failed refetch must not leave it active on a later visit.
      isHub
        ? queryClient.resetQueries({ queryKey: snapshotKey, exact: true })
        : queryClient.invalidateQueries({ queryKey: snapshotKey }),
      queryClient.invalidateQueries({ queryKey: ['config-versions', scope] }),
      ...(isHub
        ? [queryClient.invalidateQueries({ queryKey: ['config-publications', scope] })]
        : [queryClient.invalidateQueries({ queryKey: ['config-draft', null] })]),
    ])
    return active.current && (!isHub || queryClient.getQueryState(snapshotKey)?.status === 'success')
  }
  const run = async (label: string, action: () => Promise<unknown>) => {
    try {
      setBusy(label)
      await action()
      if (active.current) setBusy('')
      return true
    } catch (cause) {
      if (active.current) {
        setBusy('')
        reportMutationFailure(onError, cause)
      }
      return false
    }
  }
  const validate = () => {
    if (!editable || !content.trim() || (isHub && !canMutate)) return
    setValidatedCandidate(undefined)
    // Masked fields and credentials in a copied snapshot are not usable secrets.
    const issue = isHub && candidateRedactionIssue(content, format)
    if (issue) {
      setIssues([{ path: 'document', message: t(issue) }])
      return
    }
    const reqNode = nodeId ?? ''
    const reqGen = validationTokenRef.current.generation
    const isCurrent = () =>
      active.current &&
      validationTokenRef.current.nodeId === reqNode &&
      validationTokenRef.current.generation === reqGen
    void (async () => {
      try {
        setValidating(true)
        const report = await resolveValidation(candidate, nodeId)
        if (!isCurrent()) return
        if (typeof report?.valid !== 'boolean' || !Array.isArray(report.errors)) {
          throw new Error(t('api.unconfirmed'))
        }
        setIssues(report.errors)
        setValidatedCandidate(report.valid && report.errors.length === 0 ? validationKey : undefined)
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
  const openCandidate = (yaml: string) => {
    if (!canMutate || !activeSnapshot || isBusy) return
    setContent(yaml)
    setFormat('yaml')
    setEditable(true)
    setActiveSnapshot(false)
    setValidatedCandidate(undefined)
    setIssues([])
    editor.current?.focus()
  }
  const closeCandidate = () => {
    proposalLoadedForNodeRef.current = null
    setContent(saved)
    setFormat(savedFormat)
    setEditable(false)
    setActiveSnapshot(true)
    setShowProposalDiff(false)
    setValidatedCandidate(undefined)
    setIssues([])
  }
  const discard = async () => {
    const token = validationTokenRef.current
    if (
      content.trim() &&
      !(await confirm({
        title: t('config.confirmDiscard'),
        confirmLabel: t('config.discard'),
      }))
    )
      return
    if (token === validationTokenRef.current) closeCandidate()
  }
  const saveDraft = () =>
    void run(t('config.busySavingDraft'), async () => {
      if (!canMutate || isHub || !editable || !content.trim()) return
      const draft = await api.saveDraft(candidate)
      if (draft?.format !== format || draft.content !== content) throw new Error(t('api.unconfirmed'))
      queryClient.setQueryData(['config-draft', null], draft)
      setValidatedCandidate(undefined)
    })
  const confirmPublish = async () => {
    if (!canMutate || !validated || isBusy) return
    const token = validationTokenRef.current
    if (
      isHub &&
      !(await confirm({
        title: t('config.confirmPublish', { node: nodeId ?? '' }),
        body: t('config.publishReplaces'),
        confirmLabel: t('config.publish'),
      }))
    )
      return
    // Never apply after switching targets, losing permission, or refreshing a changed snapshot.
    if (token !== validationTokenRef.current || !publishButton.current || publishButton.current.disabled)
      return
    publish()
  }
  const publish = () =>
    void run(t('config.busyPublishing'), async () => {
      const token = validationTokenRef.current
      const receipt = await api.applyConfig(candidate, nodeId).catch((cause: unknown) => {
        // A policy refusal creates neither a rollout nor an approval request.
        // Keep the server's correlation ID; don't hide unrelated validation or rollback errors.
        const error = cause as Partial<ApiError> | null
        if (isHub && error?.status === 422 && error.code === 'approval_required') {
          throw Object.assign(new Error(t('config.approvalRequired')), {
            code: error.code,
            status: error.status,
            correlation_id: error.correlation_id,
          })
        }
        throw cause
      })
      await waitForConfigChange(receipt, nodeId)
      // The redacted snapshot can be identical even though the secret changed.
      if (isHub && token === validationTokenRef.current) closeCandidate()
      if (await reload()) toast.success(t('toast.accepted'))
    })
  const rollbackSource = publicationsQuery.data
  const agentRollback = !isHub || rollbackSource?.source === 'agent'
  const rollback = async (id: string) => {
    const known = agentRollback
      ? Array.isArray(versions) && versions.some((version) => version.id === id)
      : rollbackSource?.source === 'hub' && rollbackSource.items.some((version) => version.id === id)
    if (!canMutate || !known) return
    if (
      !(await confirm({
        title: nodeId
          ? t('config.confirmNodeRollback', { id, node: nodeId })
          : t('config.confirmRollback', { id }),
        confirmLabel: t('config.rollback'),
      }))
    )
      return
    // The confirmation can stay open while its node view is replaced.
    if (!active.current) return
    await run(t('config.busyRollingBack'), async () => {
      const receipt = await api.rollback(id, nodeId)
      if (
        receipt &&
        typeof receipt === 'object' &&
        'rollout_id' in receipt &&
        receipt.config_version_id !== id
      )
        throw new Error(t('api.unconfirmed'))
      await waitForConfigChange(receipt, nodeId)
      if (!(await reload(false))) return
      toast.success(
        !isHub && draftQuery.data?.content ? t('config.restoredWithDraft', { id }) : t('toast.accepted'),
      )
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
    await run(t('config.busyComparing'), async () => {
      const result = await resolveDiff(id, to, nodeId)
      if (active.current) setDiff(result)
    })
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
    if (systemQuery.isError)
      return <Blank icon="offline" text={t('shell.unavailable')} hint={errorMessage(systemQuery.error)} />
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
  // React Query can resolve before the editor hydration effect runs. Keep
  // the skeleton visible rather than showing an empty YAML as the live config.
  const hydratingHubSnapshot = isHub && configQuery.data !== undefined && !activeSnapshot && !editable
  const loading = configQuery.isPending || (usesDraft && draftQuery.isPending) || hydratingHubSnapshot
  const unavailable = (configQuery.isError && !configQuery.data) || (usesDraft && draftQuery.isError)
  if (awaitingReadback || ((loading || unavailable) && !showProposalDiff)) {
    return (
      <section className="panel work-pane config">
        <PaneTitle title={t('config.title')} />
        {loading || (awaitingReadback && !configQuery.isError) ? (
          <SkeletonRows rows={5} />
        ) : (
          <>
            <Blank
              icon="offline"
              text={t(awaitingReadback ? 'config.readbackFailed' : 'shell.unavailable')}
              hint={errorMessage(configQuery.error ?? draftQuery.error)}
            />
            {awaitingReadback && (
              <button type="button" onClick={() => void configQuery.refetch()}>
                {t('shell.retry')}
              </button>
            )}
          </>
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
            <small className="read-only" aria-live="polite">
              <Glyph name="lock" size={13} />
              {t(configQuery.isRefetchError ? 'config.staleRedacted' : 'config.activeRedacted')}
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
            disabled={!canMutate || !editable || isBusy}
            onChange={(event) => changeFormat(event.target.value as ConfigCandidate['format'])}
          >
            <option value="yaml">YAML</option>
            <option value="json">JSON</option>
          </select>
          {activeSnapshot && usesDraft && (
            <button
              type="button"
              disabled={!canMutate || isBusy}
              title={!canMutate ? t('perm.requires', { action: 'configure' }) : undefined}
              onClick={() => openCandidate('')}
            >
              {t('config.newDraft')}
            </button>
          )}
          {isHub && nodeId && activeSnapshot && (
            <HubCandidateActions
              key={nodeId}
              disabled={!canMutate || isBusy}
              title={!canMutate ? t('perm.requires', { action: 'configure' }) : undefined}
              onCreate={openCandidate}
            />
          )}
          {isHub && editable && (
            <button type="button" disabled={isBusy} onClick={() => void discard()}>
              {t('config.discard')}
            </button>
          )}
          {usesDraft && (
            <button
              disabled={!canMutate || !editable || !dirty || isBusy || !content.trim()}
              onClick={saveDraft}
            >
              {t('config.saveDraft')}
            </button>
          )}
          <button
            disabled={!editable || isBusy || !content.trim() || (isHub && !canMutate)}
            onClick={validate}
          >
            {t('config.validate')}
          </button>
          <button
            className="primary-action"
            ref={publishButton}
            disabled={!validated || !canMutate || isBusy}
            title={!canMutate ? t('perm.requires', { action: 'configure' }) : undefined}
            onClick={() => void confirmPublish()}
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
      <div className="config-grid">
        <div className="config-code">
          <div className="file-caption">
            <span>
              <Glyph name="code" /> {format.toUpperCase()}
            </span>
            <small>{t('work.lines', { count: content.split('\n').length })}</small>
          </div>
          <textarea
            ref={editor}
            placeholder={isHub && editable ? t('config.pasteYaml') : undefined}
            aria-label={t('config.editorLabel')}
            value={content}
            readOnly={!canMutate || !editable || isBusy}
            onChange={(event) => {
              validationTokenRef.current = {
                nodeId: nodeId ?? '',
                generation: validationTokenRef.current.generation + 1,
              }
              setContent(event.target.value)
              setIssues([])
              setValidatedCandidate(undefined)
            }}
            spellCheck={false}
          />
          {!activeSnapshot && (
            <div className="config-status" role="status">
              {isHub
                ? t('config.temporaryCandidate')
                : dirty
                  ? t('config.unsavedDraft')
                  : t('config.draftSaved')}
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
            {t(isHub && !agentRollback ? 'config.agentVersionHistory' : 'config.versionHistory')}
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
                  {agentRollback && (
                    <button
                      disabled={!canMutate || isBusy}
                      title={!canMutate ? t('perm.requires', { action: 'configure' }) : undefined}
                      onClick={() => void rollback(version.id)}
                    >
                      {t('config.rollback')}
                    </button>
                  )}
                </div>
              </div>
            ))
          )}
          {isHub && !agentRollback && (
            <div className="config-publications">
              <h4>
                <Glyph name="rollouts" size={16} />
                {t('config.publicationHistory')}
              </h4>
              {publicationsQuery.isPending ? (
                <SkeletonRows rows={2} />
              ) : publicationsQuery.isError ? (
                <Blank
                  icon="offline"
                  text={t('shell.unavailable')}
                  hint={errorMessage(publicationsQuery.error)}
                />
              ) : rollbackSource?.source !== 'hub' ? (
                <p className="empty">{t('config.publicationUnsupported')}</p>
              ) : rollbackSource.items.length === 0 ? (
                <p className="empty">{t('config.noPublications')}</p>
              ) : (
                rollbackSource.items.map((item) => (
                  <div className="version" key={item.id}>
                    <span>
                      <strong>{item.id}</strong>
                      <small>{formatTime(item.applied_at_ms)}</small>
                    </span>
                    <button
                      disabled={!canMutate || isBusy}
                      title={!canMutate ? t('perm.requires', { action: 'configure' }) : undefined}
                      onClick={() => void rollback(item.id)}
                    >
                      {t('config.rollback')}
                    </button>
                  </div>
                ))
              )}
            </div>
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
