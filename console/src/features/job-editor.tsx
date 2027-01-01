import { createContext, useContext, useEffect, useMemo, useRef, useState } from 'react'
import {
  Background,
  Controls,
  Handle,
  MiniMap,
  Position,
  ReactFlow,
  addEdge,
  applyNodeChanges,
  useEdgesState,
  useNodesState,
  type Connection,
  type Edge,
} from '@xyflow/react'
import '@xyflow/react/dist/style.css'
import { api, Component, ControlNode, Job, JobCheckpoint, JobValidation } from '../api'
import {
  dagToJobSpec,
  defaultJobSpec,
  edgeIssue,
  jobSpecToDag,
  usesRegistryProcessor,
  type DagNode,
  type DagNodeData,
  type JobSpec,
} from './job-dag'
import { useConfirm } from './confirm'
import { useReveal } from './workbench'
import { displayName } from './shared'
import { ComponentBrowserControls, ComponentKind, filterComponents } from './component-browser'
import { useT, type TKey } from '../i18n'
import { useMutationFailure } from '../queries'
import { useCopilot } from './copilot'

const copy = <T,>(v: T): T => structuredClone(v)
function JobNode({ data }: { data: DagNodeData }) {
  return (
    <>
      <Handle type="target" position={Position.Left} />
      <div className={`dag-node ${data.kind}`}>
        <strong>{data.label}</strong>
        <small>
          {data.kind} · {data.component}
        </small>
      </div>
      <Handle type="source" position={Position.Right} />
    </>
  )
}
const nodeTypes = { jobNode: JobNode }

const KeyDraftContext = createContext<{
  read: (path: string, key: string, owner: unknown) => string | undefined
  write: (path: string, key: string, owner: unknown, draft?: string) => void
} | null>(null)

function SchemaForm({
  schema,
  value,
  onChange,
  path = '',
  optional = false,
}: {
  schema: any
  value: any
  onChange: (value: any) => void
  path?: string
  optional?: boolean
}) {
  const t = useT()
  if (!schema) return <KeyValueForm value={value} onChange={onChange} path={path} />
  if (schema.oneOf || schema.anyOf) {
    const options = schema.oneOf ?? schema.anyOf
    const valueKeys = typeof value === 'object' && value !== null ? Object.keys(value) : []
    const tags = (item: any): [string, any][] =>
      Object.entries(item.properties ?? {}).filter(
        ([, field]: [string, any]) => typeof field?.const === 'string',
      )
    const matchingTags = options.filter((item: any) => {
      const fixed = tags(item)
      return (
        fixed.length > 0 &&
        fixed.every(([key, field]) => valueKeys.includes(key) && value[key] === field.const)
      )
    })
    const matches = (item: any) =>
      Object.keys(item.properties ?? {}).length > 0 &&
      Object.keys(item.properties).every((key: string) => valueKeys.includes(key))
    let selected = options.findIndex((item: any) => item.const !== undefined && item.const === value)
    // A newly selected tagged branch need not have its other fields filled in yet.
    if (selected < 0 && matchingTags.length === 1) selected = options.indexOf(matchingTags[0])
    if (selected < 0)
      selected = options.findIndex(
        (item: any) => (!matchingTags.length || matchingTags.includes(item)) && matches(item),
      )
    return (
      <>
        <select
          value={selected < 0 ? 0 : selected}
          onChange={(event) => {
            const branch = options[Number(event.target.value)]
            const initial =
              branch.const !== undefined
                ? branch.const
                : (branch.default ??
                  Object.fromEntries(tags(branch).map(([key, field]) => [key, field.const])))
            onChange(copy(initial))
          }}
        >
          {options.map((item: any, i: number) => (
            <option key={i} value={i}>
              {item.title ??
                item.const ??
                tags(item)[0]?.[1].const ??
                item.type ??
                t('editor.optionLabel', { index: i + 1 })}
            </option>
          ))}
        </select>
        <SchemaForm
          schema={options[selected < 0 ? 0 : selected]}
          value={value}
          onChange={onChange}
          path={`${path}/option:${selected < 0 ? 0 : selected}`}
        />
      </>
    )
  }
  if (schema.type === 'object' || schema.properties)
    return (
      <div className="schema-fields">
        {Object.entries(schema.properties ?? {}).map(([key, child]: [string, any]) => (
          <label key={key}>
            {child.title ?? key}
            {child.description && <small>{child.description}</small>}
            <SchemaForm
              schema={child}
              optional={!schema.required?.includes(key)}
              value={schemaFieldValue(schema, value, key)}
              onChange={(next) => onChange({ ...(value ?? {}), [key]: next })}
              path={`${path}/${JSON.stringify(key)}`}
            />
          </label>
        ))}
        {schema.additionalProperties && <KeyValueForm value={value} onChange={onChange} path={path} />}
      </div>
    )
  if (schema.type === 'array') {
    const items = Array.isArray(value) ? value : []
    return (
      <div className="array-fields">
        {items.map((item, i) => (
          <div className="array-row" key={i}>
            <SchemaForm
              schema={schema.items}
              value={item}
              onChange={(next) => onChange(items.map((current, index) => (index === i ? next : current)))}
              path={`${path}/${i}`}
            />
            <button type="button" onClick={() => onChange(items.filter((_, index) => index !== i))}>
              {t('editor.remove')}
            </button>
          </div>
        ))}
        <button type="button" onClick={() => onChange([...items, schema.items?.default ?? ''])}>
          {t('editor.addItem')}
        </button>
      </div>
    )
  }
  if (schema.enum) {
    // DOM option values are strings; store the original registry value instead.
    const selected = schema.enum.indexOf(value)
    const invalid = value !== undefined && selected < 0
    return (
      <select
        value={invalid ? 'invalid' : selected < 0 ? '' : selected}
        onChange={(event) => {
          const index = event.target.value
          if (index !== 'invalid') onChange(index === '' ? undefined : schema.enum[Number(index)])
        }}
      >
        <option value="">{t('editor.enumUnset')}</option>
        {invalid && (
          <option value="invalid" disabled>
            {t('editor.enumInvalidValue', { value: JSON.stringify(value) ?? String(value) })}
          </option>
        )}
        {schema.enum.map((item: any, index: number) => (
          <option key={index} value={index}>
            {String(item)}
          </option>
        ))}
      </select>
    )
  }
  // An optional scalar receives undefined only after a numeric clear; absent fields use their default or ''.
  const type = schema.type ?? (optional && value === undefined ? 'number' : typeof value)
  return (
    <input
      type={type === 'integer' || type === 'number' ? 'number' : type === 'boolean' ? 'checkbox' : 'text'}
      checked={type === 'boolean' ? Boolean(value) : undefined}
      value={type === 'boolean' ? undefined : (value ?? '')}
      onChange={(event) => {
        const text = event.target.value
        if (type === 'boolean') onChange(event.target.checked)
        else if (type === 'number' || type === 'integer')
          onChange(optional && text === '' ? undefined : Number(text))
        else onChange(text)
      }}
    />
  )
}
function schemaFieldValue(schema: any, value: any, key: string) {
  const child = schema.properties[key]
  const current = value?.[key]
  // Preserve enum omission, and the explicit `undefined` set while clearing
  // an optional number. Re-inserting its default here prefixes the next digit.
  if (
    child.enum ||
    (current === undefined &&
      Object.hasOwn(value ?? {}, key) &&
      !schema.required?.includes(key) &&
      (child.type == null || child.type === 'integer' || child.type === 'number'))
  )
    return current
  return current ?? child.default ?? ''
}

function KeyValueForm({
  value,
  onChange,
  path = '',
}: {
  value: any
  onChange: (value: any) => void
  path?: string
}) {
  const t = useT()
  const drafts = useContext(KeyDraftContext)!
  const entries = Object.entries(value ?? {})
  const addProperty = () => {
    const current = value ?? {}
    let key = 'key'
    for (let suffix = 2; Object.hasOwn(current, key); suffix++) key = `key${suffix}`
    onChange({ ...current, [key]: '' })
  }
  const commitRename = (draftKey: string, renamed: string) => {
    drafts.write(path, draftKey, value)
    if (renamed === draftKey || renamed.trim() === '') return
    // Own-property check: an inherited name such as `constructor` is a legal
    // config key and must not be rejected by the prototype chain.
    if (Object.hasOwn(value ?? {}, renamed)) return
    const next = { ...(value ?? {}) }
    const carried = next[draftKey]
    delete next[draftKey]
    next[renamed] = carried
    onChange(next)
  }
  return (
    <div className="kv-fields">
      {entries.map(([key, item]) => (
        <div className="array-row" key={key}>
          <input
            aria-label={t('editor.keyAriaLabel', { key })}
            value={drafts.read(path, key, value) ?? key}
            onChange={(event) => drafts.write(path, key, value, event.target.value)}
            onBlur={(event) => commitRename(key, event.target.value)}
            onKeyDown={(event) => {
              if (event.key === 'Enter') commitRename(key, (event.target as HTMLInputElement).value)
            }}
          />
          <input
            aria-label={t('editor.valueAriaLabel', { key })}
            value={typeof item === 'string' ? item : JSON.stringify(item)}
            onChange={(event) => {
              let nextValue: any = event.target.value
              try {
                nextValue = JSON.parse(nextValue)
              } catch {
                /* keep string */
              }
              onChange({ ...(value ?? {}), [key]: nextValue })
            }}
          />
          <button
            type="button"
            onClick={() => {
              const next = { ...(value ?? {}) }
              delete next[key]
              onChange(next)
            }}
          >
            {t('editor.remove')}
          </button>
        </div>
      ))}
      <button type="button" onClick={addProperty}>
        {t('editor.addProperty')}
      </button>
    </div>
  )
}
type Props = {
  mode: 'create' | 'upgrade' | 'atomic'
  job?: Job
  savepoint?: JobCheckpoint
  nodes: ControlNode[]
  busy: boolean
  targetUnavailable?: boolean
  canMutate?: boolean
  proposalSpec?: { id: number; spec: JobSpec }
  onProposalConsumed?: (id: number) => void
  onClose: () => void
  onError: (message: string) => void
  onSaved: () => void
  onRefresh: () => void
  onAction: (label: string, fn: () => Promise<unknown>) => Promise<void>
}
export function JobEditor({
  mode,
  job,
  savepoint,
  nodes,
  busy,
  targetUnavailable = false,
  canMutate = true,
  proposalSpec,
  onProposalConsumed,
  onClose,
  onError,
  onSaved,
  onRefresh,
  onAction,
}: Props) {
  const confirm = useConfirm()
  const t = useT()
  const reportMutationFailure = useMutationFailure()
  const copilot = useCopilot()
  const initial = useMemo<JobSpec>(() => {
    if (proposalSpec) return proposalSpec.spec
    if ((mode === 'upgrade' || mode === 'atomic') && job) {
      if (job.spec_json)
        try {
          return JSON.parse(job.spec_json)
        } catch {
          /* validation will explain */
        }
    }
    return defaultJobSpec()
  }, [job, mode, proposalSpec])
  const graph = useMemo(() => jobSpecToDag(initial), [initial])
  const [dagNodes, setDagNodes, onNodesChange] = useNodesState<DagNode>(graph.nodes)
  const [edges, setEdges, onEdgesChange] = useEdgesState(graph.edges)
  const [spec, setSpec] = useState(initial)
  // Keep uncommitted key text above the form subtree, which is removed when
  // the target is unavailable. The draft stays private to this editor.
  const [keyDrafts, setKeyDrafts] = useState<Record<string, { owner: unknown; text: string }>>({})
  const [selectedId, setSelectedId] = useState<string>()
  const [components, setComponents] = useState<Component[]>([])
  const [componentLoad, setComponentLoad] = useState<'loading' | 'ready' | 'error'>('loading')
  const [componentKind, setComponentKind] = useState<ComponentKind>('input')
  const [componentQuery, setComponentQuery] = useState('')
  const [nodeIds, setNodeIds] = useState<string[]>(job?.node_ids ?? [])
  const [validation, setValidation] = useState<JobValidation>()
  // The Hub records an upgraded Job as stopped / pending recovery, so the
  // editor reports that state and offers the start action instead of closing
  // as if the Job were running.
  const [upgraded, setUpgraded] = useState<{ job: string; atomic: boolean }>()
  const editorTarget = `${mode}:${job?.job_id ?? ''}:${savepoint?.checkpoint_id ?? ''}:${proposalSpec?.id ?? ''}`
  const [issues, setIssues] = useState<string[]>([])
  const loadComponents = () => {
    setComponentLoad('loading')
    void api
      .components()
      .then((items) => {
        setComponents(items)
        setComponentLoad('ready')
      })
      .catch((cause) => {
        setComponentLoad('error')
        onError(
          typeof cause === 'object' && cause && 'message' in cause
            ? String(cause.message)
            : t('editor.unableToLoadComponents'),
        )
      })
  }
  useEffect(() => {
    // eslint-disable-next-line react-hooks/set-state-in-effect -- loadComponents resets its error/loading state synchronously before fetching
    loadComponents()
  }, [onError])
  // The editor may stay mounted while its target changes (an upgrade opened
  // from the detail panel while a create editor is open). Reset the whole
  // draft — spec, graph, validation, selection — to the new target, so an
  // upgrade never submits a stale create draft.
  useEffect(() => {
    // eslint-disable-next-line react-hooks/set-state-in-effect -- reset-on-target-change is the intended semantics here
    setDagNodes(graph.nodes)
    // eslint-disable-next-line react-hooks/set-state-in-effect -- same reset, grouped for one atomic draft swap
    setEdges(graph.edges)
    // eslint-disable-next-line react-hooks/set-state-in-effect -- same reset, grouped for one atomic draft swap
    setSpec(initial)
    setKeyDrafts({})
    setSelectedId(undefined)
    setValidation(undefined)
    setIssues([])
    setUpgraded(undefined)
    setNodeIds(job?.node_ids ?? [])
  }, [editorTarget])

  useEffect(() => {
    if (proposalSpec) {
      onProposalConsumed?.(proposalSpec.id)
    }
  }, [proposalSpec, onProposalConsumed])
  const selected = dagNodes.find((node) => node.id === selectedId)
  const keyDraftId = (path: string, key: string) =>
    JSON.stringify([selected?.id, selected?.data.component, path, key])
  const readKeyDraft = (path: string, key: string, owner: unknown) => {
    const draft = keyDrafts[keyDraftId(path, key)]
    // Array rows can shift into the same schema path. Only a form editing
    // the original value object may resume its uncommitted text.
    return draft && draft.owner === owner ? draft.text : undefined
  }
  const writeKeyDraft = (path: string, key: string, owner: unknown, draft?: string) => {
    const id = keyDraftId(path, key)
    setKeyDrafts((current) => {
      const stored = current[id]
      if (draft === undefined) {
        if (stored?.owner !== owner) return current
      } else if (stored?.owner === owner && stored?.text === draft) {
        return current
      }
      const next = { ...current }
      if (draft === undefined) delete next[id]
      else next[id] = { owner, text: draft }
      return next
    })
  }
  const updateSpec = (nextNodes = dagNodes, nextEdges = edges, nextBase = spec) => {
    const derived = dagToJobSpec(nextNodes, nextEdges, nextBase)
    setSpec(derived)
    latestSpecJson.current = JSON.stringify(derived)
    setValidation(undefined)
    setIssues([])
  }
  // ReactFlow reports presentation changes (select, dimensions, position) through
  // `onNodesChange` too. Rebuilding the spec for them would clear a successful
  // validation result and disable submission merely because the operator
  // clicked a node, so the derived spec is rebuilt only when its content
  // actually differs from what is already stored.
  const specContent = (nextNodes: DagNode[], nextEdges: Edge[]) =>
    JSON.stringify(dagToJobSpec(nextNodes, nextEdges, spec))
  const updateSpecIfChanged = (nextNodes: DagNode[], nextEdges: Edge[], changesArePresentational = false) => {
    // Presentation changes cannot alter the derived spec, so skip the rebuild
    // (and the validation reset) without comparing anything.
    if (changesArePresentational) return
    if (specContent(nextNodes, nextEdges) === specContent(dagNodes, edges)) return
    updateSpec(nextNodes, nextEdges)
  }
  // Component node identifiers come from a monotonic counter: deriving them
  // from `dagNodes.length + 1` produced duplicates after add/delete/add
  // sequences, which breaks React Flow selection and yields a JobSpec with
  // duplicate operator ids.
  const nodeCounter = useRef(0)
  // Latest committed spec, tracked through a ref so an in-flight validate
  // response can compare against the CURRENT graph rather than the stale
  // closure captured when the request was issued.
  const latestSpecJson = useRef<string>()
  // The target node selection needs the same treatment: the async
  // continuation's `nodeIds` is the closure captured at request time, so
  // comparing it with itself was always equal — a node-set change during the
  // request left a validation result (and enabled submit) for a different
  // placement.
  const latestNodesJson = useRef<string>()
  // Sync the ref from an effect, not during render: refs are not render
  // inputs, and effects flush before the next validate request can read it.
  const nodeIdsJson = JSON.stringify([...nodeIds].sort())
  useEffect(() => {
    latestNodesJson.current = nodeIdsJson
  }, [nodeIdsJson])
  const connect = (connection: Connection) => {
    const issue = edgeIssue(dagNodes, edges, connection)
    if (issue) {
      setIssues([issue])
      return
    }
    // Distinct pairs of hyphenated operator names can have the same base ID.
    // Imported edge IDs are arbitrary too; keep existing IDs stable.
    const baseId = `${connection.source}-${connection.target}`
    const occupied = new Set(edges.map((edge) => edge.id))
    let id = baseId
    for (let suffix = 2; occupied.has(id); suffix++) id = `${baseId}-${suffix}`
    const next = addEdge(
      {
        ...connection,
        id,
        data: { partitioned: true },
        label: 'partitioned',
      },
      edges,
    )
    setEdges(next)
    updateSpec(dagNodes, next)
  }
  const addComponent = (component: Component) => {
    const kind = /input|source/i.test(component.kind)
      ? 'source'
      : /output|sink/i.test(component.kind)
        ? 'sink'
        : 'processor'
    // An existing or imported graph can already contain ids never issued by this editor.
    const prefix = component.name.replace(/[^a-zA-Z0-9_-]/g, '-')
    const occupied = new Set(dagNodes.map((node) => node.id))
    let id: string
    do {
      id = `${prefix}-${++nodeCounter.current}`
    } while (occupied.has(id))
    const data: DagNodeData = {
      label: id,
      kind,
      component: component.name,
      operatorKind: kind === 'processor' ? 'map' : kind,
      config: copy(component.example ?? {}),
      description: component.description,
      schema: component.schema,
      example: component.example,
    }
    const next = [
      ...dagNodes,
      { id, type: 'jobNode', position: { x: dagNodes.length * 80, y: dagNodes.length * 60 }, data },
    ]
    setDagNodes(next)
    setSelectedId(id)
    updateSpec(next, edges)
  }
  const updateNode = (id: string, data: Partial<DagNodeData>) => {
    const next = dagNodes.map((node) =>
      node.id === id ? { ...node, data: { ...node.data, ...data } } : node,
    )
    setDagNodes(next)
    updateSpec(next, edges)
  }
  const validate = async () => {
    const next = dagToJobSpec(dagNodes, edges, spec)
    setSpec(next)
    // Capture the exact request: a response that arrives after the operator
    // edited the graph (or the target nodes) describes a stale spec and must
    // not re-enable submission for the newer one. The comparison goes through
    // `latestSpecJson` — the async continuation would otherwise see the stale
    // closure captured when the request was issued.
    const validatedSpec = JSON.stringify(next)
    const validatedNodes = JSON.stringify([...nodeIds].sort())
    latestSpecJson.current = validatedSpec
    try {
      const result = await api.validateJob(next, nodeIds)
      if (latestSpecJson.current !== validatedSpec || latestNodesJson.current !== validatedNodes) return
      setValidation(result)
      setIssues(result.valid ? [] : [t('editor.incompatibleGraph')])
    } catch (cause) {
      reportMutationFailure(onError, cause)
    }
  }
  const submit = async () => {
    if (!validation?.valid) {
      setIssues([t('editor.validateBeforeSubmit')])
      return
    }
    if (
      !(await confirm({
        title:
          mode === 'create'
            ? t('editor.confirmCreate')
            : t('editor.confirmUpgrade', {
                checkpoint: savepoint?.checkpoint_id ?? t('editor.selectedSavepoint'),
              }),
        confirmLabel: t(mode === 'create' ? 'jobs.createJob' : 'editor.submitUpgrade'),
      }))
    )
      return
    await onAction(mode === 'create' ? t('editor.creatingJob') : t('editor.submittingUpgrade'), async () => {
      const next = dagToJobSpec(dagNodes, edges, spec)
      if (mode === 'create') {
        await api.createJob(next, nodeIds)
        onSaved()
      } else if (mode === 'atomic' && job) {
        await api.upgradeJobAtomic(job.job_id, next, job.generation, nodeIds)
        setUpgraded({ job: job.job_id, atomic: true })
      } else if (job && savepoint) {
        await api.upgradeJob(job.job_id, next, savepoint.checkpoint_id, job.generation, nodeIds)
        setUpgraded({ job: job.job_id, atomic: false })
      }
    })
  }
  const setGlobal = (key: string, value: any) => {
    const next = { ...spec, [key]: value }
    setSpec(next)
    latestSpecJson.current = JSON.stringify(next)
    setValidation(undefined)
  }
  // Per-task resource requests: both optional, and clearing the last input
  // serializes the whole `resources` object back to its absent form.
  const setResource = (key: 'cpu_millicores' | 'memory_bytes', value: number | undefined) => {
    const next = { ...(spec.resources ?? {}), [key]: value }
    setGlobal('resources', next.cpu_millicores || next.memory_bytes ? next : undefined)
  }
  const nodeComponent =
    selected &&
    components.find(
      (item) =>
        item.name === selected.data.component &&
        item.kind ===
          (selected.data.kind === 'source'
            ? 'input'
            : selected.data.kind === 'sink'
              ? 'output'
              : 'processor'),
    )
  const selectedTime = selected
    ? (spec.sources?.find((item: any) => item.operator_id === selected.id)?.time ?? {
        mode: 'processing_time',
      })
    : undefined
  const palette = filterComponents(components, componentKind, componentQuery)
  const pane = useReveal<HTMLElement>(mode)
  // Keep the local draft and accepted-upgrade state mounted, without rendering
  // its contents or controls while the target is absent from the list.
  if (targetUnavailable) {
    return (
      <section className="warning" role="status">
        {t('jobs.upgradeDraftPaused')}{' '}
        <button type="button" onClick={onClose}>
          {t('editor.cancel')}
        </button>
      </section>
    )
  }
  return (
    <section className="panel detail job-editor work-pane" ref={pane} tabIndex={-1}>
      <div className="panel-title">
        <div>
          <span className="eyebrow">
            {mode === 'create' ? t('editor.eyebrowCreate') : t('editor.eyebrowUpgrade')}
          </span>
          <h3>
            {mode === 'create' ? t('editor.visualOrchestrator') : `${job?.job_id} → v${spec.version ?? 1}`}
          </h3>
          <small>
            {mode === 'upgrade'
              ? t('editor.recoveryFrom', { checkpoint: savepoint?.checkpoint_id ?? '' })
              : mode === 'atomic'
                ? t('editor.atomicHint')
                : t('editor.validatedGraphHint')}
          </small>
        </div>
        <div className="actions">
          {copilot.enabled && (
            <button
              type="button"
              disabled={busy || !canMutate}
              title={!canMutate ? t('copilot.requiresConfigure') : undefined}
              onClick={() =>
                copilot.openWithContext({
                  page: '/jobs',
                  job_id: job?.job_id ?? spec.id,
                  draft_format: 'json',
                  draft_content: JSON.stringify(dagToJobSpec(dagNodes, edges, spec), null, 2),
                  error_summary: issues.length ? issues.join('\n') : undefined,
                })
              }
            >
              {t('copilot.aiAssist')}
            </button>
          )}
          <button onClick={onClose}>{t('editor.cancel')}</button>
          <button
            disabled={busy || !canMutate}
            title={!canMutate ? t('perm.requires', { action: 'configure' }) : undefined}
            onClick={() => void validate()}
          >
            {t('editor.validatePlan')}
          </button>
          <button
            className="primary-action"
            disabled={busy || !validation?.valid || !canMutate}
            title={!canMutate ? t('perm.requires', { action: 'configure' }) : undefined}
            onClick={() => void submit()}
          >
            {mode === 'create' ? t('editor.createStopped') : t('editor.submitUpgrade')}
          </button>
        </div>
      </div>
      <div className="job-settings">
        <label>
          {t('editor.jobIdLabel')}
          <input
            disabled={mode === 'upgrade'}
            value={spec.id ?? ''}
            onChange={(event) => setGlobal('id', event.target.value)}
          />
        </label>
        <label>
          {t('editor.versionLabel')}
          <input
            type="number"
            min={1}
            value={spec.version ?? 1}
            onChange={(event) => setGlobal('version', Number(event.target.value))}
          />
        </label>
        <label>
          {t('editor.parallelismLabel')}
          <input
            type="number"
            min={1}
            value={spec.parallelism ?? 1}
            onChange={(event) => setGlobal('parallelism', Number(event.target.value))}
          />
        </label>
        <label>
          {t('editor.maxParallelismLabel')}
          <input
            type="number"
            min={1}
            value={spec.max_parallelism ?? 128}
            onChange={(event) => setGlobal('max_parallelism', Number(event.target.value))}
          />
        </label>
      </div>
      <details className="job-advanced" open>
        <summary>{t('work.recoverySettings')}</summary>
        <div className="job-settings">
          <label className="checkbox">
            <input
              type="checkbox"
              checked={Boolean(spec.rescale)}
              onChange={(event) => setGlobal('rescale', event.target.checked)}
            />
            {t('editor.rescaleLabel')}
          </label>
          <label>
            {t('editor.cpuMillicoresLabel')}
            <input
              type="number"
              min={0}
              value={spec.resources?.cpu_millicores ?? ''}
              onChange={(event) => setResource('cpu_millicores', Number(event.target.value) || undefined)}
            />
          </label>
          <label>
            {t('editor.memoryBytesLabel')}
            <input
              type="number"
              min={0}
              value={spec.resources?.memory_bytes ?? ''}
              onChange={(event) => setResource('memory_bytes', Number(event.target.value) || undefined)}
            />
          </label>
          <label>
            {t('editor.stateBackendLabel')}
            <input
              value={spec.state?.backend ?? ''}
              onChange={(event) => setGlobal('state', { ...(spec.state ?? {}), backend: event.target.value })}
            />
          </label>
          <label>
            {t('editor.stateNamespaceLabel')}
            <input
              value={spec.state?.namespace ?? ''}
              onChange={(event) =>
                setGlobal('state', { ...(spec.state ?? {}), namespace: event.target.value })
              }
            />
          </label>
          <label>
            {t('editor.stateTtlLabel')}
            <input
              type="number"
              value={spec.state?.ttl_ms ?? ''}
              onChange={(event) =>
                setGlobal('state', { ...(spec.state ?? {}), ttl_ms: Number(event.target.value) || undefined })
              }
            />
          </label>
          <label>
            {t('editor.checkpointUriLabel')}
            <input
              value={spec.checkpoint?.object_store_uri ?? ''}
              onChange={(event) =>
                setGlobal('checkpoint', { ...(spec.checkpoint ?? {}), object_store_uri: event.target.value })
              }
            />
          </label>
          <label>
            {t('editor.checkpointIntervalLabel')}
            <input
              type="number"
              value={spec.checkpoint?.interval_ms ?? 30000}
              onChange={(event) =>
                setGlobal('checkpoint', {
                  ...(spec.checkpoint ?? {}),
                  interval_ms: Number(event.target.value),
                })
              }
            />
          </label>
          <label>
            {t('editor.recoveryLabel')}
            <select
              value={spec.recovery ?? 'latest_checkpoint'}
              onChange={(event) => setGlobal('recovery', event.target.value)}
            >
              <option value="latest_checkpoint">{t('editor.recoveryLatestCheckpoint')}</option>
              <option value="latest_savepoint">{t('editor.recoveryLatestSavepoint')}</option>
              <option value="fail">{t('editor.recoveryFail')}</option>
            </select>
          </label>
        </div>
      </details>
      <div className="node-picker">
        <span>{t('editor.targetNodes')}</span>
        {mode === 'atomic' && <em>{t('editor.atomicNodesLocked')}</em>}
        {nodes.map((node) => (
          <label key={node.id}>
            <input
              type="checkbox"
              checked={nodeIds.includes(node.id)}
              disabled={mode === 'atomic'}
              onChange={(event) => {
                const next = event.target.checked
                  ? [...nodeIds, node.id]
                  : nodeIds.filter((id) => id !== node.id)
                setNodeIds(next)
                setValidation(undefined)
              }}
            />
            {node.id} · {displayName(t, 'console', node.state)}
          </label>
        ))}
      </div>
      <div className="dag-layout">
        <aside className="palette">
          <h4>{t('editor.addComponent')}</h4>
          <ComponentBrowserControls
            kind={componentKind}
            query={componentQuery}
            onKindChange={setComponentKind}
            onQueryChange={setComponentQuery}
            count={palette.length}
          />
          {palette.map((component) => (
            <button
              type="button"
              key={`${component.kind}-${component.name}`}
              onClick={() => addComponent(component)}
            >
              <strong>{component.name}</strong>
              <small>{component.description ?? component.kind}</small>
            </button>
          ))}
          {componentLoad === 'loading' && <p className="empty">{t('editor.loadingComponents')}</p>}
          {componentLoad === 'ready' && palette.length === 0 && (
            <p className="empty">{t('editor.noMatchingComponents')}</p>
          )}
          {componentLoad === 'error' && (
            <div className="palette-error">
              <p>{t('editor.componentCatalogueError')}</p>
              <button type="button" onClick={loadComponents}>
                {t('editor.retry')}
              </button>
            </div>
          )}
        </aside>
        <div className="dag-canvas">
          <ReactFlow
            nodes={dagNodes}
            edges={edges}
            nodeTypes={nodeTypes}
            onNodesChange={(changes) => {
              const presentational = changes.every(
                (change) =>
                  change.type === 'select' || change.type === 'dimensions' || change.type === 'position',
              )
              const next = applyNodeChanges(changes, dagNodes)
              onNodesChange(changes)
              updateSpecIfChanged(next, edges, presentational)
            }}
            onEdgesChange={onEdgesChange}
            onNodesDelete={(deleted) => {
              const ids = new Set(deleted.map((node) => node.id))
              const next = dagNodes.filter((node) => !ids.has(node.id))
              const nextEdges = edges.filter((edge) => !ids.has(edge.source) && !ids.has(edge.target))
              setDagNodes(next)
              setEdges(nextEdges)
              updateSpec(next, nextEdges)
            }}
            onEdgesDelete={(deleted) => {
              const ids = new Set(deleted.map((edge) => edge.id))
              const next = edges.filter((edge) => !ids.has(edge.id))
              setEdges(next)
              updateSpec(dagNodes, next)
            }}
            onConnect={connect}
            onNodeClick={(_, node) => setSelectedId(node.id)}
            onPaneClick={() => setSelectedId(undefined)}
            fitView
          >
            <Background />
            <Controls />
            <MiniMap />
          </ReactFlow>
        </div>
        <aside className="node-properties">
          <h4>{selected ? selected.data.label : t('editor.jobSettings')}</h4>
          {selected ? (
            <>
              <p>{selected.data.description ?? t('editor.configureOperatorHint')}</p>
              <label>
                {t('editor.componentLabel')}
                <input
                  value={selected.data.component}
                  onChange={(event) => {
                    const component = event.target.value
                    const { kind, operatorKind, config } = selected.data
                    // The runtime selects the processor by config.type. Keep
                    // the rest of the config for validation with the new type.
                    updateNode(selected.id, {
                      component,
                      ...(usesRegistryProcessor(kind, operatorKind)
                        ? { config: { ...config, type: component } }
                        : {}),
                    })
                  }}
                />
              </label>
              {selected.data.kind === 'processor' && (
                <>
                  <label>
                    {t('editor.operatorKindLabel')}
                    <select
                      value={selected.data.operatorKind ?? 'map'}
                      onChange={(event) => updateNode(selected.id, { operatorKind: event.target.value })}
                    >
                      <option value="map">{t('editor.operatorMap')}</option>
                      <option value="filter">{t('editor.operatorFilter')}</option>
                      <option value="aggregate">{t('editor.operatorAggregate')}</option>
                      <option value="window">{t('editor.operatorWindow')}</option>
                      <option value="join">{t('editor.operatorJoin')}</option>
                      <option value="udf">{t('editor.operatorUdf')}</option>
                    </select>
                  </label>
                  <label>
                    {t('editor.statefulLabel')}
                    <input
                      type="checkbox"
                      checked={Boolean(selected.data.stateful)}
                      onChange={(event) => updateNode(selected.id, { stateful: event.target.checked })}
                    />
                  </label>
                </>
              )}
              {selected.data.kind !== 'source' && (
                <label>
                  {t('editor.keyFieldLabel')}
                  <input
                    value={selected.data.key_field ?? ''}
                    onChange={(event) => updateNode(selected.id, { key_field: event.target.value })}
                  />
                </label>
              )}
              {selected.data.kind === 'source' && (
                <>
                  <label>
                    {t('editor.timeModeLabel')}
                    <select
                      value={selectedTime?.mode ?? 'processing_time'}
                      onChange={(event) => {
                        const sources = (spec.sources ?? []).map((item: any) =>
                          item.operator_id === selected.id
                            ? { ...item, time: { ...(item.time ?? {}), mode: event.target.value } }
                            : item,
                        )
                        setGlobal('sources', sources)
                      }}
                    >
                      <option value="processing_time">{t('editor.processingTime')}</option>
                      <option value="event_time">{t('editor.eventTime')}</option>
                    </select>
                  </label>
                  {selectedTime?.mode === 'event_time' && (
                    <>
                      <label>
                        {t('editor.timestampFieldLabel')}
                        <input
                          value={selectedTime.timestamp_field ?? ''}
                          onChange={(event) => {
                            const sources = (spec.sources ?? []).map((item: any) =>
                              item.operator_id === selected.id
                                ? {
                                    ...item,
                                    time: {
                                      ...(item.time ?? {}),
                                      timestamp_field: event.target.value,
                                      watermark: item.time?.watermark ?? {
                                        strategy: 'bounded_out_of_orderness',
                                        out_of_orderness_ms: 0,
                                      },
                                    },
                                  }
                                : item,
                            )
                            setGlobal('sources', sources)
                          }}
                        />
                      </label>
                      <label>
                        {t('editor.watermarkStrategyLabel')}
                        <select
                          value={selectedTime.watermark?.strategy ?? 'bounded_out_of_orderness'}
                          onChange={(event) => {
                            const sources = (spec.sources ?? []).map((item: any) =>
                              item.operator_id === selected.id
                                ? {
                                    ...item,
                                    time: {
                                      ...(item.time ?? {}),
                                      watermark: {
                                        ...(item.time?.watermark ?? {}),
                                        strategy: event.target.value,
                                      },
                                    },
                                  }
                                : item,
                            )
                            setGlobal('sources', sources)
                          }}
                        >
                          <option value="bounded_out_of_orderness">{t('editor.watermarkBounded')}</option>
                          <option value="monotonous">{t('editor.watermarkMonotonous')}</option>
                        </select>
                      </label>
                      <label>
                        {t('editor.outOfOrdernessLabel')}
                        <input
                          type="number"
                          value={selectedTime.watermark?.out_of_orderness_ms ?? 0}
                          onChange={(event) => {
                            const sources = (spec.sources ?? []).map((item: any) =>
                              item.operator_id === selected.id
                                ? {
                                    ...item,
                                    time: {
                                      ...(item.time ?? {}),
                                      watermark: {
                                        ...(item.time?.watermark ?? {}),
                                        out_of_orderness_ms: Number(event.target.value),
                                      },
                                    },
                                  }
                                : item,
                            )
                            setGlobal('sources', sources)
                          }}
                        />
                      </label>
                      <label>
                        {t('editor.allowedLatenessLabel')}
                        <input
                          type="number"
                          value={selectedTime.allowed_lateness_ms ?? 0}
                          onChange={(event) => {
                            const sources = (spec.sources ?? []).map((item: any) =>
                              item.operator_id === selected.id
                                ? {
                                    ...item,
                                    time: {
                                      ...(item.time ?? {}),
                                      allowed_lateness_ms: Number(event.target.value),
                                    },
                                  }
                                : item,
                            )
                            setGlobal('sources', sources)
                          }}
                        />
                      </label>
                      <label>
                        {t('editor.lateEventsLabel')}
                        <select
                          value={selectedTime.late_event_policy ?? 'drop'}
                          onChange={(event) => {
                            const sources = (spec.sources ?? []).map((item: any) =>
                              item.operator_id === selected.id
                                ? {
                                    ...item,
                                    time: { ...(item.time ?? {}), late_event_policy: event.target.value },
                                  }
                                : item,
                            )
                            setGlobal('sources', sources)
                          }}
                        >
                          <option value="drop">{t('editor.lateDrop')}</option>
                          <option value="route">{t('editor.lateRoute')}</option>
                          <option value="update">{t('editor.lateUpdate')}</option>
                        </select>
                      </label>
                    </>
                  )}
                </>
              )}
              <KeyDraftContext.Provider value={{ read: readKeyDraft, write: writeKeyDraft }}>
                {nodeComponent?.schema ? (
                  <SchemaForm
                    schema={nodeComponent.schema}
                    value={selected.data.config}
                    onChange={(config) => updateNode(selected.id, { config })}
                  />
                ) : (
                  <KeyValueForm
                    value={selected.data.config}
                    onChange={(config) => updateNode(selected.id, { config })}
                  />
                )}
              </KeyDraftContext.Provider>
              <button
                type="button"
                onClick={() => {
                  const next = dagNodes.filter((node) => node.id !== selected.id)
                  const nextEdges = edges.filter(
                    (edge) => edge.source !== selected.id && edge.target !== selected.id,
                  )
                  setDagNodes(next)
                  setEdges(nextEdges)
                  setSelectedId(undefined)
                  updateSpec(next, nextEdges)
                }}
              >
                {t('editor.deleteNode')}
              </button>
              {nodeComponent?.example && (
                <details>
                  <summary>{t('editor.example')}</summary>
                  <pre className="schema">{JSON.stringify(nodeComponent.example, null, 2)}</pre>
                </details>
              )}
            </>
          ) : (
            <p className="empty">{t('editor.selectNodeHint')}</p>
          )}
        </aside>
      </div>
      {upgraded && (
        <div className="success validation">
          <strong>
            {upgraded.atomic ? t('editor.atomicAccepted') : t('editor.upgradeAccepted')}
          </strong>
          <p>
            {upgraded.atomic
              ? t('editor.atomicAcceptedDetail', { job: upgraded.job })
              : t('editor.upgradeAcceptedDetail', { job: upgraded.job })}
          </p>
          {!upgraded.atomic && (
            <div className="actions">
              <button
                disabled={busy || !canMutate}
                title={!canMutate ? t('perm.requires', { action: 'operate' }) : undefined}
                onClick={() =>
                  void onAction(t('editor.starting'), async () => {
                    await api.setJobState(upgraded.job, 'running')
                    onRefresh()
                    onSaved()
                  })
                }
              >
                {t('editor.startJob', { job: upgraded.job })}
              </button>
            </div>
          )}
        </div>
      )}
      {validation && (
        <div className={validation.valid ? 'success validation' : 'validation'}>
          <strong>{validation.valid ? t('editor.planValid') : t('editor.planNeedsAttention')}</strong>
          {validation.plan !== undefined && (
            <details>
              <summary>{t('editor.physicalPlan')}</summary>
              <pre className="schema">{String(JSON.stringify(validation.plan, null, 2))}</pre>
            </details>
          )}
          {validation.required_capabilities.map((capability) => (
            <p key={capability}>{t('editor.capabilityLine', { capability })}</p>
          ))}
          {validation.warnings.map((warning) => (
            <p key={warning}>{t('editor.warningLine', { warning })}</p>
          ))}
          {validation.nodes
            .filter((node) => !node.compatible)
            .map((node) => (
              <p key={node.node_id}>
                {t('editor.missingCapabilities', {
                  nodeId: node.node_id,
                  capabilities: node.missing_capabilities.join(', '),
                })}
              </p>
            ))}
        </div>
      )}
      {issues.length > 0 && (
        <div className="validation">
          <strong>{t('editor.issueCount', { count: issues.length })}</strong>
          {issues.map((issue) => (
            // Edge-check issues arrive as dictionary keys; server validation
            // messages arrive as pre-localized text and pass through.
            <p key={issue}>{issue.startsWith('dag.edge.') ? t(issue as TKey) : issue}</p>
          ))}
        </div>
      )}
    </section>
  )
}
