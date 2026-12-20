import { useCallback, useEffect, useRef, useState, type ReactNode } from 'react'
import { AppErrorBoundary } from './error-boundary'
import {
  BrowserRouter,
  Navigate,
  NavLink,
  Route,
  Routes,
  useLocation,
  useNavigate,
  useSearchParams,
} from 'react-router'
import { QueryClient, QueryClientProvider, useQueryClient } from '@tanstack/react-query'
import { Toaster } from 'sonner'
import {
  api,
  errorMessage,
  oidcLogout,
  oidcStatus,
  REFRESH_DEBOUNCE_MS,
  streamEvents,
  waitForOperation,
} from './api'
import { useNodes, useLiveFailure, useMutationFailure, useSystem } from './queries'
import { hubModeFor, usePermissions } from './permissions'
import type { ApiError } from './api'
import { displayName } from './features/shared'
import { Glyph } from './features/console-icons'
import { Overview } from './features/overview'
import { Runtime } from './features/runtime'
import { Jobs } from './features/jobs'
import { Configuration } from './features/configuration'
import { Components } from './features/components'
import { Events } from './features/events'
import { Settings } from './features/settings'
import { Audit } from './features/audit'
import { ConfirmProvider, useConfirm } from './features/confirm'
import { CopilotDrawer, CopilotProvider, useCopilot } from './features/copilot'
import { resolvedTheme } from './theme'
import { Rollouts } from './features/rollouts'
import { Approvals } from './features/approvals'
import { Users } from './features/users'
import { RuntimeTokenPrompt } from './features/credential'
import { useSetLocale, useLocale, useT, type Locale } from './i18n'
import { useTheme, type ThemeSetting } from './theme'

/** True when the failing request was rejected by a standby Hub. */
function isStandbyError(cause: unknown): boolean {
  return (cause as ApiError | null)?.code === 'hub_standby'
}

const NAV_ITEMS = [
  { path: '/', key: 'overview' },
  { path: '/runtime', key: 'runtime' },
  { path: '/events', key: 'events' },
  { path: '/jobs', key: 'jobs' },
  { path: '/rollouts', key: 'rollouts' },
  { path: '/approvals', key: 'approvals' },
  { path: '/configuration', key: 'configuration' },
  { path: '/components', key: 'components' },
  { path: '/audit', key: 'audit' },
  { path: '/users', key: 'users' },
  { path: '/settings', key: 'settings' },
] as const

const NAV_GROUPS = [
  { key: 'observe', items: ['overview', 'runtime', 'events'] },
  { key: 'deliver', items: ['jobs', 'rollouts', 'approvals'] },
  { key: 'admin', items: ['configuration', 'components', 'audit', 'users', 'settings'] },
] as const

const ITEM_BY_KEY = new Map(NAV_ITEMS.map((item) => [item.key, item]))

// Pages whose backing APIs exist only on the Hub plane (see the local router
// in arkflow-server api/mod.rs): jobs, rollouts, approvals, audit, users.
const HUB_ONLY_PAGES: ReadonlySet<string> = new Set(['jobs', 'rollouts', 'approvals', 'audit', 'users'])

// Hub-only pages that additionally require a specific action from the echoed
// principal; the nav entry stays hidden until both hold.
const ACTION_GATED_PAGES: Record<string, 'manage_users'> = { users: 'manage_users' }

function createQueryClient() {
  return new QueryClient({
    defaultOptions: { queries: { retry: 1, retryDelay: 200, refetchOnWindowFocus: false } },
  })
}

function AppProviders({ children }: { children: ReactNode }) {
  const [queryClient] = useState(createQueryClient)
  return (
    <QueryClientProvider client={queryClient}>
      <BrowserRouter>{children}</BrowserRouter>
    </QueryClientProvider>
  )
}

export function App() {
  return (
    <AppErrorBoundary>
      <AppProviders>
        <ConfirmProvider>
          <ConsoleShell />
        </ConfirmProvider>
      </AppProviders>
    </AppErrorBoundary>
  )
}

function ConsoleShell() {
  const t = useT()
  const locale = useLocale()
  const setLocale = useSetLocale()
  const { setting: themeSetting, setSetting: setThemeSetting } = useTheme()
  const location = useLocation()
  const [menuOpen, setMenuOpen] = useState(false)
  const menuButton = useRef<HTMLButtonElement>(null)
  const rail = useRef<HTMLElement>(null)
  const content = useRef<HTMLElement>(null)
  useEffect(() => {
    if (!menuOpen) return
    const main = content.current
    main?.setAttribute('inert', '')
    rail.current?.querySelector<HTMLButtonElement>('.close-menu')?.focus()
    const desktop = window.matchMedia?.('(min-width: 901px)')
    const close = () => setMenuOpen(false)
    const dismiss = (event: KeyboardEvent) => {
      if (event.key === 'Escape') close()
    }
    const trigger = menuButton.current
    document.addEventListener('keydown', dismiss)
    desktop?.addEventListener('change', close)
    window.addEventListener('popstate', close)
    return () => {
      main?.removeAttribute('inert')
      document.removeEventListener('keydown', dismiss)
      desktop?.removeEventListener('change', close)
      window.removeEventListener('popstate', close)
      trigger?.focus()
    }
  }, [menuOpen])
  const [searchParams, setSearchParams] = useSearchParams()
  const queryClient = useQueryClient()
  const selectedNode = searchParams.get('node_id') ?? ''
  const systemQuery = useSystem()
  const hubMode = hubModeFor(systemQuery.data)
  const nodesQuery = useNodes()
  const liveFailure = useLiveFailure()
  const liveError = liveFailure?.error ?? null
  const nodes = nodesQuery.data?.items ?? []
  // A standby Hub rejects everything but health probes with 503 `hub_standby`;
  // that gets its own explanation instead of the generic stale-state banner.
  // Polling continues, so the banner self-clears when this Hub wins the lease.
  const standby = isStandbyError(nodesQuery.error) || isStandbyError(liveError)
  const [error, setError] = useState('')
  const [live, setLive] = useState(false)
  const [oidcAuthenticated, setOidcAuthenticated] = useState(false)
  const [credentialEpoch, setCredentialEpoch] = useState(0)

  // A credential change must also rebuild the live SSE subscription: the
  // client reads the token only when connecting.
  useEffect(() => {
    const onCredentialChanged = () => setCredentialEpoch((value) => value + 1)
    window.addEventListener('arkflow-credential-changed', onCredentialChanged)
    return () => window.removeEventListener('arkflow-credential-changed', onCredentialChanged)
  }, [])

  const refreshLive = useCallback(() => {
    void queryClient.invalidateQueries({ queryKey: ['live'] })
  }, [queryClient])
  const refresh = () => {
    refreshLive()
    if (hubMode && selectedNode) {
      // Refresh the selected node's read-only snapshot and history, not any
      // candidate/draft, and never re-read them for every live event.
      void queryClient.invalidateQueries({ queryKey: ['config', selectedNode] })
      void queryClient.invalidateQueries({ queryKey: ['config-versions', selectedNode] })
      void queryClient.invalidateQueries({ queryKey: ['config-publications', selectedNode] })
    }
  }

  useEffect(() => {
    // These routes exist only on the Hub. The local plane polls snapshots;
    // a 401 can still initiate credential discovery independently.
    if (!hubMode) return
    void oidcStatus()
      .then((status) => setOidcAuthenticated(status.authenticated))
      .catch(() => setOidcAuthenticated(false))
    // Live events arrive in bursts; coalesce them into one debounced
    // invalidation of the live queries instead of a fan-out per event.
    let pending: number | undefined
    const controller = streamEvents(
      () => {
        window.clearTimeout(pending)
        pending = window.setTimeout(refreshLive, REFRESH_DEBOUNCE_MS)
      },
      (state) => setLive(state === 'connected'),
      selectedNode || undefined,
    )
    return () => {
      window.clearTimeout(pending)
      controller.abort()
    }
  }, [refreshLive, selectedNode, credentialEpoch, hubMode])

  // Query failures render in their own banner so they never clobber error
  // state from mutations and page callbacks; keepPreviousData placeholders on
  // the live queries preserve the last snapshot while the banner is up.
  const stale = nodesQuery.isError || liveError !== null
  const queryError = nodesQuery.isError ? nodesQuery.error : liveError

  const retainedSnapshot = nodesQuery.isError
    ? nodesQuery.data !== undefined
    : Boolean(liveFailure?.dataUpdatedAt)
  const needsAuth = (queryError as ApiError | null)?.status === 401
  const selectedNodeState = nodes.find((node) => node.id === selectedNode)
  const { principal, can } = usePermissions()
  const reportMutationFailure = useMutationFailure()
  const nodeReachable = !selectedNodeState
    ? hubMode !== false || !selectedNode
    : selectedNodeState.state === 'online' || selectedNodeState.state === 'running'
  // Lifecycle controls need the node reachable AND the operate action; the
  // role gate is lenient while the echo is absent (older control plane).
  const canMutate = nodeReachable && can('operate')

  // Both planes label streams with node_id. Only Hub routes include it.
  // In fleet view the row identifies the target even without a URL filter.
  const command = async (id: string, action: 'start' | 'stop' | 'restart', nodeId?: string) => {
    try {
      if (hubMode === undefined) return
      const target = hubMode ? nodeId || selectedNode : undefined
      if (hubMode && !target) throw new Error(t('runtime.nodeReadOnly'))
      setError('')
      await waitForOperation(await api.command(id, action, target))
      await queryClient.invalidateQueries({ queryKey: ['live'] })
    } catch (cause) {
      reportMutationFailure(setError, cause)
    }
  }

  const confirm = useConfirm()
  const unsavedCandidate = useRef<{ node: string } | null>(null)
  const trackCandidate = useCallback((node: string | null) => {
    unsavedCandidate.current = node ? { node } : null
  }, [])
  const allowDiscard = async (kind: 'node' | 'page') => {
    const owner = unsavedCandidate.current
    if (owner && owner.node === selectedNode) {
      const discard = await confirm({
        title: t(kind === 'node' ? 'config.confirmNodeSwitch' : 'config.confirmLeave', { node: owner.node }),
        confirmLabel: t(kind === 'node' ? 'config.discardAndSwitch' : 'config.discardAndLeave'),
        cancelLabel: t('config.keepEditing'),
      })
      // A different editor can be mounted while the confirmation is open.
      return discard && unsavedCandidate.current === owner
    }
    return true
  }
  const setNodeParam = async (value: string) => {
    if (value === selectedNode || !(await allowDiscard('node'))) return
    const next = new URLSearchParams(searchParams)
    if (value) next.set('node_id', value)
    else next.delete('node_id')
    // A page number valid for the previous node can be past the end of the
    // new node's list: restart pagination with the node change.
    next.delete('page')
    setSearchParams(next)
  }

  // Legacy `?page=` links never worked as deep links until recently and carry
  // no path semantics; redirect them to their route, preserving other params.
  const navigate = useNavigate()
  const legacyPage = searchParams.get('page')
  useEffect(() => {
    if (!legacyPage) return
    const known = NAV_ITEMS.find((item) => item.key === legacyPage)
    if (!known) return
    const next = new URLSearchParams(searchParams)
    next.delete('page')
    const search = next.toString()
    navigate(`${known.path}${search ? `?${search}` : ''}`, { replace: true })
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [legacyPage, navigate])

  const current = NAV_ITEMS.find((item) => item.path === location.pathname) ?? NAV_ITEMS[0]
  const pageTitle = t(`nav.${current.key}`)
  useEffect(() => {
    document.documentElement.lang = locale === 'zh' ? 'zh-Hans' : 'en'
    document.title = `${pageTitle} · ArkFlow`
  }, [pageTitle, locale])
  const navSearch = selectedNode ? `?node_id=${encodeURIComponent(selectedNode)}` : ''
  // Hub-only pages: hidden from navigation on a local plane, and a direct
  // URL hit renders an explainer rather than a 404. `undefined` (identity
  // still loading) keeps the full navigation so nothing flashes away.
  const visibleNav = (key: string) => {
    const requiredAction = ACTION_GATED_PAGES[key]
    if (requiredAction) return hubMode === true && can(requiredAction)
    return hubMode !== false || !HUB_ONLY_PAGES.has(key)
  }
  const hubOnly = (page: ReactNode) =>
    hubMode === undefined ? (
      // The identity is still loading: keep the route skeleton while the full
      // navigation shows, rather than querying Hub-only routes a local plane
      // does not serve (the failure would outlive the explainer swap).
      <section className="panel" aria-busy="true">
        <p className="empty">{t('common.loading')}</p>
      </section>
    ) : hubMode === false ? (
      <section className="panel" data-testid="hub-only-explainer">
        <div className="panel-title">
          <h3>{t('perm.hubOnlyTitle')}</h3>
        </div>
        <p className="empty">{t('perm.hubOnlyBody')}</p>
      </section>
    ) : (
      page
    )
  const coldStart =
    nodesQuery.isError &&
    !nodesQuery.data &&
    systemQuery.isError &&
    !systemQuery.data &&
    ['overview', 'runtime'].includes(current.key)
  const connectionLabel = () => {
    if (standby) return t('shell.standby')
    if (needsAuth) return t('token.requiredTitle')
    if (stale && retainedSnapshot) return t('shell.stale')
    if (stale) return t(coldStart ? 'shell.unavailable' : 'shell.partial')
    return t(live ? 'header.liveEvents' : 'header.snapshotMode')
  }
  const copilotEnabled =
    systemQuery.data?.id === 'arkflow-control-hub' &&
    Boolean(systemQuery.data?.capabilities?.includes('ai_copilot'))

  return (
    <CopilotProvider enabled={copilotEnabled} canConfigure={can('configure')}>
      <div className="shell">
        <Toaster theme={resolvedTheme(themeSetting)} position="bottom-right" />
        {menuOpen && <div className="rail-backdrop" onClick={() => setMenuOpen(false)} />}
        <aside ref={rail} className={`side-rail${menuOpen ? ' is-open' : ''}`} id="console-nav">
          <div className="rail-brand">
            <img src="/arkflow.svg" width="34" height="26" alt="" />
            <h1>ArkFlow</h1>
            <button
              className="icon-button close-menu"
              aria-label={t('common.close')}
              onClick={() => setMenuOpen(false)}
            >
              <Glyph name="close" />
            </button>
          </div>
          <nav aria-label={t('shell.navigation')}>
            {NAV_GROUPS.filter((group) => group.items.some(visibleNav)).map((group) => (
              <div className="nav-group" key={group.key}>
                <p className="nav-group-label">{t(`nav.group.${group.key}`)}</p>
                {group.items.map((key) => {
                  const item = ITEM_BY_KEY.get(key)
                  if (!item || !visibleNav(key)) return null
                  return (
                    <NavLink
                      key={item.key}
                      onClick={(event) => {
                        // Preserve native new-tab/window behavior: the draft stays open in this tab.
                        if (
                          event.button !== 0 ||
                          event.ctrlKey ||
                          event.metaKey ||
                          event.shiftKey ||
                          event.altKey
                        )
                          return
                        setMenuOpen(false)
                        if (
                          !unsavedCandidate.current ||
                          item.path === location.pathname ||
                          event.defaultPrevented
                        )
                          return
                        event.preventDefault()
                        void allowDiscard('page').then((discard) => {
                          if (discard) navigate(item.path + navSearch)
                        })
                      }}
                      to={navSearch ? `${item.path}${navSearch}` : item.path}
                      end={item.path === '/'}
                      className={({ isActive }) => (isActive ? 'active' : '')}
                    >
                      <Glyph name={item.key} />
                      {t(`nav.${item.key}`)}
                    </NavLink>
                  )
                })}
              </div>
            ))}
          </nav>
          <footer className="rail-foot">
            <div className="preferences">
              <label>
                <Glyph name="theme" size={15} />
                <select
                  aria-label={t('header.theme')}
                  value={themeSetting}
                  onChange={(event) => setThemeSetting(event.target.value as ThemeSetting)}
                >
                  <option value="dark">{t('theme.dark')}</option>
                  <option value="light">{t('theme.light')}</option>
                  <option value="system">{t('theme.system')}</option>
                </select>
              </label>
              <label>
                <Glyph name="language" size={15} />
                <select
                  aria-label={t('header.language')}
                  value={locale}
                  onChange={(event) => setLocale(event.target.value as Locale)}
                >
                  <option value="zh">中文</option>
                  <option value="en">English</option>
                </select>
              </label>
            </div>
            <div className="account">
              <span className="avatar" aria-hidden="true">
                {principal?.id.slice(0, 1).toUpperCase() || '–'}
              </span>
              <span
                className="identity"
                title={principal ? principal.actions.join(', ') : undefined}
                data-testid="principal-identity"
              >
                {principal
                  ? t('perm.signedInAs', { id: principal.id, roles: principal.roles.join(', ') })
                  : t('perm.identityUnknown')}
              </span>
              {hubMode && oidcAuthenticated && (
                <button
                  onClick={() => {
                    void oidcLogout()
                      .then((ok) => {
                        if (ok) setOidcAuthenticated(false)
                        else setError('Sign-out failed; retry')
                      })
                      .catch(() => setError('Sign-out failed; retry'))
                  }}
                >
                  {t('header.signOut')}
                </button>
              )}
            </div>
          </footer>
        </aside>
        <main ref={content}>
          <header className="console-bar">
            <button
              ref={menuButton}
              type="button"
              className="icon-button open-menu"
              aria-label={t('shell.navigation')}
              aria-expanded={menuOpen}
              aria-controls="console-nav"
              onClick={() => setMenuOpen(true)}
            >
              <Glyph name="menu" size={20} />
            </button>
            <div className="scope">
              <span className="workspace-label">
                <Glyph name="plane" />
                {hubMode === undefined ? t('brand.tagline') : hubMode ? t('shell.hub') : t('shell.local')}
              </span>
              <span className="scope-divider" aria-hidden="true">
                /
              </span>
              <div className="node-select">
                <select
                  aria-label={t('header.computeNode')}
                  value={selectedNode}
                  onChange={(event) => setNodeParam(event.target.value)}
                >
                  <option value="">{t('header.allNodes')}</option>
                  {selectedNode && !selectedNodeState && <option value={selectedNode}>{selectedNode}</option>}
                  {nodes.map((node) => (
                    <option key={node.id} value={node.id}>
                      {node.id} · {displayName(t, 'console', node.state)}
                    </option>
                  ))}
                </select>
                <Glyph name="down" size={14} />
              </div>
            </div>
            <div className="bar-tools">
              <span
                className={`connection ${standby || stale ? 'offline' : live ? 'connected' : 'disconnected'}`}
                role="status"
              >
                {connectionLabel()}
              </span>
              <button
                className="icon-button refresh-button"
                title={t('header.refresh')}
                aria-label={nodesQuery.isFetching ? t('header.refreshing') : t('header.refresh')}
                disabled={nodesQuery.isFetching}
                onClick={refresh}
              >
                <Glyph name="refresh" />
              </button>
              <CopilotHeaderButton />
            </div>
          </header>
          <div className="page-heading">
            <h2>{pageTitle}</h2>
            {principal &&
              principal.actions.every((action) => action === 'read' || action === 'read_audit') && (
                <span className="read-only">
                  <Glyph name="lock" size={13} />
                  {t('shell.readOnly')}
                </span>
              )}
            {nodesQuery.dataUpdatedAt > 0 && (
              <span className="last-sync" title={new Date(nodesQuery.dataUpdatedAt).toLocaleString(locale)}>
                {t('shell.nodeSync', {
                  time: new Date(nodesQuery.dataUpdatedAt).toLocaleTimeString(locale, { hour12: false }),
                })}
              </span>
            )}
          </div>
          {selectedNodeState &&
            selectedNodeState.state !== 'online' &&
            selectedNodeState.state !== 'running' && (
              <div role="status" className="warning">
                {t('warning.nodeUnavailable', { node: selectedNode, state: selectedNodeState.state })}
              </div>
            )}
          {standby ? (
            <div role="status" className="warning">
              {t('warning.hubStandby')}
            </div>
          ) : (
            stale &&
            retainedSnapshot &&
            !needsAuth && (
              <div role="status" className="warning">
                {t('warning.staleState')}
              </div>
            )
          )}
          {error && (
            <div role="alert" className="error">
              {error}
            </div>
          )}
          {queryError && !standby && !needsAuth && (
            <div role="alert" className="error">
              {errorMessage(queryError)}
            </div>
          )}
          <RuntimeTokenPrompt />
          {coldStart ? (
            needsAuth ? null : (
              <section className="panel blank-state">
                <Glyph name="offline" size={32} />
                <h3>{standby ? t('shell.standby') : t('shell.noSnapshot')}</h3>
                <button type="button" disabled={nodesQuery.isFetching} onClick={refresh}>
                  {t('shell.retry')}
                </button>
              </section>
            )
          ) : (
            <Routes>
              <Route
                path="/"
                element={<Overview onError={setError} canManageNodes={can('manage_nodes')} />}
              />
              <Route
                path="/runtime"
                element={
                  <Runtime
                    command={command}
                    canMutate={canMutate && hubMode !== undefined}
                    canOperate={can('operate')}
                    onError={setError}
                  />
                }
              />
              <Route path="/jobs" element={hubOnly(<Jobs onError={setError} canMutate={canMutate} />)} />
              <Route
                path="/configuration"
                element={
                  <Configuration
                    onError={setError}
                    nodeId={hubMode === false ? undefined : selectedNode || undefined}
                    nodes={nodes}
                    nodesPending={nodesQuery.isPending}
                    nodesUnavailable={nodesQuery.isError && !nodesQuery.data}
                    onSelectNode={setNodeParam}
                    onUnsavedNodeCandidate={trackCandidate}
                    canMutate={nodeReachable && can('configure')}
                  />
                }
              />
              <Route
                path="/rollouts"
                element={hubOnly(<Rollouts onError={setError} canMutate={can('manage_rollouts')} />)}
              />
              <Route
                path="/approvals"
                element={hubOnly(
                  <Approvals
                    onError={setError}
                    canMutate={can('approve_rollouts')}
                    canSubmit={can('manage_rollouts')}
                  />,
                )}
              />
              <Route path="/components" element={<Components onError={setError} />} />
              <Route path="/events" element={<Events />} />
              <Route path="/audit" element={hubOnly(<Audit onError={setError} />)} />
              <Route
                path="/users"
                element={hubOnly(<Users onError={setError} canManageUsers={can('manage_users')} />)}
              />
              <Route
                path="/settings"
                element={<Settings hubMode={hubMode} canManageWebhooks={can('manage_webhooks')} />}
              />
              <Route path="*" element={<Navigate to="/" replace />} />
            </Routes>
          )}
        </main>
        <CopilotDrawer />
      </div>
    </CopilotProvider>
  )
}

function CopilotHeaderButton() {
  const t = useT()
  const copilot = useCopilot()
  if (!copilot.enabled) return null
  return (
    <button
      type="button"
      className="copilot-trigger"
      data-testid="copilot-header-button"
      onClick={() => copilot.setOpen(!copilot.open)}
    >
      {t('copilot.button')}
    </button>
  )
}
