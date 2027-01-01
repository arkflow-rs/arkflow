import { Component } from '../api'
import { useT } from '../i18n'

export const componentKinds = ['input', 'processor', 'output'] as const
export type ComponentKind = (typeof componentKinds)[number]

const registryKinds = [...componentKinds, 'buffer', 'codec', 'temporary'] as const
export type RegistryKind = (typeof registryKinds)[number]

export function filterComponents(items: Component[], kind: RegistryKind, query: string) {
  const normalized = query.trim().toLowerCase()
  return items.filter(
    (item) =>
      item.kind === kind &&
      (!normalized || `${item.name} ${item.description ?? ''}`.toLowerCase().includes(normalized)),
  )
}

type BrowserProps<K extends RegistryKind> = {
  kind: K
  query: string
  onKindChange: (kind: K) => void
  onQueryChange: (query: string) => void
  count: number
}

// Only pipeline node kinds can be added from the Job palette.
export function ComponentBrowserControls(props: BrowserProps<ComponentKind>) {
  return <KindControls {...props} kinds={componentKinds} />
}

export function RegistryBrowserControls({
  items,
  ...props
}: BrowserProps<RegistryKind> & { items: Component[] }) {
  const kinds = registryKinds.filter(
    (kind) =>
      componentKinds.some((nodeKind) => nodeKind === kind) ||
      kind === props.kind ||
      items.some((item) => item.kind === kind),
  )
  return <KindControls {...props} kinds={kinds} />
}

function KindControls<K extends RegistryKind>({
  kind,
  query,
  onKindChange,
  onQueryChange,
  count,
  kinds,
}: BrowserProps<K> & { kinds: readonly K[] }) {
  const t = useT()
  return (
    <div className="component-browser-controls">
      <input
        aria-label={t('browser.searchAriaLabel')}
        placeholder={t('browser.searchPlaceholder')}
        value={query}
        onChange={(event) => onQueryChange(event.target.value)}
      />
      <div className="component-kind-tabs" role="tablist" aria-label={t('browser.kindAriaLabel')}>
        {kinds.map((value) => (
          <button
            type="button"
            role="tab"
            aria-selected={kind === value}
            className={kind === value ? 'active' : ''}
            aria-label={t(`work.${value}`)}
            tabIndex={kind === value ? 0 : -1}
            onKeyDown={(event) => {
              const index = kinds.indexOf(value)
              const next =
                event.key === 'ArrowLeft'
                  ? (index + kinds.length - 1) % kinds.length
                  : event.key === 'ArrowRight'
                    ? (index + 1) % kinds.length
                    : event.key === 'Home'
                      ? 0
                      : event.key === 'End'
                        ? kinds.length - 1
                        : null
              if (next === null) return
              event.preventDefault()
              onKindChange(kinds[next])
              event.currentTarget.parentElement?.querySelectorAll('button')[next]?.focus()
            }}
            key={value}
            onClick={() => onKindChange(value)}
          >
            {t(`work.${value}`)}
          </button>
        ))}
      </div>
      <small>{t('browser.matching', { count })}</small>
    </div>
  )
}
