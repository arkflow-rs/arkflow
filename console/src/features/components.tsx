import { useEffect, useMemo, useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import { api, errorMessage } from '../api'
import type { Component } from '../api'
import { useT } from '../i18n'
import { ComponentBrowserControls, ComponentKind, filterComponents } from './component-browser'
import { Glyph } from './console-icons'
import { PaneTitle } from './workbench'
import { Blank, SkeletonRows } from './shared'

const emptyCatalog: Component[] = []

function fieldsOf(schema: unknown) {
  if (!schema || typeof schema !== 'object' || !('properties' in schema)) return []
  const props = schema.properties
  if (!props || typeof props !== 'object' || Array.isArray(props)) return []
  const required = 'required' in schema && Array.isArray(schema.required) ? schema.required : []
  return Object.entries(props).map(([name, spec]) => ({
    name,
    type:
      typeof spec?.type === 'string'
        ? spec.type
        : Array.isArray(spec?.type)
          ? spec.type.filter((item: unknown) => typeof item === 'string').join(' | ')
          : '—',
    required: required.includes(name),
  }))
}

export function Components({ onError }: { onError: (message: string) => void }) {
  const t = useT()
  const componentsQuery = useQuery({
    queryKey: ['components'],
    queryFn: () => api.components(),
    staleTime: Infinity,
  })
  const items = componentsQuery.data ?? emptyCatalog
  const [kind, setKind] = useState<ComponentKind>('input')
  const [query, setQuery] = useState('')
  const [selected, setSelected] = useState<string>()
  useEffect(() => {
    if (componentsQuery.isError) onError(errorMessage(componentsQuery.error))
  }, [componentsQuery.isError, componentsQuery.error, onError])
  const visible = useMemo(() => filterComponents(items, kind, query), [items, kind, query])
  useEffect(() => {
    // Clamp the selection to the filtered list: a deliberate state-adjust
    // on external change rather than a derived value, because `selected`
    // stays user-owned while the list is externally filtered.
    if (!visible.some((item) => `${item.kind}:${item.name}` === selected))
      // eslint-disable-next-line react-hooks/set-state-in-effect
      setSelected(visible[0] && `${visible[0].kind}:${visible[0].name}`)
  }, [visible, selected])
  const current = visible.find((item) => `${item.kind}:${item.name}` === selected)
  const fields = fieldsOf(current?.schema)
  return (
    <section className="panel work-pane component-catalogue">
      <PaneTitle
        title={t('components.title')}
        count={componentsQuery.data ? t('common.registered', { count: items.length }) : undefined}
      />
      <ComponentBrowserControls
        kind={kind}
        query={query}
        onKindChange={setKind}
        onQueryChange={setQuery}
        count={visible.length}
      />
      {componentsQuery.isPending ? (
        <SkeletonRows rows={7} />
      ) : componentsQuery.isError ? (
        <Blank icon="offline" text={errorMessage(componentsQuery.error)} />
      ) : !visible.length ? (
        <div className="catalog-empty">
          <Blank icon="search" text={t('components.noMatches')} />
          {query && <button onClick={() => setQuery('')}>{t('common.clearFilters')}</button>}
        </div>
      ) : (
        <div className="component-browser">
          <div className="component-list">
            {visible.map((item) => (
              <button
                type="button"
                className={current === item ? 'selected' : ''}
                key={`${item.kind}-${item.name}`}
                aria-pressed={current === item}
                onClick={() => setSelected(`${item.kind}:${item.name}`)}
              >
                <Glyph name={kind} />
                <span>
                  <strong>{item.name}</strong>
                  <small>{item.description ?? t('components.noDescription')}</small>
                </span>
                <Glyph name="chevron" size={15} />
              </button>
            ))}
          </div>
          {current && (
            <div className="component-detail" key={selected}>
              <div className="component-name">
                <h4>{current.name}</h4>
                <span>{t(`work.${kind}`)}</span>
              </div>
              <p>{current.description ?? t('components.noDescription')}</p>
              {current.example !== undefined && (
                <details open>
                  <summary>{t('components.example')}</summary>
                  <pre className="schema">{JSON.stringify(current.example, null, 2)}</pre>
                </details>
              )}
              {fields.length > 0 && (
                <details open>
                  <summary>
                    {t('work.fields')} · {fields.length}
                  </summary>
                  <div className="field-guide">
                    {fields.map((field) => (
                      <div key={field.name}>
                        <code>{field.name}</code>
                        <small>{field.type}</small>
                        <span>{t(field.required ? 'work.required' : 'work.optional')}</span>
                      </div>
                    ))}
                  </div>
                </details>
              )}
              <details>
                <summary>{t('components.schema')}</summary>
                {current.schema !== undefined ? (
                  <pre className="schema">{JSON.stringify(current.schema, null, 2)}</pre>
                ) : (
                  <p>{t('work.noSchema')}</p>
                )}
              </details>
            </div>
          )}
        </div>
      )}
    </section>
  )
}
