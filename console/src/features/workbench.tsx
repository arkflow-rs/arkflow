import { useEffect, useRef, useState, type ReactNode } from 'react'
import { useT } from '../i18n'
import { Glyph, type GlyphName } from './console-icons'
import { PAGE_SIZES } from './shared'

export function PaneTitle({
  title,
  count,
  children,
}: {
  title: string
  count?: string
  children?: ReactNode
}) {
  return (
    <div className="panel-title pane-title">
      <div className="pane-name">
        <h3>{title}</h3>
        {count && <small>{count}</small>}
      </div>
      {children}
    </div>
  )
}

export function SearchBox({
  label,
  value,
  placeholder,
  exact = false,
  onChange,
}: {
  label: string
  value: string
  placeholder?: string
  exact?: boolean
  onChange: (next: string) => void
}) {
  // Keep an unfinished word separator in the input, not in the exact query.
  const [draft, setDraft] = useState<string | null>(null)
  const [previousValue, setPreviousValue] = useState(value)
  if (value !== previousValue) {
    setPreviousValue(value)
    // Keep a draft when the parent acknowledges our trimmed edit, but discard
    // it when navigation changes the committed value to something else.
    if (draft !== null && draft.trim() !== value) setDraft(null)
  }
  return (
    <label className="work-search">
      <Glyph name="search" size={16} />
      <input
        type="search"
        aria-label={label}
        placeholder={placeholder ?? label}
        value={exact && draft?.trim() === value ? draft : value}
        onChange={(event) => {
          const raw = event.target.value
          if (!exact) return onChange(raw)
          const next = raw.trim()
          setDraft(next === raw ? null : raw)
          if (next !== value) onChange(next)
        }}
        onBlur={exact ? () => setDraft(null) : undefined}
      />
    </label>
  )
}

export function Note({ icon, children }: { icon: GlyphName; children: ReactNode }) {
  return (
    <div className="work-note">
      <Glyph name={icon} size={15} />
      <span>{children}</span>
    </div>
  )
}

// The backend matches exact fields, not a text query over the visible page.
export function RecordFilters({
  fields,
  pageSize,
  onChange,
  onClear,
}: {
  fields: { key: string; label: string; value?: string }[]
  pageSize: number
  onChange: (key: string, value: string) => void
  onClear?: () => void
}) {
  const t = useT()
  return (
    <div className="record-filters">
      {fields.map((field) => (
        <SearchBox
          key={field.key}
          exact
          label={field.label}
          value={field.value ?? ''}
          onChange={(value) => onChange(field.key, value)}
        />
      ))}
      <select
        aria-label={t('list.pageSize')}
        value={pageSize}
        onChange={(event) => onChange('page_size', event.target.value)}
      >
        {PAGE_SIZES.map((value) => (
          <option key={value} value={value}>
            {t('list.pageSize')}: {value}
          </option>
        ))}
      </select>
      {onClear && (
        <button className="reset-filter" onClick={onClear}>
          {t('common.clearFilters')}
        </button>
      )}
    </div>
  )
}

// Inline inspectors are deliberately not modal: the operator can still use
// the list. Reveal an opened panel once (not on each background refresh).
export function useReveal<T extends HTMLElement>(identity: string) {
  const pane = useRef<T>(null)
  useEffect(() => {
    const el = pane.current
    if (!el) return
    const trigger = document.activeElement
    el.focus({ preventScroll: true })
    el.scrollIntoView?.({ block: 'start' })
    return () => {
      if (
        trigger instanceof HTMLElement &&
        trigger.isConnected &&
        (el.contains(document.activeElement) || document.activeElement === document.body)
      )
        trigger.focus()
    }
  }, [identity])
  return pane
}
