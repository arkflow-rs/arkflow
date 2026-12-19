import { useEffect, useRef } from 'react'
import { Annotation, EditorState, type Extension } from '@codemirror/state'
import { EditorView, keymap, lineNumbers, placeholder as editorPlaceholder } from '@codemirror/view'
import { defaultKeymap, history, historyKeymap } from '@codemirror/commands'
import { json } from '@codemirror/lang-json'
import { yaml } from '@codemirror/legacy-modes/mode/yaml'
import { StreamLanguage } from '@codemirror/language'
import { useT } from '../i18n'

/**
 * Live EditorView for each mounted editor host element. Tests (and the
 * Copilot proposal loader, if it ever needs programmatic access) read the
 * document via `getConfigEditorView(el).state.doc` instead of guessing at
 * contenteditable internals.
 */
const externalUpdate = Annotation.define<boolean>()
const editorViews = new WeakMap<HTMLElement, EditorView>()

export function getConfigEditorView(host: Element | null): EditorView | undefined {
  const container = host?.closest<HTMLElement>('.config-editor')
  return container ? editorViews.get(container) : undefined
}

/**
 * C9 (polish-console-fixes): the configuration editor on CodeMirror 6 —
 * syntax highlighting for YAML/JSON, line numbers, and undo history. The
 * theme rides the console's dark/light tokens via `.cm-editor` CSS so both
 * themes stay complete. Errors are reported as plain issue rows below the
 * editor (the validation report carries line paths), keeping this wrapper
 * stateless about validation.
 */
export function ConfigEditor({
  value,
  format,
  readOnly,
  placeholder,
  onChange,
}: {
  value: string
  format: 'yaml' | 'json' | 'toml'
  readOnly: boolean
  placeholder?: string
  onChange: (next: string) => void
}) {
  const label = useT()('config.editorLabel')
  const host = useRef<HTMLDivElement | null>(null)
  const view = useRef<EditorView | null>(null)
  // Latest props reachable from the update listener without re-creating it.
  // The assignment happens in an effect, never during render (react-hooks/refs).
  const onChangeRef = useRef(onChange)
  useEffect(() => {
    onChangeRef.current = onChange
  }, [onChange])

  useEffect(() => {
    const language: Extension =
      format === 'json' ? json() : format === 'yaml' ? StreamLanguage.define(yaml) : []
    const state = EditorState.create({
      doc: value,
      extensions: [
        lineNumbers(),
        history(),
        keymap.of([...defaultKeymap, ...historyKeymap]),
        EditorState.readOnly.of(readOnly),
        EditorView.editable.of(!readOnly),
        EditorView.contentAttributes.of({ 'aria-label': label, 'aria-readonly': String(readOnly) }),
        EditorView.updateListener.of((update) => {
          if (update.docChanged && !update.transactions.some((tr) => tr.annotation(externalUpdate))) {
            onChangeRef.current(update.state.doc.toString())
          }
        }),
        placeholder ? editorPlaceholder(placeholder) : [],
        language,
      ],
    })
    const created = new EditorView({ state, parent: host.current ?? undefined })
    view.current = created
    if (host.current) editorViews.set(host.current, created)
    return () => {
      created.destroy()
      view.current = null
    }
    // The editor instance is created once per format change; doc syncs below.
    // eslint-disable-next-line react-hooks/exhaustive-deps -- value flows through dispatch, format recreates
  }, [format, readOnly, label, placeholder])

  // External value changes (hydration, proposal load, format conversion)
  // must reach the editor without clobbering the user's cursor while typing.
  useEffect(() => {
    const current = view.current
    if (!current) return
    const doc = current.state.doc.toString()
    if (doc !== value) {
      current.dispatch({
        changes: { from: 0, to: doc.length, insert: value },
        annotations: externalUpdate.of(true),
      })
    }
  }, [value])

  return (
    <div
      ref={host}
      className="config-editor"
      data-testid="config-editor"
      data-readonly={readOnly ? 'true' : 'false'}
    />
  )
}
