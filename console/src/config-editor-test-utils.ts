import { act, screen, waitFor } from '@testing-library/react'
import { getConfigEditorView } from './features/config-editor'

export const configEditor = () => screen.getByRole('textbox', { name: 'Configuration editor' })

export const configEditorText = () => getConfigEditorView(configEditor())?.state.doc.toString()

export async function findConfigText(expected: string | RegExp) {
  await waitFor(() => {
    const current = configEditorText()
    if (typeof expected === 'string' ? current !== expected : !expected.test(current ?? '')) {
      throw new Error('The configuration editor has not received the expected content')
    }
  })
  return configEditor()
}

export function changeConfigText(value: string) {
  act(() => {
    const view = getConfigEditorView(configEditor())!
    view.dispatch({ changes: { from: 0, to: view.state.doc.length, insert: value } })
  })
}
