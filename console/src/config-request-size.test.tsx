import { act, cleanup, fireEvent, render, screen } from '@testing-library/react'
import { toast } from 'sonner'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { api, type ConfigCandidate } from './api'
import { HubCandidateActions } from './features/config-candidate'

const limit = 2 * 1024 * 1024
const bytes = (s: string) => new Blob([s]).size
const yaml = (content: string): ConfigCandidate => ({ format: 'yaml', content })

// A valid YAML document: one stream list and a comment. Quoted, multilingual
// text in that comment has a different size on disk and in a JSON request.
function atLimit(): string {
  const start = 'streams: []\n# 站点 "杭州": '
  const left = limit - bytes(JSON.stringify(yaml(start)))
  return start + '"'.repeat(Math.floor(left / 2)) + 'x'.repeat(left % 2)
}

afterEach(() => {
  cleanup()
  vi.restoreAllMocks()
  vi.unstubAllGlobals()
})

describe('Hub configuration request size', () => {
  it('imports an exact-limit YAML file but keeps the editor unchanged one wire byte over', async () => {
    const create = vi.fn()
    const error = vi.spyOn(toast, 'error').mockImplementation(() => 0)
    render(<HubCandidateActions disabled={false} onCreate={create} />)
    const input = screen.getByLabelText('Import YAML')
    const text = atLimit()
    for (const content of [text, text + 'a']) {
      const file = new File([content], 'station.yaml', { type: 'text/yaml' })
      expect(file.size).toBeLessThanOrEqual(1024 * 1024)
      // jsdom's File lacks text(); retain File's actual encoded size.
      Object.defineProperty(file, 'text', { value: async () => content })
      await act(async () => fireEvent.change(input, { target: { files: [file] } }))
    }
    expect(create).toHaveBeenCalledTimes(1)
    expect(create.mock.calls[0][0] === text).toBe(true)
    expect(error).toHaveBeenCalledWith(expect.stringContaining('2 MiB'))
  })

  it.each(['validateConfig', 'applyConfig'] as const)(
    '%s measures the final edited candidate and only sends the allowed body',
    async (action) => {
      const fetch = vi.fn<typeof globalThis.fetch>(async () => new Response('{}'))
      vi.stubGlobal('fetch', fetch)
      const content = atLimit()
      const serialized = JSON.stringify(yaml(content))
      expect(bytes(serialized)).toBe(limit)
      expect(serialized.length).toBeLessThan(limit)
      await api[action](yaml(content), 'edge-a')
      expect(fetch).toHaveBeenCalledTimes(1)
      expect(fetch.mock.calls[0][1]?.body === serialized).toBe(true)
      expect(bytes(JSON.stringify(yaml(content + 'a')))).toBe(limit + 1)
      await expect(api[action](yaml(content + 'a'), 'edge-a')).rejects.toThrow('2 MiB')
      expect(fetch).toHaveBeenCalledTimes(1)
    },
  )
})
