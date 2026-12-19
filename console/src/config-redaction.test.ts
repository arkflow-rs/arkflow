import { describe, expect, it, vi } from 'vitest'
import { parse, stringify as yaml } from 'yaml'
import { candidateRedactionIssue } from './features/config-redaction'

vi.mock('yaml', async (importOriginal) => {
  const original = await importOriginal<typeof import('yaml')>()
  return { ...original, parse: vi.fn(original.parse) }
})

describe('Hub candidate redaction checks', () => {
  it('always checks the parser result before allowing the Hub to validate YAML', () => {
    vi.mocked(parse).mockReturnValueOnce({ streams: [{ label: '<redacted>' }] })
    expect(candidateRedactionIssue('streams: []', 'yaml')).toBe('config.replaceMasked')
  })

  it.each(['******', '<redacted>', '[REDACTED]'])('rejects parsed config values containing %s', (mask) => {
    const candidate = { streams: [{ options: { labels: ['ordinary', mask] } }] }
    expect(candidateRedactionIssue(yaml(candidate), 'yaml')).toBe('config.replaceMasked')
    expect(candidateRedactionIssue(JSON.stringify(candidate), 'json')).toBe('config.replaceMasked')
  })

  it('ignores YAML comments and accepts ordinary string, numeric, boolean and null values', () => {
    const data = { streams: [], name: 'example', retries: 2, enabled: false, comment: null }
    expect(candidateRedactionIssue('# <redacted> snapshot comment\n' + yaml(data), 'yaml')).toBeUndefined()
    expect(candidateRedactionIssue(JSON.stringify(data), 'json')).toBeUndefined()
  })

  it('does not clear a document with unfinished syntax for remote validation', () => {
    expect(candidateRedactionIssue('streams: [', 'yaml')).toBe('config.invalidDocument')
    expect(candidateRedactionIssue('{"streams":', 'json')).toBe('config.invalidDocument')
  })
})
