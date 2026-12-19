import { parse as parseYaml } from 'yaml'
import type { ConfigCandidate } from '../api'

const marker = /\*{6}|<redacted>|\[redacted\]/i

function hasMaskedValue(root: unknown): boolean {
  const pending: unknown[] = [root]
  const seen = new WeakSet<object>()
  while (pending.length) {
    const value = pending.pop()
    if (typeof value === 'string' && marker.test(value)) return true
    if (!value || typeof value !== 'object' || seen.has(value)) continue
    seen.add(value)
    for (const [key, child] of Object.entries(value)) {
      if (marker.test(key)) return true
      pending.push(child)
    }
  }
  return false
}

export function candidateRedactionIssue(content: string, format: ConfigCandidate['format']) {
  // TOML is not a manual import format and has no parser in the console. Preserve its
  // existing literal-marker check; the Hub still validates every accepted candidate.
  if (format === 'toml' && !marker.test(content)) return
  try {
    const parsed: unknown = format === 'json' ? JSON.parse(content) : parseYaml(content)
    if (hasMaskedValue(parsed)) return 'config.replaceMasked'
  } catch {
    return format === 'toml' || marker.test(content) ? 'config.replaceMasked' : 'config.invalidDocument'
  }
}
