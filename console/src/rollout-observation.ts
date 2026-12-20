import type { Rollout } from './api'

export function sameRolloutIdentity(a: Rollout, b: Rollout): boolean {
  return (
    a.rollout_id === b.rollout_id &&
    a.created_at_ms === b.created_at_ms &&
    a.config_version_id === b.config_version_id
  )
}

// Compare only observations of the same rollout. A server with durable
// revisions does not use wall-clock timestamps to order read snapshots.
export function compareRolloutObservations(a: Rollout, b: Rollout): number {
  const left = typeof a.revision === 'string' && /^\d+$/.test(a.revision) ? BigInt(a.revision) : undefined
  const right = typeof b.revision === 'string' && /^\d+$/.test(b.revision) ? BigInt(b.revision) : undefined
  if (left !== undefined && right !== undefined) return left > right ? 1 : left < right ? -1 : 0
  if (left !== undefined) return 1
  if (right !== undefined) return -1
  // Older Hubs do not publish revisions. Preserve the conservative display
  // fallback, including the caller's explicit handling of tied progress.
  return Math.sign(a.updated_at_ms - b.updated_at_ms)
}
