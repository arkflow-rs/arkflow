import { useCallback } from 'react'
import { useSystem } from './queries'
import type { OperatorAction, PrincipalEcho, SystemResource } from './api'

/** The Hub plane advertises `fleet_aggregation`; the local standalone plane
 * does not. Drives mode-aware navigation (Hub-only pages). */
const HUB_CAPABILITY = 'fleet_aggregation'

export type Permissions = {
  /** Echoed principal, or null when the control plane predates the echo. */
  principal: PrincipalEcho | null
  /** Action gate for mutating controls. Lenient (always true) while the
   * echo is absent: an older control plane cannot be asked for roles, and
   * locking every button would be worse than showing them. */
  can: (action: OperatorAction) => boolean
}

export function usePermissions(): Permissions {
  const system = useSystem()
  const principal = system.data?.principal ?? null
  const actions = principal?.actions
  const can = useCallback((action: OperatorAction) => (actions ? actions.includes(action) : true), [actions])
  return { principal, can }
}

/** `true` when connected to a Hub, `false` on a local plane, and
 * `undefined` while the system identity is still loading (the shell then
 * keeps the full navigation rather than flashing pages away). */
export function hubModeFor(system?: SystemResource): boolean | undefined {
  if (system?.id === 'arkflow-control-hub') return true
  return system?.capabilities?.includes(HUB_CAPABILITY)
}
