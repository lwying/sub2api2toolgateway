import type { Account } from '@/types'

export type CellFaultCategory =
  | 'needs_recover'
  | 'readiness_latch'
  | 'runs_unknown'
  | 'circuit_open'
  | 'egress_challenged'
  | 'orphan_waiting'

export const ORPHAN_WAIT_THRESHOLD_MS = 15 * 60 * 1000 // 15m

export const CELL_FAULT_CATEGORIES: CellFaultCategory[] = [
  'needs_recover',
  'readiness_latch',
  'runs_unknown',
  'circuit_open',
  'egress_challenged',
  'orphan_waiting',
]

export type CellHealthFilterable = Pick<
  Account,
  | 'needs_recover'
  | 'readiness_latch'
  | 'runs_unknown'
  | 'auto_heal_state'
  | 'node_reason'
  | 'max_approval_wait_ms'
  | 'cell_upstream_health'
>

export function getCellFaultCategories(account: CellHealthFilterable): CellFaultCategory[] {
  const out: CellFaultCategory[] = []
  if (account.needs_recover === true) {
    out.push('needs_recover')
  }
  if (typeof account.readiness_latch === 'string' && account.readiness_latch.trim() !== '') {
    out.push('readiness_latch')
  }
  if (account.runs_unknown === true) {
    out.push('runs_unknown')
  }
  if (account.auto_heal_state === 'circuit_open' || account.node_reason === 'auto_heal_circuit_open') {
    out.push('circuit_open')
  }
  if (
    account.cell_upstream_health?.reason_code === 'egress_challenged' ||
    account.node_reason === 'egress_challenged'
  ) {
    out.push('egress_challenged')
  }
  if (typeof account.max_approval_wait_ms === 'number' && account.max_approval_wait_ms >= ORPHAN_WAIT_THRESHOLD_MS) {
    out.push('orphan_waiting')
  }
  return out
}

export function matchesCellFaultFilter(
  account: CellHealthFilterable,
  filter: CellFaultCategory | null
): boolean {
  if (!filter) return true
  return getCellFaultCategories(account).includes(filter)
}

export function formatApprovalWaitDuration(ms: number | null | undefined): string {
  if (typeof ms !== 'number' || !Number.isFinite(ms) || ms <= 0) return ''
  const minutes = Math.floor(ms / 60_000)
  if (minutes < 60) return `${minutes}m`
  const hours = Math.floor(minutes / 60)
  const rem = minutes % 60
  return rem > 0 ? `${hours}h${rem}m` : `${hours}h`
}
