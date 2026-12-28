import { describe, expect, it } from 'vitest'
import {
  ORPHAN_WAIT_THRESHOLD_MS,
  formatApprovalWaitDuration,
  getCellFaultCategories,
  matchesCellFaultFilter,
} from '../cellHealthFilters'

describe('cellHealthFilters', () => {
  it('legacy accounts omitting all telemetry fields match no fault categories', () => {
    const legacy = {}
    expect(getCellFaultCategories(legacy)).toEqual([])
    expect(matchesCellFaultFilter(legacy, null)).toBe(true)
    expect(matchesCellFaultFilter(legacy, 'needs_recover')).toBe(false)
    expect(matchesCellFaultFilter(legacy, 'readiness_latch')).toBe(false)
    expect(matchesCellFaultFilter(legacy, 'runs_unknown')).toBe(false)
    expect(matchesCellFaultFilter(legacy, 'circuit_open')).toBe(false)
    expect(matchesCellFaultFilter(legacy, 'orphan_waiting')).toBe(false)
  })

  it('classifies each fault category accurately', () => {
    const account = {
      needs_recover: true,
      readiness_latch: 'termination_unconfirmed',
      runs_unknown: true,
      auto_heal_state: 'circuit_open',
      max_approval_wait_ms: ORPHAN_WAIT_THRESHOLD_MS,
    }
    expect(getCellFaultCategories(account)).toEqual([
      'needs_recover',
      'readiness_latch',
      'runs_unknown',
      'circuit_open',
      'orphan_waiting',
    ])
    expect(matchesCellFaultFilter(account, 'circuit_open')).toBe(true)
    expect(matchesCellFaultFilter({ node_reason: 'auto_heal_circuit_open' }, 'circuit_open')).toBe(true)
    expect(matchesCellFaultFilter({ max_approval_wait_ms: ORPHAN_WAIT_THRESHOLD_MS - 1 }, 'orphan_waiting')).toBe(false)
  })

  it('formats approval wait durations cleanly', () => {
    expect(formatApprovalWaitDuration(0)).toBe('')
    expect(formatApprovalWaitDuration(18 * 60_000)).toBe('18m')
    expect(formatApprovalWaitDuration(60 * 60_000)).toBe('1h')
    expect(formatApprovalWaitDuration(95 * 60_000)).toBe('1h35m')
  })
})
