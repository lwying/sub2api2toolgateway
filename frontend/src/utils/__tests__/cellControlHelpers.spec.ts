import { describe, expect, it } from 'vitest'
import {
  buildHealthDetailFallback,
  sanitizeDisplayMessage,
  summarizeBatchReceipts,
  validateSelfHealPolicyPatch,
  validateStopRunForm,
} from '../cellControlHelpers'

describe('cellControlHelpers', () => {
  it('sanitizes bearer tokens, emails, control chars and caps length to 256', () => {
    const out = sanitizeDisplayMessage('Bearer secret123 user@example.com \n' + 'x'.repeat(300))
    expect(out).not.toContain('secret123')
    expect(out).not.toContain('user@example.com')
    expect(out).not.toContain('\n')
    expect(out.length).toBeLessThanOrEqual(256)
  })

  it('builds snapshot fallback when live control is unreachable', () => {
    const fb = buildHealthDetailFallback({
      cell_id: 'cell-01',
      observed_at: '2026-12-28T05:00:00Z',
      runs_unknown: true,
      auto_heal_state: 'circuit_open',
    })
    expect(fb.source).toBe('snapshot_fallback')
    expect(fb.observed_at).toBe('2026-12-28T05:00:00Z')
    expect(fb.runs_unknown).toBe(true)
  })

  it('validates strict 7-tuple stop-run and rejects wildcards', () => {
    expect(
      validateStopRunForm({
        scope: { tenant: 't1', runtime: 'rt1', session: 's1' },
        owner: 'o1',
        incarnation: 'i1',
        run: 'r1',
        fence: 3,
        operation_id: 'op-1',
      })
    ).toBeNull()
    expect(
      validateStopRunForm({
        scope: { tenant: 't1', runtime: '*', session: 's1' },
        owner: 'o1',
        incarnation: 'i1',
        run: 'r1',
        fence: 3,
        operation_id: 'op-1',
      })
    ).not.toBeNull()
    expect(
      validateStopRunForm({
        scope: { tenant: 't1', runtime: 'rt1', session: 's1' },
        owner: 'o1',
        incarnation: 'i1',
        run: 'r1',
        fence: 0,
        operation_id: 'op-1',
      })
    ).not.toBeNull()
  })

  it('validates self-heal policy bounds and formats batch summary', () => {
    expect(validateSelfHealPolicyPatch({ idle_quiet_window_seconds: 600, max_recover_attempts: 3 })).toBeNull()
    expect(validateSelfHealPolicyPatch({ idle_quiet_window_seconds: 10 })).not.toBeNull()
    expect(
      summarizeBatchReceipts({ total: 4, succeeded: 2, unsupported: 1, denied: 0, failed: 1, items: [] })
    ).toBe('total=4 ok=2 unsupported=1 denied=0 failed=1')
  })
})
