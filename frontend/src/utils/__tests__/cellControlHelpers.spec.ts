import { describe, expect, it } from 'vitest'
import {
  buildHealthDetailFallback,
  defaultBatchSelfHealPolicy,
  extractApiErrorMessage,
  extractBatchSelfHealPolicyPayload,
  extractSelfHealPolicyPayload,
  formatDurationMs,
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

  it('validates strict 7-tuple stop-run with required generation and rejects wildcards', () => {
    expect(
      validateStopRunForm({
        scope: { tenant: 't1', runtime: 'rt1', session: 's1' },
        owner: 'o1',
        incarnation: 'i1',
        run: 'r1',
        fence: 3,
        generation: 'gen-1',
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
        generation: 'gen-1',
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
        generation: 'gen-1',
        operation_id: 'op-1',
      })
    ).not.toBeNull()
    expect(
      validateStopRunForm({
        scope: { tenant: 't1', runtime: 'rt1', session: 's1' },
        owner: 'o1',
        incarnation: 'i1',
        run: 'r1',
        fence: 3,
        generation: '',
        operation_id: 'op-1',
      })
    ).not.toBeNull()
    expect(
      validateStopRunForm({
        scope: { tenant: 't1', runtime: 'rt1', session: 's1' },
        owner: 'o1',
        incarnation: 'i1',
        run: 'r1',
        fence: 3,
        generation: 'gen-*',
        operation_id: 'op-1',
      })
    ).not.toBeNull()
  })

  it('validates self-heal policy bounds and formats batch summary', () => {
    expect(
      validateSelfHealPolicyPatch({
        idle_quiet_window_seconds: 600,
        max_recover_attempts: 3,
        backoff_seconds: [15, 45, 120],
        rate_limited_orphan_subagent_grace_seconds: 180,
        rate_limited_orphan_main_grace_seconds: 600,
      })
    ).toBeNull()
    expect(validateSelfHealPolicyPatch({ backoff_seconds: [30, 30, 60] })).toBeNull()
    expect(validateSelfHealPolicyPatch({ backoff_seconds: [60, 30] })).not.toBeNull()
    expect(validateSelfHealPolicyPatch({ backoff_seconds: [] })).not.toBeNull()
    expect(validateSelfHealPolicyPatch({ rate_limited_orphan_subagent_grace_seconds: 30 })).not.toBeNull()
    expect(
      validateSelfHealPolicyPatch({
        rate_limited_orphan_subagent_grace_seconds: 300,
        rate_limited_orphan_main_grace_seconds: 200,
      })
    ).not.toBeNull()
    expect(validateSelfHealPolicyPatch({ idle_quiet_window_seconds: 10 })).not.toBeNull()
    expect(
      summarizeBatchReceipts({ total: 4, succeeded: 2, unsupported: 1, denied: 0, failed: 1, items: [] })
    ).toBe('total=4 ok=2 unsupported=1 denied=0 failed=1')
  })

  it('rejects special stop-run chars, spaces, and tokens over 256 bytes/chars', () => {
    const valid = {
      scope: { tenant: 't1', runtime: 'rt1', session: 's1' },
      owner: 'o1',
      incarnation: 'i1',
      run: 'r1',
      fence: 1,
      generation: 'gen-1',
      operation_id: 'op-1',
    }
    for (const bad of ['rt?1', 'rt[1]', 'rt]1', 'rt\\1', 'rt 1', 'rt\u00851', 'a'.repeat(257)]) {
      expect(validateStopRunForm({ ...valid, scope: { ...valid.scope, runtime: bad } })).not.toBeNull()
    }
  })

  it('strictly parses backoff text and strips unknown keys from self-heal policy payload', () => {
    const base = {
      auto_reconcile_enabled: true,
      auto_recover_enabled: true,
      auto_ledger_reset_enabled: false,
      auto_ledger_reset_allow_forced: false,
      auto_reclaim_rate_limited_orphans_enabled: true,
      rate_limited_orphan_subagent_grace_seconds: 180,
      rate_limited_orphan_main_grace_seconds: 600,
      idle_quiet_window_seconds: 600,
      max_recover_attempts: 3,
      window_seconds: 900,
      egress_challenge_recovery: 'strict_generation' as const,
      unknown_extra_field: 'must_be_dropped',
    }
    for (const bad of ['15, 0x10, 120', '15, 45.0, 120', '15, abc', '']) {
      const res = extractSelfHealPolicyPayload(base, bad)
      expect(res.payload).toBeNull()
      expect(res.error).not.toBeNull()
    }
    const ok = extractSelfHealPolicyPayload(base, '15, 45, 120')
    expect(ok.error).toBeNull()
    expect(ok.payload).not.toBeNull()
    expect(ok.payload?.backoff_seconds).toEqual([15, 45, 120])
    expect(Object.keys(ok.payload ?? {})).not.toContain('unknown_extra_field')
  })

  it('extracts sanitized API error messages with fallback and formats durations', () => {
    expect(extractApiErrorMessage({ message: 'Bearer tok user@example.com failed' }, 'fallback')).toBe('Bearer *** *** failed')
    expect(extractApiErrorMessage({}, 'fallback')).toBe('fallback')
    expect(extractApiErrorMessage(null, 'fallback')).toBe('fallback')
    expect(formatDurationMs(86_400_000)).toBe('24h')
    expect(formatDurationMs(1_800_000)).toBe('30m')
    expect(formatDurationMs(5_400_000)).toBe('1h30m')
    expect(formatDurationMs(45_000)).toBe('45s')
  })

  it('infers circuit_open from node_reason and attaches fallback_reason', () => {
    const fb = buildHealthDetailFallback(
      {
        cell_id: 'cell-01',
        node_reason: 'auto_heal_circuit_open',
        has_control: true,
        config_generation: 7,
        node_control_capabilities: ['health-detail', 'recover'],
      },
      'cell_not_found'
    )
    expect(fb.auto_heal_state).toBe('circuit_open')
    expect(fb.fallback_reason).toBe('cell_not_found')
    expect(fb.has_control).toBe(true)
    expect(fb.config_generation).toBe(7)
    expect(fb.node_control_capabilities).toEqual(['health-detail', 'recover'])
  })

  it('rejects multi-byte UTF-8 stop-run tokens over 256 bytes and unsafe fences', () => {
    const valid = {
      scope: { tenant: 't1', runtime: 'rt1', session: 's1' },
      owner: 'o1',
      incarnation: 'i1',
      run: 'r1',
      fence: 1,
      generation: 'gen-1',
      operation_id: 'op-1',
    }
    expect('测'.repeat(90).length).toBeLessThanOrEqual(256)
    expect(validateStopRunForm({ ...valid, scope: { ...valid.scope, runtime: '测'.repeat(90) } })).not.toBeNull()
    expect(validateStopRunForm({ ...valid, fence: Number.MAX_SAFE_INTEGER + 1 })).not.toBeNull()
    expect(validateStopRunForm({ ...valid, fence: Number.MAX_SAFE_INTEGER })).toBeNull()
  })

  it('forces auto_ledger_reset_allow_forced to false when auto_ledger_reset_enabled is false', () => {
    const res = extractSelfHealPolicyPayload(
      {
        auto_reconcile_enabled: true,
        auto_recover_enabled: true,
        auto_ledger_reset_enabled: false,
        auto_ledger_reset_allow_forced: true,
        auto_reclaim_rate_limited_orphans_enabled: true,
        rate_limited_orphan_subagent_grace_seconds: 180,
        rate_limited_orphan_main_grace_seconds: 600,
        idle_quiet_window_seconds: 600,
        max_recover_attempts: 3,
        window_seconds: 900,
        egress_challenge_recovery: 'strict_generation',
      },
      '15, 45, 120'
    )
    expect(res.error).toBeNull()
    expect(res.payload?.auto_ledger_reset_allow_forced).toBe(false)
  })

  it('extracts batch self-heal policy omitting blank optional fields and validating filled bounds', () => {
    const base = defaultBatchSelfHealPolicy()
    const blank = extractBatchSelfHealPolicyPayload(base, {
      idle_quiet_window_seconds: '',
      max_recover_attempts: '',
      window_seconds: '',
      backoff_seconds: '',
    })
    expect(blank.error).toBeNull()
    expect(blank.payload).not.toBeNull()
    expect(blank.payload).not.toHaveProperty('idle_quiet_window_seconds')
    expect(blank.payload).not.toHaveProperty('max_recover_attempts')
    expect(blank.payload).not.toHaveProperty('window_seconds')
    expect(blank.payload).not.toHaveProperty('backoff_seconds')

    const filled = extractBatchSelfHealPolicyPayload(base, {
      idle_quiet_window_seconds: '300',
      max_recover_attempts: '5',
      window_seconds: '1800',
      backoff_seconds: '10, 30, 90',
    })
    expect(filled.error).toBeNull()
    expect(filled.payload?.idle_quiet_window_seconds).toBe(300)
    expect(filled.payload?.max_recover_attempts).toBe(5)
    expect(filled.payload?.window_seconds).toBe(1800)
    expect(filled.payload?.backoff_seconds).toEqual([10, 30, 90])

    expect(extractBatchSelfHealPolicyPayload(base, { idle_quiet_window_seconds: '30' }).error).not.toBeNull()
    expect(extractBatchSelfHealPolicyPayload(base, { max_recover_attempts: '11' }).error).not.toBeNull()
    expect(extractBatchSelfHealPolicyPayload(base, { window_seconds: '15.5' }).error).not.toBeNull()
    expect(extractBatchSelfHealPolicyPayload(base, { backoff_seconds: '60, 30' }).error).not.toBeNull()
  })
})
