import { flushPromises, mount } from '@vue/test-utils'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import CellFleetControlDrawer from '../CellFleetControlDrawer.vue'
import type { Account } from '@/types'
import type { CellHealthDetail } from '@/api/admin/cellControl'

const getHealth = vi.hoisted(() => vi.fn())
const reconcile = vi.hoisted(() => vi.fn())
const recover = vi.hoisted(() => vi.fn())
const resetLedger = vi.hoisted(() => vi.fn())
const stopRun = vi.hoisted(() => vi.fn())
const setPolicy = vi.hoisted(() => vi.fn())

vi.mock('@/api/admin/cellControl', () => ({
  getCellHealthDetail: getHealth,
  reconcileCellHistory: reconcile,
  recoverCell: recover,
  resetCellLedger: resetLedger,
  stopCellRun: stopRun,
  setCellSelfHealPolicy: setPolicy,
}))

vi.mock('vue-i18n', () => ({
  useI18n: () => ({
    t: (key: string, params?: Record<string, unknown>) =>
      params ? `${key}:${JSON.stringify(params)}` : key,
  }),
}))

const makeAccount = (id: number, overrides: Partial<Account> = {}): Account =>
  ({
    id,
    name: `us-node-01/cell-0${id}`,
    platform: 'anthropic',
    type: 'apikey',
    status: 'active',
    schedulable: true,
    extra: { tool_gateway_mode: true, cell_id: `cell-0${id}` },
    ...overrides,
  }) as Account

const liveDetail = (overrides: Partial<CellHealthDetail> = {}): CellHealthDetail => ({
  source: 'live',
  has_control: true,
  cell_id: 'cell-01',
  state: 'running',
  config_generation: 12,
  observed_at: '2026-12-29T10:00:00Z',
  all_roles_running: true,
  needs_recover: false,
  ready: true,
  readiness_latch: '',
  runs_unknown: false,
  active_run_count: 0,
  unreconciled_count: 0,
  safe_reconcilable_count: 0,
  auto_heal_state: 'idle',
  auto_heal_attempts: 0,
  effective_self_heal_policy: {
    source: 'default',
    policy: {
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
      backoff_seconds: [15, 45, 120],
      egress_challenge_recovery: 'strict_generation',
    },
  },
  ...overrides,
})

describe('CellFleetControlDrawer', () => {
  beforeEach(() => {
    vi.useFakeTimers()
    getHealth.mockReset()
    reconcile.mockReset()
    recover.mockReset()
    resetLedger.mockReset()
    stopRun.mockReset()
    setPolicy.mockReset()
  })

  afterEach(() => {
    vi.useRealTimers()
  })

  it('preserves statusMsg after reconcile, recover, reset-ledger, and savePolicy refresh', async () => {
    getHealth.mockResolvedValue(liveDetail())
    reconcile.mockResolvedValue({ reconciled_count: 2, skipped_count: 1, remaining_unknown: false })
    recover.mockResolvedValue({ config_generation: 13, self_heal: { state: 'idle' } })
    resetLedger.mockResolvedValue({ config_generation: 14, self_heal: { state: 'idle' } })
    setPolicy.mockResolvedValue({ source: 'override', policy: liveDetail().effective_self_heal_policy!.policy })

    const wrapper = mount(CellFleetControlDrawer, {
      props: { show: false, account: makeAccount(1) },
    })
    await wrapper.setProps({ show: true })
    await flushPromises()

    await wrapper.get('[data-testid="btn-reconcile"]').trigger('click')
    await flushPromises()
    expect(wrapper.get('[data-testid="drawer-status"]').text()).toContain('reconciled')
    expect(wrapper.get('[data-testid="drawer-status"]').text()).toContain('2')

    await wrapper.get('[data-testid="btn-recover-reset"]').trigger('click')
    await flushPromises()
    expect(wrapper.get('[data-testid="drawer-status"]').text()).toContain('13')

    await wrapper.get('[data-testid="confirm-reset-ledger"]').setValue(true)
    await wrapper.get('[data-testid="btn-reset-ledger"]').trigger('click')
    await flushPromises()
    expect(wrapper.get('[data-testid="drawer-status"]').text()).toContain('14')

    await wrapper.get('[data-testid="btn-save-policy"]').trigger('click')
    await flushPromises()
    expect(wrapper.get('[data-testid="drawer-status"]').text().length).toBeGreaterThan(0)
  })

  it('discards stale load response when switching accounts quickly and resets draft state', async () => {
    let resolveA!: (v: CellHealthDetail) => void
    const promiseA = new Promise<CellHealthDetail>((r) => { resolveA = r })
    getHealth.mockImplementation((id: number) => {
      if (id === 1) return promiseA
      return Promise.resolve(liveDetail({ cell_id: 'cell-02', config_generation: 22 }))
    })

    const wrapper = mount(CellFleetControlDrawer, {
      props: { show: true, account: makeAccount(1) },
    })
    await flushPromises()

    await wrapper.setProps({ account: makeAccount(2) })
    await flushPromises()
    expect(wrapper.text()).toContain('Gen 22')

    resolveA(liveDetail({ cell_id: 'cell-01', config_generation: 99 }))
    await flushPromises()
    expect(wrapper.text()).toContain('Gen 22')
    expect(wrapper.text()).not.toContain('Gen 99')
  })

  it('shows fallback banner and hides live policy editor when cell_not_found', async () => {
    getHealth.mockResolvedValue({
      source: 'snapshot_fallback',
      has_control: true,
      fallback_reason: 'cell_not_found',
      cell_id: 'cell-01',
      auto_heal_state: 'circuit_open',
    } as CellHealthDetail)

    const wrapper = mount(CellFleetControlDrawer, {
      props: { show: false, account: makeAccount(1) },
    })
    await wrapper.setProps({ show: true })
    await flushPromises()

    expect(wrapper.get('[data-testid="fallback-banner"]').text()).toContain('fallbackReasonCellNotFound')
    expect(wrapper.find('[data-testid="policy-editor"]').exists()).toBe(false)
    expect(wrapper.find('[data-testid="policy-unavailable"]').exists()).toBe(true)
    expect(wrapper.get('[data-testid="btn-reconcile"]').attributes('disabled')).toBeDefined()
    expect(wrapper.get('[data-testid="btn-recover-reset"]').attributes('disabled')).toBeDefined()
  })

  it('populates stop-run form from active_run_targets and refreshes after submit', async () => {
    getHealth.mockResolvedValue(
      liveDetail({
        active_run_count: 1,
        active_run_targets: [
          {
            scope: { tenant: 't-us', runtime: 'rt-1', session: 'sess-1', agent: 'sub-1' },
            owner: 'own-1',
            incarnation: 'inc-1',
            run: 'run-abc',
            fence: 5,
            generation: 'gen-xyz',
            emitted_calls: 1,
            approval_wait_ms: 120_000,
          },
        ],
      })
    )
    stopRun.mockResolvedValue({ stopped: true, operation_id: 'stop-123' })

    const wrapper = mount(CellFleetControlDrawer, {
      props: { show: false, account: makeAccount(1) },
    })
    await wrapper.setProps({ show: true })
    await flushPromises()

    await wrapper.get('[data-testid="fill-stop-run-0"]').trigger('click')
    await wrapper.get('[data-testid="btn-stop-run"]').trigger('click')
    await flushPromises()

    expect(stopRun).toHaveBeenCalledTimes(1)
    expect(stopRun.mock.calls[0][1]).toMatchObject({
      scope: { tenant: 't-us', runtime: 'rt-1', session: 'sess-1', agent: 'sub-1' },
      owner: 'own-1',
      incarnation: 'inc-1',
      run: 'run-abc',
      fence: 5,
      generation: 'gen-xyz',
    })
    expect(stopRun.mock.calls[0][1].operation_id).toMatch(/^stop-/)
    expect(wrapper.emitted('updated')).toHaveLength(1)
    expect(getHealth).toHaveBeenCalledTimes(2)
  })

  it('shows override source, reset-to-default button, and disables L3 allow_forced when L3 off', async () => {
    getHealth.mockResolvedValue(
      liveDetail({
        effective_self_heal_policy: {
          source: 'override',
          policy: {
            ...liveDetail().effective_self_heal_policy!.policy,
            auto_ledger_reset_enabled: false,
            auto_ledger_reset_allow_forced: true,
          },
        },
      })
    )
    setPolicy.mockResolvedValue({ source: 'default', policy: liveDetail().effective_self_heal_policy!.policy })

    const wrapper = mount(CellFleetControlDrawer, {
      props: { show: false, account: makeAccount(1) },
    })
    await wrapper.setProps({ show: true })
    await flushPromises()

    expect(wrapper.get('[data-testid="policy-allow-forced"]').attributes('disabled')).toBeDefined()
    await wrapper.get('[data-testid="btn-reset-policy-default"]').trigger('click')
    await flushPromises()
    expect(setPolicy).toHaveBeenCalledWith(1, { clear_override: true })
  })

  it('disables plain recover and highlights clear breaker on healthy circuit_open cell', async () => {
    getHealth.mockResolvedValue(
      liveDetail({
        state: 'running',
        all_roles_running: true,
        ready: true,
        needs_recover: false,
        auto_heal_state: 'circuit_open',
        auto_heal_attempts: 3,
      })
    )

    const wrapper = mount(CellFleetControlDrawer, {
      props: { show: false, account: makeAccount(1) },
    })
    await wrapper.setProps({ show: true })
    await flushPromises()

    expect(wrapper.get('[data-testid="btn-recover"]').attributes('disabled')).toBeDefined()
    expect(wrapper.get('[data-testid="btn-recover-reset"]').text()).toContain('clearBreakerOnly')
  })

  it('preserves has_control/config_generation/capabilities on catch fallback and blocks writes', async () => {
    getHealth.mockRejectedValue(new Error('network_timeout'))

    const wrapper = mount(CellFleetControlDrawer, {
      props: { show: false, account: makeAccount(1, { has_control: false, node_control_capabilities: ['health-detail'], extra: { tool_gateway_mode: true, cell_id: 'cell-01', config_generation: 7 } }) },
    })
    await wrapper.setProps({ show: true })
    await flushPromises()

    expect(wrapper.text()).toContain('Gen 7')
    expect(wrapper.get('[data-testid="btn-reconcile"]').attributes('disabled')).toBeDefined()
    expect(wrapper.get('[data-testid="btn-recover-reset"]').attributes('disabled')).toBeDefined()
  })

  it('rotates stopForm operation_id after a successful stop-run', async () => {
    getHealth.mockResolvedValue(
      liveDetail({
        active_run_count: 1,
        active_run_targets: [
          {
            scope: { tenant: 't-us', runtime: 'rt-1', session: 'sess-1' },
            owner: 'own-1',
            incarnation: 'inc-1',
            run: 'run-abc',
            fence: 5,
            generation: 'gen-xyz',
            emitted_calls: 1,
            approval_wait_ms: 120_000,
          },
        ],
      })
    )
    stopRun.mockResolvedValue({ stopped: true, operation_id: 'stop-ok' })

    const wrapper = mount(CellFleetControlDrawer, {
      props: { show: false, account: makeAccount(1) },
    })
    await wrapper.setProps({ show: true })
    await flushPromises()

    await wrapper.get('[data-testid="fill-stop-run-0"]').trigger('click')
    await wrapper.get('[data-testid="btn-stop-run"]').trigger('click')
    await flushPromises()
    const firstOpId = stopRun.mock.calls[0][1].operation_id

    await wrapper.get('[data-testid="btn-stop-run"]').trigger('click')
    await flushPromises()
    const secondOpId = stopRun.mock.calls[1][1].operation_id
    expect(secondOpId).not.toBe(firstOpId)
    expect(secondOpId).toMatch(/^stop-/)
  })

  it('clears auto_ledger_reset_allow_forced when L3 auto ledger reset is toggled off', async () => {
    getHealth.mockResolvedValue(
      liveDetail({
        effective_self_heal_policy: {
          source: 'override',
          policy: {
            ...liveDetail().effective_self_heal_policy!.policy,
            auto_ledger_reset_enabled: true,
            auto_ledger_reset_allow_forced: true,
          },
        },
      })
    )
    setPolicy.mockResolvedValue({ source: 'override', policy: liveDetail().effective_self_heal_policy!.policy })

    const wrapper = mount(CellFleetControlDrawer, {
      props: { show: false, account: makeAccount(1) },
    })
    await wrapper.setProps({ show: true })
    await flushPromises()

    expect((wrapper.get('[data-testid="policy-allow-forced"]').element as HTMLInputElement).checked).toBe(true)
    await wrapper.get('[data-testid="policy-auto-ledger-reset"]').setValue(false)
    await flushPromises()
    expect((wrapper.get('[data-testid="policy-allow-forced"]').element as HTMLInputElement).checked).toBe(false)

    await wrapper.get('[data-testid="btn-save-policy"]').trigger('click')
    await flushPromises()
    expect(setPolicy.mock.calls[0][1].auto_ledger_reset_allow_forced).toBe(false)
  })
})
