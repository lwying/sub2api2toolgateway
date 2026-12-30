import { flushPromises, mount } from '@vue/test-utils'
import { beforeEach, describe, expect, it, vi } from 'vitest'
import CellFleetControlDrawer from '../CellFleetControlDrawer.vue'
import type { Account } from '@/types'
import type { CellHealthDetail } from '@/api/admin/cellControl'

const getHealth = vi.hoisted(() => vi.fn())
const updateCellAccountExtra = vi.hoisted(() => vi.fn())

vi.mock('@/api/admin/cellControl', () => ({
  getCellHealthDetail: getHealth,
  reconcileCellHistory: vi.fn(),
  recoverCell: vi.fn(),
  resetCellLedger: vi.fn(),
  stopCellRun: vi.fn(),
  setCellSelfHealPolicy: vi.fn(),
  updateCellAccountExtra,
}))

vi.mock('vue-i18n', () => ({
  useI18n: () => ({
    t: (key: string, params?: Record<string, unknown>) =>
      params ? `${key}:${JSON.stringify(params)}` : key,
  }),
}))

const liveDetail: CellHealthDetail = {
  source: 'live',
  has_control: true,
  cell_id: 'cell-01',
  state: 'running',
  config_generation: 12,
  observed_at: '2026-12-29T10:00:00Z',
  all_roles_running: true,
  needs_recover: false,
  ready: true,
  auto_heal_state: 'idle',
  auto_heal_attempts: 0,
}

describe('CellFleetControlDrawer — subscription tier & synced note', () => {
  beforeEach(() => {
    vi.clearAllMocks()
    getHealth.mockResolvedValue(liveDetail)
    updateCellAccountExtra.mockResolvedValue({
      id: 1,
      effective_subscription_tier: 'max_5x',
      admin_subscription_tier: 'max_5x',
      extra: { tool_gateway_mode: true, cell_id: 'cell-01', admin_subscription_tier: 'max_5x' },
    })
  })

  it('displays detected tier, effective tier, synced note and persists admin_subscription_tier override', async () => {
    const account = {
      id: 1,
      name: 'us-node-01/cell-01',
      platform: 'anthropic',
      type: 'apikey',
      status: 'active',
      schedulable: true,
      cell_auth_mode: 'login',
      subscription_tier: 'max_20x',
      effective_subscription_tier: 'max_20x',
      cell_note: 'Node Remark 20x',
      extra: { tool_gateway_mode: true, cell_id: 'cell-01' },
    } as unknown as Account

    const wrapper = mount(CellFleetControlDrawer, {
      props: { show: false, account },
    })
    await wrapper.setProps({ show: true })
    await flushPromises()

    expect(wrapper.get('[data-testid="drawer-cell-detected-tier"]').text()).toContain('Max 20x')
    expect(wrapper.get('[data-testid="drawer-cell-effective-tier"]').text()).toContain('Cell · Max 20x')
    expect(wrapper.get('[data-testid="drawer-cell-synced-note"]').text()).toContain('Node Remark 20x')

    await wrapper.get('[data-testid="drawer-cell-admin-subscription-tier"]').setValue('max_5x')
    await wrapper.get('[data-testid="btn-save-tier-override"]').trigger('click')
    await flushPromises()

    expect(updateCellAccountExtra).toHaveBeenCalledWith(1, {
      tool_gateway_mode: true,
      cell_id: 'cell-01',
      admin_subscription_tier: 'max_5x',
    })
    expect(wrapper.emitted('updated')).toBeTruthy()
  })
})
