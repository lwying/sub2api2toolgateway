import { beforeEach, describe, expect, it, vi } from 'vitest'
import { flushPromises, mount } from '@vue/test-utils'
import { defineComponent } from 'vue'

import AccountsView from '../AccountsView.vue'

const {
  listAccounts,
  listWithEtag,
  getBatchTodayStats,
  getAllProxies,
  getAllGroups,
  getUpstreamBillingProbeSettings,
  showError,
  showWarning
} = vi.hoisted(() => ({
  listAccounts: vi.fn(),
  listWithEtag: vi.fn(),
  getBatchTodayStats: vi.fn(),
  getAllProxies: vi.fn(),
  getAllGroups: vi.fn(),
  getUpstreamBillingProbeSettings: vi.fn(),
  showError: vi.fn(),
  showWarning: vi.fn()
}))

vi.mock('@/api/admin', () => ({
  adminAPI: {
    accounts: {
      list: listAccounts,
      listWithEtag,
      getBatchTodayStats,
      getUpstreamBillingProbeSettings,
      delete: vi.fn(),
      batchClearError: vi.fn(),
      batchRefresh: vi.fn(),
      toggleSchedulable: vi.fn()
    },
    proxies: { getAllWithCount: getAllProxies },
    groups: { getAll: getAllGroups }
  }
}))

vi.mock('@/stores/app', () => ({
  useAppStore: () => ({ showError, showWarning, showSuccess: vi.fn(), showInfo: vi.fn() })
}))

vi.mock('@/stores/auth', () => ({
  useAuthStore: () => ({ token: 'test-token', isSimpleMode: false })
}))

vi.mock('vue-i18n', async () => {
  const actual = await vi.importActual<typeof import('vue-i18n')>('vue-i18n')
  return { ...actual, useI18n: () => ({ t: (key: string) => key }) }
})

const DataTableStub = defineComponent({
  props: { data: { type: Array, default: () => [] }, loading: Boolean },
  template: `
    <div>
      <div v-for="row in data" :key="row.id" :data-row-id="row.id">
        <div data-col="name"><slot name="cell-name" :row="row" :value="row.name" /></div>
        <div data-col="platform_type"><slot name="cell-platform_type" :row="row" /></div>
      </div>
    </div>
  `
})

function mountView() {
  return mount(AccountsView, {
    global: {
      stubs: {
        AppLayout: { template: '<div><slot /></div>' },
        TablePageLayout: {
          template: '<div><slot name="filters" /><slot name="table" /><slot name="pagination" /></div>'
        },
        DataTable: DataTableStub,
        AccountTableActions: true,
        AccountTableFilters: true,
        AccountBulkActionsBar: true,
        AccountActionMenu: true,
        AccountCapacityCell: true,
        AccountGroupsCell: true,
        AccountStatusIndicator: true,
        AccountTodayStatsCell: true,
        AccountUsageCell: true,
        BulkEditAccountModal: true,
        CellBatchControlModal: true,
        CellFleetControlDrawer: true,
        ConfirmDialog: true,
        CreateAccountModal: true,
        EditAccountModal: true,
        ErrorPassthroughRulesModal: true,
        HelpTooltip: true,
        Icon: true,
        ImportDataModal: true,
        ImportToolGatewayModal: true,
        Pagination: true,
        PlatformTypeBadge: true,
        ReAuthAccountModal: true,
        ScheduledTestsPanel: true,
        SyncFromCrsModal: true,
        TLSFingerprintProfilesModal: true,
        TempUnschedStatusModal: true,
        AccountStatsModal: true,
        AccountTestModal: true
      }
    }
  })
}

describe('AccountsView — ToolGateway Cell subscription tier badges and note subtitle', () => {
  beforeEach(() => {
    vi.clearAllMocks()
    getAllProxies.mockResolvedValue([])
    getAllGroups.mockResolvedValue([])
    getBatchTodayStats.mockResolvedValue({ stats: {} })
    getUpstreamBillingProbeSettings.mockResolvedValue({ enabled: false })
  })

  it('renders Cell tier pill badges (Pro / Max 5x / Max 20x / Env) and safe note subtitle with dual-note tooltip', async () => {
    const pageData = {
      items: [
          {
            id: 101,
            name: 'us-node/cell-20x',
            platform: 'anthropic',
            type: 'apikey',
            status: 'active',
            schedulable: true,
            notes: 'Commercial Local Note',
            cell_auth_mode: 'login',
            subscription_tier: 'max_20x',
            effective_subscription_tier: 'max_20x',
            cell_note: 'Node Batch 20x-01',
            extra: { tool_gateway_mode: true, cell_id: 'cell-20x' }
          },
          {
            id: 102,
            name: 'us-node/cell-5x-override',
            platform: 'anthropic',
            type: 'apikey',
            status: 'active',
            schedulable: true,
            notes: null,
            cell_auth_mode: 'login',
            subscription_tier: 'max_20x',
            admin_subscription_tier: 'max_5x',
            effective_subscription_tier: 'max_5x',
            cell_note: '<img src=x onerror=alert(1)> Node Safe Note',
            extra: { tool_gateway_mode: true, cell_id: 'cell-5x', admin_subscription_tier: 'max_5x' }
          },
          {
            id: 103,
            name: 'us-node/cell-pro',
            platform: 'anthropic',
            type: 'apikey',
            status: 'active',
            schedulable: true,
            notes: null,
            cell_auth_mode: 'login',
            subscription_tier: 'pro',
            effective_subscription_tier: 'pro',
            extra: { tool_gateway_mode: true, cell_id: 'cell-pro', cell_note: 'Extra Fallback Note' }
          },
          {
            id: 104,
            name: 'us-node/cell-env',
            platform: 'anthropic',
            type: 'apikey',
            status: 'active',
            schedulable: true,
            notes: null,
            cell_auth_mode: 'env',
            effective_subscription_tier: 'env',
            extra: { tool_gateway_mode: true, cell_id: 'cell-env' }
          }
      ],
      total: 4,
      page: 1,
      page_size: 20,
      pages: 1
    }
    listAccounts.mockResolvedValue(pageData)
    listWithEtag.mockResolvedValue({
      notModified: false,
      etag: '"v1"',
      data: pageData
    })

    const wrapper = mountView()
    await flushPromises()

    const row101 = wrapper.get('[data-row-id="101"]')
    const badge101 = row101.get('[data-testid="cell-subscription-tier-badge"]')
    expect(badge101.text()).toContain('Cell · Max 20x')
    const sub101 = row101.get('[data-testid="account-note-subtitle"]')
    expect(sub101.text()).toBe('Commercial Local Note')
    expect(sub101.attributes('title')).toContain('Commercial Local Note')
    expect(sub101.attributes('title')).toContain('Node Batch 20x-01')

    const row102 = wrapper.get('[data-row-id="102"]')
    const badge102 = row102.get('[data-testid="cell-subscription-tier-badge"]')
    expect(badge102.text()).toContain('Cell · Max 5x')
    expect(badge102.attributes('data-override')).toBe('true')
    const sub102 = row102.get('[data-testid="account-note-subtitle"]')
    expect(sub102.text()).toBe('<img src=x onerror=alert(1)> Node Safe Note')
    expect(row102.find('img').exists()).toBe(false)

    const row103 = wrapper.get('[data-row-id="103"]')
    expect(row103.get('[data-testid="cell-subscription-tier-badge"]').text()).toContain('Cell · Pro')
    expect(row103.get('[data-testid="account-note-subtitle"]').text()).toBe('Extra Fallback Note')

    const row104 = wrapper.get('[data-row-id="104"]')
    expect(row104.get('[data-testid="cell-subscription-tier-badge"]').text()).toContain('Cell · Env')
    expect(row104.find('[data-testid="account-note-subtitle"]').exists()).toBe(false)
  })
})
