import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { flushPromises, mount } from '@vue/test-utils'

import AccountsView from '../AccountsView.vue'
import AccountActionMenu from '@/components/admin/account/AccountActionMenu.vue'
import AccountStatusIndicator from '@/components/account/AccountStatusIndicator.vue'
import ConfirmDialog from '@/components/common/ConfirmDialog.vue'

const {
  listAccounts,
  listWithEtag,
  getBatchTodayStats,
  getAllProxies,
  getAllGroups,
  getUpstreamBillingProbeSettings,
  admitCell,
  showSuccess,
  showError
} = vi.hoisted(() => ({
  listAccounts: vi.fn(),
  listWithEtag: vi.fn(),
  getBatchTodayStats: vi.fn(),
  getAllProxies: vi.fn(),
  getAllGroups: vi.fn(),
  getUpstreamBillingProbeSettings: vi.fn(),
  admitCell: vi.fn(),
  showSuccess: vi.fn(),
  showError: vi.fn()
}))

vi.mock('@/api/admin', () => ({
  adminAPI: {
    accounts: {
      list: listAccounts,
      listWithEtag,
      getBatchTodayStats,
      admitCell,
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
  useAppStore: () => ({ showError, showSuccess, showInfo: vi.fn() })
}))

vi.mock('@/stores/auth', () => ({
  useAuthStore: () => ({ token: 'test-token' })
}))

vi.mock('vue-i18n', async () => {
  const actual = await vi.importActual<typeof import('vue-i18n')>('vue-i18n')
  return {
    ...actual,
    useI18n: () => ({ t: (key: string) => key })
  }
})

const mountView = () =>
  mount(AccountsView, {
    global: {
      stubs: {
        AppLayout: { template: '<div><slot /></div>' },
        TablePageLayout: {
          template: '<div><slot name="filters" /><slot name="table" /><slot name="pagination" /></div>'
        },
        DataTable: {
          props: ['data', 'columns', 'loading'],
          template: `<div>
            <div v-for="(row, idx) in (data || [])" :key="idx" :data-row-id="row.id">
              <slot name="cell-status" :row="row" />
              <slot name="cell-actions" :row="row" />
            </div>
          </div>`
        },
        Pagination: true,
        ConfirmDialog: true,
        AccountTableActions: { template: '<div><slot name="beforeCreate" /><slot name="after" /></div>' },
        AccountTableFilters: { template: '<div></div>' },
        AccountBulkActionsBar: true,
        AccountActionMenu: true,
        ImportDataModal: true,
        ImportToolGatewayModal: true,
        ReAuthAccountModal: true,
        AccountTestModal: true,
        AccountStatsModal: true,
        ScheduledTestsPanel: true,
        SyncFromCrsModal: true,
        TempUnschedStatusModal: true,
        ErrorPassthroughRulesModal: true,
        TLSFingerprintProfilesModal: true,
        CreateAccountModal: true,
        EditAccountModal: true,
        BulkEditAccountModal: true,
        PlatformTypeBadge: true,
        AccountCapacityCell: true,
        AccountStatusIndicator: true,
        AccountTodayStatsCell: true,
        AccountGroupsCell: true,
        AccountUsageCell: true,
        Icon: true
      }
    }
  })

describe('admin AccountsView — ToolGateway Cell one-click admission', () => {
  const pendingCell = {
    id: 301,
    name: 'tg-node-a-cell-01',
    platform: 'anthropic',
    type: 'apikey',
    status: 'active',
    schedulable: true,
    node_schedulable: true,
    cell_admitted: false,
    extra: { tool_gateway_mode: true, cell_id: 'cell-01' }
  }

  const admittedCell = {
    id: 302,
    name: 'tg-node-a-cell-02',
    platform: 'anthropic',
    type: 'apikey',
    status: 'active',
    schedulable: true,
    node_schedulable: true,
    cell_admitted: true,
    extra: { tool_gateway_mode: true, cell_id: 'cell-02' }
  }

  beforeEach(() => {
    localStorage.clear()
    for (const fn of [listAccounts, listWithEtag, getBatchTodayStats, getAllProxies, getAllGroups, getUpstreamBillingProbeSettings, admitCell, showSuccess, showError]) {
      fn.mockReset()
    }
    listAccounts.mockResolvedValue({
      items: [pendingCell, admittedCell],
      total: 2,
      page: 1,
      page_size: 20,
      pages: 1
    })
    listWithEtag.mockResolvedValue({ notModified: true, etag: null, data: null })
    getBatchTodayStats.mockResolvedValue({ stats: {} })
    getAllProxies.mockResolvedValue([])
    getAllGroups.mockResolvedValue([])
    getUpstreamBillingProbeSettings.mockResolvedValue({ enabled: true, interval_minutes: 30 })
    admitCell.mockResolvedValue({
      account_id: 301,
      cell_id: 'cell-01',
      admitted: true,
      already_admitted: false,
      confirmed_at: '2026-12-15T01:55:00Z'
    })
  })

  afterEach(() => {
    vi.restoreAllMocks()
  })

  it('renders quick Admit Cell action only for unadmitted ToolGateway Cell and admits after confirm', async () => {
    const wrapper = mountView()
    await flushPromises()

    const pendingRow = wrapper.find('[data-row-id="301"]')
    const admittedRow = wrapper.find('[data-row-id="302"]')

    const admitBtn = pendingRow.findAll('button').find(b => b.text().includes('admin.accounts.toolGatewayCell.admitCell'))
    expect(admitBtn).toBeDefined()
    expect(admittedRow.text()).not.toContain('admin.accounts.toolGatewayCell.admitCell')

    await admitBtn!.trigger('click')
    await flushPromises()

    const dialog = wrapper.findAllComponents(ConfirmDialog).find(d => d.props('show'))
    expect(dialog).toBeTruthy()
    expect(dialog!.props('title')).toBe('admin.accounts.toolGatewayCell.admitCellTitle')

    dialog!.vm.$emit('confirm')
    await flushPromises()

    expect(admitCell).toHaveBeenCalledTimes(1)
    expect(admitCell).toHaveBeenCalledWith(301)
    expect(showSuccess).toHaveBeenCalledWith('admin.accounts.toolGatewayCell.admitCellSuccess')
    expect(listAccounts.mock.calls.length).toBeGreaterThan(1)
    wrapper.unmount()
  })

  it('opens ConfirmDialog when AccountStatusIndicator emits admit-cell and respects cancel', async () => {
    const wrapper = mountView()
    await flushPromises()

    const indicator = wrapper.findAllComponents(AccountStatusIndicator)[0]
    indicator.vm.$emit('admit-cell', pendingCell)
    await flushPromises()

    const dialog = wrapper.findAllComponents(ConfirmDialog).find(d => d.props('show'))
    expect(dialog).toBeTruthy()
    dialog!.vm.$emit('cancel')
    await flushPromises()

    expect(admitCell).not.toHaveBeenCalled()
    expect(wrapper.findAllComponents(ConfirmDialog).some(d => d.props('show'))).toBe(false)
    wrapper.unmount()
  })

  it('handles already_admitted response gracefully when triggered from AccountActionMenu', async () => {
    admitCell.mockResolvedValueOnce({
      account_id: 301,
      cell_id: 'cell-01',
      admitted: true,
      already_admitted: true,
      confirmed_at: '2026-12-15T01:55:00Z'
    })

    const wrapper = mountView()
    await flushPromises()

    wrapper.findComponent(AccountActionMenu).vm.$emit('admit-cell', pendingCell)
    await flushPromises()

    const dialog = wrapper.findAllComponents(ConfirmDialog).find(d => d.props('show'))
    expect(dialog).toBeTruthy()
    dialog!.vm.$emit('confirm')
    await flushPromises()

    expect(admitCell).toHaveBeenCalledWith(301)
    expect(showSuccess).toHaveBeenCalledWith('admin.accounts.toolGatewayCell.alreadyAdmitted')
    wrapper.unmount()
  })

  it('shows backend error toast when admitCell fails', async () => {
    const consoleError = vi.spyOn(console, 'error').mockImplementation(() => {})
    admitCell.mockRejectedValueOnce({ response: { data: { message: 'cell target digest conflict' } } })

    const wrapper = mountView()
    await flushPromises()

    wrapper.findComponent(AccountActionMenu).vm.$emit('admit-cell', pendingCell)
    await flushPromises()

    const dialog = wrapper.findAllComponents(ConfirmDialog).find(d => d.props('show'))
    dialog!.vm.$emit('confirm')
    await flushPromises()

    expect(showError).toHaveBeenCalledWith('cell target digest conflict')
    consoleError.mockRestore()
    wrapper.unmount()
  })
})
