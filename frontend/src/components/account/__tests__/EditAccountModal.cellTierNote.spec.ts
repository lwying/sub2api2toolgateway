import { beforeEach, describe, expect, it, vi } from 'vitest'
import { defineComponent } from 'vue'
import { flushPromises, mount } from '@vue/test-utils'

const { updateAccountMock, checkMixedChannelRiskMock, previewUpstreamGroup, showErrorMock } = vi.hoisted(() => ({
  updateAccountMock: vi.fn(),
  previewUpstreamGroup: vi.fn(),
  checkMixedChannelRiskMock: vi.fn(),
  showErrorMock: vi.fn()
}))

vi.mock('@/stores/app', () => ({
  useAppStore: () => ({
    showError: showErrorMock,
    showSuccess: vi.fn(),
    showInfo: vi.fn()
  })
}))

vi.mock('@/stores/auth', () => ({
  useAuthStore: () => ({
    isSimpleMode: true
  })
}))

vi.mock('@/api/admin', () => ({
  adminAPI: {
    accounts: {
      update: updateAccountMock,
      previewUpstreamGroup,
      checkMixedChannelRisk: checkMixedChannelRiskMock
    },
    settings: {
      getWebSearchEmulationConfig: vi.fn().mockResolvedValue({ enabled: false, providers: [] }),
      getSettings: vi.fn().mockResolvedValue({})
    },
    tlsFingerprintProfiles: {
      list: vi.fn().mockResolvedValue([])
    }
  }
}))

vi.mock('@/api/admin/accounts', () => ({
  getAntigravityDefaultModelMapping: vi.fn()
}))

vi.mock('vue-i18n', async () => {
  const actual = await vi.importActual<typeof import('vue-i18n')>('vue-i18n')
  return {
    ...actual,
    useI18n: () => ({
      t: (key: string) => key
    })
  }
})

import EditAccountModal from '../EditAccountModal.vue'

const BaseDialogStub = defineComponent({
  name: 'BaseDialog',
  props: { show: { type: Boolean, default: false } },
  template: '<div v-if="show"><slot /><slot name="footer" /></div>'
})

function mountModal(account: Record<string, unknown>) {
  return mount(EditAccountModal, {
    props: {
      show: true,
      account: account as any,
      proxies: [],
      groups: []
    },
    global: {
      stubs: {
        BaseDialog: BaseDialogStub,
        ModelWhitelistSelector: true,
        GroupSelector: true,
        ProxySelector: true,
        Icon: true,
        HelpTooltip: true,
        Select: true,
        Toggle: true,
        UpstreamGroupSyncButton: true,
        GrokBaseUrlPresets: true,
        CnBaseUrlPresets: true,
        OpenCodeGoProtocolRulesEditor: true
      }
    }
  })
}

describe('EditAccountModal — ToolGateway Cell tier & synced note', () => {
  beforeEach(() => {
    vi.clearAllMocks()
    updateAccountMock.mockResolvedValue({ id: 501 })
    checkMixedChannelRiskMock.mockResolvedValue({ has_risk: false })
  })

  it('displays detected tier & synced cell_note and submits admin_subscription_tier override and clear', async () => {
    const wrapper = mountModal({
      id: 501,
      name: 'us-node-01/cell-01',
      notes: 'Local Note',
      platform: 'anthropic',
      type: 'apikey',
      status: 'active',
      concurrency: 4,
      priority: 1,
      rate_multiplier: 1,
      proxy_id: null,
      expires_at: null,
      auto_pause_on_expired: false,
      group_ids: [],
      credentials: { base_url: 'https://ingress.example.test', api_key: 'agw-key' },
      credentials_status: { has_api_key: true },
      cell_auth_mode: 'login',
      subscription_tier: 'max_20x',
      effective_subscription_tier: 'max_20x',
      cell_note: 'BatchA Synced Note',
      extra: {
        tool_gateway_mode: true,
        cell_id: 'cell-01'
      }
    })
    await flushPromises()

    expect(wrapper.get('[data-testid="edit-cell-detected-tier"]').text()).toContain('Max 20x')
    expect(wrapper.get('[data-testid="edit-cell-synced-note"]').text()).toContain('BatchA Synced Note')

    const select = wrapper.get('[data-testid="edit-cell-admin-subscription-tier"]')
    expect((select.element as HTMLSelectElement).value).toBe('')

    await select.setValue('max_5x')
    await wrapper.get('#edit-account-form').trigger('submit.prevent')
    await flushPromises()

    expect(showErrorMock).not.toHaveBeenCalled()
    expect(updateAccountMock).toHaveBeenCalledTimes(1)
    const firstPayload = updateAccountMock.mock.calls[0][1]
    expect(firstPayload.extra.admin_subscription_tier).toBe('max_5x')

    // Now clear override back to Auto (Follow Node)
    await select.setValue('')
    await wrapper.get('#edit-account-form').trigger('submit.prevent')
    await flushPromises()

    expect(showErrorMock).not.toHaveBeenCalled()
    expect(updateAccountMock).toHaveBeenCalledTimes(2)
    const secondPayload = updateAccountMock.mock.calls[1][1]
    expect(secondPayload.extra.admin_subscription_tier).toBeUndefined()
  })
})
