import { describe, expect, it, vi } from 'vitest'
import { mount } from '@vue/test-utils'
import AccountActionMenu from '../AccountActionMenu.vue'
import type { Account } from '@/types'

vi.mock('vue-i18n', async () => {
  const actual = await vi.importActual<typeof import('vue-i18n')>('vue-i18n')
  return {
    ...actual,
    useI18n: () => ({
      t: (key: string) => key,
    }),
  }
})

function makeAccount(overrides: Partial<Account>): Account {
  return {
    id: 1,
    name: 'tg-cell-01',
    platform: 'anthropic',
    type: 'apikey',
    proxy_id: null,
    concurrency: 1,
    priority: 50,
    status: 'active',
    error_message: null,
    last_used_at: null,
    expires_at: null,
    auto_pause_on_expired: false,
    created_at: '2026-01-01T00:00:00Z',
    updated_at: '2026-01-01T00:00:00Z',
    schedulable: true,
    rate_limited_at: null,
    rate_limit_reset_at: null,
    overload_until: null,
    temp_unschedulable_until: null,
    temp_unschedulable_reason: null,
    session_window_start: null,
    session_window_end: null,
    session_window_status: null,
    ...overrides,
  }
}

const anchorRect = new DOMRect(100, 100, 24, 24)
const getBodyText = () => document.body.textContent ?? ''
const getBodyButtons = () => Array.from(document.body.querySelectorAll('button'))

describe('AccountActionMenu — ToolGateway Cell admission action', () => {
  it('shows Admit Cell button for unadmitted ToolGateway Cell and emits admit-cell + close on click', async () => {
    const account = makeAccount({
      id: 19,
      extra: { tool_gateway_mode: true },
      cell_admitted: false,
    })
    const wrapper = mount(AccountActionMenu, {
      props: { show: true, account, anchorRect },
      attachTo: document.body,
    })

    const admitBtn = getBodyButtons().find(b => b.textContent?.includes('admin.accounts.toolGatewayCell.admitCell'))
    expect(admitBtn).toBeDefined()

    admitBtn!.click()
    await wrapper.vm.$nextTick()

    expect(wrapper.emitted('admit-cell')?.[0]?.[0]).toMatchObject({ id: 19, name: 'tg-cell-01' })
    expect(wrapper.emitted('close')).toBeTruthy()
    wrapper.unmount()
  })

  it('hides Admit Cell button when ToolGateway Cell is already admitted', () => {
    const account = makeAccount({
      extra: { tool_gateway_mode: true },
      cell_admitted: true,
    })
    const wrapper = mount(AccountActionMenu, {
      props: { show: true, account, anchorRect },
      attachTo: document.body,
    })

    expect(getBodyText()).not.toContain('admin.accounts.toolGatewayCell.admitCell')
    wrapper.unmount()
  })

  it('hides Admit Cell button for non-ToolGateway accounts', () => {
    const account = makeAccount({
      extra: {},
      cell_admitted: false,
    })
    const wrapper = mount(AccountActionMenu, {
      props: { show: true, account, anchorRect },
      attachTo: document.body,
    })

    expect(getBodyText()).not.toContain('admin.accounts.toolGatewayCell.admitCell')
    wrapper.unmount()
  })
})
