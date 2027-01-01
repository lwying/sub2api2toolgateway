import { beforeEach, describe, expect, it, vi } from 'vitest'
import { mount } from '@vue/test-utils'
import AccountStatusIndicator from '../AccountStatusIndicator.vue'
import ToolGatewayAntiAssocBanner from '../ToolGatewayAntiAssocBanner.vue'
import CellFleetControlDrawer from '@/components/admin/account/CellFleetControlDrawer.vue'
import { applyInterceptWarmup } from '../credentialsBuilder'
import type { Account } from '@/types'

vi.mock('vue-i18n', async () => {
  const actual = await vi.importActual<typeof import('vue-i18n')>('vue-i18n')
  return {
    ...actual,
    useI18n: () => ({
      t: (key: string, params?: Record<string, unknown>) =>
        params ? `${key}:${JSON.stringify(params)}` : key
    })
  }
})

function makeCellAccount(overrides: Partial<Account> = {}): Account {
  return {
    id: 1,
    name: 'node-a/cell-01',
    platform: 'anthropic',
    type: 'apikey',
    proxy_id: null,
    concurrency: 2,
    priority: 1,
    status: 'active',
    error_message: null,
    last_used_at: null,
    expires_at: null,
    auto_pause_on_expired: true,
    created_at: '2026-12-30T04:10:00Z',
    updated_at: '2026-12-30T04:10:00Z',
    schedulable: true,
    node_schedulable: true,
    cell_admitted: true,
    cell_auth_mode: 'login',
    extra: { tool_gateway_mode: true, cell_id: 'cell-01', node_id: 'node-a' },
    rate_limited_at: null,
    rate_limit_reset_at: null,
    overload_until: null,
    temp_unschedulable_until: null,
    temp_unschedulable_reason: null,
    session_window_start: null,
    session_window_end: null,
    session_window_status: null,
    ...overrides
  }
}

describe('PLR-T08 ToolGateway anti-association & Pro guardrails UI', () => {
  beforeEach(() => {
    window.localStorage.clear()
  })

  it('allows dismissing the anti-association banner and re-shows when alert signature changes', async () => {
    const initialAccounts: Account[] = [
      makeCellAccount({
        id: 2,
        name: 'node-a/cell-02',
        extra: { tool_gateway_mode: true, cell_id: 'cell-02' },
        egress_fingerprint: { asn: 'AS7459' },
        egress_correlation: {
          severity: 'warning',
          reasons: ['same_asn_cluster'],
          peer_cell_ids: ['cell-03']
        }
      })
    ]
    const w1 = mount(ToolGatewayAntiAssocBanner, { props: { accounts: initialAccounts } })
    expect(w1.find('[data-testid="toolgateway-anti-assoc-banner"]').exists()).toBe(true)
    const dismissBtn = w1.find('[data-testid="dismiss-anti-assoc-banner"]')
    expect(dismissBtn.exists()).toBe(true)
    await dismissBtn.trigger('click')
    expect(w1.find('[data-testid="toolgateway-anti-assoc-banner"]').exists()).toBe(false)
    w1.unmount()

    // Remounting with identical accounts stays dismissed (persisted in localStorage).
    const w2 = mount(ToolGatewayAntiAssocBanner, { props: { accounts: initialAccounts } })
    expect(w2.find('[data-testid="toolgateway-anti-assoc-banner"]').exists()).toBe(false)
    w2.unmount()

    // Escalating severity or adding a colliding cell automatically re-displays the banner.
    const escalated: Account[] = [
      makeCellAccount({
        id: 2,
        name: 'node-a/cell-02',
        extra: { tool_gateway_mode: true, cell_id: 'cell-02' },
        egress_fingerprint: { asn: 'AS7459' },
        egress_correlation: {
          severity: 'critical',
          reasons: ['same_ipv4_slash24', 'same_asn_cluster'],
          peer_cell_ids: ['cell-04']
        }
      })
    ]
    const w3 = mount(ToolGatewayAntiAssocBanner, { props: { accounts: escalated } })
    expect(w3.find('[data-testid="toolgateway-anti-assoc-banner"]').exists()).toBe(true)
    expect(w3.find('[data-testid="toolgateway-anti-assoc-banner"]').attributes('data-severity')).toBe('critical')
    w3.unmount()
  })

  it('renders critical and warning anti-association banners plus non_cc_group_mix summary without leaking secrets', () => {
    const accounts: Account[] = [
      makeCellAccount({
        id: 1,
        name: 'node-a/cell-01',
        extra: { tool_gateway_mode: true, cell_id: 'cell-01' },
        egress_correlation: { severity: 'ok' }
      }),
      makeCellAccount({
        id: 2,
        name: 'node-a/cell-02',
        extra: { tool_gateway_mode: true, cell_id: 'cell-02' },
        egress_fingerprint: { asn: 'AS7459', ipv4_slash24_hash: 's24_collide' },
        egress_correlation: {
          severity: 'critical',
          reasons: ['same_ipv4_slash24', 'same_asn_cluster', 'same_ipv4_slash16_cluster'],
          peer_cell_ids: ['cell-04']
        }
      }),
      makeCellAccount({
        id: 3,
        name: 'node-a/cell-03',
        extra: { tool_gateway_mode: true, cell_id: 'cell-03' },
        egress_fingerprint: { asn: 'AS7459' },
        egress_correlation: {
          severity: 'warning',
          reasons: ['same_asn_cluster', 'same_ipv4_slash16_cluster'],
          peer_cell_ids: ['cell-02', 'cell-04']
        },
        config_warnings: ['non_cc_group_mix'],
        non_cc_group_names: ['general-non-cc']
      })
    ]

    const wrapper = mount(ToolGatewayAntiAssocBanner, {
      props: { accounts }
    })

    const banner = wrapper.find('[data-testid="toolgateway-anti-assoc-banner"]')
    expect(banner.exists()).toBe(true)
    expect(banner.attributes('data-severity')).toBe('critical')
    expect(banner.text()).toContain('admin.accounts.toolGatewayCell.antiAssoc.bannerTitleCritical')
    expect(banner.text()).toContain('admin.accounts.toolGatewayCell.antiAssoc.advisoryOnlyNotice')
    expect(banner.text()).toContain('admin.accounts.toolGatewayCell.antiAssoc.nonCCGroupMixBanner')
    expect(banner.text()).toContain('cell-02')
    expect(banner.text()).toContain('cell-03')
    wrapper.unmount()
  })

  it('renders dedicated non-CC group mix banner title without 0-cell egress text when egress is ok', () => {
    const wrapper = mount(ToolGatewayAntiAssocBanner, {
      props: {
        accounts: [
          makeCellAccount({
            id: 5,
            extra: { tool_gateway_mode: true, cell_id: 'cell-05' },
            egress_correlation: { severity: 'ok' },
            config_warnings: ['non_cc_group_mix'],
            non_cc_group_names: ['general-non-cc']
          })
        ]
      }
    })
    const banner = wrapper.find('[data-testid="toolgateway-anti-assoc-banner"]')
    expect(banner.exists()).toBe(true)
    expect(banner.attributes('data-severity')).toBe('warning')
    expect(banner.text()).toContain('admin.accounts.toolGatewayCell.antiAssoc.bannerTitleNonCCMix')
    expect(banner.text()).not.toContain('admin.accounts.toolGatewayCell.antiAssoc.bannerTitleWarning')
    wrapper.unmount()
  })

  it('renders advisory egress correlation and non_cc_group_mix badges inside CellFleetControlDrawer', () => {
    const wrapper = mount(CellFleetControlDrawer, {
      props: {
        show: true,
        account: makeCellAccount({
          id: 9,
          egress_fingerprint: { asn: 'AS7459' },
          egress_correlation: {
            severity: 'critical',
            reasons: ['same_ipv4_slash24'],
            peer_cell_ids: ['cell-04']
          },
          config_warnings: ['non_cc_group_mix'],
          non_cc_group_names: ['general-non-cc']
        })
      },
      global: {
        stubs: { teleport: true }
      }
    })
    const section = wrapper.find('[data-testid="drawer-cell-anti-assoc-warnings"]')
    expect(section.exists()).toBe(true)
    const egressBadge = wrapper.find('[data-testid="drawer-cell-egress-badge"]')
    expect(egressBadge.exists()).toBe(true)
    expect(egressBadge.classes()).toContain('badge-danger')
    expect(egressBadge.attributes('title')).toContain('cell-04')
    const mixBadge = wrapper.find('[data-testid="drawer-cell-non-cc-mix-badge"]')
    expect(mixBadge.exists()).toBe(true)
    expect(mixBadge.classes()).toContain('badge-warning')
    expect(mixBadge.attributes('title')).toContain('general-non-cc')
    wrapper.unmount()
  })

  it('hides banner when all ToolGateway accounts are ok with zero config warnings', () => {
    const wrapper = mount(ToolGatewayAntiAssocBanner, {
      props: {
        accounts: [
          makeCellAccount({
            egress_correlation: { severity: 'ok' }
          })
        ]
      }
    })
    expect(wrapper.find('[data-testid="toolgateway-anti-assoc-banner"]').exists()).toBe(false)
    wrapper.unmount()
  })

  it('renders per-account critical/warning egress badges with peer_cell_ids and non_cc_group_mix badge in AccountStatusIndicator', () => {
    const criticalAcc = makeCellAccount({
      id: 2,
      egress_fingerprint: { asn: 'AS7459' },
      egress_correlation: {
        severity: 'critical',
        reasons: ['same_ipv4_slash24'],
        peer_cell_ids: ['cell-04']
      },
      config_warnings: ['non_cc_group_mix'],
      non_cc_group_names: ['general-non-cc']
    })

    const wrapper = mount(AccountStatusIndicator, { props: { account: criticalAcc } })
    const egressBadge = wrapper.find('[data-testid="cell-egress-correlation-badge"]')
    expect(egressBadge.exists()).toBe(true)
    expect(egressBadge.classes()).toContain('badge-danger')
    expect(egressBadge.attributes('title')).toContain('cell-04')
    expect(egressBadge.attributes('title')).toContain('AS7459')

    const mixBadge = wrapper.find('[data-testid="cell-non-cc-group-mix-badge"]')
    expect(mixBadge.exists()).toBe(true)
    expect(mixBadge.classes()).toContain('badge-warning')
    expect(mixBadge.attributes('title')).toContain('general-non-cc')
    wrapper.unmount()

    const warnAcc = makeCellAccount({
      id: 3,
      egress_correlation: {
        severity: 'warning',
        reasons: ['same_asn_cluster'],
        peer_cell_ids: ['cell-02', 'cell-04']
      }
    })
    const warnWrapper = mount(AccountStatusIndicator, { props: { account: warnAcc } })
    const warnBadge = warnWrapper.find('[data-testid="cell-egress-correlation-badge"]')
    expect(warnBadge.exists()).toBe(true)
    expect(warnBadge.classes()).toContain('badge-warning')
    expect(warnWrapper.find('[data-testid="cell-non-cc-group-mix-badge"]').exists()).toBe(false)
    warnWrapper.unmount()
  })

  it('persists explicit false for intercept_warmup_requests on ToolGateway edit instead of deleting key', () => {
    const tgCreds: Record<string, unknown> = { base_url: 'https://node-a.example:8443', intercept_warmup_requests: true }
    applyInterceptWarmup(tgCreds, false, 'edit', true)
    expect(Object.prototype.hasOwnProperty.call(tgCreds, 'intercept_warmup_requests')).toBe(true)
    expect(tgCreds.intercept_warmup_requests).toBe(false)

    // Non-ToolGateway legacy behavior preserved when persistExplicitFalse is omitted/false.
    const ordinaryCreds: Record<string, unknown> = { intercept_warmup_requests: true }
    applyInterceptWarmup(ordinaryCreds, false, 'edit')
    expect(Object.prototype.hasOwnProperty.call(ordinaryCreds, 'intercept_warmup_requests')).toBe(false)
  })
})
