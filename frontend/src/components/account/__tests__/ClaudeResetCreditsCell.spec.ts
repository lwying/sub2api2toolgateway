import { mount, flushPromises } from '@vue/test-utils'
import { beforeEach, describe, expect, it, vi } from 'vitest'
import ClaudeResetCreditsCell from '../ClaudeResetCreditsCell.vue'
import type { Account } from '@/types'
const getCredits = vi.hoisted(() => vi.fn())
const redeem = vi.hoisted(() => vi.fn())
const post = vi.hoisted(() => vi.fn())
vi.mock('@/api/client', () => ({ apiClient: { post } }))
vi.mock('@/api/admin/claudeResetCredits', () => ({ getClaudeResetCredits: getCredits, redeemClaudeResetCredit: redeem }))
const t = vi.hoisted(() => vi.fn((key: string, _params?: Record<string, unknown>) => key))
vi.mock('vue-i18n', () => ({ useI18n: () => ({ t }) }))
// Minimal stand-in exposing the dialog's show state and confirm/cancel events.
vi.mock('@/components/common/ConfirmDialog.vue', () => ({
  default: {
    props: { show: Boolean, title: String, message: String, confirmText: String, cancelText: String, danger: Boolean },
    emits: ['confirm', 'cancel'],
    template: `<div v-if="show" data-testid="confirm-dialog" :data-danger="String(danger)">{{ message }}
      <button data-testid="confirm-ok" @click="$emit('confirm')">ok</button>
      <button data-testid="confirm-cancel" @click="$emit('cancel')">cancel</button></div>`
  }
}))
const account = { id: 1, platform: 'anthropic', type: 'oauth' } as Account
const credit = {
  label: 'Launch reset', resets_left: 1,
  expires_at: '2026-10-22T16:00:00Z', clears: ['five_hour', 'seven_day'],
  percent_used: {}, blocking: [], use_requires_limit: false, redeemable: true
}
const snapshot = { eligible: true, available_count: 1, credits: [credit], fetched_at: '2026-09-25T00:00:00Z' }
const loginCell = {
  ...account, id: 7, type: 'apikey', cell_auth_mode: 'login', extra: { tool_gateway_mode: true }
} satisfies Account
const countButton = (wrapper: ReturnType<typeof mount>) => wrapper.find('[data-testid="claude-reset-count"]')
const redeemButton = (wrapper: ReturnType<typeof mount>) => wrapper.get('[data-testid="claude-reset-redeem"]')
async function queried(result: unknown = snapshot) {
  getCredits.mockResolvedValue(result)
  const wrapper = mount(ClaudeResetCreditsCell, { props: { account } })
  await countButton(wrapper).trigger('click')
  await flushPromises()
  return wrapper
}
async function confirmReset(wrapper: ReturnType<typeof mount>) {
  await redeemButton(wrapper).trigger('click')
  await wrapper.get('[data-testid="confirm-ok"]').trigger('click')
  await flushPromises()
}

describe('Claude reset credit status', () => {
  beforeEach(() => { getCredits.mockReset(); redeem.mockReset() })

  it('queries only on explicit request and shows count and expiry', async () => {
    getCredits.mockResolvedValue(snapshot)
    const wrapper = mount(ClaudeResetCreditsCell, { props: { account } })
    expect(getCredits).not.toHaveBeenCalled()
    expect(countButton(wrapper).text()).toBe('admin.accounts.claudeResetCredits.count')
    await countButton(wrapper).trigger('click')
    await flushPromises()
    expect(getCredits).toHaveBeenCalledWith(1)
    expect(countButton(wrapper).text()).toBe('admin.accounts.claudeResetCredits.count1')
    const expiry = wrapper.get('[data-testid="claude-reset-expiry"]')
    expect(expiry.attributes('title')).toContain('Launch reset')
  })

  it('counts held resets and prefers the next redeemable grant', async () => {
    const later = { ...credit, label: 'Later', expires_at: '2026-12-01T00:00:00Z', redeemable: false }
    const next = { ...credit, label: 'Next', expires_at: '2026-11-01T00:00:00Z', redeemable: true }
    getCredits.mockResolvedValue({ ...snapshot, available_count: 1, credits: [later, next] })
    const wrapper = mount(ClaudeResetCreditsCell, { props: { account } })
    await countButton(wrapper).trigger('click')
    await flushPromises()
    expect(countButton(wrapper).text()).toBe('admin.accounts.claudeResetCredits.count2')
    expect(wrapper.get('[data-testid="claude-reset-expiry"]').attributes('title')).toContain('Next')
    expect(wrapper.find('[data-testid="claude-reset-not-usable"]').exists()).toBe(false)
  })

  it('flags held resets that cannot be used yet', async () => {
    const waiting = { ...credit, use_requires_limit: true, redeemable: false }
    getCredits.mockResolvedValue({ ...snapshot, available_count: 0, credits: [waiting] })
    const wrapper = mount(ClaudeResetCreditsCell, { props: { account } })
    await countButton(wrapper).trigger('click')
    await flushPromises()
    expect(countButton(wrapper).text()).toBe('admin.accounts.claudeResetCredits.count1')
    expect(wrapper.find('[data-testid="claude-reset-not-usable"]').exists()).toBe(true)
  })

  it('disables reset until a query shows a redeemable credit', async () => {
    const wrapper = mount(ClaudeResetCreditsCell, { props: { account } })
    expect(redeemButton(wrapper).attributes('disabled')).toBeDefined()
    await redeemButton(wrapper).trigger('click')
    expect(wrapper.find('[data-testid="confirm-dialog"]').exists()).toBe(false)

    const waiting = await queried({ ...snapshot, available_count: 0, credits: [{ ...credit, redeemable: false }] })
    expect(redeemButton(waiting).attributes('disabled')).toBeDefined()

    let resolve!: (value: typeof snapshot) => void
    getCredits.mockReturnValue(new Promise(r => { resolve = r }))
    const loading = mount(ClaudeResetCreditsCell, { props: { account } })
    await countButton(loading).trigger('click')
    expect(redeemButton(loading).attributes('disabled')).toBeDefined()
    resolve(snapshot)
    await flushPromises()
    expect(redeemButton(loading).attributes('disabled')).toBeUndefined()
    expect(redeem).not.toHaveBeenCalled()
  })

  it('never redeems without confirmation, and the count button never redeems', async () => {
    const wrapper = await queried()
    await countButton(wrapper).trigger('click')
    await flushPromises()
    await redeemButton(wrapper).trigger('click')
    const dialog = wrapper.get('[data-testid="confirm-dialog"]')
    expect(dialog.attributes('data-danger')).toBe('true')
    expect(dialog.text()).toContain('admin.accounts.claudeResetCredits.confirmMessage')
    // Known windows render as readable labels; count is what remains after this use.
    expect(t).toHaveBeenCalledWith('admin.accounts.claudeResetCredits.confirmMessage', {
      windows: 'admin.accounts.claudeResetCredits.windows.fiveHour, admin.accounts.claudeResetCredits.windows.sevenDay',
      count: 0
    })
    await wrapper.get('[data-testid="confirm-cancel"]').trigger('click')
    await flushPromises()
    expect(wrapper.find('[data-testid="confirm-dialog"]').exists()).toBe(false)
    expect(redeem).not.toHaveBeenCalled()
  })

  it('redeems after confirmation, reports success, refreshes and notifies the parent', async () => {
    const wrapper = await queried()
    redeem.mockResolvedValue({ outcome: 'reset', cleared: ['five_hour'], replayed: false })
    getCredits.mockResolvedValue({ ...snapshot, available_count: 0, credits: [] })
    await confirmReset(wrapper)
    expect(redeem).toHaveBeenCalledTimes(1)
    expect(redeem.mock.calls[0][0]).toBe(1)
    expect(redeem.mock.calls[0][1]).toMatch(/^claude-reset-1-/)
    expect(wrapper.get('[data-testid="claude-reset-feedback"]').text()).toBe('admin.accounts.claudeResetCredits.outcome.reset')
    expect(getCredits).toHaveBeenCalledTimes(2)
    expect(wrapper.emitted('redeemed')).toHaveLength(1)
    expect(redeemButton(wrapper).attributes('disabled')).toBeDefined()
  })

  it('reuses the key when retrying a failed confirmation and rotates it after an answer', async () => {
    const wrapper = await queried()
    redeem.mockRejectedValueOnce({ status: 0, message: 'Network Error' })
    await confirmReset(wrapper)
    expect(wrapper.get('[data-testid="claude-reset-feedback"]').text()).toBe('Network Error')
    redeem.mockResolvedValueOnce({ outcome: 'not_limited', replayed: false })
    await confirmReset(wrapper)
    expect(redeem.mock.calls[1][1]).toBe(redeem.mock.calls[0][1])
    redeem.mockResolvedValueOnce({ outcome: 'not_limited', replayed: false })
    await confirmReset(wrapper)
    expect(redeem.mock.calls[2][1]).not.toBe(redeem.mock.calls[0][1])
  })

  it.each([
    ['already_used', 'alreadyUsed'],
    ['cooldown', 'cooldown'],
    ['not_limited', 'notLimited'],
    ['ineligible', 'ineligible'],
    ['unknown', 'unknown']
  ])('maps outcome %s to a clear message', async (outcome, key) => {
    const wrapper = await queried()
    redeem.mockResolvedValue({ outcome, replayed: false })
    await confirmReset(wrapper)
    expect(wrapper.get('[data-testid="claude-reset-feedback"]').text()).toBe(`admin.accounts.claudeResetCredits.outcome.${key}`)
    expect(getCredits).toHaveBeenCalledTimes(2)
  })

  it('maps server refusals to clear messages', async () => {
    const wrapper = await queried()
    redeem.mockRejectedValueOnce({ status: 409, reason: 'CLAUDE_RESET_UNRESOLVED', message: 'x' })
    await confirmReset(wrapper)
    expect(wrapper.get('[data-testid="claude-reset-feedback"]').text()).toBe('admin.accounts.claudeResetCredits.outcome.unknown')
    redeem.mockRejectedValueOnce({ status: 409, reason: 'CLAUDE_RESET_BUSY', message: 'x' })
    await confirmReset(wrapper)
    expect(wrapper.get('[data-testid="claude-reset-feedback"]').text()).toBe('admin.accounts.claudeResetCredits.outcome.busy')
  })

  it.each(['CLAUDE_RESET_BUSY', 'CLAUDE_RESET_NOT_AVAILABLE', 'CLAUDE_RESET_UNRESOLVED', 'CLAUDE_RESET_UPSTREAM_UNAVAILABLE'])(
    'rotates the key after pre-claim refusal %s',
    async reason => {
      const wrapper = await queried()
      redeem.mockRejectedValueOnce({ status: 409, reason, message: 'x' })
      await confirmReset(wrapper)
      redeem.mockResolvedValueOnce({ outcome: 'not_limited', replayed: false })
      await confirmReset(wrapper)
      expect(redeem.mock.calls[1][1]).not.toBe(redeem.mock.calls[0][1])
    }
  )

  it.each([
    ['IDEMPOTENCY_IN_PROGRESS', 'inProgress'],
    ['IDEMPOTENCY_RETRY_BACKOFF', 'retryBackoff'],
    ['CLAUDE_RESET_UPSTREAM_UNAVAILABLE', 'unavailable']
  ])('maps %s to a clear message', async (reason, key) => {
    const wrapper = await queried()
    redeem.mockRejectedValueOnce({ status: 409, reason, message: 'x' })
    await confirmReset(wrapper)
    expect(wrapper.get('[data-testid="claude-reset-feedback"]').text()).toBe(`admin.accounts.claudeResetCredits.outcome.${key}`)
  })

  it('reuses the key after an idempotency conflict', async () => {
    const wrapper = await queried()
    redeem.mockRejectedValueOnce({ status: 409, reason: 'IDEMPOTENCY_IN_PROGRESS', message: 'x' })
    await confirmReset(wrapper)
    redeem.mockResolvedValueOnce({ outcome: 'not_limited', replayed: false })
    await confirmReset(wrapper)
    expect(redeem.mock.calls[1][1]).toBe(redeem.mock.calls[0][1])
  })

  it('labels cleared windows and falls back to the raw key for unknown ones', async () => {
    const wrapper = await queried()
    redeem.mockResolvedValue({ outcome: 'reset', cleared: ['seven_day_overage_included', 'future_window'], replayed: false })
    await confirmReset(wrapper)
    expect(t).toHaveBeenCalledWith('admin.accounts.claudeResetCredits.outcome.reset', {
      windows: 'admin.accounts.claudeResetCredits.windows.sevenDayOverage, future_window'
    })
  })

  it('tells the operator to retry later after an explicit unavailable answer', async () => {
    const wrapper = await queried()
    redeem.mockResolvedValue({ outcome: 'unknown', reason: 'upstream_unavailable', replayed: false })
    await confirmReset(wrapper)
    expect(wrapper.get('[data-testid="claude-reset-feedback"]').text()).toBe('admin.accounts.claudeResetCredits.outcome.unavailable')
  })

  it('keeps slot content for setup tokens and discards responses after account changes', async () => {
    let resolve!: (value: typeof snapshot) => void
    getCredits.mockReturnValue(new Promise(r => { resolve = r }))
    const wrapper = mount(ClaudeResetCreditsCell, {
      props: { account },
      slots: { 'pre-actions': '<button data-testid="local-query">q</button>' }
    })
    await countButton(wrapper).trigger('click')
    await wrapper.setProps({ account: { ...account, id: 2, type: 'setup-token' } })
    resolve(snapshot)
    await flushPromises()
    expect(countButton(wrapper).exists()).toBe(false)
    expect(wrapper.find('[data-testid="local-query"]').exists()).toBe(true)
    expect(wrapper.find('[data-testid="claude-reset-expiry"]').exists()).toBe(false)
  })

  it('falls back to the earliest parsed expiry across offsets, invalid last', async () => {
    const a = { ...credit, label: 'Tokyo', expires_at: '2026-11-01T08:00:00+09:00', redeemable: false }
    const b = { ...credit, label: 'Chicago', expires_at: '2026-10-31T20:00:00-05:00', redeemable: false }
    const bad = { ...credit, label: 'Bad', expires_at: 'not-a-date', redeemable: false }
    const none = { ...credit, label: 'None', expires_at: undefined, redeemable: false }
    getCredits.mockResolvedValue({ ...snapshot, available_count: 0, credits: [none, bad, b, a] })
    const wrapper = mount(ClaudeResetCreditsCell, { props: { account } })
    await countButton(wrapper).trigger('click')
    await flushPromises()
    expect(wrapper.get('[data-testid="claude-reset-expiry"]').attributes('title')).toContain('Tokyo')
    expect(wrapper.get('[data-testid="claude-reset-expiry"]').attributes('title')).not.toContain('Chicago')
  })

  it('hides a cooldown hint that is already in the past', async () => {
    getCredits.mockResolvedValue({ ...snapshot, cooldown_until: '2000-01-01T00:00:00Z' })
    const wrapper = mount(ClaudeResetCreditsCell, { props: { account } })
    await countButton(wrapper).trigger('click')
    await flushPromises()
    expect(wrapper.find('[data-testid="claude-reset-cooldown"]').exists()).toBe(false)
  })

  it('discards in-flight responses when the same account changes type', async () => {
    let resolve!: (value: typeof snapshot) => void
    getCredits.mockReturnValue(new Promise(r => { resolve = r }))
    const wrapper = mount(ClaudeResetCreditsCell, { props: { account } })
    await countButton(wrapper).trigger('click')
    await wrapper.setProps({ account: { ...account, type: 'setup-token' } })
    await wrapper.setProps({ account: { ...account } })
    resolve(snapshot)
    await flushPromises()
    expect(countButton(wrapper).text()).toBe('admin.accounts.claudeResetCredits.count')
    expect(countButton(wrapper).attributes('disabled')).toBeUndefined()
    expect(wrapper.find('[data-testid="claude-reset-expiry"]').exists()).toBe(false)
  })
})

describe('ToolGateway login Cell reset credits', () => {
  beforeEach(() => { getCredits.mockReset(); redeem.mockReset(); post.mockReset(); t.mockClear() })

  it.each([
    ['not_applicable', 'notApplicable', 0, 0],
    ['unsupported', 'unsupported', 0, 0],
    ['unknown', 'unknown', 0, 0],
    ['confirmed_zero', 'confirmedZero', 0, 0],
    ['held_not_redeemable', 'held', 3, 0],
    ['redeemable', 'redeemable', 3, 2]
  ] as const)('gives %s a distinct display', (state, label, held, available) => {
    const wrapper = mount(ClaudeResetCreditsCell, {
      props: {
        account: {
          ...loginCell,
          cell_reset_credits: {
            enabled: true, state, held_count: held, available_count: available,
            ...(state === 'held_not_redeemable' ? { degraded_reason: 'weekly_limit_required' } : {})
          }
        }
      }
    })
    const key = `admin.accounts.claudeResetCredits.cellState.${label}`
    expect(countButton(wrapper).text()).toBe(key)
    expect(wrapper.find('[data-testid="claude-reset-redeem"]').exists()).toBe(state === 'redeemable')
    if (state === 'held_not_redeemable') {
      expect(t).toHaveBeenCalledWith(key, { count: 3 })
      expect(wrapper.text()).toContain('weekly_limit_required')
    }
    if (state === 'redeemable') expect(t).toHaveBeenCalledWith(key, { count: 2 })
    expect(getCredits).not.toHaveBeenCalled()
    wrapper.unmount()
  })

  it('refreshes unknown credits and sends one keyed request after explicit confirmation', async () => {
    const realAPI = await vi.importActual<typeof import('@/api/admin/claudeResetCredits')>('@/api/admin/claudeResetCredits')
    redeem.mockImplementation(realAPI.redeemClaudeResetCredit)
    getCredits.mockResolvedValue({ ...snapshot, state: 'redeemable', held_count: 1 })
    post.mockRejectedValue(new Error('Request timed out'))
    const wrapper = mount(ClaudeResetCreditsCell, { props: { account: loginCell } })
    expect(countButton(wrapper).text()).toContain('cellState.unknown')
    await countButton(wrapper).trigger('click')
    await flushPromises()
    expect(getCredits).toHaveBeenCalledWith(7)
    await redeemButton(wrapper).trigger('click')
    expect(post).not.toHaveBeenCalled()
    const confirm = wrapper.get('[data-testid="confirm-ok"]').element as HTMLButtonElement
    confirm.click()
    confirm.click()
    await flushPromises()
    expect(post).toHaveBeenCalledTimes(1)
    expect(post).toHaveBeenCalledWith('/admin/accounts/7/claude/reset-credits/redeem', undefined, {
      headers: { 'Idempotency-Key': expect.stringMatching(/^claude-reset-7-.+/) }
    })
    expect(wrapper.get('[data-testid="claude-reset-feedback"]').text()).toContain('cellResultUnknown')
    wrapper.unmount()
  })

  it('warns when the node returns an unknown redemption outcome', async () => {
    const wrapper = mount(ClaudeResetCreditsCell, {
      props: {
        account: { ...loginCell, id: 8, cell_reset_credits: { enabled: true, state: 'redeemable', held_count: 1, available_count: 1 } }
      }
    })
    redeem.mockResolvedValue({ outcome: 'unknown', replayed: false })
    getCredits.mockResolvedValue({ ...snapshot, state: 'unknown' })
    await confirmReset(wrapper)
    expect(wrapper.get('[data-testid="claude-reset-feedback"]').text()).toContain('cellResultUnknown')
    expect(countButton(wrapper).text()).toContain('cellState.unknown')
    wrapper.unmount()
  })

  it.each([
    ['redeemed_pending_refresh', 'redeemedPendingRefresh', 'status', 19],
    ['not_redeemable', 'notRedeemable', 'alert', 20]
  ])('settles the Cell key and refreshes for %s', async (outcome, message, role, id) => {
    const credits = { ...snapshot, state: 'redeemable', held_count: 1 }
    const wrapper = mount(ClaudeResetCreditsCell, {
      props: { account: { ...loginCell, id, cell_reset_credits: { ...credits, enabled: true } } }
    })
    getCredits.mockResolvedValue(credits)
    redeem.mockRejectedValueOnce(new Error('Request timed out'))
    await confirmReset(wrapper)
    const originalKey = redeem.mock.calls[0][1]

    redeem.mockResolvedValue({ outcome })
    await confirmReset(wrapper)
    expect(redeem).toHaveBeenLastCalledWith(id, originalKey)
    const feedback = wrapper.get('[data-testid="claude-reset-feedback"]')
    expect(feedback.text()).toBe(`admin.accounts.claudeResetCredits.outcome.${message}`)
    expect(feedback.attributes('role')).toBe(role)
    expect(wrapper.emitted('redeemed')).toEqual([[{ outcome }]])
    expect(getCredits).toHaveBeenCalledWith(id)

    await confirmReset(wrapper)
    expect(redeem.mock.calls[2][1]).not.toBe(originalKey)
    wrapper.unmount()
  })

  it('sums held credits when a compatible response omits held_count', async () => {
    getCredits.mockResolvedValue({ ...snapshot, state: 'held_not_redeemable', available_count: 0 })
    const wrapper = mount(ClaudeResetCreditsCell, { props: { account: loginCell } })
    await countButton(wrapper).trigger('click')
    await flushPromises()
    expect(t).toHaveBeenCalledWith('admin.accounts.claudeResetCredits.cellState.held', { count: 1 })
    wrapper.unmount()
  })

  it('retains the in-flight lock and unconfirmed key when the virtual row remounts', async () => {
    const cell = {
      ...loginCell, id: 9,
      cell_reset_credits: { enabled: true, state: 'redeemable', held_count: 1, available_count: 1 }
    }
    let rejectRequest!: (error: Error) => void
    redeem.mockReturnValueOnce(new Promise((_resolve, reject) => { rejectRequest = reject }))
    const firstRow = mount(ClaudeResetCreditsCell, { props: { account: cell } })
    await redeemButton(firstRow).trigger('click')
    await firstRow.get('[data-testid="confirm-ok"]').trigger('click')
    expect(redeem).toHaveBeenCalledTimes(1)
    firstRow.unmount()

    const nextRow = mount(ClaudeResetCreditsCell, { props: { account: cell } })
    expect(redeemButton(nextRow).attributes('disabled')).toBeDefined()
    rejectRequest(new Error('Request timed out'))
    await flushPromises()
    expect(nextRow.get('[data-testid="claude-reset-feedback"]').text()).toContain('cellResultUnknown')

    redeem.mockResolvedValue({ outcome: 'already_used', replayed: true })
    getCredits.mockResolvedValue({ ...snapshot, state: 'confirmed_zero', held_count: 0, available_count: 0 })
    await confirmReset(nextRow)
    expect(redeem).toHaveBeenCalledTimes(2)
    expect(redeem.mock.calls[1]).toEqual(redeem.mock.calls[0])
    nextRow.unmount()
  })

  it('refreshes the remounted Cell row when a pending redemption settles', async () => {
    const cell = {
      ...loginCell, id: 21,
      cell_reset_credits: { enabled: true, state: 'redeemable', held_count: 1, available_count: 1 }
    }
    const result = { outcome: 'redeemed_pending_refresh' }
    let settle!: (outcome: typeof result) => void
    redeem.mockReturnValueOnce(new Promise(resolve => { settle = resolve }))
    getCredits.mockResolvedValue({ ...snapshot, state: 'confirmed_zero', available_count: 0, held_count: 0 })
    const first = mount(ClaudeResetCreditsCell, { props: { account: cell } })
    await confirmReset(first)
    first.unmount()
    const next = mount(ClaudeResetCreditsCell, { props: { account: cell } })
    settle(result)
    await flushPromises()
    expect(next.get('[data-testid="claude-reset-feedback"]').text()).toContain('redeemedPendingRefresh')
    expect(next.emitted('redeemed')).toEqual([[result]])
    expect(getCredits).toHaveBeenCalledWith(cell.id)
    expect(next.find('[data-testid="claude-reset-redeem"]').exists()).toBe(false)
    next.unmount()
  })
})
