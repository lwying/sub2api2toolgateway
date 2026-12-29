import { flushPromises, mount } from '@vue/test-utils'
import { beforeEach, describe, expect, it, vi } from 'vitest'
import CellBatchControlModal from '../CellBatchControlModal.vue'

const batchControl = vi.hoisted(() => vi.fn())
vi.mock('@/api/admin/cellControl', () => ({ batchCellControl: batchControl }))
vi.mock('vue-i18n', () => ({
  useI18n: () => ({ t: (key: string) => key }),
}))

describe('CellBatchControlModal', () => {
  beforeEach(() => {
    batchControl.mockReset().mockResolvedValue({ total: 1, succeeded: 1, unsupported: 0, denied: 0, failed: 0, items: [] })
  })

  it('resets action, policy, confirmation, flags, receipt, and errors when reopened or selection changes', async () => {
    const wrapper = mount(CellBatchControlModal, {
      props: { show: true, accountIds: [1, 2] },
    })
    await wrapper.get('select').setValue('reset-ledger')
    await wrapper.get('[data-testid="batch-confirm-reset"]').setValue(true)
    await wrapper.get('[data-testid="batch-force-reset"]').setValue(true)
    await wrapper.get('[data-testid="batch-submit"]').trigger('click')
    await flushPromises()
    expect(wrapper.find('[data-testid="batch-receipt"]').exists()).toBe(true)

    await wrapper.setProps({ show: false })
    await wrapper.setProps({ show: true })
    await flushPromises()

    expect((wrapper.get('select').element as HTMLSelectElement).value).toBe('reconcile-history')
    expect(wrapper.find('[data-testid="batch-receipt"]').exists()).toBe(false)

    await wrapper.get('select').setValue('reset-ledger')
    await flushPromises()
    expect((wrapper.get('[data-testid="batch-confirm-reset"]').element as HTMLInputElement).checked).toBe(false)
    expect((wrapper.get('[data-testid="batch-force-reset"]').element as HTMLInputElement).checked).toBe(false)
    expect(wrapper.get('[data-testid="batch-submit"]').attributes('disabled')).toBeDefined()
  })

  it('disables and clears allow_forced when auto_ledger_reset_enabled is turned off', async () => {
    const wrapper = mount(CellBatchControlModal, {
      props: { show: true, accountIds: [1] },
    })
    await wrapper.get('select').setValue('self-heal-policy')
    expect(wrapper.get('[data-testid="batch-policy-allow-forced"]').attributes('disabled')).toBeDefined()

    await wrapper.get('[data-testid="batch-policy-auto-ledger-reset"]').setValue(true)
    await wrapper.get('[data-testid="batch-policy-allow-forced"]').setValue(true)
    expect((wrapper.get('[data-testid="batch-policy-allow-forced"]').element as HTMLInputElement).checked).toBe(true)

    await wrapper.get('[data-testid="batch-policy-auto-ledger-reset"]').setValue(false)
    await flushPromises()
    expect((wrapper.get('[data-testid="batch-policy-allow-forced"]').element as HTMLInputElement).checked).toBe(false)

    await wrapper.get('[data-testid="batch-submit"]').trigger('click')
    await flushPromises()
    expect(batchControl.mock.calls[0][0].policy.auto_ledger_reset_allow_forced).toBe(false)

    await wrapper.setProps({ accountIds: [1, 3] })
    await flushPromises()
    expect((wrapper.get('select').element as HTMLSelectElement).value).toBe('reconcile-history')
  })

  it('exposes quiet window, retry budget, and backoff in bulk self-heal-policy with blank-omits semantics and validation', async () => {
    const wrapper = mount(CellBatchControlModal, {
      props: { show: true, accountIds: [1, 2] },
    })
    await wrapper.get('select').setValue('self-heal-policy')
    await flushPromises()

    // Blank optional fields are omitted from payload so per-Cell values are preserved.
    await wrapper.get('[data-testid="batch-submit"]').trigger('click')
    await flushPromises()
    expect(batchControl).toHaveBeenCalledTimes(1)
    const firstPolicy = batchControl.mock.calls[0][0].policy
    expect(firstPolicy).not.toHaveProperty('idle_quiet_window_seconds')
    expect(firstPolicy).not.toHaveProperty('max_recover_attempts')
    expect(firstPolicy).not.toHaveProperty('window_seconds')
    expect(firstPolicy).not.toHaveProperty('backoff_seconds')

    // Invalid value is rejected locally before API call.
    await wrapper.get('[data-testid="batch-policy-quiet-window"]').setValue('10')
    await wrapper.get('[data-testid="batch-submit"]').trigger('click')
    await flushPromises()
    expect(batchControl).toHaveBeenCalledTimes(1)

    // Valid values for all 4 fields are parsed and included in policy payload.
    await wrapper.get('[data-testid="batch-policy-quiet-window"]').setValue('300')
    await wrapper.get('[data-testid="batch-policy-max-attempts"]').setValue('5')
    await wrapper.get('[data-testid="batch-policy-window-seconds"]').setValue('1800')
    await wrapper.get('[data-testid="batch-policy-backoff-seconds"]').setValue('10, 30, 90')
    await wrapper.get('[data-testid="batch-submit"]').trigger('click')
    await flushPromises()
    expect(batchControl).toHaveBeenCalledTimes(2)
    const secondPolicy = batchControl.mock.calls[1][0].policy
    expect(secondPolicy.idle_quiet_window_seconds).toBe(300)
    expect(secondPolicy.max_recover_attempts).toBe(5)
    expect(secondPolicy.window_seconds).toBe(1800)
    expect(secondPolicy.backoff_seconds).toEqual([10, 30, 90])

    // Reopening resets optional inputs back to blank.
    await wrapper.setProps({ show: false })
    await wrapper.setProps({ show: true })
    await wrapper.get('select').setValue('self-heal-policy')
    await flushPromises()
    expect((wrapper.get('[data-testid="batch-policy-quiet-window"]').element as HTMLInputElement).value).toBe('')
    expect((wrapper.get('[data-testid="batch-policy-backoff-seconds"]').element as HTMLInputElement).value).toBe('')
  })
})
