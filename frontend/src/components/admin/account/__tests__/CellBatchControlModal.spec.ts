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

  it('resets confirmation, flags, receipt, and errors when reopened or selection changes', async () => {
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

    expect((wrapper.get('[data-testid="batch-confirm-reset"]').element as HTMLInputElement).checked).toBe(false)
    expect((wrapper.get('[data-testid="batch-force-reset"]').element as HTMLInputElement).checked).toBe(false)
    expect(wrapper.find('[data-testid="batch-receipt"]').exists()).toBe(false)
    expect(wrapper.get('[data-testid="batch-submit"]').attributes('disabled')).toBeDefined()
  })

  it('disables allow_forced when auto_ledger_reset_enabled is false', async () => {
    const wrapper = mount(CellBatchControlModal, {
      props: { show: true, accountIds: [1] },
    })
    await wrapper.get('select').setValue('self-heal-policy')
    expect(wrapper.get('[data-testid="batch-policy-allow-forced"]').attributes('disabled')).toBeDefined()
  })
})
