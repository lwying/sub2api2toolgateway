import { beforeEach, describe, expect, it, vi } from 'vitest'
import {
  batchCellControl,
  getCellHealthDetail,
  getCellSelfHealPolicy,
  reconcileCellHistory,
  recoverCell,
  resetCellLedger,
  setCellSelfHealPolicy,
  stopCellRun,
} from '../admin/cellControl'

const get = vi.hoisted(() => vi.fn())
const post = vi.hoisted(() => vi.fn())
vi.mock('@/api/client', () => ({ apiClient: { get, post } }))

describe('cellControl API timeouts and clear_override', () => {
  beforeEach(() => {
    get.mockReset().mockResolvedValue({ data: {} })
    post.mockReset().mockResolvedValue({ data: {} })
  })

  it('passes explicit heavy/batch/light timeouts to apiClient', async () => {
    await getCellHealthDetail(7)
    expect(get).toHaveBeenLastCalledWith('/admin/accounts/7/cell/health-detail', expect.objectContaining({ timeout: expect.any(Number) }))
    expect(get.mock.calls.at(-1)?.[1]?.timeout).toBeGreaterThanOrEqual(45_000)

    await getCellSelfHealPolicy(7)
    expect(get.mock.calls.at(-1)?.[1]?.timeout).toBeGreaterThanOrEqual(45_000)

    await reconcileCellHistory(7, 'rec-1')
    expect(post.mock.calls.at(-1)?.[2]?.timeout).toBeGreaterThanOrEqual(45_000)

    await stopCellRun(7, {
      scope: { tenant: 't1', runtime: 'rt1', session: 's1' },
      owner: 'o1',
      incarnation: 'i1',
      run: 'r1',
      fence: 1,
      generation: 'g1',
      operation_id: 'op-1',
    })
    expect(post.mock.calls.at(-1)?.[2]?.timeout).toBeGreaterThanOrEqual(45_000)

    await recoverCell(7, { reset_breaker: true }, 'idem-1')
    expect(post.mock.calls.at(-1)?.[2]?.timeout).toBeGreaterThanOrEqual(340_000)

    await resetCellLedger(7, { force: false }, 'idem-2')
    expect(post.mock.calls.at(-1)?.[2]?.timeout).toBeGreaterThanOrEqual(340_000)

    await batchCellControl({ account_ids: [7], action: 'recover' })
    expect(post.mock.calls.at(-1)?.[2]?.timeout).toBeGreaterThanOrEqual(360_000)
  })

  it('sends clear_override when resetting cell policy to node default', async () => {
    await setCellSelfHealPolicy(7, { clear_override: true })
    expect(post).toHaveBeenCalledWith(
      '/admin/accounts/7/cell/self-heal-policy',
      { clear_override: true },
      expect.objectContaining({ timeout: expect.any(Number) })
    )
  })
})
