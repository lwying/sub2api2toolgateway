import { beforeEach, describe, expect, it, vi } from 'vitest'

const { postMock } = vi.hoisted(() => ({
  postMock: vi.fn()
}))

vi.mock('@/api/client', () => ({
  apiClient: {
    post: postMock
  }
}))

import accountsAPI, { admitCell } from '@/api/admin/accounts'

describe('admin accountsAPI.admitCell', () => {
  beforeEach(() => {
    postMock.mockReset()
  })

  it('POSTs /admin/accounts/:id/admit-cell and returns response payload', async () => {
    const payload = {
      account_id: 42,
      cell_id: 'cell-01',
      admitted: true,
      already_admitted: false,
      confirmed_at: '2026-12-15T01:55:00Z'
    }
    postMock.mockResolvedValueOnce({ data: payload })

    const res = await accountsAPI.admitCell(42)
    expect(postMock).toHaveBeenCalledWith('/admin/accounts/42/admit-cell')
    expect(res).toEqual(payload)
    expect(accountsAPI.admitCell).toBe(admitCell)
  })
})
