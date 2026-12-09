import type { Account } from '@/types'

export function isToolGatewayLoginAccount(account: Pick<Account, 'extra' | 'cell_auth_mode'>): boolean {
  return Boolean(account.extra?.tool_gateway_mode) && account.cell_auth_mode === 'login'
}
