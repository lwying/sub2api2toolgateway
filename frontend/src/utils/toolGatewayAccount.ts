import type { Account } from '@/types'

export function isToolGatewayAccount(account: Pick<Account, 'extra' | 'cell_admitted'>): boolean {
  return Boolean(account.extra?.tool_gateway_mode) || account.cell_admitted !== undefined
}

export function isToolGatewayPendingAdmission(account: Pick<Account, 'extra' | 'cell_admitted'>): boolean {
  return Boolean(account.extra?.tool_gateway_mode) && account.cell_admitted === false
}

export function isToolGatewayLoginAccount(account: Pick<Account, 'extra' | 'cell_auth_mode'>): boolean {
  return Boolean(account.extra?.tool_gateway_mode) && account.cell_auth_mode === 'login'
}
