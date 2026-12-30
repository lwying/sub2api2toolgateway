import type { Account } from '@/types'

export type CellSubscriptionTier = 'pro' | 'max_5x' | 'max_20x' | 'env'
export type CellOverrideSubscriptionTier = '' | 'pro' | 'max_5x' | 'max_20x'

export function isToolGatewayAccount(account: Pick<Account, 'extra' | 'cell_admitted'>): boolean {
  return Boolean(account.extra?.tool_gateway_mode) || account.cell_admitted !== undefined
}

export function isToolGatewayPendingAdmission(account: Pick<Account, 'extra' | 'cell_admitted'>): boolean {
  return Boolean(account.extra?.tool_gateway_mode) && account.cell_admitted === false
}

export function isToolGatewayLoginAccount(account: Pick<Account, 'extra' | 'cell_auth_mode'>): boolean {
  return Boolean(account.extra?.tool_gateway_mode) && account.cell_auth_mode === 'login'
}

export function normalizeCellSubscriptionTier(raw: unknown): CellOverrideSubscriptionTier {
  if (typeof raw !== 'string') return ''
  switch (raw.trim().toLowerCase()) {
    case 'pro':
      return 'pro'
    case 'max_5x':
      return 'max_5x'
    case 'max_20x':
      return 'max_20x'
    default:
      return ''
  }
}

function normalizeEffectiveTier(raw: unknown): CellSubscriptionTier | '' {
  if (typeof raw !== 'string') return ''
  const v = raw.trim().toLowerCase()
  if (v === 'env') return 'env'
  return normalizeCellSubscriptionTier(v)
}

export function resolveCellDetectedTier(account: Partial<Account> | null | undefined): CellOverrideSubscriptionTier {
  if (!account) return ''
  const direct = normalizeCellSubscriptionTier(account.subscription_tier)
  if (direct) return direct
  const extra = account.extra as Record<string, unknown> | undefined
  const fromExtra = normalizeCellSubscriptionTier(extra?.subscription_tier)
  if (fromExtra) return fromExtra
  const fromSnap = normalizeCellSubscriptionTier(account.cell_quota_snapshot?.subscription_tier)
  if (fromSnap) return fromSnap
  const rawSnap = extra?.quota_snapshot as Record<string, unknown> | undefined
  return normalizeCellSubscriptionTier(rawSnap?.subscription_tier)
}

export function resolveCellAdminTier(account: Partial<Account> | null | undefined): CellOverrideSubscriptionTier {
  if (!account) return ''
  const direct = normalizeCellSubscriptionTier(account.admin_subscription_tier)
  if (direct) return direct
  const extra = account.extra as Record<string, unknown> | undefined
  return normalizeCellSubscriptionTier(extra?.admin_subscription_tier)
}

export function resolveCellEffectiveTier(account: Partial<Account> | null | undefined): CellSubscriptionTier {
  if (!account) return 'pro'
  const extra = account.extra as Record<string, unknown> | undefined
  const authMode = String(account.cell_auth_mode ?? extra?.auth_mode ?? '').trim().toLowerCase()
  if (authMode === 'env') return 'env'

  const projected = normalizeEffectiveTier(account.effective_subscription_tier)
  if (projected) return projected

  const admin = resolveCellAdminTier(account)
  if (admin) return admin

  const detected = resolveCellDetectedTier(account)
  if (detected) return detected

  const subType = String(
    account.subscription_type ??
      extra?.subscription_type ??
      account.cell_quota_snapshot?.subscription_type ??
      ''
  )
    .trim()
    .toLowerCase()
    .replace(/^claude[_-\s]+/, '')
  if (subType === 'max') {
    const rawMaxMain = Number(extra?.max_main_sessions ?? 0)
    const effMaxMain = rawMaxMain > 0 ? rawMaxMain : Number(account.concurrency ?? 0)
    return effMaxMain >= 4 ? 'max_20x' : 'max_5x'
  }
  return 'pro'
}

export function formatCellSubscriptionTierLabel(tier: CellSubscriptionTier | ''): string {
  switch (tier) {
    case 'pro':
      return 'Pro'
    case 'max_5x':
      return 'Max 5x'
    case 'max_20x':
      return 'Max 20x'
    case 'env':
      return 'Env'
    default:
      return ''
  }
}

export function formatCellTierPillLabel(tier: CellSubscriptionTier): string {
  return `Cell · ${formatCellSubscriptionTierLabel(tier)}`
}

export function getCellSubscriptionTierPillClass(tier: CellSubscriptionTier): string {
  switch (tier) {
    case 'max_20x':
      return 'bg-amber-100 text-amber-800 dark:bg-amber-900/40 dark:text-amber-300'
    case 'max_5x':
      return 'bg-violet-100 text-violet-700 dark:bg-violet-900/40 dark:text-violet-300'
    case 'env':
      return 'bg-slate-100 text-slate-700 dark:bg-slate-700/60 dark:text-slate-200'
    case 'pro':
    default:
      return 'bg-sky-100 text-sky-700 dark:bg-sky-900/40 dark:text-sky-300'
  }
}

export function resolveCellSyncedNote(account: Partial<Account> | null | undefined): string {
  if (!account) return ''
  if (typeof account.cell_note === 'string' && account.cell_note.trim()) {
    return account.cell_note.trim()
  }
  const extra = account.extra as Record<string, unknown> | undefined
  if (typeof extra?.cell_note === 'string' && extra.cell_note.trim()) {
    return extra.cell_note.trim()
  }
  return ''
}

export interface AccountSubtitleNoteInfo {
  text: string
  localNote: string
  cellNote: string
  hasDistinctBoth: boolean
}

export function resolveAccountSubtitleNote(
  account: Partial<Account> | null | undefined
): AccountSubtitleNoteInfo {
  const localNote = typeof account?.notes === 'string' ? account.notes.trim() : ''
  const cellNote = resolveCellSyncedNote(account)
  return {
    text: localNote || cellNote,
    localNote,
    cellNote,
    hasDistinctBoth: Boolean(localNote && cellNote && localNote !== cellNote)
  }
}
