import type { CellHealthDetail, SelfHealPolicy, StopRunPayload, BatchCellControlReceipt } from '@/api/admin/cellControl'

export function sanitizeDisplayMessage(raw: string | null | undefined): string {
  if (!raw) return ''
  const redacted = raw
    .replace(/bearer\s+\S+/gi, 'Bearer ***')
    .replace(/[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}/g, '***')
  let stripped = ''
  for (let i = 0; i < redacted.length; i++) {
    const code = redacted.charCodeAt(i)
    stripped += code <= 0x1f || code === 0x7f ? ' ' : redacted[i]
  }
  stripped = stripped.replace(/ {2,}/g, ' ').trim()
  return stripped.length > 256 ? stripped.slice(0, 256) : stripped
}

export function extractApiErrorMessage(err: unknown, fallback: string): string {
  if (typeof err === 'string') {
    return sanitizeDisplayMessage(err) || fallback
  }
  if (err && typeof err === 'object') {
    const obj = err as { message?: unknown; error?: unknown; reason?: unknown }
    for (const candidate of [obj.message, obj.error, obj.reason]) {
      if (typeof candidate === 'string' && candidate.trim() !== '') {
        const clean = sanitizeDisplayMessage(candidate)
        if (clean) return clean
      }
    }
  }
  return fallback
}

export function formatDurationMs(ms: number | null | undefined): string {
  if (typeof ms !== 'number' || !Number.isFinite(ms) || ms <= 0) return '0s'
  const totalSeconds = Math.floor(ms / 1000)
  if (totalSeconds < 60) return `${totalSeconds}s`
  const totalMinutes = Math.floor(totalSeconds / 60)
  if (totalMinutes < 60) return `${totalMinutes}m`
  const hours = Math.floor(totalMinutes / 60)
  const remMinutes = totalMinutes % 60
  return remMinutes > 0 ? `${hours}h${remMinutes}m` : `${hours}h`
}

export function defaultSelfHealPolicy(): Required<SelfHealPolicy> {
  return {
    auto_reconcile_enabled: true,
    auto_recover_enabled: true,
    auto_ledger_reset_enabled: false,
    auto_ledger_reset_allow_forced: false,
    auto_reclaim_rate_limited_orphans_enabled: true,
    rate_limited_orphan_subagent_grace_seconds: 180,
    rate_limited_orphan_main_grace_seconds: 600,
    idle_quiet_window_seconds: 600,
    max_recover_attempts: 3,
    window_seconds: 900,
    backoff_seconds: [15, 45, 120],
    egress_challenge_recovery: 'strict_generation',
  }
}

export function buildHealthDetailFallback(
  account: {
    cell_id?: string
    observed_at?: string
    has_control?: boolean
    node_reason?: string
    all_roles_running?: boolean
    needs_recover?: boolean
    runs_unknown?: boolean
    readiness_latch?: string
    unreconciled_count?: number
    safe_reconcilable_count?: number
    active_run_count?: number
    max_approval_wait_ms?: number
    auto_heal_state?: string
    auto_heal_attempts?: number
    last_auto_heal_at?: string | null
    last_auto_heal_error?: string
  },
  fallbackReason?: string
): CellHealthDetail {
  const healState =
    account.auto_heal_state ||
    (account.node_reason === 'auto_heal_circuit_open' ? 'circuit_open' : undefined)
  return {
    source: 'snapshot_fallback',
    has_control: account.has_control,
    fallback_reason: fallbackReason ? sanitizeDisplayMessage(fallbackReason) : undefined,
    cell_id: account.cell_id,
    observed_at: account.observed_at,
    node_reason: account.node_reason,
    all_roles_running: account.all_roles_running,
    needs_recover: account.needs_recover,
    runs_unknown: account.runs_unknown,
    readiness_latch: account.readiness_latch,
    unreconciled_count: account.unreconciled_count,
    safe_reconcilable_count: account.safe_reconcilable_count,
    active_run_count: account.active_run_count,
    max_approval_wait_ms: account.max_approval_wait_ms,
    auto_heal_state: healState,
    auto_heal_attempts: account.auto_heal_attempts,
    last_auto_heal_at: account.last_auto_heal_at ?? undefined,
    last_auto_heal_error: sanitizeDisplayMessage(account.last_auto_heal_error),
  }
}

function isStrictToken(val: unknown): val is string {
  if (typeof val !== 'string' || val.length === 0 || val.length > 256) return false
  if (val.trim() !== val || /[\s*?[\]\\]/.test(val)) return false
  for (let i = 0; i < val.length; i++) {
    const code = val.charCodeAt(i)
    if (code <= 0x1f || code === 0x7f) return false
  }
  return true
}

export function validateStopRunForm(form: StopRunPayload): string | null {
  if (!isStrictToken(form.scope.tenant)) return 'tenant is required and cannot contain spaces or *?[]\\'
  if (!isStrictToken(form.scope.runtime)) return 'runtime is required and cannot contain spaces or *?[]\\'
  if (!isStrictToken(form.scope.session)) return 'session is required and cannot contain spaces or *?[]\\'
  if (form.scope.agent && !isStrictToken(form.scope.agent)) return 'agent cannot contain spaces or *?[]\\'
  if (form.scope.branch && !isStrictToken(form.scope.branch)) return 'branch cannot contain spaces or *?[]\\'
  if (!isStrictToken(form.owner)) return 'owner is required and cannot contain spaces or *?[]\\'
  if (!isStrictToken(form.incarnation)) return 'incarnation is required and cannot contain spaces or *?[]\\'
  if (!isStrictToken(form.run)) return 'run is required and cannot contain spaces or *?[]\\'
  if (!Number.isInteger(form.fence) || form.fence <= 0) return 'fence must be a positive integer'
  if (!isStrictToken(form.generation)) return 'generation is required and cannot contain spaces or *?[]\\'
  if (!isStrictToken(form.operation_id)) return 'operation_id is required and cannot contain spaces or *?[]\\'
  return null
}

export function validateSelfHealPolicyPatch(patch: SelfHealPolicy): string | null {
  if (
    patch.rate_limited_orphan_subagent_grace_seconds !== undefined &&
    (!Number.isInteger(patch.rate_limited_orphan_subagent_grace_seconds) ||
      patch.rate_limited_orphan_subagent_grace_seconds < 60 ||
      patch.rate_limited_orphan_subagent_grace_seconds > 3600)
  ) {
    return 'rate_limited_orphan_subagent_grace_seconds must be between 60 and 3600'
  }
  if (
    patch.rate_limited_orphan_main_grace_seconds !== undefined &&
    (!Number.isInteger(patch.rate_limited_orphan_main_grace_seconds) ||
      patch.rate_limited_orphan_main_grace_seconds < 60 ||
      patch.rate_limited_orphan_main_grace_seconds > 7200)
  ) {
    return 'rate_limited_orphan_main_grace_seconds must be between 60 and 7200'
  }
  if (
    patch.rate_limited_orphan_subagent_grace_seconds !== undefined &&
    patch.rate_limited_orphan_main_grace_seconds !== undefined &&
    patch.rate_limited_orphan_main_grace_seconds < patch.rate_limited_orphan_subagent_grace_seconds
  ) {
    return 'rate_limited_orphan_main_grace_seconds must be >= rate_limited_orphan_subagent_grace_seconds'
  }
  if (
    patch.idle_quiet_window_seconds !== undefined &&
    (!Number.isInteger(patch.idle_quiet_window_seconds) ||
      patch.idle_quiet_window_seconds < 60 ||
      patch.idle_quiet_window_seconds > 86400)
  ) {
    return 'idle_quiet_window_seconds must be between 60 and 86400'
  }
  if (
    patch.max_recover_attempts !== undefined &&
    (!Number.isInteger(patch.max_recover_attempts) || patch.max_recover_attempts < 1 || patch.max_recover_attempts > 10)
  ) {
    return 'max_recover_attempts must be between 1 and 10'
  }
  if (
    patch.window_seconds !== undefined &&
    (!Number.isInteger(patch.window_seconds) || patch.window_seconds < 60 || patch.window_seconds > 86400)
  ) {
    return 'window_seconds must be between 60 and 86400'
  }
  if (patch.backoff_seconds !== undefined) {
    if (
      !Array.isArray(patch.backoff_seconds) ||
      patch.backoff_seconds.length < 1 ||
      patch.backoff_seconds.length > 10
    ) {
      return 'backoff_seconds must contain between 1 and 10 entries'
    }
    for (let i = 0; i < patch.backoff_seconds.length; i++) {
      const s = patch.backoff_seconds[i]
      if (!Number.isInteger(s) || s < 1 || s > 3600) {
        return 'backoff_seconds entries must be integers between 1 and 3600'
      }
      if (i > 0 && s < patch.backoff_seconds[i - 1]) {
        return 'backoff_seconds must be non-decreasing'
      }
    }
  }
  if (
    patch.egress_challenge_recovery !== undefined &&
    patch.egress_challenge_recovery !== 'strict_generation' &&
    patch.egress_challenge_recovery !== 'bounded_probe'
  ) {
    return 'egress_challenge_recovery must be strict_generation or bounded_probe'
  }
  return null
}

export function extractSelfHealPolicyPayload(
  draft: SelfHealPolicy,
  backoffText: string
): { payload: SelfHealPolicy | null; error: string | null } {
  const parts = backoffText
    .split(',')
    .map((s) => s.trim())
    .filter((s) => s.length > 0)
  if (parts.length < 1 || parts.length > 10) {
    return { payload: null, error: 'backoff_seconds must contain between 1 and 10 entries' }
  }
  const backoffSeconds: number[] = []
  for (const part of parts) {
    if (!/^\d+$/.test(part)) {
      return { payload: null, error: `invalid backoff_seconds entry: ${part}` }
    }
    backoffSeconds.push(Number(part))
  }
  const payload: SelfHealPolicy = {
    auto_reconcile_enabled: draft.auto_reconcile_enabled,
    auto_recover_enabled: draft.auto_recover_enabled,
    auto_ledger_reset_enabled: draft.auto_ledger_reset_enabled,
    auto_ledger_reset_allow_forced: draft.auto_ledger_reset_allow_forced,
    auto_reclaim_rate_limited_orphans_enabled: draft.auto_reclaim_rate_limited_orphans_enabled,
    rate_limited_orphan_subagent_grace_seconds: draft.rate_limited_orphan_subagent_grace_seconds,
    rate_limited_orphan_main_grace_seconds: draft.rate_limited_orphan_main_grace_seconds,
    idle_quiet_window_seconds: draft.idle_quiet_window_seconds,
    max_recover_attempts: draft.max_recover_attempts,
    window_seconds: draft.window_seconds,
    backoff_seconds: backoffSeconds,
    egress_challenge_recovery: draft.egress_challenge_recovery,
  }
  const error = validateSelfHealPolicyPatch(payload)
  if (error) {
    return { payload: null, error }
  }
  return { payload, error: null }
}

export function summarizeBatchReceipts(receipt: BatchCellControlReceipt): string {
  return `total=${receipt.total} ok=${receipt.succeeded} unsupported=${receipt.unsupported} denied=${receipt.denied} failed=${receipt.failed}`
}
