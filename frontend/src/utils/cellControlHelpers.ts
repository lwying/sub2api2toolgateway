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

export function buildHealthDetailFallback(account: {
  cell_id?: string
  observed_at?: string
  all_roles_running?: boolean
  needs_recover?: boolean
  runs_unknown?: boolean
  readiness_latch?: string
  auto_heal_state?: string
  auto_heal_attempts?: number
  last_auto_heal_error?: string
}): CellHealthDetail {
  return {
    source: 'snapshot_fallback',
    cell_id: account.cell_id,
    observed_at: account.observed_at,
    all_roles_running: account.all_roles_running,
    needs_recover: account.needs_recover,
    runs_unknown: account.runs_unknown,
    readiness_latch: account.readiness_latch,
    auto_heal_state: account.auto_heal_state,
    auto_heal_attempts: account.auto_heal_attempts,
    last_auto_heal_error: sanitizeDisplayMessage(account.last_auto_heal_error),
  }
}

function isStrictToken(val: unknown): val is string {
  return typeof val === 'string' && val.length > 0 && val.trim() === val && !val.includes('*')
}

export function validateStopRunForm(form: StopRunPayload): string | null {
  if (!isStrictToken(form.scope.tenant)) return 'tenant is required and cannot contain *'
  if (!isStrictToken(form.scope.runtime)) return 'runtime is required and cannot contain *'
  if (!isStrictToken(form.scope.session)) return 'session is required and cannot contain *'
  if (form.scope.agent && !isStrictToken(form.scope.agent)) return 'agent cannot contain *'
  if (form.scope.branch && !isStrictToken(form.scope.branch)) return 'branch cannot contain *'
  if (!isStrictToken(form.owner)) return 'owner is required and cannot contain *'
  if (!isStrictToken(form.incarnation)) return 'incarnation is required and cannot contain *'
  if (!isStrictToken(form.run)) return 'run is required and cannot contain *'
  if (!Number.isInteger(form.fence) || form.fence <= 0) return 'fence must be a positive integer'
  if (!isStrictToken(form.generation)) return 'generation is required and cannot contain *'
  if (!isStrictToken(form.operation_id)) return 'operation_id is required and cannot contain *'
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

export function summarizeBatchReceipts(receipt: BatchCellControlReceipt): string {
  return `total=${receipt.total} ok=${receipt.succeeded} unsupported=${receipt.unsupported} denied=${receipt.denied} failed=${receipt.failed}`
}
