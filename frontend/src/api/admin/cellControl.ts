import { apiClient } from '@/api/client'

export const LIGHT_CONTROL_TIMEOUT_MS = 45_000
export const HEAVY_CONTROL_TIMEOUT_MS = 345_000
export const BATCH_CONTROL_TIMEOUT_MS = 360_000

export interface ActiveRunTarget {
  scope: {
    tenant: string
    runtime: string
    session: string
    agent?: string
    branch?: string
  }
  owner: string
  incarnation: string
  run: string
  fence: number
  generation?: string
  emitted_calls?: number
  approval_wait_ms?: number
}

export interface UnreconciledRunSummary {
  scope_tag?: string
  session: string
  agent?: string
  branch?: string
  run: string
  state?: string
  finish_reason?: string
  process_exited?: boolean
  unresolved_calls?: number
  evidenced_calls?: number
  category: string
  safe_reconcilable: boolean
}

export interface CellHealthDetail {
  source: 'live' | 'snapshot_fallback'
  has_control?: boolean
  fallback_reason?: string
  cell_id?: string
  state?: string
  config_generation?: number
  drained?: boolean
  live_measured?: boolean
  operator_measured?: boolean
  last_error?: string
  roles?: Record<string, boolean>
  observed_at?: string
  node_reason?: string
  all_roles_running?: boolean
  needs_recover?: boolean
  ready?: boolean
  readiness_latch?: string
  fault_class?: string
  runs_unknown?: boolean
  run_unknown_reasons?: string[]
  active_targets_measured?: boolean
  active_run_count?: number
  active_run_targets?: ActiveRunTarget[]
  max_approval_wait_ms?: number
  ordinary_tool_timeout_ms?: number
  pending_idle_ms?: number
  unreconciled_count?: number
  safe_reconcilable_count?: number
  unreconciled_runs?: UnreconciledRunSummary[]
  auto_heal_state?: string
  auto_heal_attempts?: number
  last_auto_heal_at?: string
  last_auto_heal_error?: string
  node_control_capabilities?: string[]
  effective_self_heal_policy?: {
    source: 'default' | 'override'
    policy: SelfHealPolicy
  }
}

export interface SelfHealPolicy {
  auto_reconcile_enabled?: boolean
  auto_recover_enabled?: boolean
  auto_ledger_reset_enabled?: boolean
  auto_ledger_reset_allow_forced?: boolean
  auto_reclaim_rate_limited_orphans_enabled?: boolean
  rate_limited_orphan_subagent_grace_seconds?: number
  rate_limited_orphan_main_grace_seconds?: number
  idle_quiet_window_seconds?: number
  max_recover_attempts?: number
  window_seconds?: number
  backoff_seconds?: number[]
  egress_challenge_recovery?: 'strict_generation' | 'bounded_probe'
}

export type SelfHealPolicyPatch = SelfHealPolicy & {
  clear_override?: boolean
}

export interface StopRunPayload {
  scope: {
    tenant: string
    runtime: string
    session: string
    agent?: string
    branch?: string
  }
  owner: string
  incarnation: string
  run: string
  fence: number
  generation: string
  operation_id: string
}

export type BatchCellAction = 'reconcile-history' | 'recover' | 'reset-ledger' | 'self-heal-policy'

export interface BatchCellControlReceipt {
  total: number
  succeeded: number
  unsupported: number
  denied: number
  failed: number
  items: Array<{
    account_id: number
    node_id?: string
    cell_id?: string
    status: 'ok' | 'unsupported' | 'denied' | 'failed'
    error?: string
  }>
}

export async function getCellHealthDetail(id: number): Promise<CellHealthDetail> {
  const { data } = await apiClient.get<CellHealthDetail>(`/admin/accounts/${id}/cell/health-detail`, {
    timeout: LIGHT_CONTROL_TIMEOUT_MS,
  })
  return data
}

export async function reconcileCellHistory(id: number, idempotencyKey?: string) {
  const { data } = await apiClient.post(
    `/admin/accounts/${id}/cell/reconcile-history`,
    {},
    {
      timeout: LIGHT_CONTROL_TIMEOUT_MS,
      headers: idempotencyKey ? { 'Idempotency-Key': idempotencyKey } : undefined,
    }
  )
  return data
}

export async function recoverCell(
  id: number,
  body: { reset_breaker?: boolean; expected_generation?: number },
  idempotencyKey?: string
) {
  const { data } = await apiClient.post(`/admin/accounts/${id}/cell/recover`, body, {
    timeout: HEAVY_CONTROL_TIMEOUT_MS,
    headers: idempotencyKey ? { 'Idempotency-Key': idempotencyKey } : undefined,
  })
  return data
}

export async function resetCellLedger(
  id: number,
  body: { force?: boolean; expected_generation?: number },
  idempotencyKey?: string
) {
  const { data } = await apiClient.post(`/admin/accounts/${id}/cell/reset-ledger`, body, {
    timeout: HEAVY_CONTROL_TIMEOUT_MS,
    headers: idempotencyKey ? { 'Idempotency-Key': idempotencyKey } : undefined,
  })
  return data
}

export async function stopCellRun(id: number, body: StopRunPayload) {
  const { data } = await apiClient.post(`/admin/accounts/${id}/cell/stop-run`, body, {
    timeout: LIGHT_CONTROL_TIMEOUT_MS,
  })
  return data
}

export async function getCellSelfHealPolicy(id: number) {
  const { data } = await apiClient.get<{ source: 'default' | 'override'; policy: SelfHealPolicy }>(
    `/admin/accounts/${id}/cell/self-heal-policy`,
    { timeout: LIGHT_CONTROL_TIMEOUT_MS }
  )
  return data
}

export async function setCellSelfHealPolicy(id: number, patch: SelfHealPolicyPatch) {
  const { data } = await apiClient.post<{ source: 'default' | 'override'; policy: SelfHealPolicy }>(
    `/admin/accounts/${id}/cell/self-heal-policy`,
    patch,
    { timeout: LIGHT_CONTROL_TIMEOUT_MS }
  )
  return data
}

export async function batchCellControl(payload: {
  account_ids: number[]
  action: BatchCellAction
  force?: boolean
  reset_breaker?: boolean
  policy?: SelfHealPolicy
  idempotency_key?: string
}): Promise<BatchCellControlReceipt> {
  const { data } = await apiClient.post<BatchCellControlReceipt>('/admin/accounts/cell/batch-control', payload, {
    timeout: BATCH_CONTROL_TIMEOUT_MS,
  })
  return data
}

export async function updateCellAccountExtra(id: number, extra: Record<string, unknown>) {
  const { data } = await apiClient.put(`/admin/accounts/${id}`, { extra })
  return data
}
