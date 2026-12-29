<template>
  <div v-if="show && account" class="fixed inset-0 z-50 flex justify-end bg-black/40" @click.self="$emit('close')">
    <div class="flex h-full w-full max-w-xl flex-col overflow-y-auto bg-white p-5 shadow-xl dark:bg-dark-800">
      <div class="mb-4 flex items-center justify-between gap-2">
        <div class="min-w-0">
          <h3 class="truncate text-base font-semibold text-gray-900 dark:text-white">
            {{ t('admin.accounts.toolGatewayCell.fleetControl.drawerTitle') }} · {{ account.name }}
            <span v-if="detail?.config_generation" class="ml-1 text-xs font-normal text-gray-500 dark:text-gray-400">
              Gen {{ detail.config_generation }}
            </span>
          </h3>
          <p v-if="detail" class="mt-0.5 text-xs text-gray-500 dark:text-gray-400">
            {{ detail.source === 'live' ? t('admin.accounts.toolGatewayCell.fleetControl.sourceLive') : t('admin.accounts.toolGatewayCell.fleetControl.sourceFallback') }}
            <span v-if="detail.observed_at"> · {{ detail.observed_at }}</span>
          </p>
        </div>
        <div class="flex shrink-0 items-center gap-2">
          <button
            class="btn btn-secondary btn-sm"
            data-testid="btn-refresh"
            :disabled="loading || refreshing || busy"
            @click="load({ preserveStatus: false })"
          >
            {{ t('admin.accounts.toolGatewayCell.fleetControl.refresh') }}
          </button>
          <button class="btn btn-secondary btn-sm" @click="$emit('close')">{{ t('common.close') }}</button>
        </div>
      </div>

      <p v-if="errorMsg" data-testid="drawer-error" class="mb-3 rounded bg-red-50 p-2 text-xs text-red-700 dark:bg-red-900/30 dark:text-red-300">{{ errorMsg }}</p>
      <p v-if="statusMsg" data-testid="drawer-status" class="mb-3 rounded bg-emerald-50 p-2 text-xs text-emerald-700 dark:bg-emerald-900/30 dark:text-emerald-300">{{ statusMsg }}</p>

      <div v-if="loading && !detail" class="py-6 text-center text-sm text-gray-500">{{ t('common.loading') }}</div>

      <div v-else-if="detail" class="space-y-4">
        <p
          v-if="detail.source === 'snapshot_fallback'"
          data-testid="fallback-banner"
          class="rounded bg-amber-50 p-2 text-xs text-amber-800 dark:bg-amber-900/30 dark:text-amber-300"
        >
          {{ t('admin.accounts.toolGatewayCell.fleetControl.fallbackBanner', { reason: formattedFallbackReason }) }}
        </p>

        <div class="space-y-2 rounded border border-gray-200 p-3 text-xs dark:border-dark-600">
          <div class="grid grid-cols-2 gap-2">
            <div>{{ t('admin.accounts.toolGatewayCell.fleetControl.cellState') }}: <strong>{{ detail.state || '-' }}</strong></div>
            <div>{{ t('admin.accounts.toolGatewayCell.fleetControl.ready') }}: <strong>{{ detail.ready ?? '-' }}</strong></div>
            <div>{{ t('admin.accounts.toolGatewayCell.fleetControl.drained') }}: <strong>{{ detail.drained ?? '-' }}</strong></div>
            <div>{{ t('admin.accounts.toolGatewayCell.fleetControl.allRolesRunning') }}: <strong>{{ detail.all_roles_running ?? '-' }}</strong></div>
            <div>{{ t('admin.accounts.toolGatewayCell.fleetControl.needsRecover') }}: <strong>{{ detail.needs_recover ?? '-' }}</strong></div>
            <div>{{ t('admin.accounts.toolGatewayCell.fleetControl.readinessLatch') }}: <strong>{{ detail.readiness_latch || '-' }}</strong></div>
            <div>{{ t('admin.accounts.toolGatewayCell.fleetControl.runsUnknown') }}: <strong>{{ detail.runs_unknown ?? '-' }}</strong></div>
            <div>{{ t('admin.accounts.toolGatewayCell.fleetControl.activeRuns') }}: <strong>{{ detail.active_run_count ?? 0 }} ({{ formatDurationMs(detail.max_approval_wait_ms) }})</strong></div>
            <div>{{ t('admin.accounts.toolGatewayCell.fleetControl.unreconciled') }}: <strong>{{ detail.unreconciled_count ?? 0 }} ({{ detail.safe_reconcilable_count ?? 0 }})</strong></div>
            <div>
              {{ t('admin.accounts.toolGatewayCell.fleetControl.autoHealState') }}:
              <strong :class="detail.auto_heal_state === 'circuit_open' ? 'rounded bg-red-100 px-1.5 py-0.5 text-red-700 dark:bg-red-900/40 dark:text-red-300' : ''">
                {{ detail.auto_heal_state || '-' }} ({{ detail.auto_heal_attempts ?? 0 }})
              </strong>
            </div>
          </div>
          <div v-if="detail.last_auto_heal_at" class="text-[11px] text-gray-500 dark:text-gray-400">
            {{ t('admin.accounts.toolGatewayCell.fleetControl.lastAutoHealAt') }}: <code>{{ detail.last_auto_heal_at }}</code>
          </div>
          <div v-if="roleEntries.length > 0" class="flex flex-wrap items-center gap-1.5 pt-1">
            <span class="text-gray-500 dark:text-gray-400">{{ t('admin.accounts.toolGatewayCell.fleetControl.roles') }}:</span>
            <span
              v-for="[roleName, up] in roleEntries"
              :key="roleName"
              :class="[
                'rounded px-1.5 py-0.5 font-mono text-[10px]',
                up
                  ? 'bg-emerald-50 text-emerald-700 dark:bg-emerald-900/30 dark:text-emerald-300'
                  : 'bg-red-50 text-red-700 dark:bg-red-900/30 dark:text-red-300',
              ]"
            >
              {{ roleName }}: {{ up ? 'UP' : 'DOWN' }}
            </span>
          </div>
        </div>

        <p v-if="detail.last_auto_heal_error" class="rounded bg-amber-50 p-2 text-xs text-amber-800 dark:bg-amber-900/30 dark:text-amber-300">
          {{ sanitizeDisplayMessage(detail.last_auto_heal_error) }}
        </p>
        <p v-if="detail.last_error" class="rounded bg-red-50 p-2 text-xs text-red-700 dark:bg-red-900/30 dark:text-red-300">
          {{ t('admin.accounts.toolGatewayCell.fleetControl.lastError') }}: {{ sanitizeDisplayMessage(detail.last_error) }}
        </p>
        <p
          v-if="legacyTimeoutDetails"
          class="rounded bg-amber-50 p-2 text-xs text-amber-800 dark:bg-amber-900/30 dark:text-amber-300"
        >
          {{ t('admin.accounts.toolGatewayCell.fleetControl.legacyTimeoutWarning', { details: legacyTimeoutDetails }) }}
        </p>

        <div
          v-if="detail.unreconciled_runs && detail.unreconciled_runs.length > 0"
          class="space-y-1 rounded border border-amber-200 p-3 text-xs dark:border-amber-900/40"
        >
          <div class="font-medium text-amber-800 dark:text-amber-300">
            {{ t('admin.accounts.toolGatewayCell.fleetControl.unreconciledListTitle') }} ({{ detail.unreconciled_runs.length }})
          </div>
          <div
            v-for="u in detail.unreconciled_runs"
            :key="u.run"
            class="flex flex-wrap items-center justify-between gap-2 border-t border-amber-100 pt-1 text-[11px] dark:border-amber-900/30"
          >
            <code class="truncate">{{ u.run }}</code>
            <span class="text-gray-600 dark:text-gray-300">
              {{ u.category }} · {{ u.process_exited ? t('admin.accounts.toolGatewayCell.fleetControl.processExited') : t('admin.accounts.toolGatewayCell.fleetControl.processExitUnconfirmed') }} ·
              {{ u.safe_reconcilable ? t('admin.accounts.toolGatewayCell.fleetControl.safeReconcilableTag') : t('admin.accounts.toolGatewayCell.fleetControl.unsafeReconcileTag') }}
            </span>
          </div>
        </div>

        <div class="flex flex-wrap gap-2">
          <button
            class="btn btn-secondary btn-sm"
            data-testid="btn-reconcile"
            :disabled="busy || writesBlocked"
            @click="runReconcile"
          >
            {{ t('admin.accounts.toolGatewayCell.fleetControl.reconcileHistory') }}
          </button>
          <button
            class="btn btn-warning btn-sm"
            data-testid="btn-recover"
            :disabled="busy || writesBlocked || plainRecoverDisabled"
            :title="plainRecoverDisabled ? t('admin.accounts.toolGatewayCell.fleetControl.recoverHealthyDisabledHint') : undefined"
            @click="runRecover(false)"
          >
            {{ t('admin.accounts.toolGatewayCell.fleetControl.recover') }}
          </button>
          <button
            class="btn btn-primary btn-sm"
            data-testid="btn-recover-reset"
            :disabled="busy || writesBlocked"
            @click="runRecover(true)"
          >
            {{ clearBreakerOnly ? t('admin.accounts.toolGatewayCell.fleetControl.clearBreakerOnly') : t('admin.accounts.toolGatewayCell.fleetControl.recoverResetBreaker') }}
          </button>
        </div>

        <div class="space-y-2 rounded border border-red-200 p-3 dark:border-red-900/40">
          <label class="flex items-center gap-2 text-xs text-red-700 dark:text-red-300">
            <input v-model="confirmResetLedger" data-testid="confirm-reset-ledger" type="checkbox" :disabled="writesBlocked" />
            {{ t('admin.accounts.toolGatewayCell.fleetControl.resetLedgerConfirm') }}
          </label>
          <label class="flex items-center gap-2 text-xs text-gray-600 dark:text-gray-300">
            <input v-model="forceResetLedger" data-testid="force-reset-ledger" type="checkbox" :disabled="writesBlocked" />
            {{ t('admin.accounts.toolGatewayCell.fleetControl.resetLedgerForce') }}
          </label>
          <button
            class="btn btn-danger btn-sm"
            data-testid="btn-reset-ledger"
            :disabled="busy || writesBlocked || !confirmResetLedger"
            @click="runResetLedger"
          >
            {{ t('admin.accounts.toolGatewayCell.fleetControl.resetLedger') }}
          </button>
        </div>

        <details class="rounded border border-gray-200 p-3 text-xs dark:border-dark-600">
          <summary class="cursor-pointer font-medium">
            {{ t('admin.accounts.toolGatewayCell.fleetControl.stopRun') }}
          </summary>
          <div class="mt-2 space-y-2">
            <div v-if="detail.active_run_targets && detail.active_run_targets.length > 0" class="space-y-1.5">
              <div
                v-for="(target, idx) in detail.active_run_targets"
                :key="`${target.run}-${target.fence}-${idx}`"
                class="flex flex-wrap items-center justify-between gap-2 rounded bg-gray-50 p-2 text-[11px] dark:bg-dark-700/50"
              >
                <div class="min-w-0 flex-1 space-y-0.5">
                  <div class="truncate font-mono">{{ target.scope.session }} · {{ target.run }}</div>
                  <div class="text-gray-500 dark:text-gray-400">
                    fence={{ target.fence }} · wait={{ formatDurationMs(target.approval_wait_ms) }}
                    <span v-if="target.scope.agent"> · agent={{ target.scope.agent }}</span>
                  </div>
                </div>
                <button
                  type="button"
                  class="btn btn-secondary btn-sm"
                  :data-testid="`fill-stop-run-${idx}`"
                  :disabled="busy || writesBlocked"
                  @click="fillStopTarget(target)"
                >
                  {{ t('admin.accounts.toolGatewayCell.fleetControl.stopRunFill') }}
                </button>
              </div>
            </div>
            <p v-else class="text-[11px] text-gray-500 dark:text-gray-400">
              {{ t('admin.accounts.toolGatewayCell.fleetControl.stopRunNoTargets') }}
            </p>
            <div class="grid grid-cols-2 gap-2">
              <input v-model="stopForm.scope.tenant" class="input input-sm" placeholder="tenant" />
              <input v-model="stopForm.scope.runtime" class="input input-sm" placeholder="runtime" />
              <input v-model="stopForm.scope.session" class="input input-sm" placeholder="session" />
              <input v-model="stopForm.scope.agent" class="input input-sm" placeholder="agent (optional)" />
              <input v-model="stopForm.scope.branch" class="input input-sm" placeholder="branch (optional)" />
              <input v-model="stopForm.owner" class="input input-sm" placeholder="owner" />
              <input v-model="stopForm.incarnation" class="input input-sm" placeholder="incarnation" />
              <input v-model="stopForm.run" class="input input-sm" placeholder="run" />
              <input v-model.number="stopForm.fence" type="number" min="1" class="input input-sm" placeholder="fence" />
              <input v-model="stopForm.generation" class="input input-sm" placeholder="generation" />
              <input v-model="stopForm.operation_id" class="input input-sm" placeholder="operation_id" />
            </div>
            <button
              class="btn btn-danger btn-sm"
              data-testid="btn-stop-run"
              :disabled="busy || writesBlocked"
              @click="runStop"
            >
              {{ t('admin.accounts.toolGatewayCell.fleetControl.stopRunSubmit') }}
            </button>
          </div>
        </details>

        <div class="space-y-2 rounded border border-gray-200 p-3 text-xs dark:border-dark-600">
          <div class="flex flex-wrap items-center justify-between gap-2">
            <div class="flex items-center gap-2 font-medium">
              <span>{{ t('admin.accounts.toolGatewayCell.fleetControl.policyTitle') }}</span>
              <span
                v-if="hasLivePolicy"
                class="rounded px-1.5 py-0.5 text-[10px] font-medium"
                :class="policySource === 'override' ? 'bg-amber-100 text-amber-800 dark:bg-amber-900/40 dark:text-amber-300' : 'bg-gray-100 text-gray-600 dark:bg-dark-600 dark:text-gray-300'"
              >
                {{ policySource === 'override' ? t('admin.accounts.toolGatewayCell.fleetControl.policySourceOverride') : t('admin.accounts.toolGatewayCell.fleetControl.policySourceDefault') }}
              </span>
            </div>
            <button
              v-if="hasLivePolicy && policySource === 'override'"
              type="button"
              class="btn btn-secondary btn-sm"
              data-testid="btn-reset-policy-default"
              :disabled="busy"
              @click="resetPolicyToDefault"
            >
              {{ t('admin.accounts.toolGatewayCell.fleetControl.policyResetDefault') }}
            </button>
          </div>

          <p
            v-if="!hasLivePolicy"
            data-testid="policy-unavailable"
            class="rounded bg-gray-50 p-2 text-xs text-gray-600 dark:bg-dark-700/50 dark:text-gray-300"
          >
            {{ t('admin.accounts.toolGatewayCell.fleetControl.policyUnavailableOffline') }}
          </p>

          <div v-else data-testid="policy-editor" class="space-y-2">
            <label class="flex items-center gap-2"><input v-model="policyDraft.auto_reconcile_enabled" type="checkbox" /> {{ t('admin.accounts.toolGatewayCell.fleetControl.policyAutoReconcile') }}</label>
            <label class="flex items-center gap-2"><input v-model="policyDraft.auto_recover_enabled" type="checkbox" /> {{ t('admin.accounts.toolGatewayCell.fleetControl.policyAutoRecover') }}</label>
            <label class="flex items-center gap-2"><input v-model="policyDraft.auto_ledger_reset_enabled" data-testid="policy-auto-ledger-reset" type="checkbox" /> {{ t('admin.accounts.toolGatewayCell.fleetControl.policyAutoLedgerReset') }}</label>
            <label class="flex items-center gap-2"><input v-model="policyDraft.auto_ledger_reset_allow_forced" data-testid="policy-allow-forced" type="checkbox" :disabled="!policyDraft.auto_ledger_reset_enabled" /> {{ t('admin.accounts.toolGatewayCell.fleetControl.policyAutoLedgerResetAllowForced') }}</label>
            <label class="flex items-center gap-2"><input v-model="policyDraft.auto_reclaim_rate_limited_orphans_enabled" type="checkbox" /> {{ t('admin.accounts.toolGatewayCell.fleetControl.policyAutoReclaimOrphans') }}</label>
            <div class="grid grid-cols-2 gap-2">
              <label class="space-y-1">
                <span>{{ t('admin.accounts.toolGatewayCell.fleetControl.policyOrphanSubagentGrace') }}</span>
                <input v-model.number="policyDraft.rate_limited_orphan_subagent_grace_seconds" type="number" min="60" max="3600" :disabled="!policyDraft.auto_reclaim_rate_limited_orphans_enabled" class="input input-sm w-full" />
              </label>
              <label class="space-y-1">
                <span>{{ t('admin.accounts.toolGatewayCell.fleetControl.policyOrphanMainGrace') }}</span>
                <input v-model.number="policyDraft.rate_limited_orphan_main_grace_seconds" type="number" min="60" max="7200" :disabled="!policyDraft.auto_reclaim_rate_limited_orphans_enabled" class="input input-sm w-full" />
              </label>
              <label class="space-y-1">
                <span>{{ t('admin.accounts.toolGatewayCell.fleetControl.policyQuietWindow') }}</span>
                <input v-model.number="policyDraft.idle_quiet_window_seconds" type="number" min="60" max="86400" class="input input-sm w-full" />
              </label>
              <label class="space-y-1">
                <span>{{ t('admin.accounts.toolGatewayCell.fleetControl.policyMaxAttempts') }}</span>
                <input v-model.number="policyDraft.max_recover_attempts" type="number" min="1" max="10" class="input input-sm w-full" />
              </label>
              <label class="space-y-1">
                <span>{{ t('admin.accounts.toolGatewayCell.fleetControl.policyWindowSeconds') }}</span>
                <input v-model.number="policyDraft.window_seconds" type="number" min="60" max="86400" class="input input-sm w-full" />
              </label>
              <label class="space-y-1">
                <span>{{ t('admin.accounts.toolGatewayCell.fleetControl.policyBackoffSeconds') }}</span>
                <input v-model="backoffText" type="text" class="input input-sm w-full" placeholder="15,45,120" />
              </label>
            </div>
            <label class="block space-y-1">
              <span>{{ t('admin.accounts.toolGatewayCell.fleetControl.policyEgressRecovery') }}</span>
              <select v-model="policyDraft.egress_challenge_recovery" class="input input-sm w-full">
                <option value="strict_generation">strict_generation</option>
                <option value="bounded_probe">bounded_probe</option>
              </select>
            </label>
            <button
              class="btn btn-secondary btn-sm"
              data-testid="btn-save-policy"
              :disabled="busy"
              @click="savePolicy"
            >
              {{ t('admin.accounts.toolGatewayCell.fleetControl.savePolicy') }}
            </button>
          </div>
        </div>
      </div>
    </div>
  </div>
</template>

<script setup lang="ts">
import { computed, onBeforeUnmount, onMounted, reactive, ref, watch } from 'vue'
import { useI18n } from 'vue-i18n'
import type { Account } from '@/types'
import {
  getCellHealthDetail,
  reconcileCellHistory,
  recoverCell,
  resetCellLedger,
  setCellSelfHealPolicy,
  stopCellRun,
  type ActiveRunTarget,
  type CellHealthDetail,
  type SelfHealPolicy,
  type StopRunPayload,
} from '@/api/admin/cellControl'
import {
  buildHealthDetailFallback,
  defaultSelfHealPolicy,
  extractApiErrorMessage,
  extractSelfHealPolicyPayload,
  formatDurationMs,
  sanitizeDisplayMessage,
  validateStopRunForm,
} from '@/utils/cellControlHelpers'

const props = defineProps<{ show: boolean; account: Account | null }>()
const emit = defineEmits<{ (e: 'close'): void; (e: 'updated'): void }>()
const { t } = useI18n()

const loading = ref(false)
const refreshing = ref(false)
const busy = ref(false)
const detail = ref<CellHealthDetail | null>(null)
const errorMsg = ref('')
const statusMsg = ref('')
const confirmResetLedger = ref(false)
const forceResetLedger = ref(false)
const policySource = ref<'default' | 'override'>('default')

let loadSeq = 0
let followUpTimer: ReturnType<typeof setTimeout> | null = null

const stopForm = reactive<StopRunPayload>({
  scope: { tenant: '', runtime: '', session: '', agent: '', branch: '' },
  owner: '',
  incarnation: '',
  run: '',
  fence: 1,
  generation: '',
  operation_id: '',
})

const backoffText = ref('15,45,120')
const policyDraft = reactive<SelfHealPolicy>(defaultSelfHealPolicy())

const hasLivePolicy = computed(
  () => detail.value?.source === 'live' && Boolean(detail.value.effective_self_heal_policy?.policy)
)

const writesBlocked = computed(
  () =>
    detail.value?.source === 'snapshot_fallback' &&
    (detail.value.has_control === false || detail.value.fallback_reason === 'cell_not_found')
)

const plainRecoverDisabled = computed(
  () =>
    detail.value?.source === 'live' &&
    detail.value.state === 'running' &&
    detail.value.all_roles_running === true &&
    detail.value.ready === true &&
    !detail.value.needs_recover
)

const clearBreakerOnly = computed(
  () =>
    detail.value?.auto_heal_state === 'circuit_open' &&
    !detail.value.needs_recover &&
    detail.value.all_roles_running === true &&
    detail.value.ready === true
)

const roleEntries = computed<[string, boolean][]>(() => {
  const roles = detail.value?.roles
  if (!roles) return []
  return Object.entries(roles)
})

const formattedFallbackReason = computed(() => {
  const reason = detail.value?.fallback_reason || 'node_unreachable'
  switch (reason) {
    case 'control_not_configured':
      return t('admin.accounts.toolGatewayCell.fleetControl.fallbackReasonControlNotConfigured')
    case 'cell_not_found':
      return t('admin.accounts.toolGatewayCell.fleetControl.fallbackReasonCellNotFound')
    case 'node_unreachable':
      return t('admin.accounts.toolGatewayCell.fleetControl.fallbackReasonNodeUnreachable')
    default:
      return sanitizeDisplayMessage(reason)
  }
})

const legacyTimeoutDetails = computed(() => {
  const parts: string[] = []
  const ord = detail.value?.ordinary_tool_timeout_ms ?? 0
  const pend = detail.value?.pending_idle_ms ?? 0
  if (ord > 1_800_000) {
    parts.push(`ordinary_tool_timeout_ms=${formatDurationMs(ord)}`)
  }
  if (pend > 1_800_000) {
    parts.push(`pending_idle_ms=${formatDurationMs(pend)}`)
  }
  return parts.join(', ')
})

function clearFollowUpTimer() {
  if (followUpTimer !== null) {
    clearTimeout(followUpTimer)
    followUpTimer = null
  }
}

function scheduleFollowUpUpdated() {
  clearFollowUpTimer()
  followUpTimer = setTimeout(() => {
    followUpTimer = null
    if (props.show) {
      emit('updated')
    }
  }, 1500)
}

function applyPolicy(pol: SelfHealPolicy, source: 'default' | 'override') {
  const defaults = defaultSelfHealPolicy()
  policySource.value = source
  policyDraft.auto_reconcile_enabled = pol.auto_reconcile_enabled ?? defaults.auto_reconcile_enabled
  policyDraft.auto_recover_enabled = pol.auto_recover_enabled ?? defaults.auto_recover_enabled
  policyDraft.auto_ledger_reset_enabled = pol.auto_ledger_reset_enabled ?? defaults.auto_ledger_reset_enabled
  policyDraft.auto_ledger_reset_allow_forced = pol.auto_ledger_reset_allow_forced ?? defaults.auto_ledger_reset_allow_forced
  policyDraft.auto_reclaim_rate_limited_orphans_enabled =
    pol.auto_reclaim_rate_limited_orphans_enabled ?? defaults.auto_reclaim_rate_limited_orphans_enabled
  policyDraft.rate_limited_orphan_subagent_grace_seconds =
    pol.rate_limited_orphan_subagent_grace_seconds ?? defaults.rate_limited_orphan_subagent_grace_seconds
  policyDraft.rate_limited_orphan_main_grace_seconds =
    pol.rate_limited_orphan_main_grace_seconds ?? defaults.rate_limited_orphan_main_grace_seconds
  policyDraft.idle_quiet_window_seconds = pol.idle_quiet_window_seconds ?? defaults.idle_quiet_window_seconds
  policyDraft.max_recover_attempts = pol.max_recover_attempts ?? defaults.max_recover_attempts
  policyDraft.window_seconds = pol.window_seconds ?? defaults.window_seconds
  policyDraft.egress_challenge_recovery = pol.egress_challenge_recovery ?? defaults.egress_challenge_recovery
  const backoff = Array.isArray(pol.backoff_seconds) && pol.backoff_seconds.length > 0
    ? pol.backoff_seconds
    : defaults.backoff_seconds
  policyDraft.backoff_seconds = [...backoff]
  backoffText.value = backoff.join(',')
}

function resetFormState() {
  detail.value = null
  errorMsg.value = ''
  statusMsg.value = ''
  confirmResetLedger.value = false
  forceResetLedger.value = false
  applyPolicy(defaultSelfHealPolicy(), 'default')
  stopForm.scope.tenant = ''
  stopForm.scope.runtime = ''
  stopForm.scope.session = ''
  stopForm.scope.agent = ''
  stopForm.scope.branch = ''
  stopForm.owner = ''
  stopForm.incarnation = ''
  stopForm.run = ''
  stopForm.fence = 1
  stopForm.generation = ''
  stopForm.operation_id = ''
}

function fillStopTarget(target: ActiveRunTarget) {
  stopForm.scope.tenant = target.scope.tenant
  stopForm.scope.runtime = target.scope.runtime
  stopForm.scope.session = target.scope.session
  stopForm.scope.agent = target.scope.agent || ''
  stopForm.scope.branch = target.scope.branch || ''
  stopForm.owner = target.owner
  stopForm.incarnation = target.incarnation
  stopForm.run = target.run
  stopForm.fence = target.fence
  stopForm.generation = target.generation || ''
  stopForm.operation_id = `stop-${Date.now()}-${Math.random().toString(36).slice(2, 8)}`
}

async function load(opts: { preserveStatus?: boolean } = {}) {
  const acc = props.account
  if (!acc) return
  const seq = ++loadSeq
  const preserveStatus = Boolean(opts.preserveStatus)
  if (!detail.value) {
    loading.value = true
  } else {
    refreshing.value = true
  }
  errorMsg.value = ''
  if (!preserveStatus) {
    statusMsg.value = ''
  }
  confirmResetLedger.value = false
  try {
    const res = await getCellHealthDetail(acc.id)
    if (seq !== loadSeq) return
    detail.value = res
    if (res.source === 'live' && res.effective_self_heal_policy?.policy) {
      applyPolicy(res.effective_self_heal_policy.policy, res.effective_self_heal_policy.source)
    } else {
      applyPolicy(defaultSelfHealPolicy(), 'default')
    }
  } catch (err) {
    if (seq !== loadSeq) return
    detail.value = buildHealthDetailFallback(
      {
        cell_id: String(acc.extra?.cell_id ?? ''),
        observed_at: String(acc.extra?.observed_at ?? ''),
        node_reason: acc.node_reason,
        all_roles_running: acc.all_roles_running,
        needs_recover: acc.needs_recover,
        runs_unknown: acc.runs_unknown,
        readiness_latch: acc.readiness_latch,
        unreconciled_count: acc.unreconciled_count,
        safe_reconcilable_count: acc.safe_reconcilable_count,
        active_run_count: acc.active_run_count,
        max_approval_wait_ms: acc.max_approval_wait_ms,
        auto_heal_state: acc.auto_heal_state,
        auto_heal_attempts: acc.auto_heal_attempts,
        last_auto_heal_at: acc.last_auto_heal_at,
        last_auto_heal_error: acc.last_auto_heal_error,
      },
      extractApiErrorMessage(err, 'node_unreachable')
    )
    applyPolicy(defaultSelfHealPolicy(), 'default')
  } finally {
    if (seq === loadSeq) {
      loading.value = false
      refreshing.value = false
    }
  }
}

watch(
  () => [props.show, props.account?.id] as const,
  ([show, nextId], prev) => {
    const [prevShow, prevId] = prev ?? [false, undefined]
    if (!show) {
      loadSeq++
      clearFollowUpTimer()
      return
    }
    if (!prevShow || nextId !== prevId) {
      clearFollowUpTimer()
      resetFormState()
      void load({ preserveStatus: false })
    }
  },
  { immediate: true }
)

function handleKeydown(ev: KeyboardEvent) {
  if (ev.key === 'Escape' && props.show) {
    emit('close')
  }
}

onMounted(() => {
  window.addEventListener('keydown', handleKeydown)
})

onBeforeUnmount(() => {
  loadSeq++
  clearFollowUpTimer()
  window.removeEventListener('keydown', handleKeydown)
})

const fallbackFailMsg = () => t('admin.accounts.toolGatewayCell.fleetControl.actionFailed')

async function runReconcile() {
  if (!props.account || writesBlocked.value) return
  busy.value = true; errorMsg.value = ''; statusMsg.value = ''
  try {
    const res = await reconcileCellHistory(props.account.id)
    const rec = typeof res?.reconciled_count === 'number' ? res.reconciled_count : 0
    const skip = typeof res?.skipped_count === 'number' ? res.skipped_count : 0
    statusMsg.value = t('admin.accounts.toolGatewayCell.fleetControl.reconcileSuccess', { reconciled: rec, skipped: skip })
    emit('updated')
    scheduleFollowUpUpdated()
    await load({ preserveStatus: true })
  } catch (err) {
    errorMsg.value = extractApiErrorMessage(err, fallbackFailMsg())
  } finally { busy.value = false }
}

async function runRecover(resetBreaker: boolean) {
  if (!props.account || writesBlocked.value) return
  busy.value = true; errorMsg.value = ''; statusMsg.value = ''
  try {
    const res = await recoverCell(props.account.id, { reset_breaker: resetBreaker }, `rec-${Date.now()}`)
    const gen = res?.config_generation ?? detail.value?.config_generation ?? '-'
    statusMsg.value = t('admin.accounts.toolGatewayCell.fleetControl.recoverSuccess', { generation: gen })
    emit('updated')
    scheduleFollowUpUpdated()
    await load({ preserveStatus: true })
  } catch (err) {
    errorMsg.value = extractApiErrorMessage(err, fallbackFailMsg())
  } finally { busy.value = false }
}

async function runResetLedger() {
  if (!props.account || writesBlocked.value || !confirmResetLedger.value) return
  busy.value = true; errorMsg.value = ''; statusMsg.value = ''
  try {
    const res = await resetCellLedger(props.account.id, { force: forceResetLedger.value }, `rst-${Date.now()}`)
    const gen = res?.config_generation ?? detail.value?.config_generation ?? '-'
    statusMsg.value = t('admin.accounts.toolGatewayCell.fleetControl.resetLedgerSuccess', { generation: gen })
    confirmResetLedger.value = false
    emit('updated')
    scheduleFollowUpUpdated()
    await load({ preserveStatus: true })
  } catch (err) {
    errorMsg.value = extractApiErrorMessage(err, fallbackFailMsg())
  } finally { busy.value = false }
}

async function runStop() {
  if (!props.account || writesBlocked.value) return
  const vErr = validateStopRunForm(stopForm)
  if (vErr) { errorMsg.value = vErr; return }
  busy.value = true; errorMsg.value = ''; statusMsg.value = ''
  try {
    const res = await stopCellRun(props.account.id, stopForm)
    const opId = res?.operation_id || stopForm.operation_id
    statusMsg.value = t('admin.accounts.toolGatewayCell.fleetControl.stopRunSuccess', { operationId: opId })
    emit('updated')
    scheduleFollowUpUpdated()
    await load({ preserveStatus: true })
  } catch (err) {
    errorMsg.value = extractApiErrorMessage(err, fallbackFailMsg())
  } finally { busy.value = false }
}

async function savePolicy() {
  if (!props.account || !hasLivePolicy.value) return
  const { payload, error } = extractSelfHealPolicyPayload(policyDraft, backoffText.value)
  if (error || !payload) { errorMsg.value = error || fallbackFailMsg(); return }
  busy.value = true; errorMsg.value = ''; statusMsg.value = ''
  try {
    await setCellSelfHealPolicy(props.account.id, payload)
    statusMsg.value = t('admin.accounts.toolGatewayCell.fleetControl.policySaved')
    await load({ preserveStatus: true })
  } catch (err) {
    errorMsg.value = extractApiErrorMessage(err, fallbackFailMsg())
  } finally { busy.value = false }
}

async function resetPolicyToDefault() {
  if (!props.account || !hasLivePolicy.value) return
  busy.value = true; errorMsg.value = ''; statusMsg.value = ''
  try {
    await setCellSelfHealPolicy(props.account.id, { clear_override: true })
    statusMsg.value = t('admin.accounts.toolGatewayCell.fleetControl.policyResetSuccess')
    await load({ preserveStatus: true })
  } catch (err) {
    errorMsg.value = extractApiErrorMessage(err, fallbackFailMsg())
  } finally { busy.value = false }
}
</script>
