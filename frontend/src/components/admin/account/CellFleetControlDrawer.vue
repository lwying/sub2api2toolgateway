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

        <CellStopRunSection
          :targets="detail.active_run_targets"
          :busy="busy"
          :writes-blocked="writesBlocked"
          :reset-key="formResetKey"
          :success-seq="stopSuccessSeq"
          @submit="runStop"
          @validation-error="errorMsg = $event"
        />

        <CellSelfHealPolicySection
          :has-live-policy="hasLivePolicy"
          :policy="detail.effective_self_heal_policy?.policy"
          :policy-source="policySource"
          :policy-version="policyVersion"
          :busy="busy"
          @save="savePolicy"
          @reset-default="resetPolicyToDefault"
          @validation-error="errorMsg = $event"
        />
      </div>
    </div>
  </div>
</template>

<script setup lang="ts">
import { computed, onBeforeUnmount, onMounted, ref, watch } from 'vue'
import { useI18n } from 'vue-i18n'
import type { Account } from '@/types'
import {
  getCellHealthDetail,
  reconcileCellHistory,
  recoverCell,
  resetCellLedger,
  setCellSelfHealPolicy,
  stopCellRun,
  type CellHealthDetail,
  type SelfHealPolicy,
  type StopRunPayload,
} from '@/api/admin/cellControl'
import {
  buildHealthDetailFallback,
  extractApiErrorMessage,
  formatDurationMs,
  sanitizeDisplayMessage,
} from '@/utils/cellControlHelpers'
import CellStopRunSection from './CellStopRunSection.vue'
import CellSelfHealPolicySection from './CellSelfHealPolicySection.vue'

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
const policyVersion = ref(0)
const formResetKey = ref('')
const stopSuccessSeq = ref(0)

let loadSeq = 0
let followUpTimer: ReturnType<typeof setTimeout> | null = null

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

function resetFormState() {
  detail.value = null
  errorMsg.value = ''
  statusMsg.value = ''
  confirmResetLedger.value = false
  forceResetLedger.value = false
  policySource.value = 'default'
  policyVersion.value++
  formResetKey.value = `${props.account?.id ?? 'none'}-${Date.now()}-${Math.random()}`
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
      policySource.value = res.effective_self_heal_policy.source
    } else {
      policySource.value = 'default'
    }
    policyVersion.value++
  } catch (err) {
    if (seq !== loadSeq) return
    detail.value = buildHealthDetailFallback(
      {
        cell_id: String(acc.extra?.cell_id ?? ''),
        observed_at: String(acc.extra?.observed_at ?? ''),
        has_control: acc.has_control,
        config_generation: typeof acc.extra?.config_generation === 'number' ? acc.extra.config_generation : undefined,
        node_control_capabilities: acc.node_control_capabilities,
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
    policySource.value = 'default'
    policyVersion.value++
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

async function runControlAction(
  work: (accountId: number) => Promise<string>,
  opts: { notifyParent?: boolean; requireLivePolicy?: boolean } = {}
) {
  const acc = props.account
  if (!acc) return
  if (opts.requireLivePolicy ? !hasLivePolicy.value : writesBlocked.value) return
  busy.value = true
  errorMsg.value = ''
  statusMsg.value = ''
  try {
    statusMsg.value = await work(acc.id)
    if (opts.notifyParent) {
      emit('updated')
      scheduleFollowUpUpdated()
    }
    await load({ preserveStatus: true })
  } catch (err) {
    errorMsg.value = extractApiErrorMessage(err, fallbackFailMsg())
  } finally {
    busy.value = false
  }
}

function runReconcile() {
  return runControlAction(
    async (accountId) => {
      const res = await reconcileCellHistory(accountId)
      const rec = typeof res?.reconciled_count === 'number' ? res.reconciled_count : 0
      const skip = typeof res?.skipped_count === 'number' ? res.skipped_count : 0
      return t('admin.accounts.toolGatewayCell.fleetControl.reconcileSuccess', { reconciled: rec, skipped: skip })
    },
    { notifyParent: true }
  )
}

function runRecover(resetBreaker: boolean) {
  return runControlAction(
    async (accountId) => {
      const res = await recoverCell(accountId, { reset_breaker: resetBreaker }, `rec-${Date.now()}`)
      const gen = res?.config_generation ?? detail.value?.config_generation ?? '-'
      return t('admin.accounts.toolGatewayCell.fleetControl.recoverSuccess', { generation: gen })
    },
    { notifyParent: true }
  )
}

function runResetLedger() {
  if (!confirmResetLedger.value) return
  return runControlAction(
    async (accountId) => {
      const res = await resetCellLedger(accountId, { force: forceResetLedger.value }, `rst-${Date.now()}`)
      const gen = res?.config_generation ?? detail.value?.config_generation ?? '-'
      confirmResetLedger.value = false
      return t('admin.accounts.toolGatewayCell.fleetControl.resetLedgerSuccess', { generation: gen })
    },
    { notifyParent: true }
  )
}

function runStop(payload: StopRunPayload) {
  return runControlAction(
    async (accountId) => {
      const res = await stopCellRun(accountId, payload)
      const opId = res?.operation_id || payload.operation_id
      stopSuccessSeq.value++
      return t('admin.accounts.toolGatewayCell.fleetControl.stopRunSuccess', { operationId: opId })
    },
    { notifyParent: true }
  )
}

function savePolicy(payload: SelfHealPolicy) {
  return runControlAction(
    async (accountId) => {
      await setCellSelfHealPolicy(accountId, payload)
      return t('admin.accounts.toolGatewayCell.fleetControl.policySaved')
    },
    { requireLivePolicy: true }
  )
}

function resetPolicyToDefault() {
  return runControlAction(
    async (accountId) => {
      await setCellSelfHealPolicy(accountId, { clear_override: true })
      return t('admin.accounts.toolGatewayCell.fleetControl.policyResetSuccess')
    },
    { requireLivePolicy: true }
  )
}
</script>
