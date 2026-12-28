<template>
  <div v-if="show && account" class="fixed inset-0 z-50 flex justify-end bg-black/40" @click.self="$emit('close')">
    <div class="flex h-full w-full max-w-xl flex-col overflow-y-auto bg-white p-5 shadow-xl dark:bg-dark-800">
      <div class="mb-4 flex items-center justify-between">
        <div>
          <h3 class="text-base font-semibold text-gray-900 dark:text-white">
            {{ t('admin.accounts.toolGatewayCell.fleetControl.drawerTitle') }} · {{ account.name }}
          </h3>
          <p v-if="detail" class="mt-0.5 text-xs text-gray-500 dark:text-gray-400">
            {{ detail.source === 'live' ? t('admin.accounts.toolGatewayCell.fleetControl.sourceLive') : t('admin.accounts.toolGatewayCell.fleetControl.sourceFallback') }}
            <span v-if="detail.observed_at"> · {{ detail.observed_at }}</span>
          </p>
        </div>
        <button class="btn btn-secondary btn-sm" @click="$emit('close')">{{ t('common.close') }}</button>
      </div>

      <p v-if="errorMsg" class="mb-3 rounded bg-red-50 p-2 text-xs text-red-700 dark:bg-red-900/30 dark:text-red-300">{{ errorMsg }}</p>
      <p v-if="statusMsg" class="mb-3 rounded bg-emerald-50 p-2 text-xs text-emerald-700 dark:bg-emerald-900/30 dark:text-emerald-300">{{ statusMsg }}</p>

      <div v-if="loading" class="py-6 text-center text-sm text-gray-500">{{ t('common.loading') }}</div>

      <div v-else-if="detail" class="space-y-4">
        <div class="grid grid-cols-2 gap-2 rounded border border-gray-200 p-3 text-xs dark:border-dark-600">
          <div>{{ t('admin.accounts.toolGatewayCell.fleetControl.allRolesRunning') }}: <strong>{{ detail.all_roles_running ?? '-' }}</strong></div>
          <div>{{ t('admin.accounts.toolGatewayCell.fleetControl.needsRecover') }}: <strong>{{ detail.needs_recover ?? '-' }}</strong></div>
          <div>{{ t('admin.accounts.toolGatewayCell.fleetControl.readinessLatch') }}: <strong>{{ detail.readiness_latch || '-' }}</strong></div>
          <div>{{ t('admin.accounts.toolGatewayCell.fleetControl.runsUnknown') }}: <strong>{{ detail.runs_unknown ?? '-' }}</strong></div>
          <div>{{ t('admin.accounts.toolGatewayCell.fleetControl.unreconciled') }}: <strong>{{ detail.unreconciled_count ?? 0 }} ({{ detail.safe_reconcilable_count ?? 0 }})</strong></div>
          <div>{{ t('admin.accounts.toolGatewayCell.fleetControl.autoHealState') }}: <strong>{{ detail.auto_heal_state || '-' }} ({{ detail.auto_heal_attempts ?? 0 }})</strong></div>
        </div>
        <p v-if="detail.last_auto_heal_error" class="rounded bg-amber-50 p-2 text-xs text-amber-800 dark:bg-amber-900/30 dark:text-amber-300">
          {{ sanitizeDisplayMessage(detail.last_auto_heal_error) }}
        </p>
        <p
          v-if="(detail.ordinary_tool_timeout_ms ?? 0) > 1800000 || (detail.pending_idle_ms ?? 0) > 1800000"
          class="rounded bg-amber-50 p-2 text-xs text-amber-800 dark:bg-amber-900/30 dark:text-amber-300"
        >
          {{ t('admin.accounts.toolGatewayCell.fleetControl.legacyTimeoutWarning') }}
        </p>

        <div class="flex flex-wrap gap-2">
          <button class="btn btn-secondary btn-sm" :disabled="busy" @click="runReconcile">
            {{ t('admin.accounts.toolGatewayCell.fleetControl.reconcileHistory') }}
          </button>
          <button class="btn btn-warning btn-sm" :disabled="busy" @click="runRecover(false)">
            {{ t('admin.accounts.toolGatewayCell.fleetControl.recover') }}
          </button>
          <button class="btn btn-primary btn-sm" :disabled="busy" @click="runRecover(true)">
            {{ t('admin.accounts.toolGatewayCell.fleetControl.recoverResetBreaker') }}
          </button>
        </div>

        <div class="space-y-2 rounded border border-red-200 p-3 dark:border-red-900/40">
          <label class="flex items-center gap-2 text-xs text-red-700 dark:text-red-300">
            <input v-model="confirmResetLedger" type="checkbox" />
            {{ t('admin.accounts.toolGatewayCell.fleetControl.resetLedgerConfirm') }}
          </label>
          <label class="flex items-center gap-2 text-xs text-gray-600 dark:text-gray-300">
            <input v-model="forceResetLedger" type="checkbox" />
            {{ t('admin.accounts.toolGatewayCell.fleetControl.resetLedgerForce') }}
          </label>
          <button class="btn btn-danger btn-sm" :disabled="busy || !confirmResetLedger" @click="runResetLedger">
            {{ t('admin.accounts.toolGatewayCell.fleetControl.resetLedger') }}
          </button>
        </div>

        <details class="rounded border border-gray-200 p-3 text-xs dark:border-dark-600">
          <summary class="cursor-pointer font-medium">{{ t('admin.accounts.toolGatewayCell.fleetControl.stopRun') }}</summary>
          <div class="mt-2 grid grid-cols-2 gap-2">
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
          <button class="btn btn-danger btn-sm mt-2" :disabled="busy" @click="runStop">
            {{ t('admin.accounts.toolGatewayCell.fleetControl.stopRunSubmit') }}
          </button>
        </details>

        <div class="space-y-2 rounded border border-gray-200 p-3 text-xs dark:border-dark-600">
          <div class="font-medium">{{ t('admin.accounts.toolGatewayCell.fleetControl.policyTitle') }}</div>
          <label class="flex items-center gap-2"><input v-model="policyDraft.auto_reconcile_enabled" type="checkbox" /> {{ t('admin.accounts.toolGatewayCell.fleetControl.policyAutoReconcile') }}</label>
          <label class="flex items-center gap-2"><input v-model="policyDraft.auto_recover_enabled" type="checkbox" /> {{ t('admin.accounts.toolGatewayCell.fleetControl.policyAutoRecover') }}</label>
          <label class="flex items-center gap-2"><input v-model="policyDraft.auto_ledger_reset_enabled" type="checkbox" /> {{ t('admin.accounts.toolGatewayCell.fleetControl.policyAutoLedgerReset') }}</label>
          <label class="flex items-center gap-2"><input v-model="policyDraft.auto_ledger_reset_allow_forced" type="checkbox" /> {{ t('admin.accounts.toolGatewayCell.fleetControl.policyAutoLedgerResetAllowForced') }}</label>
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
          <button class="btn btn-secondary btn-sm" :disabled="busy" @click="savePolicy">
            {{ t('admin.accounts.toolGatewayCell.fleetControl.savePolicy') }}
          </button>
        </div>
      </div>
    </div>
  </div>
</template>

<script setup lang="ts">
import { reactive, ref, watch } from 'vue'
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
  sanitizeDisplayMessage,
  validateSelfHealPolicyPatch,
  validateStopRunForm,
} from '@/utils/cellControlHelpers'

const props = defineProps<{ show: boolean; account: Account | null }>()
const emit = defineEmits<{ (e: 'close'): void; (e: 'updated'): void }>()
const { t } = useI18n()

const loading = ref(false)
const busy = ref(false)
const detail = ref<CellHealthDetail | null>(null)
const errorMsg = ref('')
const statusMsg = ref('')
const confirmResetLedger = ref(false)
const forceResetLedger = ref(false)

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

const policyDraft = reactive<SelfHealPolicy>({
  auto_reconcile_enabled: true,
  auto_recover_enabled: true,
  auto_ledger_reset_enabled: false,
  auto_ledger_reset_allow_forced: false,
  auto_reclaim_rate_limited_orphans_enabled: false,
  rate_limited_orphan_subagent_grace_seconds: 180,
  rate_limited_orphan_main_grace_seconds: 600,
  idle_quiet_window_seconds: 600,
  max_recover_attempts: 3,
  window_seconds: 900,
  backoff_seconds: [15, 45, 120],
  egress_challenge_recovery: 'strict_generation',
})

async function load() {
  if (!props.account) return
  loading.value = true
  errorMsg.value = ''
  statusMsg.value = ''
  confirmResetLedger.value = false
  try {
    const res = await getCellHealthDetail(props.account.id)
    detail.value = res
    if (res.effective_self_heal_policy?.policy) {
      Object.assign(policyDraft, res.effective_self_heal_policy.policy)
      if (Array.isArray(res.effective_self_heal_policy.policy.backoff_seconds)) {
        backoffText.value = res.effective_self_heal_policy.policy.backoff_seconds.join(',')
      }
    }
  } catch {
    detail.value = buildHealthDetailFallback({
      cell_id: String(props.account.extra?.cell_id ?? ''),
      observed_at: String(props.account.extra?.observed_at ?? ''),
      all_roles_running: props.account.all_roles_running,
      needs_recover: props.account.needs_recover,
      runs_unknown: props.account.runs_unknown,
      readiness_latch: props.account.readiness_latch,
      auto_heal_state: props.account.auto_heal_state,
      auto_heal_attempts: props.account.auto_heal_attempts,
      last_auto_heal_error: props.account.last_auto_heal_error,
    })
  } finally {
    loading.value = false
  }
}

watch(() => [props.show, props.account?.id], ([show]) => { if (show) void load() })

async function runReconcile() {
  if (!props.account) return
  busy.value = true; errorMsg.value = ''; statusMsg.value = ''
  try {
    await reconcileCellHistory(props.account.id)
    statusMsg.value = t('admin.accounts.toolGatewayCell.fleetControl.actionSuccess')
    emit('updated')
    await load()
  } catch (err) {
    errorMsg.value = sanitizeDisplayMessage((err as Error)?.message)
  } finally { busy.value = false }
}

async function runRecover(resetBreaker: boolean) {
  if (!props.account) return
  busy.value = true; errorMsg.value = ''; statusMsg.value = ''
  try {
    await recoverCell(props.account.id, { reset_breaker: resetBreaker }, `rec-${Date.now()}`)
    statusMsg.value = t('admin.accounts.toolGatewayCell.fleetControl.actionSuccess')
    emit('updated')
    await load()
  } catch (err) {
    errorMsg.value = sanitizeDisplayMessage((err as Error)?.message)
  } finally { busy.value = false }
}

async function runResetLedger() {
  if (!props.account || !confirmResetLedger.value) return
  busy.value = true; errorMsg.value = ''; statusMsg.value = ''
  try {
    await resetCellLedger(props.account.id, { force: forceResetLedger.value }, `rst-${Date.now()}`)
    statusMsg.value = t('admin.accounts.toolGatewayCell.fleetControl.actionSuccess')
    confirmResetLedger.value = false
    emit('updated')
    await load()
  } catch (err) {
    errorMsg.value = sanitizeDisplayMessage((err as Error)?.message)
  } finally { busy.value = false }
}

async function runStop() {
  if (!props.account) return
  const vErr = validateStopRunForm(stopForm)
  if (vErr) { errorMsg.value = vErr; return }
  busy.value = true; errorMsg.value = ''; statusMsg.value = ''
  try {
    await stopCellRun(props.account.id, stopForm)
    statusMsg.value = t('admin.accounts.toolGatewayCell.fleetControl.actionSuccess')
  } catch (err) {
    errorMsg.value = sanitizeDisplayMessage((err as Error)?.message)
  } finally { busy.value = false }
}

async function savePolicy() {
  if (!props.account) return
  const parsedBackoff = backoffText.value
    .split(',')
    .map((s) => s.trim())
    .filter(Boolean)
    .map((s) => Number(s))
  const payload: SelfHealPolicy = { ...policyDraft, backoff_seconds: parsedBackoff }
  const vErr = validateSelfHealPolicyPatch(payload)
  if (vErr) { errorMsg.value = vErr; return }
  busy.value = true; errorMsg.value = ''; statusMsg.value = ''
  try {
    await setCellSelfHealPolicy(props.account.id, payload)
    statusMsg.value = t('admin.accounts.toolGatewayCell.fleetControl.actionSuccess')
    await load()
  } catch (err) {
    errorMsg.value = sanitizeDisplayMessage((err as Error)?.message)
  } finally { busy.value = false }
}
</script>
