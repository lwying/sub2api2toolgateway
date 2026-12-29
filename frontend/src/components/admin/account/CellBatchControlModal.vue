<template>
  <div v-if="show" class="fixed inset-0 z-50 flex items-center justify-center bg-black/40 p-4" @click.self="$emit('close')">
    <div class="w-full max-w-lg rounded-lg bg-white p-5 shadow-xl dark:bg-dark-800">
      <div class="mb-3 flex items-center justify-between">
        <h3 class="text-base font-semibold text-gray-900 dark:text-white">
          {{ t('admin.accounts.toolGatewayCell.fleetControl.batchTitle', { count: accountIds.length }) }}
        </h3>
        <button class="btn btn-secondary btn-sm" @click="$emit('close')">{{ t('common.close') }}</button>
      </div>

      <div class="space-y-3 text-xs">
        <select v-model="action" class="input input-sm w-full">
          <option value="reconcile-history">{{ t('admin.accounts.toolGatewayCell.fleetControl.reconcileHistory') }}</option>
          <option value="recover">{{ t('admin.accounts.toolGatewayCell.fleetControl.recover') }}</option>
          <option value="reset-ledger">{{ t('admin.accounts.toolGatewayCell.fleetControl.resetLedger') }}</option>
          <option value="self-heal-policy">{{ t('admin.accounts.toolGatewayCell.fleetControl.policyTitle') }}</option>
        </select>

        <label v-if="action === 'recover'" class="flex items-center gap-2">
          <input v-model="resetBreaker" data-testid="batch-reset-breaker" type="checkbox" />
          {{ t('admin.accounts.toolGatewayCell.fleetControl.recoverResetBreaker') }}
        </label>

        <template v-if="action === 'reset-ledger'">
          <label class="flex items-center gap-2 text-red-700 dark:text-red-300">
            <input v-model="confirmReset" data-testid="batch-confirm-reset" type="checkbox" />
            {{ t('admin.accounts.toolGatewayCell.fleetControl.resetLedgerConfirm') }}
          </label>
          <label class="flex items-center gap-2">
            <input v-model="forceReset" data-testid="batch-force-reset" type="checkbox" />
            {{ t('admin.accounts.toolGatewayCell.fleetControl.resetLedgerForce') }}
          </label>
        </template>

        <div v-if="action === 'self-heal-policy'" class="space-y-2 rounded border border-gray-200 p-2 dark:border-dark-600">
          <label class="flex items-center gap-2"><input v-model="policy.auto_reconcile_enabled" type="checkbox" /> {{ t('admin.accounts.toolGatewayCell.fleetControl.policyAutoReconcile') }}</label>
          <label class="flex items-center gap-2"><input v-model="policy.auto_recover_enabled" type="checkbox" /> {{ t('admin.accounts.toolGatewayCell.fleetControl.policyAutoRecover') }}</label>
          <label class="flex items-center gap-2"><input v-model="policy.auto_ledger_reset_enabled" data-testid="batch-policy-auto-ledger-reset" type="checkbox" /> {{ t('admin.accounts.toolGatewayCell.fleetControl.policyAutoLedgerReset') }}</label>
          <label class="flex items-center gap-2"><input v-model="policy.auto_ledger_reset_allow_forced" data-testid="batch-policy-allow-forced" type="checkbox" :disabled="!policy.auto_ledger_reset_enabled" /> {{ t('admin.accounts.toolGatewayCell.fleetControl.policyAutoLedgerResetAllowForced') }}</label>
          <label class="flex items-center gap-2"><input v-model="policy.auto_reclaim_rate_limited_orphans_enabled" type="checkbox" /> {{ t('admin.accounts.toolGatewayCell.fleetControl.policyAutoReclaimOrphans') }}</label>
          <div class="grid grid-cols-2 gap-2">
            <label class="space-y-1">
              <span>{{ t('admin.accounts.toolGatewayCell.fleetControl.policyOrphanSubagentGrace') }}</span>
              <input v-model.number="policy.rate_limited_orphan_subagent_grace_seconds" type="number" min="60" max="3600" :disabled="!policy.auto_reclaim_rate_limited_orphans_enabled" class="input input-sm w-full" />
            </label>
            <label class="space-y-1">
              <span>{{ t('admin.accounts.toolGatewayCell.fleetControl.policyOrphanMainGrace') }}</span>
              <input v-model.number="policy.rate_limited_orphan_main_grace_seconds" type="number" min="60" max="7200" :disabled="!policy.auto_reclaim_rate_limited_orphans_enabled" class="input input-sm w-full" />
            </label>
          </div>
          <label class="block space-y-1">
            <span>{{ t('admin.accounts.toolGatewayCell.fleetControl.policyEgressRecovery') }}</span>
            <select v-model="policy.egress_challenge_recovery" class="input input-sm w-full">
              <option value="strict_generation">strict_generation</option>
              <option value="bounded_probe">bounded_probe</option>
            </select>
          </label>
        </div>

        <p v-if="errorMsg" class="rounded bg-red-50 p-2 text-red-700 dark:bg-red-900/30 dark:text-red-300">{{ errorMsg }}</p>

        <div v-if="receipt" data-testid="batch-receipt" class="max-h-48 overflow-y-auto rounded border border-gray-200 p-2 dark:border-dark-600">
          <div class="mb-1 font-medium">{{ summarizeBatchReceipts(receipt) }}</div>
          <div v-for="item in receipt.items" :key="item.account_id" class="flex justify-between py-0.5">
            <span>#{{ item.account_id }} ({{ item.cell_id || item.node_id || '-' }})</span>
            <span>{{ item.status }}{{ item.error ? `: ${sanitizeDisplayMessage(item.error)}` : '' }}</span>
          </div>
        </div>

        <div class="flex justify-end gap-2">
          <button class="btn btn-secondary btn-sm" @click="$emit('close')">{{ t('common.cancel') }}</button>
          <button
            class="btn btn-primary btn-sm"
            data-testid="batch-submit"
            :disabled="busy || accountIds.length === 0 || accountIds.length > 50 || (action === 'reset-ledger' && !confirmReset)"
            @click="submit"
          >
            {{ t('admin.accounts.toolGatewayCell.fleetControl.batchSubmit') }}
          </button>
        </div>
      </div>
    </div>
  </div>
</template>

<script setup lang="ts">
import { reactive, ref, watch } from 'vue'
import { useI18n } from 'vue-i18n'
import { batchCellControl, type BatchCellAction, type BatchCellControlReceipt, type SelfHealPolicy } from '@/api/admin/cellControl'
import {
  defaultBatchSelfHealPolicy,
  extractApiErrorMessage,
  sanitizeDisplayMessage,
  summarizeBatchReceipts,
  validateSelfHealPolicyPatch,
} from '@/utils/cellControlHelpers'

const props = defineProps<{ show: boolean; accountIds: number[] }>()
const emit = defineEmits<{ (e: 'close'): void; (e: 'completed'): void }>()
const { t } = useI18n()

const action = ref<BatchCellAction>('reconcile-history')
const resetBreaker = ref(false)
const forceReset = ref(false)
const confirmReset = ref(false)
const busy = ref(false)
const errorMsg = ref('')
const receipt = ref<BatchCellControlReceipt | null>(null)
const policy = reactive<SelfHealPolicy>(defaultBatchSelfHealPolicy())

function resetTransientState() {
  action.value = 'reconcile-history'
  confirmReset.value = false
  forceReset.value = false
  resetBreaker.value = false
  receipt.value = null
  errorMsg.value = ''
  Object.assign(policy, defaultBatchSelfHealPolicy())
}

watch(
  () => policy.auto_ledger_reset_enabled,
  (enabled) => {
    if (!enabled) {
      policy.auto_ledger_reset_allow_forced = false
    }
  }
)

watch(
  () => [props.show, props.accountIds.join(',')] as const,
  () => {
    resetTransientState()
  }
)

async function submit() {
  if (props.accountIds.length === 0 || props.accountIds.length > 50) return
  const policyPayload =
    action.value === 'self-heal-policy'
      ? {
          ...policy,
          auto_ledger_reset_allow_forced: policy.auto_ledger_reset_enabled
            ? Boolean(policy.auto_ledger_reset_allow_forced)
            : false,
        }
      : undefined
  if (policyPayload) {
    const vErr = validateSelfHealPolicyPatch(policyPayload)
    if (vErr) {
      errorMsg.value = vErr
      return
    }
  }
  busy.value = true; errorMsg.value = ''; receipt.value = null
  try {
    receipt.value = await batchCellControl({
      account_ids: props.accountIds,
      action: action.value,
      reset_breaker: resetBreaker.value,
      force: forceReset.value,
      policy: policyPayload,
      idempotency_key: `batch-${Date.now()}`,
    })
    emit('completed')
  } catch (err) {
    errorMsg.value = extractApiErrorMessage(err, t('admin.accounts.toolGatewayCell.fleetControl.actionFailed'))
  } finally {
    busy.value = false
  }
}
</script>
