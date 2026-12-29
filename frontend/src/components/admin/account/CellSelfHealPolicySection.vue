<template>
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
        @click="$emit('reset-default')"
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
        @click="onSave"
      >
        {{ t('admin.accounts.toolGatewayCell.fleetControl.savePolicy') }}
      </button>
    </div>
  </div>
</template>

<script setup lang="ts">
import { reactive, ref, watch } from 'vue'
import { useI18n } from 'vue-i18n'
import type { SelfHealPolicy } from '@/api/admin/cellControl'
import {
  extractSelfHealPolicyPayload,
  normalizeSelfHealPolicyDraft,
} from '@/utils/cellControlHelpers'

const props = defineProps<{
  hasLivePolicy: boolean
  policy?: SelfHealPolicy | null
  policySource: 'default' | 'override'
  policyVersion: number
  busy: boolean
}>()

const emit = defineEmits<{
  (e: 'save', payload: SelfHealPolicy): void
  (e: 'reset-default'): void
  (e: 'validation-error', message: string): void
}>()

const { t } = useI18n()

const backoffText = ref('15,45,120')
const policyDraft = reactive<Required<SelfHealPolicy>>(normalizeSelfHealPolicyDraft())

function syncDraft(pol?: SelfHealPolicy | null) {
  const normalized = normalizeSelfHealPolicyDraft(pol)
  Object.assign(policyDraft, normalized)
  backoffText.value = normalized.backoff_seconds.join(',')
}

watch(
  () => props.policyVersion,
  () => {
    syncDraft(props.hasLivePolicy ? props.policy : null)
  },
  { immediate: true }
)

watch(
  () => policyDraft.auto_ledger_reset_enabled,
  (enabled) => {
    if (!enabled) {
      policyDraft.auto_ledger_reset_allow_forced = false
    }
  }
)

function onSave() {
  if (!props.hasLivePolicy || props.busy) return
  const { payload, error } = extractSelfHealPolicyPayload(policyDraft, backoffText.value)
  if (error || !payload) {
    emit('validation-error', error || t('admin.accounts.toolGatewayCell.fleetControl.actionFailed'))
    return
  }
  emit('save', payload)
}
</script>
