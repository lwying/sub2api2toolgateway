<template>
  <div
    v-if="hasAnyWarning && !isDismissed"
    data-testid="toolgateway-anti-assoc-banner"
    :data-severity="bannerSeverity"
    :class="[
      'mb-3 rounded-lg border px-3.5 py-2.5 text-xs leading-relaxed',
      bannerSeverity === 'critical'
        ? 'border-red-300 bg-red-50 text-red-900 dark:border-red-800/70 dark:bg-red-950/40 dark:text-red-200'
        : 'border-amber-300 bg-amber-50 text-amber-900 dark:border-amber-800/70 dark:bg-amber-950/40 dark:text-amber-200'
    ]"
  >
    <div class="flex flex-wrap items-center justify-between gap-2">
      <div class="flex flex-wrap items-center gap-2 font-semibold">
        <Icon name="exclamationTriangle" size="sm" :stroke-width="2" />
        <span>
          {{
            affectedEgressCells.length === 0
              ? t('admin.accounts.toolGatewayCell.antiAssoc.bannerTitleNonCCMix', {
                  count: nonCCMixCells.length
                })
              : bannerSeverity === 'critical'
                ? t('admin.accounts.toolGatewayCell.antiAssoc.bannerTitleCritical', {
                    critical: criticalCells.length,
                    warning: warningCells.length
                  })
                : t('admin.accounts.toolGatewayCell.antiAssoc.bannerTitleWarning', {
                    warning: warningCells.length
                  })
          }}
        </span>
        <span
          class="rounded bg-white/70 px-1.5 py-0.5 text-[11px] font-medium dark:bg-black/25"
        >
          {{ t('admin.accounts.toolGatewayCell.antiAssoc.advisoryOnlyNotice') }}
        </span>
      </div>
      <button
        type="button"
        data-testid="dismiss-anti-assoc-banner"
        class="inline-flex items-center gap-1 rounded px-2 py-0.5 text-[11px] font-medium hover:bg-black/10 dark:hover:bg-white/10"
        @click="dismissBanner"
      >
        {{ t('admin.accounts.toolGatewayCell.antiAssoc.dismissBanner') }}
      </button>
    </div>

    <div v-if="affectedEgressCells.length > 0" class="mt-1.5 flex flex-wrap items-center gap-1.5">
      <span
        v-for="item in affectedEgressCells"
        :key="item.id"
        :class="[
          'inline-flex items-center gap-1 rounded px-1.5 py-0.5 text-[11px] font-medium',
          item.severity === 'critical'
            ? 'bg-red-100 text-red-800 dark:bg-red-900/50 dark:text-red-200'
            : 'bg-amber-100 text-amber-800 dark:bg-amber-900/50 dark:text-amber-200'
        ]"
      >
        <span>{{ item.label }}</span>
        <span v-if="item.asn" class="opacity-80">({{ item.asn }})</span>
      </span>
    </div>

    <div
      v-if="nonCCMixCells.length > 0"
      class="mt-1.5 flex flex-wrap items-center gap-1.5 text-[11px]"
    >
      <span class="font-medium">
        {{
          t('admin.accounts.toolGatewayCell.antiAssoc.nonCCGroupMixBanner', {
            count: nonCCMixCells.length
          })
        }}
      </span>
      <span
        v-for="item in nonCCMixCells"
        :key="`mix-${item.id}`"
        class="rounded bg-amber-100 px-1.5 py-0.5 font-medium text-amber-800 dark:bg-amber-900/50 dark:text-amber-200"
      >
        {{ item.label }}
      </span>
    </div>
  </div>
</template>

<script setup lang="ts">
import { computed, ref } from 'vue'
import { useI18n } from 'vue-i18n'
import Icon from '@/components/icons/Icon.vue'
import type { Account } from '@/types'
import { isToolGatewayAccount } from '@/utils/toolGatewayAccount'

const DISMISSED_ANTI_ASSOC_KEY = 'sub2api:toolgateway:dismissed_anti_assoc_sig'

function readDismissedSig(): string {
  try {
    return window.localStorage?.getItem(DISMISSED_ANTI_ASSOC_KEY) ?? ''
  } catch {
    return ''
  }
}

function writeDismissedSig(sig: string): void {
  try {
    if (!sig) window.localStorage?.removeItem(DISMISSED_ANTI_ASSOC_KEY)
    else window.localStorage?.setItem(DISMISSED_ANTI_ASSOC_KEY, sig)
  } catch {
    // Ignore storage quota or private-mode errors.
  }
}

const props = defineProps<{
  accounts: Account[]
}>()

const { t } = useI18n()

interface BannerCellSummary {
  id: number
  label: string
  severity: 'critical' | 'warning'
  asn: string
  reasons: string[]
}

function cellDisplayLabel(account: Account): string {
  const extra = account.extra as Record<string, unknown> | undefined
  const cellId = typeof extra?.cell_id === 'string' ? extra.cell_id.trim() : ''
  return cellId || account.name || `#${account.id}`
}

const toolGatewayAccounts = computed(() =>
  (props.accounts || []).filter((acc) => isToolGatewayAccount(acc))
)

const criticalCells = computed<BannerCellSummary[]>(() =>
  toolGatewayAccounts.value
    .filter((acc) => acc.egress_correlation?.severity === 'critical')
    .map((acc) => ({
      id: acc.id,
      label: cellDisplayLabel(acc),
      severity: 'critical',
      asn: acc.egress_fingerprint?.asn || '',
      reasons: [...(acc.egress_correlation?.reasons ?? [])].sort()
    }))
)

const warningCells = computed<BannerCellSummary[]>(() =>
  toolGatewayAccounts.value
    .filter((acc) => acc.egress_correlation?.severity === 'warning')
    .map((acc) => ({
      id: acc.id,
      label: cellDisplayLabel(acc),
      severity: 'warning',
      asn: acc.egress_fingerprint?.asn || '',
      reasons: [...(acc.egress_correlation?.reasons ?? [])].sort()
    }))
)

const affectedEgressCells = computed(() => [...criticalCells.value, ...warningCells.value])

const nonCCMixCells = computed(() =>
  toolGatewayAccounts.value
    .filter((acc) => acc.config_warnings?.includes('non_cc_group_mix'))
    .map((acc) => ({
      id: acc.id,
      label: cellDisplayLabel(acc)
    }))
)

const hasAnyWarning = computed(
  () => affectedEgressCells.value.length > 0 || nonCCMixCells.value.length > 0
)

const alertSignature = computed(() => {
  if (!hasAnyWarning.value) return ''
  const egressPart = [...affectedEgressCells.value]
    .sort((a, b) => a.id - b.id)
    .map((c) => `${c.id}:${c.severity}:${c.asn}:${c.reasons.join('+')}`)
    .join(',')
  const mixPart = [...nonCCMixCells.value]
    .map((c) => c.id)
    .sort((a, b) => a - b)
    .join(',')
  return `${egressPart}|${mixPart}`
})

const dismissedSig = ref(readDismissedSig())
const isDismissed = computed(() => Boolean(alertSignature.value && dismissedSig.value === alertSignature.value))

function dismissBanner(): void {
  if (!alertSignature.value) return
  dismissedSig.value = alertSignature.value
  writeDismissedSig(alertSignature.value)
}

const bannerSeverity = computed<'critical' | 'warning'>(() =>
  criticalCells.value.length > 0 ? 'critical' : 'warning'
)
</script>
