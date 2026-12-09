<template>
  <div class="space-y-1">
    <!--
      Same action row layout as OpenAIQuotaResetCell: the parent's local
      "查询" button is passed in via #pre-actions so related buttons share one
      row. The slot always renders. The count button is read-only; only the orange reset button,
      after a query shows a redeemable credit and the operator confirms,
      consumes one reset.
    -->
    <div class="flex flex-wrap items-center gap-1.5">
      <slot name="pre-actions" />

      <button
        v-if="visible"
        type="button"
        data-testid="claude-reset-count"
        class="inline-flex items-center gap-0.5 rounded px-1.5 py-0.5 text-[10px] font-medium text-blue-600 transition-colors hover:bg-blue-50 disabled:cursor-not-allowed disabled:opacity-50 dark:text-blue-400 dark:hover:bg-blue-900/30"
        :disabled="loading || redemptionBusy"
        :title="countButtonTitle"
        @click="refresh"
      >
        <svg
          class="h-2.5 w-2.5"
          :class="{ 'animate-spin': loading }"
          fill="none"
          stroke="currentColor"
          viewBox="0 0 24 24"
        >
          <path
            stroke-linecap="round"
            stroke-linejoin="round"
            stroke-width="2"
            d="M4 4v5h.582m15.356 2A8.001 8.001 0 004.582 9m0 0H9m11 11v-5h-.581m0 0a8.003 8.003 0 01-15.357-2m15.357 2H15"
          />
        </svg>
        <template v-if="isCellLogin">{{ cellStateLabel }}</template>
        <template v-else>
          {{ t('admin.accounts.claudeResetCredits.count') }}<span v-if="status" class="ml-0.5 tabular-nums">{{ totalResets }}</span>
        </template>
      </button>

      <button
        v-if="visible && (!isCellLogin || cellState === 'redeemable')"
        type="button"
        data-testid="claude-reset-redeem"
        class="inline-flex items-center gap-0.5 rounded px-1.5 py-0.5 text-[10px] font-medium text-orange-600 transition-colors hover:bg-orange-50 disabled:cursor-not-allowed disabled:opacity-50 dark:text-orange-400 dark:hover:bg-orange-900/30"
        :disabled="redemptionBusy || loading || !canRedeem"
        :title="redeemButtonTitle"
        @click="openRedeemConfirm"
      >
        <svg
          class="h-2.5 w-2.5"
          :class="{ 'animate-spin': redemptionBusy }"
          fill="none"
          stroke="currentColor"
          viewBox="0 0 24 24"
        >
          <path
            stroke-linecap="round"
            stroke-linejoin="round"
            stroke-width="2"
            d="M20 12a8 8 0 11-2.343-5.657L20 8m0 0V4m0 4h-4"
          />
        </svg>
        {{ t('admin.accounts.claudeResetCredits.reset') }}
      </button>
    </div>

    <div v-if="visible && status" class="flex flex-wrap items-center gap-1">
      <span
        v-if="primaryCredit?.expires_at"
        data-testid="claude-reset-expiry"
        class="inline-flex max-w-full items-center rounded bg-gray-100 px-1.5 py-0.5 text-[10px] leading-4 text-gray-600 tabular-nums dark:bg-dark-800 dark:text-gray-300"
        :title="creditTitle"
      >
        {{ t('admin.accounts.claudeResetCredits.expiresAt', { time: formatTime(primaryCredit.expires_at, 'short') }) }}
      </span>
      <span
        v-if="!isCellLogin && queriedStatus?.eligible && totalResets > 0 && status.available_count === 0"
        data-testid="claude-reset-not-usable"
        class="text-[10px] text-gray-500 dark:text-gray-400"
      >
        {{ t('admin.accounts.claudeResetCredits.notUsableNow') }}
      </span>
      <span v-if="!isCellLogin && !queriedStatus?.eligible" class="text-[10px] text-amber-600 dark:text-amber-400">
        {{ t('admin.accounts.claudeResetCredits.ineligible') }}
      </span>
      <span v-if="cooldownActive" data-testid="claude-reset-cooldown" class="text-[10px] text-amber-600 dark:text-amber-400">
        {{ t('admin.accounts.claudeResetCredits.cooldown', { time: formatTime(status.cooldown_until!, 'short') }) }}
      </span>
      <span v-if="cellStateReason" class="break-words text-[10px] text-amber-700 dark:text-amber-300">
        {{ cellStateReason }}
      </span>
    </div>

    <div v-if="visible && error" role="alert" class="text-[10px] text-red-600 dark:text-red-400">
      {{ t('admin.accounts.claudeResetCredits.error') }}
    </div>
    <div
      v-if="visible && redeemFeedback"
      data-testid="claude-reset-feedback"
      :role="redeemFeedback.kind === 'success' ? 'status' : 'alert'"
      class="text-[10px]"
      :class="feedbackClass"
      :title="redeemFeedback.text"
    >
      {{ redeemFeedback.text }}
    </div>

    <ConfirmDialog
      v-if="visible"
      :show="showRedeemConfirm"
      :title="t('admin.accounts.claudeResetCredits.confirmTitle')"
      :message="confirmMessage"
      :confirm-text="t('admin.accounts.claudeResetCredits.reset')"
      :cancel-text="t('common.cancel')"
      danger
      @confirm="confirmRedeem"
      @cancel="showRedeemConfirm = false"
    />
  </div>
</template>

<script lang="ts">
import { reactive } from 'vue'
import type { ClaudeResetOutcome } from '@/api/admin/claudeResetCredits'

// Virtual rows remount while requests are pending. Keep their operations per account.
const cellRedemptions = reactive(new Map<number, {
  key: string
  inFlight: boolean
  settled?: { result: ClaudeResetOutcome; bindingGeneration?: number }
}>())
</script>

<script setup lang="ts">
import { computed, onBeforeUnmount, ref, watch } from 'vue'
import { useI18n } from 'vue-i18n'
import type { Account } from '@/types'
import { isToolGatewayLoginAccount } from '@/utils/toolGatewayAccount'
import {
  getClaudeResetCredits,
  redeemClaudeResetCredit,
  type ClaudeResetCredits
} from '@/api/admin/claudeResetCredits'
import ConfirmDialog from '@/components/common/ConfirmDialog.vue'

const props = defineProps<{ account: Account }>()
// Fired after a redemption attempt so the parent can refresh the usage row.
const emit = defineEmits<{ redeemed: [outcome: ClaudeResetOutcome] }>()
const { t } = useI18n()
const queriedStatus = ref<ClaudeResetCredits | null>(null)
const loading = ref(false)
const error = ref(false)
const redeeming = ref(false)
const showRedeemConfirm = ref(false)
type RedeemFeedback = { kind: 'success' | 'warning' | 'error'; text: string }
const lastRedeemFeedback = ref<RedeemFeedback | null>(null)
// One key per operator confirmation. It survives a failed request so retrying the
// same confirmation replays server-side instead of claiming a second reset.
let pendingKey: string | null = null
let generation = 0

const isCellLogin = computed(() => isToolGatewayLoginAccount(props.account))
const cellRedemption = computed(() => isCellLogin.value ? cellRedemptions.get(props.account.id) : undefined)
const redemptionBusy = computed(() => redeeming.value || cellRedemption.value?.inFlight === true)
const redeemFeedback = computed<RedeemFeedback | null>(() => {
  if (cellRedemption.value && !cellRedemption.value.inFlight) {
    return { kind: 'warning', text: t('admin.accounts.claudeResetCredits.cellResultUnknown') }
  }
  return lastRedeemFeedback.value
})
const visible = computed(() => isCellLogin.value || (props.account.platform === 'anthropic' && props.account.type === 'oauth'))
const status = computed(() => {
  const saved = isCellLogin.value ? props.account.cell_reset_credits : undefined
  const queried = queriedStatus.value
  if (saved?.fetched_at && queried?.fetched_at && Date.parse(saved.fetched_at) > Date.parse(queried.fetched_at)) {
    return saved
  }
  return queried ?? saved
})
const cellState = computed(() => error.value ? 'unknown' : status.value?.state ?? 'unknown')
const cellStateLabel = computed(() => {
  const key = 'admin.accounts.claudeResetCredits.cellState'
  switch (cellState.value) {
    case 'not_applicable': return t(`${key}.notApplicable`)
    case 'unsupported': return t(`${key}.unsupported`)
    case 'confirmed_zero': return t(`${key}.confirmedZero`)
    case 'held_not_redeemable': return t(`${key}.held`, { count: totalResets.value })
    case 'redeemable': return t(`${key}.redeemable`, { count: status.value?.available_count })
    default: return t(`${key}.unknown`)
  }
})
const cellStateReason = computed(() => {
  if (!isCellLogin.value || cellState.value !== 'held_not_redeemable') return ''
  return status.value?.degraded_reason || [...new Set(status.value?.credits?.flatMap(credit => credit.blocking ?? []))].join(', ')
})

watch([
  () => props.account.id,
  () => props.account.platform,
  () => props.account.type,
  isCellLogin,
  () => props.account.cell_quota_snapshot?.account_binding_generation
], () => {
  generation++
  queriedStatus.value = null
  loading.value = false
  error.value = false
  redeeming.value = false
  showRedeemConfirm.value = false
  lastRedeemFeedback.value = null
  pendingKey = null
})
onBeforeUnmount(() => { generation++ })

// 与 OpenAIQuotaResetCell 的到期时间格式保持一致
const formatTime = (value: string, style: 'short' | 'full'): string => {
  const date = new Date(value)
  if (Number.isNaN(date.getTime())) return value
  const options: Intl.DateTimeFormatOptions = { month: '2-digit', day: '2-digit', hour: '2-digit', minute: '2-digit' }
  if (style === 'full') options.year = 'numeric'
  return new Intl.DateTimeFormat(undefined, options).format(date)
}

// 与 Codex 的「次数」一致：显示持有的剩余次数，而不是此刻可兑换的次数
const totalResets = computed(() => status.value?.held_count ?? (status.value?.credits ?? []).reduce((sum, c) => sum + c.resets_left, 0))

// 优先展示下一张会被使用的券（仅它可能 redeemable），否则取最早到期的一张
const primaryCredit = computed(() => {
  const credits = status.value?.credits ?? []
  return credits.find(c => c.redeemable) ?? [...credits].sort((a, b) => expiryMs(a.expires_at) - expiryMs(b.expires_at))[0] ?? null
})

// 缺失或无法解析的到期时间排在最后
function expiryMs(value?: string | null): number {
  const ms = value ? new Date(value).getTime() : NaN
  return Number.isNaN(ms) ? Number.POSITIVE_INFINITY : ms
}

// 仅在冷却时间仍在未来时提示（后端已清理过期值，这里防御性再判断一次）
const cooldownActive = computed(() => {
  const until = status.value?.cooldown_until
  return !!until && new Date(until).getTime() > Date.now()
})

const creditTitle = computed(() => {
  const credit = primaryCredit.value
  if (!credit) return ''
  const lines = [credit.label]
  if (credit.expires_at) lines.push(t('admin.accounts.claudeResetCredits.expiresAtFull', { time: formatTime(credit.expires_at, 'full') }))
  if (credit.clears?.length) lines.push(t('admin.accounts.claudeResetCredits.clears', { windows: windowLabels(credit.clears) }))
  if ('use_requires_limit' in credit && credit.use_requires_limit) lines.push(t('admin.accounts.claudeResetCredits.requiresLimit'))
  return lines.join('\n')
})

// 已知窗口显示为可读名称，未知窗口原样显示
const windowKeys: Record<string, string> = {
  five_hour: 'fiveHour',
  seven_day: 'sevenDay',
  seven_day_overage_included: 'sevenDayOverage'
}
function windowLabels(windows?: string[]): string {
  return (windows ?? []).map(w => windowKeys[w] ? t(`admin.accounts.claudeResetCredits.windows.${windowKeys[w]}`) : w).join(', ')
}

const countButtonTitle = computed(() => {
  if (!status.value) return t('admin.accounts.claudeResetCredits.countTooltipLoad')
  return [
    t('admin.accounts.claudeResetCredits.countTooltipRefresh'),
    status.value.fetched_at && t('admin.accounts.claudeResetCredits.fetched', { time: formatTime(status.value.fetched_at, 'full') })
  ].filter(Boolean).join('\n')
})

const canRedeem = computed(() => {
  const credits = status.value
  if (!credits || credits.available_count <= 0) return false
  if (!isCellLogin.value) return true
  return cellState.value === 'redeemable' && (!('enabled' in credits) || credits.enabled)
})

const redeemButtonTitle = computed(() => {
  if (!status.value) return t('admin.accounts.claudeResetCredits.resetTooltipNeedQuery')
  if (!canRedeem.value) return t('admin.accounts.claudeResetCredits.resetTooltipNone')
  return t('admin.accounts.claudeResetCredits.resetTooltipReady')
})

const confirmMessage = computed(() => {
  const next = status.value?.credits?.find(c => c.redeemable)
  return t('admin.accounts.claudeResetCredits.confirmMessage', {
    windows: windowLabels(next?.clears) || '—',
    count: Math.max(totalResets.value - 1, 0)
  })
})

const feedbackClass = computed(() => {
  switch (redeemFeedback.value?.kind) {
    case 'success': return 'text-emerald-600 dark:text-emerald-400'
    case 'warning': return 'text-amber-600 dark:text-amber-400'
    default: return 'text-red-600 dark:text-red-400'
  }
})

function newOperationKey(accountID: number): string {
  const id = globalThis.crypto?.randomUUID?.() ?? `${Date.now()}-${Math.random().toString(36).slice(2)}`
  return `claude-reset-${accountID}-${id}`
}

function openRedeemConfirm() {
  if (redemptionBusy.value || loading.value || !canRedeem.value) return
  showRedeemConfirm.value = true
}

function outcomeFeedback(result: ClaudeResetOutcome): { kind: 'success' | 'warning' | 'error'; text: string } {
  const key = 'admin.accounts.claudeResetCredits.outcome'
  switch (result.outcome) {
    case 'reset':
      return { kind: 'success', text: t(`${key}.reset`, { windows: windowLabels(result.cleared) || '—' }) }
    case 'redeemed_pending_refresh':
      return { kind: 'success', text: t(`${key}.redeemedPendingRefresh`) }
    case 'not_redeemable':
      return { kind: 'warning', text: t(`${key}.notRedeemable`) }
    case 'already_used':
      return { kind: 'warning', text: t(`${key}.alreadyUsed`) }
    case 'cooldown':
      return {
        kind: 'warning',
        text: result.cooldown_until
          ? t(`${key}.cooldownUntil`, { time: formatTime(result.cooldown_until, 'short') })
          : t(`${key}.cooldown`)
      }
    case 'not_limited':
      return { kind: 'warning', text: t(`${key}.notLimited`) }
    case 'ineligible':
      return { kind: 'error', text: t(`${key}.ineligible`) }
    default:
      if (result.reason === 'upstream_unavailable') return { kind: 'warning', text: t(`${key}.unavailable`) }
      return { kind: 'warning', text: t(`${key}.unknown`) }
  }
}

// Refusals issued before any claim was sent: the next attempt is a new confirmation.
const preClaimRefusals = new Set(['CLAUDE_RESET_BUSY', 'CLAUDE_RESET_NOT_AVAILABLE', 'CLAUDE_RESET_UNRESOLVED', 'CLAUDE_RESET_UPSTREAM_UNAVAILABLE'])

function errorText(e: unknown): string {
  const err = e as { reason?: string; message?: string }
  switch (err?.reason) {
    case 'CLAUDE_RESET_UNRESOLVED': return t('admin.accounts.claudeResetCredits.outcome.unknown')
    case 'CLAUDE_RESET_BUSY': return t('admin.accounts.claudeResetCredits.outcome.busy')
    case 'CLAUDE_RESET_NOT_AVAILABLE': return t('admin.accounts.claudeResetCredits.outcome.notAvailable')
    case 'CLAUDE_RESET_UPSTREAM_UNAVAILABLE': return t('admin.accounts.claudeResetCredits.outcome.unavailable')
    case 'IDEMPOTENCY_IN_PROGRESS': return t('admin.accounts.claudeResetCredits.outcome.inProgress')
    case 'IDEMPOTENCY_RETRY_BACKOFF': return t('admin.accounts.claudeResetCredits.outcome.retryBackoff')
    default: return err?.message || t('admin.accounts.claudeResetCredits.outcome.failed')
  }
}

async function confirmRedeem() {
  if (!showRedeemConfirm.value) return
  showRedeemConfirm.value = false
  if (redemptionBusy.value || loading.value || !canRedeem.value) return
  const accountID = props.account.id
  const cellLogin = isCellLogin.value
  const bindingGeneration = props.account.cell_quota_snapshot?.account_binding_generation
  const current = generation
  const key = (cellLogin ? cellRedemption.value?.key : pendingKey) ?? newOperationKey(accountID)
  if (cellLogin) cellRedemptions.set(accountID, { key, inFlight: true })
  else pendingKey = key
  redeeming.value = true
  lastRedeemFeedback.value = null
  let uncertain = true
  let resultForRemount: ClaudeResetOutcome | undefined
  try {
    const result = await redeemClaudeResetCredit(accountID, key)
    uncertain = result.outcome === 'unknown'
    if (current !== generation) {
      if (cellLogin && !uncertain) resultForRemount = result
      return
    }
    pendingKey = null
    if (!cellLogin || !uncertain) lastRedeemFeedback.value = outcomeFeedback(result)
    redeeming.value = false
    emit('redeemed', result)
    await refresh()
  } catch (e) {
    // Transport or unknown errors keep the key so a retry replays server-side.
    const reason = (e as { reason?: string })?.reason ?? ''
    uncertain = !preClaimRefusals.has(reason) || (cellLogin && reason === 'CLAUDE_RESET_UNRESOLVED')
    if (current !== generation) return
    if (!uncertain) pendingKey = null
    if (!cellLogin || !uncertain) lastRedeemFeedback.value = { kind: 'error', text: errorText(e) }
  } finally {
    if (cellLogin) {
      if (uncertain) cellRedemptions.set(accountID, { key, inFlight: false })
      else if (resultForRemount) cellRedemptions.set(accountID, { key, inFlight: false, settled: { result: resultForRemount, bindingGeneration } })
      else cellRedemptions.delete(accountID)
    }
    if (current === generation) redeeming.value = false
  }
}

async function refresh() {
  if (loading.value || redeeming.value) return
  const current = ++generation
  loading.value = true
  error.value = false
  try {
    const result = await getClaudeResetCredits(props.account.id)
    if (current === generation) queriedStatus.value = result
  } catch {
    if (current === generation) { error.value = true; queriedStatus.value = null }
  } finally {
    if (current === generation) loading.value = false
  }
}

watch(cellRedemption, (operation) => {
  if (!operation?.settled) return
  cellRedemptions.delete(props.account.id)
  const { result, bindingGeneration } = operation.settled
  if (bindingGeneration !== props.account.cell_quota_snapshot?.account_binding_generation) return
  lastRedeemFeedback.value = outcomeFeedback(result)
  emit('redeemed', result)
  void refresh()
}, { immediate: true })
</script>
