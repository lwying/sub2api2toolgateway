<template>
  <BaseDialog
    :show="show"
    :title="t('admin.accounts.toolGatewayImport.title')"
    width="normal"
    close-on-click-outside
    @close="handleClose"
  >
    <div v-if="!result" class="space-y-4">
      <p class="text-sm text-gray-600 dark:text-dark-300">
        {{ t('admin.accounts.toolGatewayImport.description') }}
      </p>
      <div
        class="rounded-lg border border-amber-200 bg-amber-50 p-3 text-xs text-amber-700 dark:border-amber-800 dark:bg-amber-900/20 dark:text-amber-300"
      >
        {{ t('admin.accounts.toolGatewayImport.admissionNotice') }}
      </div>

      <div>
        <label for="tg-target-group" class="input-label">
          {{ t('admin.accounts.toolGatewayImport.targetGroupLabel') }}
        </label>
        <select
          id="tg-target-group"
          v-model="selectedGroupId"
          class="input"
        >
          <option value="">{{ t('admin.accounts.toolGatewayImport.usePayloadGroup') }}</option>
          <option
            v-for="g in anthropicGroups"
            :key="g.id"
            :value="String(g.id)"
          >
            #{{ g.id }} — {{ g.name }}
          </option>
        </select>
        <p class="mt-1 text-xs text-gray-500 dark:text-dark-400">
          {{ t('admin.accounts.toolGatewayImport.targetGroupHint') }}
        </p>
      </div>

      <div>
        <div class="mb-1 flex items-center justify-between">
          <label for="tg-json-input" class="input-label !mb-0">
            {{ t('admin.accounts.toolGatewayImport.jsonLabel') }}
          </label>
          <label
            class="cursor-pointer rounded-md border border-gray-200 px-2.5 py-1 text-xs font-medium text-gray-700 hover:bg-gray-50 dark:border-dark-600 dark:text-dark-200 dark:hover:bg-dark-700"
          >
            {{ t('admin.accounts.toolGatewayImport.uploadFile') }}
            <input
              type="file"
              accept=".json,application/json"
              class="hidden"
              @change="handleFileChange"
            />
          </label>
        </div>
        <textarea
          id="tg-json-input"
          v-model="rawJson"
          rows="9"
          class="input font-mono text-xs"
          :placeholder="t('admin.accounts.toolGatewayImport.jsonPlaceholder')"
        />
      </div>

      <div
        v-if="parsedSummary"
        class="rounded-lg bg-emerald-50 px-3 py-2 text-xs text-emerald-700 dark:bg-emerald-900/20 dark:text-emerald-300"
      >
        {{
          t('admin.accounts.toolGatewayImport.previewSummary', {
            node: parsedSummary.node_id,
            url: parsedSummary.ingress_base_url,
            count: parsedSummary.cells.length
          })
        }}
      </div>
      <div
        v-if="validationError"
        class="rounded-lg bg-red-50 px-3 py-2 text-xs text-red-600 dark:bg-red-900/20 dark:text-red-400"
      >
        {{ validationError }}
      </div>
    </div>

    <div v-else class="space-y-4">
      <div class="space-y-2 rounded-xl border border-gray-200 p-4 dark:border-dark-700">
        <div class="text-sm font-medium text-gray-900 dark:text-white">
          {{ t('admin.accounts.toolGatewayImport.resultTitle') }}
        </div>
        <div class="text-sm text-gray-700 dark:text-dark-300">
          {{ t('admin.accounts.toolGatewayImport.resultSummary', result) }}
        </div>
        <div class="mt-2 max-h-52 overflow-auto rounded-lg bg-gray-50 p-3 font-mono text-xs dark:bg-dark-800">
          <div
            v-for="item in result.items"
            :key="item.cell_id"
            class="flex items-center justify-between gap-2 py-0.5"
          >
            <span class="truncate">{{ item.cell_id }}{{ item.name ? ` (${item.name})` : '' }}</span>
            <span class="shrink-0">{{ item.action }} · schedulable={{ item.schedulable }}</span>
          </div>
        </div>
      </div>
    </div>

    <template #footer>
      <div class="flex justify-end gap-3">
        <template v-if="!result">
          <button
            type="button"
            class="btn btn-secondary"
            :disabled="submitting"
            @click="handleClose"
          >
            {{ t('common.cancel') }}
          </button>
          <button
            type="button"
            class="btn btn-primary"
            :disabled="submitting || !rawJson.trim()"
            @click="handleSubmit"
          >
            {{
              submitting
                ? t('admin.accounts.toolGatewayImport.submitting')
                : t('admin.accounts.toolGatewayImport.submit')
            }}
          </button>
        </template>
        <template v-else>
          <button type="button" class="btn btn-secondary" @click="handleClose">
            {{ t('common.close') }}
          </button>
        </template>
      </div>
    </template>
  </BaseDialog>
</template>

<script setup lang="ts">
import { computed, ref, watch } from 'vue'
import { useI18n } from 'vue-i18n'
import BaseDialog from '@/components/common/BaseDialog.vue'
import { adminAPI } from '@/api/admin'
import type { ToolGatewaySyncInput, ToolGatewaySyncResult } from '@/api/admin/accounts'
import { useAppStore } from '@/stores/app'
import { extractApiErrorMessage } from '@/utils/apiError'
import type { AdminGroup } from '@/types'

const props = defineProps<{
  show: boolean
  groups: AdminGroup[]
}>()

const emit = defineEmits<{
  (e: 'close'): void
  (e: 'synced'): void
}>()

const { t } = useI18n()
const appStore = useAppStore()

const rawJson = ref('')
const selectedGroupId = ref('')
const submitting = ref(false)
const validationError = ref('')
const result = ref<ToolGatewaySyncResult | null>(null)

const anthropicGroups = computed(() =>
  props.groups.filter((g) => g.platform === 'anthropic')
)

const parsedSummary = computed<ToolGatewaySyncInput | null>(() => {
  const trimmed = rawJson.value.trim()
  if (!trimmed) return null
  try {
    const parsed = JSON.parse(trimmed) as Partial<ToolGatewaySyncInput>
    if (
      typeof parsed?.node_id !== 'string' ||
      !parsed.node_id.trim() ||
      typeof parsed?.ingress_base_url !== 'string' ||
      !parsed.ingress_base_url.trim() ||
      !Array.isArray(parsed?.cells) ||
      parsed.cells.length === 0
    ) {
      return null
    }
    return {
      schema_version: typeof parsed.schema_version === 'number' ? parsed.schema_version : 1,
      node_id: parsed.node_id.trim(),
      ingress_base_url: parsed.ingress_base_url.trim(),
      target_group_id: typeof parsed.target_group_id === 'number' ? parsed.target_group_id : 0,
      cells: parsed.cells
    }
  } catch {
    return null
  }
})

watch(
  () => props.show,
  (open) => {
    if (open) {
      validationError.value = ''
      result.value = null
      if (!selectedGroupId.value && anthropicGroups.value.length === 1) {
        selectedGroupId.value = String(anthropicGroups.value[0].id)
      }
    }
  }
)

const handleFileChange = async (event: Event) => {
  const input = event.target as HTMLInputElement
  const file = input.files?.[0]
  if (!file) return
  rawJson.value = await file.text()
  validationError.value = ''
  input.value = ''
}

const handleSubmit = async () => {
  validationError.value = ''
  const parsed = parsedSummary.value
  if (!parsed) {
    validationError.value = t('admin.accounts.toolGatewayImport.invalidJson')
    return
  }
  const targetGroupId = selectedGroupId.value
    ? Number(selectedGroupId.value)
    : parsed.target_group_id
  if (!Number.isInteger(targetGroupId) || targetGroupId <= 0) {
    validationError.value = t('admin.accounts.toolGatewayImport.missingGroup')
    return
  }

  submitting.value = true
  try {
    const ids = new Set(parsed.cells.map((cell) => cell.cell_id.trim()))
    if (ids.size !== parsed.cells.length) {
      validationError.value = t('admin.accounts.toolGatewayImport.invalidJson')
      return
    }
    const combined: ToolGatewaySyncResult = {
      node_id: parsed.node_id, created: 0, updated: 0, skipped: 0, items: []
    }
    for (let i = 0; i < parsed.cells.length; i += 200) {
      const part = await adminAPI.accounts.syncToolGatewayCells({
        ...parsed, target_group_id: targetGroupId, cells: parsed.cells.slice(i, i + 200)
      })
      combined.created += part.created
      combined.updated += part.updated
      combined.skipped += part.skipped
      combined.items.push(...part.items)
    }
    result.value = combined
    const { created, updated, skipped } = combined
    if (skipped) appStore.showWarning(t('admin.accounts.toolGatewayImport.resultSummary', { created, updated, skipped }))
    else appStore.showSuccess(t('admin.accounts.toolGatewayImport.successToast', { created, updated }))
    emit('synced')
  } catch (err) {
    validationError.value = extractApiErrorMessage(err)
  } finally {
    submitting.value = false
  }
}

const handleClose = () => {
  if (submitting.value) return
  rawJson.value = ''
  validationError.value = ''
  result.value = null
  emit('close')
}
</script>
