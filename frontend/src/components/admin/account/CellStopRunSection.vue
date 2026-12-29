<template>
  <details class="rounded border border-gray-200 p-3 text-xs dark:border-dark-600">
    <summary class="cursor-pointer font-medium">
      {{ t('admin.accounts.toolGatewayCell.fleetControl.stopRun') }}
    </summary>
    <div class="mt-2 space-y-2">
      <div v-if="targets && targets.length > 0" class="space-y-1.5">
        <div
          v-for="(target, idx) in targets"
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
        @click="onSubmit"
      >
        {{ t('admin.accounts.toolGatewayCell.fleetControl.stopRunSubmit') }}
      </button>
    </div>
  </details>
</template>

<script setup lang="ts">
import { reactive, watch } from 'vue'
import { useI18n } from 'vue-i18n'
import type { ActiveRunTarget, StopRunPayload } from '@/api/admin/cellControl'
import { formatDurationMs, validateStopRunForm } from '@/utils/cellControlHelpers'

const props = defineProps<{
  targets?: ActiveRunTarget[]
  busy: boolean
  writesBlocked: boolean
  resetKey: string
  successSeq: number
}>()

const emit = defineEmits<{
  (e: 'submit', payload: StopRunPayload): void
  (e: 'validation-error', message: string): void
}>()

const { t } = useI18n()

const stopForm = reactive<StopRunPayload>({
  scope: { tenant: '', runtime: '', session: '', agent: '', branch: '' },
  owner: '',
  incarnation: '',
  run: '',
  fence: 1,
  generation: '',
  operation_id: '',
})

function nextStopOperationId(): string {
  return `stop-${Date.now()}-${Math.random().toString(36).slice(2, 8)}`
}

function resetStopForm() {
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
  stopForm.operation_id = nextStopOperationId()
}

function onSubmit() {
  if (props.writesBlocked || props.busy) return
  const vErr = validateStopRunForm(stopForm)
  if (vErr) {
    emit('validation-error', vErr)
    return
  }
  emit('submit', {
    scope: { ...stopForm.scope },
    owner: stopForm.owner,
    incarnation: stopForm.incarnation,
    run: stopForm.run,
    fence: stopForm.fence,
    generation: stopForm.generation,
    operation_id: stopForm.operation_id,
  })
}

watch(
  () => props.resetKey,
  () => {
    resetStopForm()
  }
)

watch(
  () => props.successSeq,
  (next, prev) => {
    if (next > prev) {
      let rotated = nextStopOperationId()
      if (rotated === stopForm.operation_id) {
        rotated = `${rotated}-r${next}`
      }
      stopForm.operation_id = rotated
    }
  }
)
</script>
