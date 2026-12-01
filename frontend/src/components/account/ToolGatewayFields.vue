<script lang="ts">
export function resolveToolGatewayCellId(explicitCell: string, seed = ''): string {
  const trimmed = explicitCell.trim()
  if (trimmed) return trimmed
  const raw = seed.trim() || 'default'
  let h1 = 0x811c9dc5
  let h2 = 0xcbf29ce4
  for (let i = 0; i < raw.length; i++) {
    const ch = raw.charCodeAt(i)
    h1 = Math.imul(h1 ^ ch, 0x01000193) >>> 0
    h2 = Math.imul(h2 ^ (ch + i), 0x01000193) >>> 0
  }
  return `auto-${h1.toString(16).padStart(8, '0')}${h2.toString(16).slice(0, 4)}`
}
</script>

<script setup lang="ts">
const enabled = defineModel<boolean>('enabled', { required: true })
const cell = defineModel<string>('cell', { required: true })
</script>

<template>
  <div class="space-y-2 border-t border-gray-200 pt-4 dark:border-dark-600">
    <label class="input-label">
      <input v-model="enabled" type="checkbox" data-testid="tool-gateway-mode" /> ToolGateway
    </label>
    <template v-if="enabled">
      <p class="text-xs text-gray-500 dark:text-gray-400">
        提示：推荐直接在 AGW 节点后台开启「商业网关联动」自动创建与上下线账号，免去手填参数。手动添加时下方 Cell ID 可留空，系统将按密钥指纹自动绑定。
      </p>
      <label class="input-label"
        >Cell ID（选填，留空自动绑定）
        <input
          v-model.trim="cell"
          placeholder="例如 cell-01（留空自动生成）"
          class="input"
          data-testid="tool-gateway-cell"
        />
      </label>
    </template>
  </div>
</template>
