<script setup lang="ts">
const enabled = defineModel<boolean>('enabled', { required: true })
const cell = defineModel<string>('cell', { required: true })
</script>

<template>
  <div class="space-y-2 border-t border-gray-200 pt-4 dark:border-dark-600">
    <label class="input-label"><input v-model="enabled" type="checkbox" data-testid="tool-gateway-mode" /> ToolGateway</label>
    <label v-if="enabled" class="input-label">Cell ID
      <input v-model.trim="cell" required class="input" data-testid="tool-gateway-cell" />
    </label>
  </div>
</template>
