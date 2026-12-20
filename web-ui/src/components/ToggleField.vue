<script setup lang="ts">
import { useId } from 'vue'
import { Badge } from '@/components/ui/badge'
import { Switch } from '@/components/ui/switch'
import { t } from '../i18n'

defineProps<{
  modelValue: boolean
  label: string
  hint?: string
  restart?: boolean
}>()

const emit = defineEmits<{
  'update:modelValue': [value: boolean]
}>()

const fieldId = useId()

function onUpdate(value: boolean): void {
  emit('update:modelValue', value)
}
</script>

<template>
  <div class="flex items-center justify-between gap-4 rounded-lg border px-4 py-3">
    <label :for="fieldId" class="flex min-w-0 flex-1 cursor-pointer flex-col gap-1">
      <span class="flex flex-wrap items-center gap-2 text-sm font-medium">
        {{ label }}
        <Badge v-if="restart" variant="secondary" class="h-5 text-[10px] font-normal">
          {{ t('config.restart_badge') }}
        </Badge>
      </span>
      <span v-if="hint" class="text-xs text-muted-foreground">{{ hint }}</span>
    </label>
    <Switch
      :id="fieldId"
      :model-value="modelValue"
      @update:model-value="onUpdate"
    />
  </div>
</template>
