<script setup lang="ts">
import { computed } from 'vue'
import { Progress } from '@/components/ui/progress'
import type { TaskStatus } from '../types/download'
import { formatPercent } from '../utils/format'

const props = defineProps<{
  value: number
  status: TaskStatus
}>()

const width = computed(() => {
  if (!Number.isFinite(props.value)) return 0
  return Math.min(100, Math.max(0, props.value))
})

const indicatorClass = computed(() => {
  switch (props.status) {
    case 'paused':
      return '[&>[data-slot=progress-indicator]]:bg-amber-500'
    case 'completed':
      return '[&>[data-slot=progress-indicator]]:bg-emerald-500'
    case 'failed':
      return '[&>[data-slot=progress-indicator]]:bg-destructive'
    case 'skipped':
      return '[&>[data-slot=progress-indicator]]:bg-muted-foreground'
    default:
      return '[&>[data-slot=progress-indicator]]:bg-primary'
  }
})
</script>

<template>
  <div class="flex items-center gap-2">
    <Progress :model-value="width" class="h-1.5 flex-1" :class="indicatorClass" />
    <span class="w-11 text-right font-mono text-xs tabular-nums text-muted-foreground">
      {{ formatPercent(value) }}
    </span>
  </div>
</template>
