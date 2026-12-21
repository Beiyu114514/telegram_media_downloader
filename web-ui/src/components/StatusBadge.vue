<script setup lang="ts">
import { computed } from 'vue'
import { Badge } from '@/components/ui/badge'
import { t } from '../i18n'
import type { TaskStatus } from '../types/download'

const props = defineProps<{
  status: TaskStatus
}>()

const variant = computed(() => {
  if (props.status === 'failed') return 'destructive' as const
  if (props.status === 'skipped') return 'outline' as const
  return 'secondary' as const
})

const dotClass = computed(() => {
  switch (props.status) {
    case 'downloading':
      return 'animate-pulse bg-blue-500'
    case 'pending':
      return 'bg-muted-foreground/70'
    case 'paused':
      return 'bg-amber-500'
    case 'completed':
      return 'bg-emerald-500'
    case 'failed':
      return 'bg-destructive'
    default:
      return 'bg-muted-foreground'
  }
})
</script>

<template>
  <Badge :variant="variant" class="gap-1.5 font-medium">
    <span class="size-1.5 rounded-full" :class="dotClass" />
    {{ t(`status.${status}`) }}
  </Badge>
</template>
