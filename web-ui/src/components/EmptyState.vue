<script setup lang="ts">
import { computed } from 'vue'
import { CircleCheck, Clock, CloudDownload, SearchX } from '@lucide/vue'
import { t } from '../i18n'

const props = defineProps<{
  kind: 'active' | 'queued' | 'done' | 'search'
}>()

const icon = computed(() => {
  if (props.kind === 'done') return CircleCheck
  if (props.kind === 'queued') return Clock
  if (props.kind === 'search') return SearchX
  return CloudDownload
})

const title = computed(() => t(`empty.${props.kind}.title`))
const detail = computed(() => t(`empty.${props.kind}.detail`))
</script>

<template>
  <div class="flex flex-col items-center justify-center gap-2 px-4 py-16 text-center">
    <div class="flex size-12 items-center justify-center rounded-lg border bg-muted text-muted-foreground">
      <component :is="icon" class="size-5" />
    </div>
    <h3 class="mt-2 text-sm font-medium">{{ title }}</h3>
    <p class="max-w-xs text-sm text-muted-foreground">{{ detail }}</p>
  </div>
</template>
