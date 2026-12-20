<script setup lang="ts">
import { computed } from 'vue'
import { Activity, CircleCheck, Download, Gauge } from '@lucide/vue'
import {
  Card,
  CardContent,
  CardDescription,
  CardHeader,
  CardTitle,
} from '@/components/ui/card'
import { Progress } from '@/components/ui/progress'
import { t } from '../i18n'
import { useDownloadStore } from '../stores/downloads'
import { formatBytes, formatPercent, formatSpeed } from '../utils/format'

const { summary } = useDownloadStore()

const paused = computed(() => summary.value?.state === 'paused')

const activeProgress = computed(() => {
  const current = summary.value
  if (!current || current.active_total_bytes <= 0) return 0
  return Math.min(
    100,
    (current.active_downloaded_bytes / current.active_total_bytes) * 100,
  )
})

const activeNote = computed(() => {
  const current = summary.value
  if (!current) return ''
  if (current.failed_count > 0) {
    return `${t('summary.failed')}: ${current.failed_count}`
  }
  return t('summary.active_note')
})
</script>

<template>
  <section class="grid gap-4 sm:grid-cols-2 lg:grid-cols-4" aria-live="polite">
    <Card>
      <CardHeader class="gap-1">
        <CardDescription class="flex items-center gap-2">
          <Download class="size-4" />
          {{ t('summary.active') }}
        </CardDescription>
        <CardTitle class="text-2xl font-semibold tabular-nums">
          {{ summary?.active_count ?? '—' }}
        </CardTitle>
      </CardHeader>
      <CardContent class="text-xs text-muted-foreground">
        {{ paused ? t('summary.paused') : activeNote }}
      </CardContent>
    </Card>

    <Card>
      <CardHeader class="gap-1">
        <CardDescription class="flex items-center gap-2">
          <CircleCheck class="size-4" />
          {{ t('summary.completed') }}
        </CardDescription>
        <CardTitle class="text-2xl font-semibold tabular-nums">
          {{ summary?.completed_count ?? '—' }}
        </CardTitle>
      </CardHeader>
      <CardContent class="text-xs text-muted-foreground">
        {{ t('summary.completed_note') }} ·
        {{ formatBytes(summary?.total_downloaded_bytes ?? 0) }}
      </CardContent>
    </Card>

    <Card>
      <CardHeader class="gap-1">
        <CardDescription class="flex items-center gap-2">
          <Activity class="size-4" />
          {{ t('summary.speed') }}
        </CardDescription>
        <CardTitle class="font-mono text-2xl font-semibold">
          {{ formatSpeed(summary?.speed_bps ?? 0) }}
        </CardTitle>
      </CardHeader>
      <CardContent class="text-xs text-muted-foreground">
        {{ paused ? t('summary.speed_note_paused') : t('summary.speed_note_live') }}
      </CardContent>
    </Card>

    <Card>
      <CardHeader class="gap-1">
        <CardDescription class="flex items-center gap-2">
          <Gauge class="size-4" />
          {{ t('summary.progress') }}
        </CardDescription>
        <CardTitle class="text-2xl font-semibold tabular-nums">
          {{ formatPercent(activeProgress) }}
        </CardTitle>
      </CardHeader>
      <CardContent class="flex flex-col gap-2">
        <Progress :model-value="activeProgress" />
        <div class="font-mono text-xs text-muted-foreground">
          {{ formatBytes(summary?.active_downloaded_bytes ?? 0) }} /
          {{ formatBytes(summary?.active_total_bytes ?? 0) }}
        </div>
      </CardContent>
    </Card>
  </section>
</template>
