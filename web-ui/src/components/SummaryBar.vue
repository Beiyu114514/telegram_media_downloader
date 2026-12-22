<script setup lang="ts">
import { computed } from 'vue'
import {
  Activity,
  CircleAlert,
  CircleCheck,
  Download,
  MessageSquare,
} from '@lucide/vue'
import { Badge } from '@/components/ui/badge'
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
import SpeedChart from './SpeedChart.vue'

const { summary, speedSamples } = useDownloadStore()

const paused = computed(() => summary.value?.state === 'paused')

const downloadingDownloaded = computed(() => {
  const current = summary.value
  if (!current) return 0
  return current.downloading_downloaded_bytes ?? current.active_downloaded_bytes
})

const downloadingTotal = computed(() => {
  const current = summary.value
  if (!current) return 0
  return current.downloading_total_bytes ?? current.active_total_bytes
})

const pausedTotal = computed(() => summary.value?.paused_total_bytes ?? 0)
const pausedDownloaded = computed(() => summary.value?.paused_downloaded_bytes ?? 0)

const completedDownloaded = computed(() => {
  const current = summary.value
  if (!current) return 0
  return current.completed_downloaded_bytes ?? current.total_downloaded_bytes
})

const byteProgressKnown = computed(() => {
  const current = summary.value
  if (!current) return false
  if (typeof current.byte_progress_known === 'boolean') {
    return current.byte_progress_known
  }
  return downloadingTotal.value > 0
})

const activeProgress = computed(() => {
  if (!byteProgressKnown.value || downloadingTotal.value <= 0) return 0
  return Math.min(100, (downloadingDownloaded.value / downloadingTotal.value) * 100)
})

const progressLabel = computed(() => {
  const current = summary.value
  if (!current) return '—'
  if (current.active_count > 0 && !byteProgressKnown.value) {
    return t('summary.progress_unknown')
  }
  return formatPercent(activeProgress.value)
})

const failedSkipped = computed(() => {
  const current = summary.value
  if (!current) return '—'
  return `${current.failed_count} / ${current.skipped_count}`
})

const chatsRunning = computed(() => summary.value?.chat_counts?.running ?? 0)
const queuedTotal = computed(() => summary.value?.queued_count ?? 0)
const chatsTotal = computed(() => summary.value?.chat_counts?.total ?? 0)
const botListenCount = computed(() => summary.value?.bot_counts?.listen_count ?? 0)
const botReady = computed(() => Boolean(summary.value?.bot_counts?.ready))
</script>

<template>
  <section class="grid gap-4 lg:grid-cols-12">
    <Card class="lg:col-span-7 gap-3 py-4">
      <CardHeader class="flex flex-row items-start justify-between gap-3 px-5 py-0">
        <div class="space-y-1">
          <CardDescription class="flex items-center gap-1.5">
            <Activity class="size-3.5" />
            {{ t('overview.throughput') }}
          </CardDescription>
          <CardTitle class="font-mono text-3xl font-semibold tabular-nums">
            {{ formatSpeed(summary?.speed_bps ?? 0) }}
          </CardTitle>
        </div>
        <Badge :variant="paused ? 'outline' : 'secondary'" class="gap-1.5 font-normal">
          <span
            class="size-1.5 rounded-full"
            :class="paused ? 'bg-amber-500' : 'bg-emerald-500'"
          />
          {{ paused ? t('summary.paused') : t('summary.running') }}
        </Badge>
      </CardHeader>

      <CardContent class="flex flex-col gap-3 px-5 py-0">
        <SpeedChart :samples="speedSamples" :paused="paused" />
        <div class="space-y-1.5">
          <div class="flex items-center justify-between text-xs text-muted-foreground tabular-nums">
            <span>
              {{ t('summary.progress') }} ·
              {{ progressLabel }}
            </span>
            <span class="font-mono">
              {{ formatBytes(downloadingDownloaded) }} /
              {{ formatBytes(downloadingTotal) }}
            </span>
          </div>
          <Progress :model-value="activeProgress" class="h-1.5" />
          <div
            v-if="pausedTotal > 0"
            class="text-right font-mono text-[11px] text-muted-foreground tabular-nums"
          >
            {{
              t('summary.paused_bytes_note', {
                down: formatBytes(pausedDownloaded),
                total: formatBytes(pausedTotal),
              })
            }}
          </div>
        </div>
      </CardContent>
    </Card>

    <div class="grid grid-cols-2 gap-4 lg:col-span-5">
      <Card class="gap-2 py-4">
        <CardHeader class="gap-1 px-4 py-0">
          <CardDescription class="flex items-center gap-1.5">
            <Download class="size-3.5" />
            {{ t('summary.active') }}
          </CardDescription>
          <CardTitle class="text-2xl font-semibold tabular-nums">
            {{ summary?.active_count ?? '—' }}
          </CardTitle>
        </CardHeader>
        <CardContent class="px-4 py-0 text-xs text-muted-foreground tabular-nums">
          <template v-if="paused">{{ t('summary.paused') }}</template>
          <template v-else-if="queuedTotal > 0">{{ t('summary.queued_note', { count: queuedTotal }) }}</template>
          <template v-else>{{ t('summary.active_note') }}</template>
        </CardContent>
      </Card>

      <Card class="gap-2 py-4">
        <CardHeader class="gap-1 px-4 py-0">
          <CardDescription class="flex items-center gap-1.5">
            <CircleCheck class="size-3.5" />
            {{ t('summary.completed') }}
          </CardDescription>
          <CardTitle class="text-2xl font-semibold tabular-nums">
            {{ summary?.completed_count ?? '—' }}
          </CardTitle>
        </CardHeader>
        <CardContent class="px-4 py-0 text-xs text-muted-foreground tabular-nums">
          {{ formatBytes(completedDownloaded) }}
        </CardContent>
      </Card>

      <Card class="gap-2 py-4">
        <CardHeader class="gap-1 px-4 py-0">
          <CardDescription class="flex items-center gap-1.5">
            <CircleAlert class="size-3.5" />
            {{ t('overview.failed_skipped') }}
          </CardDescription>
          <CardTitle class="font-mono text-2xl font-semibold tabular-nums">
            {{ failedSkipped }}
          </CardTitle>
        </CardHeader>
        <CardContent class="px-4 py-0 text-xs text-muted-foreground tabular-nums">
          <div class="flex flex-wrap items-center gap-x-1.5 gap-y-0.5">
            <span class="whitespace-nowrap">{{ t('overview.bot_rules') }} {{ botListenCount }}</span>
            <span aria-hidden="true">·</span>
            <span class="whitespace-nowrap">{{ botReady ? t('overview.bot_online') : t('overview.bot_offline') }}</span>
          </div>
        </CardContent>
      </Card>

      <Card class="gap-2 py-4">
        <CardHeader class="gap-1 px-4 py-0">
          <CardDescription class="flex items-center gap-1.5">
            <MessageSquare class="size-3.5" />
            {{ t('overview.chats_active') }}
          </CardDescription>
          <CardTitle class="text-2xl font-semibold tabular-nums">
            {{ chatsRunning }}
          </CardTitle>
        </CardHeader>
        <CardContent class="px-4 py-0 text-xs text-muted-foreground tabular-nums">
          {{ t('overview.chats_total', { total: chatsTotal }) }}
        </CardContent>
      </Card>
    </div>
  </section>
</template>
