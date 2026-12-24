<script setup lang="ts">
import { computed, nextTick, onBeforeUnmount, ref, shallowRef, watch } from 'vue'
import {
  ArrowDownToLine,
  Check,
  Copy,
  Pause,
  Play,
  Search,
  Trash2,
  TriangleExclamationPoint,
} from '@lucide/vue'
import { Alert, AlertDescription } from '@/components/ui/alert'
import { Badge } from '@/components/ui/badge'
import { Button } from '@/components/ui/button'
import { Input } from '@/components/ui/input'
import { clearLogs, ApiError, triggerUnauthorized } from '../api/client'
import { createLogStream, type StreamHandle, type StreamStatus } from '../api/events'
import { t } from '../i18n'
import type { LogEntry, LogsResponse } from '../types/diagnostics'
import { copyToClipboard } from '../utils/clipboard'
import ConfigSection from './ConfigSection.vue'

const props = defineProps<{
  active: boolean
}>()

const MAX_RENDERED_LINES = 1000

const entries = shallowRef<LogEntry[]>([])
const latestId = ref(0)
const bufferedCount = ref(0)
const maxBufferSize = ref(1000)
const droppedNotice = ref(false)
const paused = ref(false)
const autoScroll = ref(true)
const levelFilter = ref('')
const queryInput = ref('')
const activeQuery = ref('')
const streamStatus = ref<StreamStatus>('closed')
const clearing = ref(false)
const copied = ref(false)
const errorMsg = ref('')
const viewportRef = ref<HTMLElement | null>(null)
const showJumpBottom = ref(false)

let streamHandle: StreamHandle | null = null
let queryTimer: ReturnType<typeof setTimeout> | null = null
let copiedTimer: ReturnType<typeof setTimeout> | null = null

function closeStream(): void {
  if (streamHandle) {
    streamHandle.close()
    streamHandle = null
  }
}

function clearTimers(): void {
  if (queryTimer !== null) {
    clearTimeout(queryTimer)
    queryTimer = null
  }
  if (copiedTimer !== null) {
    clearTimeout(copiedTimer)
    copiedTimer = null
  }
}

function scrollToBottom(): void {
  const el = viewportRef.value
  if (!el) return
  el.scrollTop = el.scrollHeight
  showJumpBottom.value = false
}

function handleViewportScroll(): void {
  const el = viewportRef.value
  if (!el) return
  const distanceFromBottom = el.scrollHeight - el.scrollTop - el.clientHeight
  showJumpBottom.value = distanceFromBottom > 48
}

function appendBatch(batch: LogsResponse): void {
  bufferedCount.value = batch.buffered
  maxBufferSize.value = batch.max_size || 1000
  if (batch.dropped) {
    droppedNotice.value = true
  }
  if (batch.latest_id > latestId.value) {
    latestId.value = batch.latest_id
  }
  if (!batch.items.length) return

  const seen = new Set(entries.value.map((item) => item.id))
  const next = [...entries.value]
  for (const item of batch.items) {
    if (!seen.has(item.id)) {
      next.push(item)
    }
  }
  entries.value =
    next.length > MAX_RENDERED_LINES
      ? next.slice(next.length - MAX_RENDERED_LINES)
      : next

  if (autoScroll.value) {
    void nextTick(() => scrollToBottom())
  } else {
    showJumpBottom.value = true
  }
}

function openStream(resetList = false): void {
  closeStream()
  if (!props.active || paused.value) return
  errorMsg.value = ''
  if (resetList) {
    entries.value = []
    latestId.value = 0
    droppedNotice.value = false
  }
  streamHandle = createLogStream({
    afterId: resetList ? 0 : latestId.value,
    level: levelFilter.value || undefined,
    query: activeQuery.value || undefined,
    onBatch: appendBatch,
    onUnauthorized: () => triggerUnauthorized(),
    onStatus: (status) => {
      streamStatus.value = status
    },
  })
}

function togglePause(): void {
  paused.value = !paused.value
  if (paused.value) {
    closeStream()
  } else {
    openStream(false)
  }
}

function toggleAutoScroll(): void {
  autoScroll.value = !autoScroll.value
  if (autoScroll.value) {
    void nextTick(() => scrollToBottom())
  }
}

async function handleClear(): Promise<void> {
  if (clearing.value) return
  clearing.value = true
  errorMsg.value = ''
  try {
    const res = await clearLogs()
    entries.value = []
    latestId.value = res.latest_id
    bufferedCount.value = res.buffered
    maxBufferSize.value = res.max_size
    droppedNotice.value = false
  } catch (err) {
    if (!(err instanceof ApiError && err.status === 401)) {
      errorMsg.value =
        err instanceof ApiError && err.status === 403 && err.code === 'auth_required'
          ? t('error.remote_auth_required')
          : t('logs.load_error')
    }
  } finally {
    clearing.value = false
  }
}

async function handleCopy(): Promise<void> {
  const text = entries.value
    .map((item) => `${item.ts} | ${item.level.padEnd(8)} | ${item.source} - ${item.message}`)
    .join('\n')
  const ok = await copyToClipboard(text)
  if (!ok) return
  copied.value = true
  if (copiedTimer !== null) clearTimeout(copiedTimer)
  copiedTimer = setTimeout(() => {
    copied.value = false
    copiedTimer = null
  }, 2000)
}

watch(queryInput, (val) => {
  if (queryTimer !== null) clearTimeout(queryTimer)
  queryTimer = setTimeout(() => {
    activeQuery.value = val.trim()
  }, 250)
})

watch([levelFilter, activeQuery], () => {
  if (props.active && !paused.value) {
    openStream(true)
  } else {
    entries.value = []
    latestId.value = 0
  }
})

watch(
  () => props.active,
  (isActive) => {
    if (isActive && !paused.value) {
      openStream(entries.value.length === 0)
    } else {
      closeStream()
      clearTimers()
      if (!isActive) {
        entries.value = []
        latestId.value = 0
        droppedNotice.value = false
      }
    }
  },
  { immediate: true },
)

onBeforeUnmount(() => {
  closeStream()
  clearTimers()
})

const statusBadge = computed(() => {
  if (paused.value) {
    return {
      label: t('logs.paused'),
      dotClass: 'bg-amber-500',
      variant: 'outline' as const,
    }
  }
  if (streamStatus.value === 'connected') {
    return {
      label: t('logs.live'),
      dotClass: 'bg-emerald-500 animate-pulse',
      variant: 'secondary' as const,
    }
  }
  if (streamStatus.value === 'reconnecting') {
    return {
      label: t('logs.reconnecting'),
      dotClass: 'bg-amber-500',
      variant: 'outline' as const,
    }
  }
  return {
    label: t('logs.connecting'),
    dotClass: 'bg-zinc-400',
    variant: 'outline' as const,
  }
})

function levelColorClass(level: string): string {
  switch (level) {
    case 'DEBUG':
      return 'text-zinc-400'
    case 'SUCCESS':
      return 'text-emerald-400'
    case 'WARNING':
      return 'text-amber-300'
    case 'ERROR':
    case 'CRITICAL':
      return 'text-rose-400'
    default:
      return 'text-sky-300'
  }
}
</script>

<template>
  <ConfigSection
    :title="t('config.section_logs')"
    :description="t('config.section_logs_desc')"
  >
    <!-- Controls bar -->
    <div class="flex flex-wrap items-center gap-2">
      <Badge :variant="statusBadge.variant" class="gap-1.5 font-normal">
        <span class="size-1.5 rounded-full" :class="statusBadge.dotClass" />
        {{ statusBadge.label }}
      </Badge>

      <Button
        :variant="paused ? 'default' : 'outline'"
        size="xs"
        type="button"
        class="gap-1.5"
        data-testid="logs-toggle-pause"
        @click="togglePause"
      >
        <Play v-if="paused" class="size-3.5" />
        <Pause v-else class="size-3.5" />
        {{ paused ? t('logs.resume') : t('logs.pause') }}
      </Button>

      <select
        v-model="levelFilter"
        data-testid="logs-level-select"
        class="h-7 rounded-md border bg-background px-2 text-xs"
        :aria-label="t('logs.level_all')"
      >
        <option value="">{{ t('logs.level_all') }}</option>
        <option value="DEBUG">DEBUG</option>
        <option value="INFO">INFO</option>
        <option value="SUCCESS">SUCCESS</option>
        <option value="WARNING">WARNING</option>
        <option value="ERROR">ERROR</option>
        <option value="CRITICAL">CRITICAL</option>
      </select>

      <div class="relative min-w-[160px] flex-1">
        <Search
          class="pointer-events-none absolute left-2.5 top-1/2 size-3.5 -translate-y-1/2 text-muted-foreground"
        />
        <Input
          v-model="queryInput"
          data-testid="logs-search-input"
          class="h-7 pl-8 text-xs font-mono"
          :placeholder="t('logs.search_placeholder')"
          spellcheck="false"
        />
      </div>

      <Button
        :variant="autoScroll ? 'secondary' : 'outline'"
        size="xs"
        type="button"
        class="gap-1.5"
        data-testid="logs-toggle-autoscroll"
        @click="toggleAutoScroll"
      >
        <ArrowDownToLine class="size-3.5" />
        {{ t('logs.auto_scroll') }}
      </Button>

      <Button
        variant="outline"
        size="xs"
        type="button"
        class="gap-1.5"
        :disabled="!entries.length"
        @click="handleCopy"
      >
        <Check v-if="copied" class="size-3.5 text-emerald-500" />
        <Copy v-else class="size-3.5" />
        {{ copied ? t('logs.copied') : t('logs.copy') }}
      </Button>

      <Button
        variant="outline"
        size="xs"
        type="button"
        class="gap-1.5"
        :disabled="clearing"
        data-testid="logs-clear-button"
        @click="handleClear"
      >
        <Trash2 class="size-3.5" />
        {{ t('logs.clear') }}
      </Button>
    </div>

    <Alert v-if="errorMsg" variant="destructive">
      <TriangleExclamationPoint class="size-4" />
      <AlertDescription>{{ errorMsg }}</AlertDescription>
    </Alert>

    <div
      class="flex flex-wrap items-center justify-between gap-2 text-xs text-muted-foreground tabular-nums"
    >
      <span>
        {{ t('logs.buffer_info', { count: bufferedCount, max: maxBufferSize }) }}
      </span>
      <span v-if="droppedNotice" class="text-amber-600 dark:text-amber-400">
        {{ t('logs.dropped_notice') }}
      </span>
    </div>

    <!-- Terminal log viewport -->
    <div class="relative">
      <div
        ref="viewportRef"
        data-testid="logs-viewport"
        class="max-h-[480px] min-h-[280px] overflow-auto rounded-lg border bg-zinc-950 p-3 font-mono text-[11px] leading-relaxed text-zinc-100"
        @scroll="handleViewportScroll"
      >
        <div
          v-if="!entries.length"
          class="flex h-[240px] items-center justify-center text-xs text-zinc-400"
        >
          {{ t('logs.empty') }}
        </div>
        <div
          v-for="entry in entries"
          :key="entry.id"
          class="whitespace-pre-wrap break-words rounded px-1.5 py-0.5 hover:bg-white/5"
        >
          <span class="mr-2 text-zinc-500 tabular-nums">{{ entry.ts }}</span>
          <span
            class="mr-2 inline-block w-[62px] font-semibold"
            :class="levelColorClass(entry.level)"
          >
            {{ entry.level }}
          </span>
          <span v-if="entry.source" class="mr-2 text-zinc-400">
            {{ entry.source }}
          </span>
          <span class="text-zinc-100">{{ entry.message }}</span>
        </div>
      </div>

      <Button
        v-if="showJumpBottom"
        size="xs"
        variant="secondary"
        type="button"
        class="absolute bottom-3 right-3 gap-1 shadow-md"
        @click="scrollToBottom"
      >
        <ArrowDownToLine class="size-3.5" />
        {{ t('logs.scroll_bottom') }}
      </Button>
    </div>
  </ConfigSection>
</template>
