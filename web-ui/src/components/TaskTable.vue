<script setup lang="ts">
import { computed, onBeforeUnmount, onMounted, ref } from 'vue'
import { Ban, Copy, Pause, Play, RotateCw, TriangleExclamationPoint } from '@lucide/vue'
import { Badge } from '@/components/ui/badge'
import { Button } from '@/components/ui/button'
import { Checkbox } from '@/components/ui/checkbox'
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from '@/components/ui/table'
import { t } from '../i18n'
import { useDownloadStore } from '../stores/downloads'
import type { Task } from '../types/download'
import { copyToClipboard } from '../utils/clipboard'
import {
  formatBytes,
  formatDuration,
  formatSpeed,
  formatUpdatedAt,
} from '../utils/format'
import MediaIcon from './MediaIcon.vue'
import ProgressBar from './ProgressBar.vue'
import StatusBadge from './StatusBadge.vue'

const props = defineProps<{
  tasks: Task[]
}>()

const {
  busyTaskIds,
  selectedCount,
  filteredTotal,
  cancelTask,
  pauseTask,
  resumeTask,
  retryTask,
  selectTask,
  setTaskSelected,
  selectAllFilteredTasks,
  clearSelection,
  isTaskSelected,
} = useDownloadStore()

const allSelected = computed(
  () => filteredTotal.value > 0 && selectedCount.value === filteredTotal.value,
)
const someSelected = computed(
  () => selectedCount.value > 0 && !allSelected.value,
)

function togglePage(selected: boolean): void {
  if (selected) {
    selectAllFilteredTasks()
  } else {
    clearSelection()
  }
}

const copiedId = ref<string | null>(null)
let copiedTimer: ReturnType<typeof setTimeout> | null = null

const isDesktop = ref(true)
let desktopQuery: MediaQueryList | null = null

function updateViewport(): void {
  isDesktop.value = desktopQuery ? desktopQuery.matches : true
}

onMounted(() => {
  if (typeof window !== 'undefined' && typeof window.matchMedia === 'function') {
    desktopQuery = window.matchMedia('(min-width: 768px)')
    updateViewport()
    desktopQuery.addEventListener?.('change', updateViewport)
  }
})

function isActive(task: Task): boolean {
  return (
    task.status === 'downloading' ||
    task.status === 'paused' ||
    task.status === 'pending'
  )
}

function sourceLabel(source?: string): string {
  const key = source || 'config'
  return t(`source.${key}`)
}

async function copyPath(task: Task): Promise<void> {
  const ok = await copyToClipboard(task.save_path)
  if (!ok) return
  copiedId.value = task.id
  if (copiedTimer) clearTimeout(copiedTimer)
  copiedTimer = setTimeout(() => {
    if (copiedId.value === task.id) copiedId.value = null
  }, 1600)
}

onBeforeUnmount(() => {
  if (copiedTimer) {
    clearTimeout(copiedTimer)
    copiedTimer = null
  }
  desktopQuery?.removeEventListener?.('change', updateViewport)
  desktopQuery = null
})
</script>

<template>
  <div>
    <!-- Desktop table (mount only one layout to halve DOM nodes) -->
    <div v-if="isDesktop">
      <Table class="w-full table-fixed">
        <TableHeader>
          <TableRow class="bg-muted/40 hover:bg-muted/40">
            <TableHead class="w-[42px] pl-4">
              <Checkbox
                :model-value="allSelected ? true : someSelected ? 'indeterminate' : false"
                :aria-label="t('select.all_filtered')"
                :title="t('select.all_filtered')"
                @update:model-value="(value) => togglePage(value === true)"
              />
            </TableHead>
            <TableHead>{{ t('table.file') }}</TableHead>
            <TableHead class="w-[185px]">{{ t('table.progress') }}</TableHead>
            <TableHead class="w-[95px]">{{ t('table.speed') }}</TableHead>
            <TableHead class="w-[82px]">{{ t('table.eta') }}</TableHead>
            <TableHead class="w-[100px]">{{ t('table.status') }}</TableHead>
            <TableHead class="w-[106px]">{{ t('table.updated') }}</TableHead>
            <TableHead class="w-[88px] pr-5 text-right">{{ t('chats.col_actions') }}</TableHead>
          </TableRow>
        </TableHeader>
        <TableBody>
          <TableRow
            v-for="task in tasks"
            :key="task.id"
            class="cursor-pointer transition-colors hover:bg-muted/40"
            @click="selectTask(task)"
          >
            <TableCell class="pl-4" @click.stop>
              <Checkbox
                :model-value="isTaskSelected(task.id)"
                :aria-label="t('select.task')"
                :title="t('select.task')"
                @update:model-value="(value) => setTaskSelected(task.id, value === true)"
              />
            </TableCell>
            <TableCell class="max-w-0">
              <div class="flex min-w-0 items-start gap-3">
                <MediaIcon :file-name="task.file_name" class="mt-0.5 shrink-0" />
                <div class="min-w-0 flex-1 overflow-hidden">
                  <div class="truncate text-sm font-medium" :title="task.file_name">
                    {{ task.file_name || '—' }}
                  </div>
                  <div class="mt-1 flex min-w-0 flex-wrap items-center gap-1.5">
                    <Badge variant="outline" class="h-4 px-1 text-[10px] font-normal">
                      {{ sourceLabel(task.source) }}
                    </Badge>
                    <Badge
                      v-if="task.ad_notice"
                      variant="outline"
                      class="h-4 gap-0.5 border-amber-500/50 px-1 text-[10px] font-normal text-amber-600 dark:text-amber-400"
                      :title="`${t('drawer.ad_notice')}: score ${task.ad_notice.score}`"
                    >
                      <TriangleExclamationPoint class="size-2.5" />
                      {{ t('badge.ad_notice') }}
                    </Badge>
                    <span
                      class="shrink-0 rounded bg-muted px-1.5 py-0.5 font-mono text-[10px] text-muted-foreground tabular-nums"
                      :title="task.chat_title || t('table.message')"
                    >
                      {{ task.chat_id }} : {{ task.message_id }}
                    </span>
                    <Button
                      variant="ghost"
                      size="xs"
                      class="h-5 max-w-full min-w-0 gap-1 overflow-hidden px-1 font-mono text-[10px] font-normal text-muted-foreground"
                      type="button"
                      :disabled="!task.save_path"
                      :title="`${copiedId === task.id ? t('table.copied') : t('table.copy')}: ${task.save_path}`"
                      :aria-label="`${copiedId === task.id ? t('table.copied') : t('table.copy')}: ${task.save_path}`"
                      @click.stop="copyPath(task)"
                    >
                      <Copy class="size-3 shrink-0" />
                      <span class="truncate">
                        {{ copiedId === task.id ? t('table.copied') : task.save_path || '—' }}
                      </span>
                    </Button>
                  </div>
                  <p
                    v-if="task.status === 'failed' && task.error"
                    class="mt-1 truncate text-[11px] text-destructive"
                    :title="task.error"
                  >
                    {{ task.error }}
                  </p>
                </div>
              </div>
            </TableCell>

            <TableCell>
              <ProgressBar :value="task.progress" :status="task.status" />
              <div class="mt-1.5 font-mono text-xs tabular-nums text-muted-foreground">
                {{ formatBytes(task.downloaded_bytes) }} / {{ formatBytes(task.total_bytes) }}
              </div>
            </TableCell>

            <TableCell class="font-mono text-xs tabular-nums">
              {{ task.status === 'downloading' ? formatSpeed(task.speed_bps) : '—' }}
            </TableCell>

            <TableCell class="font-mono text-xs tabular-nums">
              {{ task.status === 'downloading' && task.eta_seconds !== null ? formatDuration(task.eta_seconds) : '—' }}
            </TableCell>

            <TableCell>
              <StatusBadge :status="task.status" />
            </TableCell>

            <TableCell class="font-mono text-xs tabular-nums text-muted-foreground">
              {{ formatUpdatedAt(task.updated_at) }}
            </TableCell>

            <TableCell class="pr-5 text-right">
              <div class="inline-flex items-center justify-end gap-1">
                <Button
                  v-if="task.status === 'downloading' || task.status === 'pending'"
                  variant="ghost"
                  size="icon-sm"
                  type="button"
                  :disabled="!!busyTaskIds[task.id]"
                  :title="t('action.pause_task')"
                  :aria-label="t('action.pause_task')"
                  @click.stop="pauseTask(task.id)"
                >
                  <Pause class="size-3.5" />
                </Button>
                <Button
                  v-else-if="task.status === 'paused'"
                  variant="ghost"
                  size="icon-sm"
                  type="button"
                  :disabled="!!busyTaskIds[task.id]"
                  :title="t('action.resume_task')"
                  :aria-label="t('action.resume_task')"
                  @click.stop="resumeTask(task.id)"
                >
                  <Play class="size-3.5" />
                </Button>
                <Button
                  v-else-if="task.status === 'failed'"
                  variant="ghost"
                  size="icon-sm"
                  type="button"
                  :disabled="!!busyTaskIds[task.id]"
                  :title="t('action.retry_task')"
                  :aria-label="t('action.retry_task')"
                  @click.stop="retryTask(task.id)"
                >
                  <RotateCw class="size-3.5" />
                </Button>
                <Button
                  v-if="isActive(task)"
                  variant="ghost"
                  size="icon-sm"
                  type="button"
                  class="text-muted-foreground hover:bg-destructive/10 hover:text-destructive"
                  :disabled="!!busyTaskIds[task.id]"
                  :title="t('action.cancel_task')"
                  :aria-label="t('action.cancel_task')"
                  @click.stop="cancelTask(task.id)"
                >
                  <Ban class="size-3.5" />
                </Button>
                <span
                  v-if="!isActive(task) && task.status !== 'failed'"
                  class="text-xs text-muted-foreground"
                >—</span>
              </div>
            </TableCell>
          </TableRow>
        </TableBody>
      </Table>
    </div>

    <!-- Mobile cards -->
    <div v-else class="divide-y">
      <div class="flex items-center gap-2 bg-muted/40 px-4 py-2 text-xs text-muted-foreground">
        <Checkbox
          :model-value="allSelected ? true : someSelected ? 'indeterminate' : false"
          :aria-label="t('select.all_filtered')"
          @update:model-value="(value) => togglePage(value === true)"
        />
        <span>{{ t('select.all_filtered') }}</span>
      </div>
      <div
        v-for="task in tasks"
        :key="`m-${task.id}`"
        class="flex flex-col gap-2.5 p-4 transition-colors active:bg-muted/50"
        @click="selectTask(task)"
      >
        <div class="flex items-start gap-3">
          <div class="pt-0.5" @click.stop>
            <Checkbox
              :model-value="isTaskSelected(task.id)"
              :aria-label="t('select.task')"
              @update:model-value="(value) => setTaskSelected(task.id, value === true)"
            />
          </div>
          <MediaIcon :file-name="task.file_name" class="mt-0.5" />
          <div class="min-w-0 flex-1">
            <div class="truncate text-sm font-medium">{{ task.file_name || '—' }}</div>
            <div class="mt-0.5 flex flex-wrap items-center gap-x-2 gap-y-0.5 text-[11px] text-muted-foreground font-mono tabular-nums">
              <Badge variant="outline" class="h-4 px-1 text-[10px] font-sans font-normal">
                {{ sourceLabel(task.source) }}
              </Badge>
              <Badge
                v-if="task.ad_notice"
                variant="outline"
                class="h-4 gap-0.5 border-amber-500/50 px-1 font-sans text-[10px] font-normal text-amber-600 dark:text-amber-400"
              >
                <TriangleExclamationPoint class="size-2.5" />
                {{ t('badge.ad_notice') }}
              </Badge>
              <span class="whitespace-nowrap">{{ task.chat_id }} : {{ task.message_id }}</span>
              <span class="whitespace-nowrap">{{ formatUpdatedAt(task.updated_at) }}</span>
            </div>
            <p
              v-if="task.status === 'failed' && task.error"
              class="mt-1 truncate text-[11px] text-destructive"
            >
              {{ task.error }}
            </p>
          </div>
          <StatusBadge :status="task.status" />
        </div>

        <ProgressBar :value="task.progress" :status="task.status" />

        <div class="flex items-center justify-between gap-2 text-xs text-muted-foreground font-mono tabular-nums">
          <span>
            {{ formatBytes(task.downloaded_bytes) }} / {{ formatBytes(task.total_bytes) }}
          </span>
          <div class="flex items-center gap-2">
            <span v-if="task.status === 'downloading'">
              {{ formatSpeed(task.speed_bps) }}
              <template v-if="task.eta_seconds !== null">
                · {{ formatDuration(task.eta_seconds) }}
              </template>
            </span>
            <Button
              v-if="task.status === 'downloading' || task.status === 'pending'"
              variant="ghost"
              size="icon-xs"
              type="button"
              :disabled="!!busyTaskIds[task.id]"
              :aria-label="t('action.pause_task')"
              @click.stop="pauseTask(task.id)"
            >
              <Pause class="size-3.5" />
            </Button>
            <Button
              v-else-if="task.status === 'paused'"
              variant="ghost"
              size="icon-xs"
              type="button"
              :disabled="!!busyTaskIds[task.id]"
              :aria-label="t('action.resume_task')"
              @click.stop="resumeTask(task.id)"
            >
              <Play class="size-3.5" />
            </Button>
            <Button
              v-else-if="task.status === 'failed'"
              variant="ghost"
              size="icon-xs"
              type="button"
              :disabled="!!busyTaskIds[task.id]"
              :aria-label="t('action.retry_task')"
              @click.stop="retryTask(task.id)"
            >
              <RotateCw class="size-3.5" />
            </Button>
            <Button
              v-if="isActive(task)"
              variant="ghost"
              size="icon-xs"
              type="button"
              class="text-muted-foreground hover:text-destructive"
              :disabled="!!busyTaskIds[task.id]"
              :aria-label="t('action.cancel_task')"
              @click.stop="cancelTask(task.id)"
            >
              <Ban class="size-3.5" />
            </Button>
          </div>
        </div>
      </div>
    </div>
  </div>
</template>
