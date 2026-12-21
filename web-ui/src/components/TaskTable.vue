<script setup lang="ts">
import { onBeforeUnmount, ref } from 'vue'
import { Ban, Copy } from '@lucide/vue'
import { Button } from '@/components/ui/button'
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

defineProps<{
  tasks: Task[]
}>()

const { busyTaskIds, cancelTask, selectTask } = useDownloadStore()

const copiedId = ref<string | null>(null)
let copiedTimer: ReturnType<typeof setTimeout> | null = null

function isActive(task: Task): boolean {
  return task.status === 'downloading' || task.status === 'paused'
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
})
</script>

<template>
  <div>
    <!-- Desktop table -->
    <div class="hidden md:block">
      <Table>
        <TableHeader>
          <TableRow class="bg-muted/40 hover:bg-muted/40">
            <TableHead class="min-w-[260px] pl-5">{{ t('table.file') }}</TableHead>
            <TableHead class="w-[210px]">{{ t('table.progress') }}</TableHead>
            <TableHead class="w-[105px]">{{ t('table.speed') }}</TableHead>
            <TableHead class="w-[95px]">{{ t('table.eta') }}</TableHead>
            <TableHead class="w-[120px]">{{ t('table.status') }}</TableHead>
            <TableHead class="w-[120px]">{{ t('table.updated') }}</TableHead>
            <TableHead class="w-[72px] pr-5 text-right">{{ t('chats.col_actions') }}</TableHead>
          </TableRow>
        </TableHeader>
        <TableBody>
          <TableRow
            v-for="task in tasks"
            :key="task.id"
            class="cursor-pointer transition-colors hover:bg-muted/40"
            @click="selectTask(task)"
          >
            <TableCell class="pl-5">
              <div class="flex items-start gap-3">
                <MediaIcon :file-name="task.file_name" class="mt-0.5" />
                <div class="min-w-0 flex-1">
                  <div class="truncate text-sm font-medium" :title="task.file_name">
                    {{ task.file_name || '—' }}
                  </div>
                  <div class="mt-1 flex items-center gap-2">
                    <span
                      class="shrink-0 rounded bg-muted px-1.5 py-0.5 font-mono text-[10px] text-muted-foreground tabular-nums"
                      :title="task.chat_title || t('table.message')"
                    >
                      {{ task.chat_id }} : {{ task.message_id }}
                    </span>
                    <Button
                      variant="ghost"
                      size="xs"
                      class="h-5 min-w-0 gap-1 px-1 font-mono text-[10px] font-normal text-muted-foreground"
                      type="button"
                      :disabled="!task.save_path"
                      :title="`${copiedId === task.id ? t('table.copied') : t('table.copy')}: ${task.save_path}`"
                      :aria-label="`${copiedId === task.id ? t('table.copied') : t('table.copy')}: ${task.save_path}`"
                      @click.stop="copyPath(task)"
                    >
                      <Copy class="size-3" />
                      <span class="max-w-[200px] truncate">
                        {{ copiedId === task.id ? t('table.copied') : task.save_path || '—' }}
                      </span>
                    </Button>
                  </div>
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
              <span v-else class="text-xs text-muted-foreground">—</span>
            </TableCell>
          </TableRow>
        </TableBody>
      </Table>
    </div>

    <!-- Mobile cards -->
    <div class="divide-y md:hidden">
      <div
        v-for="task in tasks"
        :key="`m-${task.id}`"
        class="flex flex-col gap-2.5 p-4 transition-colors active:bg-muted/50"
        @click="selectTask(task)"
      >
        <div class="flex items-start gap-3">
          <MediaIcon :file-name="task.file_name" class="mt-0.5" />
          <div class="min-w-0 flex-1">
            <div class="truncate text-sm font-medium">{{ task.file_name || '—' }}</div>
            <div class="mt-0.5 flex flex-wrap items-center gap-x-2 gap-y-0.5 text-[11px] text-muted-foreground font-mono tabular-nums">
              <span class="whitespace-nowrap">{{ task.chat_id }} : {{ task.message_id }}</span>
              <span class="whitespace-nowrap">{{ formatUpdatedAt(task.updated_at) }}</span>
            </div>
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
