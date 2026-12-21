<script setup lang="ts">
import { onBeforeUnmount, ref } from 'vue'
import { Copy, FileText } from '@lucide/vue'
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
import type { Task } from '../types/download'
import {
  formatBytes,
  formatDuration,
  formatSpeed,
  formatUpdatedAt,
} from '../utils/format'
import ProgressBar from './ProgressBar.vue'
import StatusBadge from './StatusBadge.vue'

defineProps<{
  tasks: Task[]
}>()

const copiedId = ref<string | null>(null)
let copiedTimer: ReturnType<typeof setTimeout> | null = null

async function copyPath(task: Task): Promise<void> {
  const text = task.save_path
  if (!text) return
  let ok = false
  try {
    if (navigator.clipboard?.writeText) {
      await navigator.clipboard.writeText(text)
      ok = true
    } else {
      ok = fallbackCopy(text)
    }
  } catch {
    ok = fallbackCopy(text)
  }
  if (!ok) return
  copiedId.value = task.id
  if (copiedTimer) clearTimeout(copiedTimer)
  copiedTimer = setTimeout(() => {
    if (copiedId.value === task.id) copiedId.value = null
  }, 1600)
}

function fallbackCopy(text: string): boolean {
  const area = document.createElement('textarea')
  area.value = text
  area.style.position = 'fixed'
  area.style.opacity = '0'
  document.body.appendChild(area)
  area.select()
  let copied = false
  try {
    copied = document.execCommand('copy')
  } catch {
    copied = false
  }
  area.remove()
  return copied
}

onBeforeUnmount(() => {
  if (copiedTimer) {
    clearTimeout(copiedTimer)
    copiedTimer = null
  }
})
</script>

<template>
  <Table>
    <TableHeader>
      <TableRow class="bg-muted/40 hover:bg-muted/40">
        <TableHead class="min-w-[280px]">{{ t('table.file') }}</TableHead>
        <TableHead class="w-[220px]">{{ t('table.progress') }}</TableHead>
        <TableHead class="w-[110px]">{{ t('table.speed') }}</TableHead>
        <TableHead class="w-[110px]">{{ t('table.eta') }}</TableHead>
        <TableHead class="w-[130px]">{{ t('table.status') }}</TableHead>
        <TableHead class="w-[130px]">{{ t('table.updated') }}</TableHead>
      </TableRow>
    </TableHeader>
    <TableBody>
      <TableRow v-for="task in tasks" :key="task.id">
        <TableCell>
          <div class="flex items-start gap-3">
            <div class="mt-0.5 flex size-8 shrink-0 items-center justify-center rounded-md border bg-muted text-muted-foreground">
              <FileText class="size-4" />
            </div>
            <div class="min-w-0 flex-1">
              <div class="truncate text-sm font-medium" :title="task.file_name">
                {{ task.file_name || '—' }}
              </div>
              <div class="mt-1 flex items-center gap-2">
                <span
                  class="shrink-0 rounded bg-muted px-1.5 py-0.5 font-mono text-[10px] text-muted-foreground"
                  :title="t('table.message')"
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
                  @click="copyPath(task)"
                >
                  <Copy class="size-3" />
                  <span class="max-w-[220px] truncate">
                    {{ copiedId === task.id ? t('table.copied') : task.save_path || '—' }}
                  </span>
                </Button>
              </div>
            </div>
          </div>
        </TableCell>

        <TableCell>
          <ProgressBar :value="task.progress" :status="task.status" />
          <div class="mt-1.5 font-mono text-xs text-muted-foreground">
            {{ formatBytes(task.downloaded_bytes) }} / {{ formatBytes(task.total_bytes) }}
          </div>
        </TableCell>

        <TableCell class="font-mono text-xs">
          {{ task.status === 'downloading' ? formatSpeed(task.speed_bps) : '—' }}
        </TableCell>

        <TableCell class="font-mono text-xs">
          {{ task.status === 'downloading' && task.eta_seconds !== null ? formatDuration(task.eta_seconds) : '—' }}
        </TableCell>

        <TableCell>
          <StatusBadge :status="task.status" />
        </TableCell>

        <TableCell class="font-mono text-xs text-muted-foreground">
          {{ formatUpdatedAt(task.updated_at) }}
        </TableCell>
      </TableRow>
    </TableBody>
  </Table>
</template>
