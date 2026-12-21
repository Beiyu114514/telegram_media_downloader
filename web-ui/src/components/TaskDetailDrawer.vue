<script setup lang="ts">
import { computed, onBeforeUnmount, ref } from 'vue'
import { Ban, Check, Copy } from '@lucide/vue'
import { Button } from '@/components/ui/button'
import { t } from '../i18n'
import { useDownloadStore } from '../stores/downloads'
import { copyToClipboard } from '../utils/clipboard'
import {
  formatBytes,
  formatDuration,
  formatSpeed,
  formatUpdatedAt,
} from '../utils/format'
import { inferMediaCategory } from '../utils/media'
import MediaIcon from './MediaIcon.vue'
import ProgressBar from './ProgressBar.vue'
import SlideDrawer from './SlideDrawer.vue'
import StatusBadge from './StatusBadge.vue'

const { selectedTask, busyTaskIds, cancelTask, selectTask } = useDownloadStore()

const copied = ref(false)
let copiedTimer: ReturnType<typeof setTimeout> | null = null

const isActive = computed(
  () =>
    selectedTask.value?.status === 'downloading' ||
    selectedTask.value?.status === 'paused',
)

const categoryLabel = computed(() =>
  selectedTask.value ? t(`media.${inferMediaCategory(selectedTask.value.file_name)}`) : '—',
)

async function copyPath(): Promise<void> {
  const ok = await copyToClipboard(selectedTask.value?.save_path ?? '')
  if (!ok) return
  copied.value = true
  if (copiedTimer) clearTimeout(copiedTimer)
  copiedTimer = setTimeout(() => {
    copied.value = false
  }, 1600)
}

async function handleCancel(): Promise<void> {
  if (!selectedTask.value) return
  await cancelTask(selectedTask.value.id)
}

onBeforeUnmount(() => {
  if (copiedTimer) clearTimeout(copiedTimer)
})
</script>

<template>
  <SlideDrawer
    :open="Boolean(selectedTask)"
    :title="t('drawer.task_title')"
    :description="selectedTask ? `${selectedTask.chat_id} : ${selectedTask.message_id}` : ''"
    @close="selectTask(null)"
  >
    <div v-if="selectedTask" class="flex flex-col gap-5">
      <div class="flex items-start gap-3">
        <MediaIcon :file-name="selectedTask.file_name" class="mt-0.5 size-10" />
        <div class="min-w-0 flex-1 space-y-1.5">
          <p class="break-all text-sm font-medium leading-snug">
            {{ selectedTask.file_name || '—' }}
          </p>
          <StatusBadge :status="selectedTask.status" />
        </div>
      </div>

      <div class="rounded-lg border bg-muted/30 p-4 space-y-2.5">
        <div class="flex items-center justify-between text-xs text-muted-foreground">
          <span>{{ t('drawer.progress') }}</span>
          <span class="font-mono tabular-nums text-foreground">
            {{ formatBytes(selectedTask.downloaded_bytes) }} /
            {{ formatBytes(selectedTask.total_bytes) }}
          </span>
        </div>
        <ProgressBar :value="selectedTask.progress" :status="selectedTask.status" />
        <div class="grid grid-cols-2 gap-3 pt-1 text-xs">
          <div>
            <span class="text-muted-foreground">{{ t('table.speed') }}</span>
            <p class="mt-0.5 font-mono tabular-nums font-medium">
              {{
                selectedTask.status === 'downloading'
                  ? formatSpeed(selectedTask.speed_bps)
                  : '—'
              }}
            </p>
          </div>
          <div>
            <span class="text-muted-foreground">{{ t('table.eta') }}</span>
            <p class="mt-0.5 font-mono tabular-nums font-medium">
              {{
                selectedTask.status === 'downloading' &&
                selectedTask.eta_seconds !== null
                  ? formatDuration(selectedTask.eta_seconds)
                  : '—'
              }}
            </p>
          </div>
        </div>
      </div>

      <dl class="divide-y rounded-lg border text-sm">
        <div class="flex items-center justify-between gap-4 px-4 py-2.5">
          <dt class="text-muted-foreground">{{ t('drawer.media_type') }}</dt>
          <dd class="font-medium">{{ categoryLabel }}</dd>
        </div>
        <div class="flex items-center justify-between gap-4 px-4 py-2.5">
          <dt class="text-muted-foreground">{{ t('drawer.chat') }}</dt>
          <dd class="truncate font-mono text-xs">
            {{
              selectedTask.chat_title
                ? `${selectedTask.chat_title} (${selectedTask.chat_id})`
                : selectedTask.chat_id
            }}
          </dd>
        </div>
        <div class="flex items-center justify-between gap-4 px-4 py-2.5">
          <dt class="text-muted-foreground">{{ t('drawer.message_id') }}</dt>
          <dd class="font-mono text-xs tabular-nums">{{ selectedTask.message_id }}</dd>
        </div>
        <div
          v-if="selectedTask.task_id !== null && selectedTask.task_id !== undefined"
          class="flex items-center justify-between gap-4 px-4 py-2.5"
        >
          <dt class="text-muted-foreground">{{ t('drawer.task_id') }}</dt>
          <dd class="font-mono text-xs tabular-nums">#{{ selectedTask.task_id }}</dd>
        </div>
        <div class="flex items-center justify-between gap-4 px-4 py-2.5">
          <dt class="text-muted-foreground">{{ t('drawer.started_at') }}</dt>
          <dd class="font-mono text-xs tabular-nums">
            {{ formatUpdatedAt(selectedTask.started_at) }}
          </dd>
        </div>
        <div class="flex items-center justify-between gap-4 px-4 py-2.5">
          <dt class="text-muted-foreground">{{ t('drawer.updated_at') }}</dt>
          <dd class="font-mono text-xs tabular-nums">
            {{ formatUpdatedAt(selectedTask.updated_at) }}
          </dd>
        </div>
      </dl>

      <div class="space-y-1.5">
        <span class="text-xs font-medium text-muted-foreground">
          {{ t('drawer.save_path') }}
        </span>
        <div class="rounded-lg border bg-muted/40 p-3 font-mono text-xs break-all">
          {{ selectedTask.save_path || '—' }}
        </div>
      </div>
    </div>

    <template #footer>
      <div v-if="selectedTask" class="flex items-center justify-between gap-2">
        <Button
          variant="outline"
          size="sm"
          type="button"
          class="gap-1.5"
          :disabled="!selectedTask.save_path"
          @click="copyPath"
        >
          <Check v-if="copied" class="size-4" />
          <Copy v-else class="size-4" />
          {{ copied ? t('table.copied') : t('table.copy') }}
        </Button>

        <Button
          v-if="isActive"
          variant="destructive"
          size="sm"
          type="button"
          class="gap-1.5"
          :disabled="!!busyTaskIds[selectedTask.id]"
          @click="handleCancel"
        >
          <Ban class="size-4" />
          {{ t('action.cancel_task') }}
        </Button>
      </div>
    </template>
  </SlideDrawer>
</template>
