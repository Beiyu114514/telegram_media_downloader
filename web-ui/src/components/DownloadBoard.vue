<script setup lang="ts">
import { computed, onBeforeUnmount, ref, watch } from 'vue'
import {
  ArrowDownWideNarrow,
  ArrowUpNarrowWide,
  Ban,
  ChevronLeft,
  ChevronRight,
  CircleCheck,
  CirclePause,
  Clock,
  Download,
  LoaderCircle,
  Play,
  RefreshCw,
  RotateCw,
  Search,
  Trash2,
  TriangleExclamationPoint,
  X,
} from '@lucide/vue'
import { Alert, AlertDescription } from '@/components/ui/alert'
import { Badge } from '@/components/ui/badge'
import { Button } from '@/components/ui/button'
import { Card, CardContent } from '@/components/ui/card'
import { Input } from '@/components/ui/input'
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select'
import { t } from '../i18n'
import { useDownloadStore } from '../stores/downloads'
import type { BatchDownloadAction, TaskStatus } from '../types/download'
import EmptyState from './EmptyState.vue'
import TaskDetailDrawer from './TaskDetailDrawer.vue'
import TaskTable from './TaskTable.vue'

const {
  query,
  done,
  activeTasks,
  filteredActive,
  activeTotalPages,
  paginatedActive,
  summary,
  clearingQueued,
  clearingDone,
  retryingAll,
  batchBusy,
  selectAllFiltered,
  selectionVersion,
  selectedCount,
  filteredTotal,
  selectedTasks,
  statusSupportsBatchAction,
  setTab,
  loadDone,
  refresh,
  clearQueued,
  clearDone,
  retryAllFailed,
  runBatchAction,
  clearSelection,
  goToPage,
} = useDownloadStore()

const refreshing = ref(false)
const confirmClear = ref(false)
const confirmBatch = ref<BatchDownloadAction | null>(null)
let searchTimer: ReturnType<typeof setTimeout> | null = null

const activeTotal = computed(() => summary.value?.active_count ?? 0)
const queuedTotal = computed(() => summary.value?.queued_count ?? 0)
const pausedTotal = computed(() => summary.value?.paused_count ?? 0)
const failedTotal = computed(() => summary.value?.failed_count ?? 0)
const activeTruncated = computed(() => Boolean(summary.value?.live_tasks_truncated))
const doneTotal = computed(() => {
  const current = summary.value
  if (!current) return 0
  return current.completed_count + current.failed_count + current.skipped_count
})

const sourceOptions = computed(() => [
  { value: 'all', label: t('source.all') },
  { value: 'dm_forward', label: t('source.dm_forward') },
  { value: 'config', label: t('source.config') },
  { value: 'bot', label: t('source.bot') },
  { value: 'history_pull', label: t('source.history_pull') },
  { value: 'subscription_tick', label: t('source.subscription_tick') },
])

const sortOptions = computed(() =>
  ['updated_at', 'file_name', 'progress', 'speed_bps', 'total_bytes'].map(
    (value) => ({ value, label: t(`sort.${value}`) }),
  ),
)

const statusPills = computed<Array<{ value: 'all' | TaskStatus; label: string }>>(() => [
  { value: 'all', label: t('filter.all') },
  { value: 'completed', label: t('status.completed') },
  { value: 'failed', label: t('status.failed') },
  { value: 'skipped', label: t('status.skipped') },
])

const batchActions = computed<
  Array<{ action: BatchDownloadAction; label: string; destructive: boolean }>
>(() => {
  const actions: Array<{
    action: BatchDownloadAction
    label: string
    destructive: boolean
  }> = []
  const add = (
    action: BatchDownloadAction,
    label: string,
    destructive = false,
  ) => {
    if (!actions.some((item) => item.action === action)) {
      actions.push({ action, label, destructive })
    }
  }
  if (selectAllFiltered.value) {
    const tab = query.tab
    if (tab === 'active') {
      add('pause', t('action.batch_pause'))
      add('cancel', t('action.batch_cancel'), true)
    } else if (tab === 'queued') {
      add('pause', t('action.batch_pause'))
      add('cancel', t('action.batch_cancel'), true)
      add('delete', t('action.batch_delete'), true)
    } else if (tab === 'paused') {
      add('resume', t('action.batch_resume'))
      add('cancel', t('action.batch_cancel'), true)
      add('delete', t('action.batch_delete'), true)
    } else if (tab === 'failed') {
      add('retry', t('action.batch_retry'))
      add('delete', t('action.batch_delete'), true)
    } else if (tab === 'done') {
      if (query.statusFilter === 'failed') {
        add('retry', t('action.batch_retry'))
      }
      add('delete', t('action.batch_delete'), true)
    }
    return actions
  }
  const tasks = selectedTasks.value
  if (!tasks.length) return actions
  const allSupport = (action: BatchDownloadAction) =>
    tasks.every((task) => statusSupportsBatchAction(action, task.status))
  if (allSupport('pause')) {
    add('pause', t('action.batch_pause'))
  }
  if (allSupport('resume')) {
    add('resume', t('action.batch_resume'))
  }
  if (allSupport('retry')) {
    add('retry', t('action.batch_retry'))
  }
  if (allSupport('cancel')) {
    add('cancel', t('action.batch_cancel'), true)
  }
  if (allSupport('delete')) {
    add('delete', t('action.batch_delete'), true)
  }
  return actions
})

const confirmBatchLabel = computed(() => {
  if (confirmBatch.value === 'delete') {
    return t('action.batch_delete_confirm', { count: selectedCount.value })
  }
  return t('action.batch_cancel_confirm', { count: selectedCount.value })
})

const loading = computed(() =>
  query.tab !== 'active' ? done.loading : refreshing.value,
)

watch(selectionVersion, () => {
  confirmBatch.value = null
})

watch(
  () => query.search,
  () => {
    query.page = 1
    clearSelection()
    confirmBatch.value = null
    if (query.tab !== 'active') {
      if (searchTimer) clearTimeout(searchTimer)
      searchTimer = setTimeout(() => {
        if (query.tab !== 'active') void loadDone()
      }, 250)
    }
  },
)

watch(
  () => [query.sort, query.order],
  () => {
    query.page = 1
    if (searchTimer) {
      clearTimeout(searchTimer)
      searchTimer = null
    }
    if (query.tab !== 'active') {
      void loadDone()
    }
  },
)

watch(activeTotalPages, (maxPage) => {
  if (query.tab === 'active' && query.page > maxPage) {
    query.page = maxPage
  }
})

onBeforeUnmount(() => {
  if (searchTimer) clearTimeout(searchTimer)
})

function onTabChange(value: 'active' | 'queued' | 'paused' | 'failed' | 'done'): void {
  confirmClear.value = false
  confirmBatch.value = null
  if (searchTimer) {
    clearTimeout(searchTimer)
    searchTimer = null
  }
  setTab(value)
}

function onSourceChange(value: unknown): void {
  if (typeof value !== 'string') return
  query.sourceFilter = value === 'all' ? '' : value
  query.page = 1
  clearSelection()
  confirmBatch.value = null
  if (query.tab !== 'active') {
    void loadDone()
  }
}

function setStatusFilter(status: 'all' | TaskStatus): void {
  if (query.statusFilter === status) return
  query.statusFilter = status
  query.page = 1
  clearSelection()
  confirmBatch.value = null
  if (query.tab !== 'active') {
    void loadDone()
  }
}

function onSortChange(value: unknown): void {
  if (typeof value === 'string') {
    query.sort = value
  }
}

function toggleOrder(): void {
  query.order = query.order === 'asc' ? 'desc' : 'asc'
}

async function doRefresh(): Promise<void> {
  if (refreshing.value) return
  refreshing.value = true
  try {
    await refresh()
  } finally {
    refreshing.value = false
  }
}

async function triggerBatch(action: BatchDownloadAction): Promise<void> {
  if (batchBusy.value) return
  if (action === 'cancel' || action === 'delete') {
    confirmBatch.value = action
    return
  }
  confirmBatch.value = null
  await runBatchAction(action)
}

async function executeBatch(action: BatchDownloadAction): Promise<void> {
  if (batchBusy.value) return
  const ok = await runBatchAction(action)
  if (ok || selectedCount.value === 0) {
    confirmBatch.value = null
  }
}

async function confirmClearQueued(): Promise<void> {
  const ok = await clearQueued()
  if (ok) {
    confirmClear.value = false
  }
}

async function confirmClearDone(): Promise<void> {
  const ok = await clearDone()
  if (ok) {
    confirmClear.value = false
  }
}
</script>

<template>
  <Card class="gap-0 overflow-hidden py-0">
    <div class="flex flex-col gap-3 border-b px-4 py-4 sm:px-5">
      <div class="flex flex-wrap items-center justify-between gap-3">
        <div
          class="inline-flex w-full flex-wrap items-center gap-1 rounded-lg bg-muted p-1 text-muted-foreground sm:w-fit"
          role="group"
          :aria-label="`${t('tabs.active')} / ${t('tabs.queued')} / ${t('tabs.done')}`"
        >
          <Button
            :variant="query.tab === 'active' ? 'secondary' : 'ghost'"
            size="sm"
            class="gap-1.5"
            :class="query.tab === 'active' ? 'bg-background text-foreground shadow-sm hover:bg-background' : ''"
            type="button"
            :aria-pressed="query.tab === 'active'"
            @click="onTabChange('active')"
          >
            <Download class="size-4" />
            {{ t('tabs.active') }}
            <Badge variant="secondary" class="ml-0.5 h-5 rounded-full px-1.5 font-mono text-[10px] tabular-nums">
              {{ activeTotal }}
            </Badge>
          </Button>
          <Button
            :variant="query.tab === 'queued' ? 'secondary' : 'ghost'"
            size="sm"
            class="gap-1.5"
            :class="query.tab === 'queued' ? 'bg-background text-foreground shadow-sm hover:bg-background' : ''"
            type="button"
            :aria-pressed="query.tab === 'queued'"
            @click="onTabChange('queued')"
          >
            <Clock class="size-4" />
            {{ t('tabs.queued') }}
            <Badge variant="secondary" class="ml-0.5 h-5 rounded-full px-1.5 font-mono text-[10px] tabular-nums">
              {{ queuedTotal }}
            </Badge>
          </Button>
          <Button
            :variant="query.tab === 'paused' ? 'secondary' : 'ghost'"
            size="sm"
            class="gap-1.5"
            :class="query.tab === 'paused' ? 'bg-background text-foreground shadow-sm hover:bg-background' : ''"
            type="button"
            :aria-pressed="query.tab === 'paused'"
            @click="onTabChange('paused')"
          >
            <CirclePause class="size-4" />
            {{ t('status.paused') }}
            <Badge variant="secondary" class="ml-0.5 h-5 rounded-full px-1.5 font-mono text-[10px] tabular-nums">
              {{ pausedTotal }}
            </Badge>
          </Button>
          <Button
            :variant="query.tab === 'failed' ? 'secondary' : 'ghost'"
            size="sm"
            class="gap-1.5"
            :class="query.tab === 'failed' ? 'bg-background text-foreground shadow-sm hover:bg-background' : ''"
            type="button"
            :aria-pressed="query.tab === 'failed'"
            @click="onTabChange('failed')"
          >
            <TriangleExclamationPoint class="size-4" />
            {{ t('status.failed') }}
            <Badge
              :variant="failedTotal > 0 ? 'destructive' : 'secondary'"
              class="ml-0.5 h-5 rounded-full px-1.5 font-mono text-[10px] tabular-nums"
            >
              {{ failedTotal }}
            </Badge>
          </Button>
          <Button
            :variant="query.tab === 'done' ? 'secondary' : 'ghost'"
            size="sm"
            class="gap-1.5"
            :class="query.tab === 'done' ? 'bg-background text-foreground shadow-sm hover:bg-background' : ''"
            type="button"
            :aria-pressed="query.tab === 'done'"
            @click="onTabChange('done')"
          >
            <CircleCheck class="size-4" />
            {{ t('tabs.done') }}
            <Badge variant="secondary" class="ml-0.5 h-5 rounded-full px-1.5 font-mono text-[10px] tabular-nums">
              {{ doneTotal }}
            </Badge>
          </Button>
        </div>

        <div class="flex flex-wrap items-center gap-2">
          <Button
            v-if="failedTotal > 0"
            variant="outline"
            size="sm"
            class="gap-1.5"
            type="button"
            :disabled="retryingAll"
            @click="retryAllFailed({ source: query.sourceFilter || undefined })"
          >
            <LoaderCircle v-if="retryingAll" class="size-3.5 animate-spin" />
            <RotateCw v-else class="size-3.5" />
            {{ t('action.retry_all_failed') }}
          </Button>
          <div
            v-if="query.tab === 'queued' && queuedTotal > 0"
            class="flex items-center gap-1.5"
          >
            <template v-if="confirmClear">
              <Button
                variant="destructive"
                size="sm"
                type="button"
                :disabled="clearingQueued"
                @click="confirmClearQueued"
              >
                <LoaderCircle v-if="clearingQueued" class="size-3.5 animate-spin" />
                {{ t('action.confirm_clear') }}
              </Button>
              <Button
                variant="outline"
                size="sm"
                type="button"
                :disabled="clearingQueued"
                @click="confirmClear = false"
              >
                {{ t('chats.cancel') }}
              </Button>
            </template>
            <Button
              v-else
              variant="outline"
              size="sm"
              class="gap-1.5"
              type="button"
              @click="confirmClear = true"
            >
              <Trash2 class="size-3.5" />
              {{ t('action.clear_queued') }}
            </Button>
          </div>
          <div
            v-if="query.tab === 'done' && doneTotal > 0"
            class="flex items-center gap-1.5"
          >
            <template v-if="confirmClear">
              <Button
                variant="destructive"
                size="sm"
                type="button"
                :disabled="clearingDone"
                @click="confirmClearDone"
              >
                <LoaderCircle v-if="clearingDone" class="size-3.5 animate-spin" />
                {{ t('action.confirm_clear') }}
              </Button>
              <Button
                variant="outline"
                size="sm"
                type="button"
                :disabled="clearingDone"
                @click="confirmClear = false"
              >
                {{ t('chats.cancel') }}
              </Button>
            </template>
            <Button
              v-else
              variant="outline"
              size="sm"
              class="gap-1.5"
              type="button"
              @click="confirmClear = true"
            >
              <Trash2 class="size-3.5" />
              {{ t('action.clear_done') }}
            </Button>
          </div>

          <div class="relative w-full sm:w-[240px]">
            <Search class="pointer-events-none absolute left-2.5 top-1/2 size-4 -translate-y-1/2 text-muted-foreground" />
            <Input
              v-model="query.search"
              type="text"
              class="h-8 pr-8 pl-8 text-xs"
              :placeholder="t('toolbar.search')"
              :aria-label="t('toolbar.search')"
            />
            <Button
              v-if="query.search"
              variant="ghost"
              size="icon-xs"
              class="absolute right-1 top-1/2 -translate-y-1/2"
              type="button"
              :title="t('toolbar.clear')"
              :aria-label="t('toolbar.clear')"
              @click="query.search = ''"
            >
              <X class="size-3" />
            </Button>
          </div>

          <div class="flex w-full items-center gap-2 sm:w-auto">
            <Select
              :model-value="query.sourceFilter || 'all'"
              @update:model-value="onSourceChange"
            >
              <SelectTrigger
                class="h-8 min-w-0 flex-1 text-xs sm:w-[125px] sm:flex-none"
                :aria-label="t('source.label')"
                :title="t('source.label')"
              >
                <SelectValue :placeholder="t('source.label')" />
              </SelectTrigger>
              <SelectContent position="popper">
                <SelectItem
                  v-for="option in sourceOptions"
                  :key="option.value"
                  :value="option.value"
                >
                  {{ option.label }}
                </SelectItem>
              </SelectContent>
            </Select>

            <Select :model-value="query.sort" @update:model-value="onSortChange">
              <SelectTrigger
                class="h-8 min-w-0 flex-1 text-xs sm:w-[140px] sm:flex-none"
                :aria-label="t('toolbar.sort')"
                :title="t('toolbar.sort')"
              >
                <SelectValue :placeholder="t('toolbar.sort')" />
              </SelectTrigger>
              <SelectContent position="popper">
                <SelectItem
                  v-for="option in sortOptions"
                  :key="option.value"
                  :value="option.value"
                >
                  {{ option.label }}
                </SelectItem>
              </SelectContent>
            </Select>

            <Button
              variant="outline"
              size="icon-sm"
              type="button"
              class="shrink-0"
              :title="query.order === 'asc' ? t('toolbar.order_asc') : t('toolbar.order_desc')"
              :aria-label="query.order === 'asc' ? t('toolbar.order_asc') : t('toolbar.order_desc')"
              @click="toggleOrder"
            >
              <ArrowUpNarrowWide v-if="query.order === 'asc'" class="size-4" />
              <ArrowDownWideNarrow v-else class="size-4" />
            </Button>

            <Button
              variant="outline"
              size="icon-sm"
              type="button"
              class="shrink-0"
              :disabled="loading"
              :title="t('toolbar.refresh')"
              :aria-label="t('toolbar.refresh')"
              @click="doRefresh"
            >
              <RefreshCw class="size-4" :class="{ 'animate-spin': loading }" />
            </Button>
          </div>
        </div>
      </div>

      <div
        v-if="selectedCount > 0"
        class="flex flex-wrap items-center gap-2 rounded-lg border bg-muted/40 px-3 py-2"
      >
        <span class="text-xs font-medium tabular-nums text-muted-foreground">
          <template v-if="selectAllFiltered">
            {{ t('action.batch_selected_filtered', { count: selectedCount, total: filteredTotal }) }}
          </template>
          <template v-else>
            {{ t('action.batch_selected', { count: selectedCount }) }}
          </template>
        </span>
        <template v-for="item in batchActions" :key="item.action">
          <template v-if="confirmBatch === item.action">
            <Button
              variant="destructive"
              size="sm"
              type="button"
              :disabled="batchBusy"
              @click="executeBatch(item.action)"
            >
              <LoaderCircle v-if="batchBusy" class="size-3.5 animate-spin" />
              {{ confirmBatchLabel }}
            </Button>
            <Button
              variant="outline"
              size="sm"
              type="button"
              :disabled="batchBusy"
              @click="confirmBatch = null"
            >
              {{ t('chats.cancel') }}
            </Button>
          </template>
          <Button
            v-else
            :variant="item.destructive ? 'outline' : 'secondary'"
            size="sm"
            class="gap-1.5"
            type="button"
            :disabled="batchBusy"
            @click="triggerBatch(item.action)"
          >
            <LoaderCircle v-if="batchBusy && confirmBatch === null" class="size-3.5 animate-spin" />
            <CirclePause v-else-if="item.action === 'pause'" class="size-3.5" />
            <Play v-else-if="item.action === 'resume'" class="size-3.5" />
            <RotateCw v-else-if="item.action === 'retry'" class="size-3.5" />
            <Ban v-else-if="item.action === 'cancel'" class="size-3.5" />
            <Trash2 v-else class="size-3.5" />
            {{ item.label }}
          </Button>
        </template>
        <Button
          variant="ghost"
          size="sm"
          type="button"
          class="ml-auto"
          :disabled="batchBusy"
          @click="confirmBatch = null; clearSelection()"
        >
          {{ t('action.clear_selection') }}
        </Button>
      </div>

      <div v-if="query.tab === 'done'" class="flex flex-wrap items-center gap-1.5">
        <Button
          v-for="pill in statusPills"
          :key="pill.value"
          :variant="query.statusFilter === pill.value ? 'secondary' : 'ghost'"
          size="xs"
          type="button"
          class="rounded-full"
          :class="
            query.statusFilter === pill.value
              ? 'bg-foreground text-background hover:bg-foreground/90'
              : 'text-muted-foreground'
          "
          :aria-pressed="query.statusFilter === pill.value"
          @click="setStatusFilter(pill.value)"
        >
          {{ pill.label }}
        </Button>
      </div>
    </div>

    <CardContent class="p-0">
      <div :class="{ 'opacity-60 transition-opacity': query.tab !== 'active' && done.loading && done.items.length > 0 }">
        <template v-if="query.tab === 'active'">
          <div
            v-if="activeTruncated"
            class="border-b bg-muted/40 px-5 py-2 text-xs text-muted-foreground"
          >
            {{ t('notice.active_truncated', { total: activeTotal, shown: activeTasks.length }) }}
          </div>
          <TaskTable v-if="paginatedActive.length" :tasks="paginatedActive" />
          <EmptyState v-else-if="query.search || query.statusFilter !== 'all'" kind="search" />
          <EmptyState v-else kind="active" />

          <div v-if="activeTotalPages > 1" class="flex flex-nowrap items-center justify-between gap-2 border-t px-4 py-3 sm:px-5">
            <Button
              variant="outline"
              size="sm"
              type="button"
              class="shrink-0"
              :disabled="query.page <= 1"
              @click="goToPage(query.page - 1)"
            >
              <ChevronLeft class="size-4" />
              {{ t('pagination.prev') }}
            </Button>
            <span class="truncate text-center text-xs tabular-nums text-muted-foreground">
              <span class="sm:hidden">{{ query.page }} / {{ activeTotalPages }}</span>
              <span class="hidden sm:inline">{{ t('pagination.info', { page: query.page, pages: activeTotalPages, total: filteredActive.length }) }}</span>
            </span>
            <Button
              variant="outline"
              size="sm"
              type="button"
              class="shrink-0"
              :disabled="query.page >= activeTotalPages"
              @click="goToPage(query.page + 1)"
            >
              {{ t('pagination.next') }}
              <ChevronRight class="size-4" />
            </Button>
          </div>
        </template>

        <template v-else>
          <div v-if="done.loading && !done.items.length" class="flex items-center justify-center gap-2 py-12 text-sm text-muted-foreground">
            <LoaderCircle class="size-4 animate-spin" />
            <span>{{ t('loading') }}</span>
          </div>
          <TaskTable v-else-if="done.items.length" :tasks="done.items" />
          <Alert v-else-if="done.error" variant="destructive" class="m-4">
            <TriangleExclamationPoint class="size-4" />
            <AlertDescription>{{ t(done.error) }}</AlertDescription>
          </Alert>
          <EmptyState v-else-if="query.search || query.statusFilter !== 'all'" kind="search" />
          <EmptyState v-else-if="query.tab === 'queued'" kind="queued" />
          <EmptyState v-else kind="done" />

          <Alert v-if="done.error && done.items.length" variant="destructive" class="m-4">
            <TriangleExclamationPoint class="size-4" />
            <AlertDescription>{{ t(done.error) }}</AlertDescription>
          </Alert>

          <div v-if="done.totalPages > 1" class="flex flex-nowrap items-center justify-between gap-2 border-t px-4 py-3 sm:px-5">
            <Button
              variant="outline"
              size="sm"
              type="button"
              class="shrink-0"
              :disabled="query.page <= 1 || done.loading"
              @click="goToPage(query.page - 1)"
            >
              <ChevronLeft class="size-4" />
              {{ t('pagination.prev') }}
            </Button>
            <span class="truncate text-center text-xs tabular-nums text-muted-foreground">
              <span class="sm:hidden">{{ query.page }} / {{ done.totalPages }}</span>
              <span class="hidden sm:inline">{{ t('pagination.info', { page: query.page, pages: done.totalPages, total: done.total }) }}</span>
            </span>
            <Button
              variant="outline"
              size="sm"
              type="button"
              class="shrink-0"
              :disabled="query.page >= done.totalPages || done.loading"
              @click="goToPage(query.page + 1)"
            >
              {{ t('pagination.next') }}
              <ChevronRight class="size-4" />
            </Button>
          </div>
        </template>
      </div>
    </CardContent>
  </Card>

  <TaskDetailDrawer />
</template>
