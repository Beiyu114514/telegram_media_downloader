<script setup lang="ts">
import { computed, onBeforeUnmount, ref, watch } from 'vue'
import {
  ArrowDownWideNarrow,
  ArrowUpNarrowWide,
  ChevronLeft,
  ChevronRight,
  CircleCheck,
  Download,
  LoaderCircle,
  RefreshCw,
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
import type { TaskStatus } from '../types/download'
import EmptyState from './EmptyState.vue'
import TaskDetailDrawer from './TaskDetailDrawer.vue'
import TaskTable from './TaskTable.vue'

const {
  query,
  done,
  filteredActive,
  summary,
  clearingDone,
  setTab,
  loadDone,
  refresh,
  clearDone,
  goToPage,
} = useDownloadStore()

const refreshing = ref(false)
const confirmClear = ref(false)
let searchTimer: ReturnType<typeof setTimeout> | null = null

const activeTotal = computed(() => summary.value?.active_count ?? 0)
const doneTotal = computed(() => {
  const current = summary.value
  if (!current) return 0
  return current.completed_count + current.failed_count + current.skipped_count
})

const sortOptions = computed(() =>
  ['updated_at', 'file_name', 'progress', 'speed_bps', 'total_bytes'].map(
    (value) => ({ value, label: t(`sort.${value}`) }),
  ),
)

const statusPills = computed<Array<{ value: 'all' | TaskStatus; label: string }>>(() => {
  if (query.tab === 'active') {
    return [
      { value: 'all', label: t('filter.all') },
      { value: 'downloading', label: t('status.downloading') },
      { value: 'paused', label: t('status.paused') },
    ]
  }
  return [
    { value: 'all', label: t('filter.all') },
    { value: 'completed', label: t('status.completed') },
    { value: 'failed', label: t('status.failed') },
    { value: 'skipped', label: t('status.skipped') },
  ]
})

const loading = computed(() =>
  query.tab === 'done' ? done.loading : refreshing.value,
)

watch(
  () => query.search,
  () => {
    query.page = 1
    if (query.tab === 'done') {
      if (searchTimer) clearTimeout(searchTimer)
      searchTimer = setTimeout(() => {
        if (query.tab === 'done') void loadDone()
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
    if (query.tab === 'done') {
      void loadDone()
    }
  },
)

onBeforeUnmount(() => {
  if (searchTimer) clearTimeout(searchTimer)
})

function onTabChange(value: 'active' | 'done'): void {
  confirmClear.value = false
  if (searchTimer) {
    clearTimeout(searchTimer)
    searchTimer = null
  }
  setTab(value)
}

function setStatusFilter(status: 'all' | TaskStatus): void {
  if (query.statusFilter === status) return
  query.statusFilter = status
  query.page = 1
  if (query.tab === 'done') {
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
          class="inline-flex w-fit items-center gap-1 rounded-lg bg-muted p-1 text-muted-foreground"
          role="group"
          :aria-label="`${t('tabs.active')} / ${t('tabs.done')}`"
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

          <Select :model-value="query.sort" @update:model-value="onSortChange">
            <SelectTrigger
              class="h-8 w-[140px] text-xs"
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
            :disabled="loading"
            :title="t('toolbar.refresh')"
            :aria-label="t('toolbar.refresh')"
            @click="doRefresh"
          >
            <RefreshCw class="size-4" :class="{ 'animate-spin': loading }" />
          </Button>
        </div>
      </div>

      <div class="flex flex-wrap items-center gap-1.5">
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
      <div :class="{ 'opacity-60 transition-opacity': query.tab === 'done' && done.loading && done.items.length > 0 }">
        <template v-if="query.tab === 'active'">
          <TaskTable v-if="filteredActive.length" :tasks="filteredActive" />
          <EmptyState v-else-if="query.search || query.statusFilter !== 'all'" kind="search" />
          <EmptyState v-else kind="active" />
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
          <EmptyState v-else kind="done" />

          <Alert v-if="done.error && done.items.length" variant="destructive" class="m-4">
            <TriangleExclamationPoint class="size-4" />
            <AlertDescription>{{ t(done.error) }}</AlertDescription>
          </Alert>

          <div v-if="done.totalPages > 1" class="flex flex-wrap items-center justify-between gap-3 border-t px-5 py-3">
            <Button
              variant="outline"
              size="sm"
              type="button"
              :disabled="query.page <= 1 || done.loading"
              @click="goToPage(query.page - 1)"
            >
              <ChevronLeft class="size-4" />
              {{ t('pagination.prev') }}
            </Button>
            <span class="text-xs tabular-nums text-muted-foreground">
              {{ t('pagination.info', { page: query.page, pages: done.totalPages, total: done.total }) }}
            </span>
            <Button
              variant="outline"
              size="sm"
              type="button"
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
