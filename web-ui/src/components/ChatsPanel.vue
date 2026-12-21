<script setup lang="ts">
import {
  computed,
  onActivated,
  onBeforeUnmount,
  onDeactivated,
  onMounted,
  reactive,
  ref,
} from 'vue'
import {
  CircleCheck,
  LayoutGrid,
  List,
  LoaderCircle,
  MessageSquare,
  Pencil,
  Play,
  Plus,
  RefreshCw,
  Save,
  Search,
  Square,
  Trash2,
  TriangleExclamationPoint,
  X,
} from '@lucide/vue'
import { Alert, AlertDescription } from '@/components/ui/alert'
import { Badge } from '@/components/ui/badge'
import { Button } from '@/components/ui/button'
import { Card, CardContent } from '@/components/ui/card'
import { Checkbox } from '@/components/ui/checkbox'
import { Input } from '@/components/ui/input'
import { Label } from '@/components/ui/label'
import { Progress } from '@/components/ui/progress'
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from '@/components/ui/table'
import { Textarea } from '@/components/ui/textarea'
import { t } from '../i18n'
import { useChatsStore } from '../stores/chats'
import type { ChatItem, ChatPayload, ChatStatus } from '../types/chat'
import SlideDrawer from './SlideDrawer.vue'

const VIEW_STORAGE_KEY = 'tmd-chats-view'

const {
  chats,
  clientReady,
  chatsLoading,
  chatsSaving,
  chatsError,
  chatsNotice,
  chatFieldErrors,
  busyChatKeys,
  loadChats,
  saveNewChat,
  saveEditedChat,
  removeChat,
  triggerStartChat,
  triggerStopChat,
  clearChatFieldError,
  clearChatFieldErrors,
  resetChatsFeedback,
} = useChatsStore()

const formOpen = ref(false)
const editingKey = ref<string | null>(null)
const pendingDeleteKey = ref<string | null>(null)
const searchQuery = ref('')
const statusFilter = ref<'all' | ChatStatus>('all')

function loadInitialViewMode(): 'table' | 'cards' {
  try {
    const saved = localStorage.getItem(VIEW_STORAGE_KEY)
    if (saved === 'table' || saved === 'cards') return saved
  } catch {
    // Ignore storage failures.
  }
  if (
    typeof window !== 'undefined' &&
    typeof window.matchMedia === 'function' &&
    window.matchMedia('(max-width: 767px)').matches
  ) {
    return 'cards'
  }
  return 'table'
}

const viewMode = ref<'table' | 'cards'>(loadInitialViewMode())

function setViewMode(mode: 'table' | 'cards'): void {
  viewMode.value = mode
  try {
    localStorage.setItem(VIEW_STORAGE_KEY, mode)
  } catch {
    // Ignore storage failures.
  }
}

let pollTimer: ReturnType<typeof setInterval> | null = null
let skipNextActivated = false

const form = reactive({
  chat_id: '',
  last_read_message_id: 0 as number,
  download_filter: '',
  topic_title: '',
  upload_telegram_chat_id: '',
  start_now: true,
})

function startPolling(): void {
  if (pollTimer !== null) return
  pollTimer = setInterval(() => {
    void loadChats(true)
  }, 3000)
}

function stopPolling(): void {
  if (pollTimer !== null) {
    clearInterval(pollTimer)
    pollTimer = null
  }
}

onMounted(() => {
  skipNextActivated = true
  resetChatsFeedback()
  void loadChats()
  startPolling()
})

onActivated(() => {
  if (skipNextActivated) {
    skipNextActivated = false
    return
  }
  void loadChats(true)
  startPolling()
})

onDeactivated(stopPolling)
onBeforeUnmount(stopPolling)

const statusCounts = computed(() => {
  const counts: Record<string, number> = {
    all: chats.value.length,
    running: 0,
    idle: 0,
    stopped: 0,
    completed: 0,
    stopping: 0,
  }
  for (const item of chats.value) {
    counts[item.status] = (counts[item.status] || 0) + 1
  }
  return counts
})

const filterPills = computed<Array<{ value: 'all' | ChatStatus; label: string; count: number }>>(
  () => {
    const pills: Array<{ value: 'all' | ChatStatus; label: string; count: number }> = [
      { value: 'all', label: t('chats.status_all'), count: statusCounts.value.all },
      { value: 'running', label: t('chats.status.running'), count: statusCounts.value.running },
    ]
    if (statusCounts.value.stopping > 0 || statusFilter.value === 'stopping') {
      pills.push({
        value: 'stopping',
        label: t('chats.status.stopping'),
        count: statusCounts.value.stopping,
      })
    }
    pills.push(
      { value: 'idle', label: t('chats.status.idle'), count: statusCounts.value.idle },
      { value: 'completed', label: t('chats.status.completed'), count: statusCounts.value.completed },
      { value: 'stopped', label: t('chats.status.stopped'), count: statusCounts.value.stopped },
    )
    return pills
  },
)

const filteredChats = computed(() => {
  const needle = searchQuery.value.trim().toLowerCase()
  return chats.value.filter((item) => {
    if (statusFilter.value !== 'all' && item.status !== statusFilter.value) {
      return false
    }
    if (!needle) return true
    return [
      item.chat_id,
      item.key,
      item.topic_title,
      item.upload_telegram_chat_id,
      item.download_filter,
    ].some((val) => val.toLowerCase().includes(needle))
  })
})

function resetFilters(): void {
  searchQuery.value = ''
  statusFilter.value = 'all'
}

function resetFormValues(): void {
  form.chat_id = ''
  form.last_read_message_id = 0
  form.download_filter = ''
  form.topic_title = ''
  form.upload_telegram_chat_id = ''
  form.start_now = clientReady.value
}

function openCreateForm(): void {
  clearChatFieldErrors()
  editingKey.value = null
  pendingDeleteKey.value = null
  resetFormValues()
  formOpen.value = true
}

function openEditForm(item: ChatItem): void {
  clearChatFieldErrors()
  editingKey.value = item.key
  pendingDeleteKey.value = null
  form.chat_id = item.chat_id
  form.last_read_message_id = item.last_read_message_id
  form.download_filter = item.download_filter
  form.topic_title = item.topic_title
  form.upload_telegram_chat_id = item.upload_telegram_chat_id
  form.start_now = false
  formOpen.value = true
}

function closeForm(): void {
  formOpen.value = false
  editingKey.value = null
  clearChatFieldErrors()
}

const localErrors = computed<Record<string, string>>(() => {
  const errors: Record<string, string> = {}
  if (!form.chat_id.trim()) {
    errors.chat_id = t('chats.err_chat_id')
  }
  if (
    !Number.isInteger(form.last_read_message_id) ||
    form.last_read_message_id < 0
  ) {
    errors.last_read_message_id = t('chats.err_last_read_message_id')
  }
  const topic = form.topic_title.trim()
  if (
    topic &&
    (topic.includes('/') ||
      topic.includes('\\') ||
      topic === '.' ||
      topic === '..')
  ) {
    errors.topic_title = t('chats.err_topic_title')
  }
  return errors
})

function fieldError(field: string): string {
  return chatFieldErrors[field] || localErrors.value[field] || ''
}

const canSubmit = computed(
  () => Object.keys(localErrors.value).length === 0 && !chatsSaving.value,
)

function updateLastReadId(value: string | number): void {
  form.last_read_message_id = value === '' ? Number.NaN : Number(value)
  clearChatFieldError('last_read_message_id')
}

function numberInputValue(value: number): number | string {
  return Number.isFinite(value) ? value : ''
}

function buildPayload(): ChatPayload {
  const payload: ChatPayload = {
    chat_id: form.chat_id.trim(),
    last_read_message_id: form.last_read_message_id,
    download_filter: form.download_filter.trim(),
    topic_title: form.topic_title.trim(),
    upload_telegram_chat_id: form.upload_telegram_chat_id.trim(),
  }
  if (editingKey.value === null) {
    payload.start_now = form.start_now
  }
  return payload
}

async function submitForm(): Promise<void> {
  if (!canSubmit.value) return
  clearChatFieldErrors()
  const ok =
    editingKey.value === null
      ? await saveNewChat(buildPayload())
      : await saveEditedChat(editingKey.value, buildPayload())
  if (ok) {
    formOpen.value = false
    editingKey.value = null
  }
}

async function confirmDelete(key: string): Promise<void> {
  const ok = await removeChat(key)
  if (ok && editingKey.value === key) {
    closeForm()
  }
  pendingDeleteKey.value = null
}

function statusVariant(
  status: ChatStatus,
): 'default' | 'secondary' | 'outline' | 'destructive' {
  if (status === 'running') return 'default'
  if (status === 'completed') return 'secondary'
  if (status === 'stopping') return 'destructive'
  return 'outline'
}

function isRunningStatus(status: ChatStatus): boolean {
  return status === 'running' || status === 'stopping'
}

function duplicateSuffix(item: ChatItem): string {
  if (item.key === item.chat_id) return ''
  const idx = item.key.lastIndexOf('#')
  return idx >= 0 ? item.key.slice(idx) : item.key
}

function hasMeta(item: ChatItem): boolean {
  return Boolean(
    item.download_filter || item.topic_title || item.upload_telegram_chat_id,
  )
}

function progressPercent(item: ChatItem): number {
  if (item.total_task <= 0) return item.status === 'completed' ? 100 : 0
  return Math.min(100, Math.round((item.finish_task / item.total_task) * 100))
}
</script>

<template>
  <div class="flex flex-col gap-6 pb-3">
    <div class="flex flex-col gap-3 sm:flex-row sm:items-center sm:justify-between">
      <div class="space-y-1">
        <div class="flex flex-wrap items-center gap-2">
          <h1 class="text-2xl font-semibold text-balance">
            {{ t('chats.title') }}
          </h1>
          <Badge
            :variant="clientReady ? 'secondary' : 'outline'"
            class="gap-1.5 text-[11px] font-normal"
          >
            <span
              class="size-1.5 rounded-full"
              :class="clientReady ? 'bg-emerald-500' : 'bg-muted-foreground'"
            />
            {{
              clientReady
                ? t('chats.client_ready_badge')
                : t('chats.client_offline_badge')
            }}
          </Badge>
        </div>
        <p class="text-sm text-muted-foreground text-pretty">{{ t('chats.subtitle') }}</p>
      </div>

      <div class="flex shrink-0 items-center gap-2">
        <Button
          variant="outline"
          size="sm"
          class="gap-1.5"
          type="button"
          :disabled="chatsLoading"
          @click="loadChats()"
        >
          <RefreshCw class="size-4" :class="{ 'animate-spin': chatsLoading }" />
          {{ t('toolbar.refresh') }}
        </Button>
        <Button
          size="sm"
          class="gap-1.5"
          type="button"
          @click="openCreateForm"
        >
          <Plus class="size-4" />
          {{ t('chats.add') }}
        </Button>
      </div>
    </div>

    <Alert v-if="chatsError && !formOpen" variant="destructive">
      <TriangleExclamationPoint class="size-4" />
      <AlertDescription>{{ t(chatsError) }}</AlertDescription>
    </Alert>

    <Alert
      v-if="chatsNotice"
      class="border-emerald-500/30 bg-emerald-500/10 text-emerald-700 dark:text-emerald-400"
    >
      <CircleCheck class="size-4" />
      <AlertDescription class="text-emerald-700 dark:text-emerald-400">
        {{ t(chatsNotice) }}
      </AlertDescription>
    </Alert>

    <!-- Toolbar -->
    <div
      v-if="chats.length > 0"
      class="flex flex-col gap-3 sm:flex-row sm:items-center sm:justify-between"
    >
      <div class="flex flex-wrap items-center gap-1.5">
        <Button
          v-for="pill in filterPills"
          :key="pill.value"
          :variant="statusFilter === pill.value ? 'secondary' : 'ghost'"
          size="xs"
          type="button"
          class="gap-1.5 rounded-full"
          :class="
            statusFilter === pill.value
              ? 'bg-foreground text-background hover:bg-foreground/90'
              : 'text-muted-foreground'
          "
          :aria-pressed="statusFilter === pill.value"
          @click="statusFilter = pill.value"
        >
          <span>{{ pill.label }}</span>
          <span class="font-mono text-[10px] tabular-nums opacity-75">{{ pill.count }}</span>
        </Button>
      </div>

      <div class="flex items-center gap-2">
        <div class="relative flex-1 sm:w-[220px] sm:flex-none">
          <Search class="pointer-events-none absolute left-2.5 top-1/2 size-4 -translate-y-1/2 text-muted-foreground" />
          <Input
            v-model="searchQuery"
            type="text"
            class="h-8 pr-8 pl-8 text-xs"
            :placeholder="t('chats.search')"
            :aria-label="t('chats.search')"
          />
          <Button
            v-if="searchQuery"
            variant="ghost"
            size="icon-xs"
            class="absolute right-1 top-1/2 -translate-y-1/2"
            type="button"
            :aria-label="t('toolbar.clear')"
            @click="searchQuery = ''"
          >
            <X class="size-3" />
          </Button>
        </div>

        <div class="inline-flex rounded-md border bg-muted/40 p-0.5">
          <Button
            :variant="viewMode === 'table' ? 'secondary' : 'ghost'"
            size="icon-xs"
            class="size-7"
            type="button"
            :title="t('chats.view_table')"
            :aria-label="t('chats.view_table')"
            :aria-pressed="viewMode === 'table'"
            @click="setViewMode('table')"
          >
            <List class="size-3.5" />
          </Button>
          <Button
            :variant="viewMode === 'cards' ? 'secondary' : 'ghost'"
            size="icon-xs"
            class="size-7"
            type="button"
            :title="t('chats.view_cards')"
            :aria-label="t('chats.view_cards')"
            :aria-pressed="viewMode === 'cards'"
            @click="setViewMode('cards')"
          >
            <LayoutGrid class="size-3.5" />
          </Button>
        </div>
      </div>
    </div>

    <!-- Empty / loading / no match -->
    <Card v-if="chatsLoading && !chats.length" class="py-14">
      <CardContent class="flex items-center justify-center gap-2 text-sm text-muted-foreground">
        <LoaderCircle class="size-4 animate-spin" />
        <span>{{ t('loading') }}</span>
      </CardContent>
    </Card>

    <Card v-else-if="!chats.length" class="py-14">
      <CardContent class="flex flex-col items-center justify-center gap-3 px-6 text-center">
        <div class="flex size-11 items-center justify-center rounded-lg border bg-muted text-muted-foreground">
          <MessageSquare class="size-5" />
        </div>
        <div class="space-y-1">
          <p class="text-sm font-medium">{{ t('chats.empty_title') }}</p>
          <p class="max-w-md text-xs text-muted-foreground text-pretty">
            {{ t('chats.empty_detail') }}
          </p>
        </div>
        <Button size="sm" class="mt-1 gap-1.5" type="button" @click="openCreateForm">
          <Plus class="size-4" />
          {{ t('chats.add') }}
        </Button>
      </CardContent>
    </Card>

    <Card v-else-if="!filteredChats.length" class="py-12">
      <CardContent class="flex flex-col items-center justify-center gap-2.5 px-6 text-center">
        <p class="text-sm font-medium">{{ t('chats.no_match_title') }}</p>
        <p class="text-xs text-muted-foreground">{{ t('chats.no_match_detail') }}</p>
        <Button variant="outline" size="sm" type="button" @click="resetFilters">
          {{ t('chats.reset_filters') }}
        </Button>
      </CardContent>
    </Card>

    <!-- Card Grid View -->
    <div
      v-else-if="viewMode === 'cards'"
      class="grid gap-4 sm:grid-cols-2 xl:grid-cols-3"
    >
      <Card
        v-for="item in filteredChats"
        :key="item.key"
        class="flex flex-col justify-between gap-4 py-4"
      >
        <CardContent class="flex flex-col gap-3 px-4 py-0">
          <div class="flex items-start justify-between gap-2">
            <div class="min-w-0 space-y-1">
              <div class="flex flex-wrap items-center gap-1.5">
                <span class="truncate font-mono text-sm font-semibold">{{ item.chat_id }}</span>
                <Badge
                  v-if="duplicateSuffix(item)"
                  variant="outline"
                  class="h-5 font-mono text-[10px]"
                >
                  {{ duplicateSuffix(item) }}
                </Badge>
              </div>
              <div class="font-mono text-[11px] text-muted-foreground tabular-nums">
                {{ t('chats.cursor_label') }}: {{ item.last_read_message_id }}
              </div>
            </div>
            <Badge :variant="statusVariant(item.status)" class="shrink-0 text-[11px]">
              {{ t(`chats.status.${item.status}`) }}
            </Badge>
          </div>

          <div class="space-y-1.5">
            <div class="flex items-center justify-between text-xs font-mono tabular-nums text-muted-foreground">
              <span>{{ item.finish_task }} / {{ item.total_task }}</span>
              <Badge
                v-if="item.retry_count > 0"
                variant="outline"
                class="h-4 px-1 text-[10px]"
              >
                {{ t('chats.retry_badge', { count: item.retry_count }) }}
              </Badge>
            </div>
            <Progress :model-value="progressPercent(item)" class="h-1.5" />
          </div>

          <div v-if="hasMeta(item)" class="space-y-1 border-t pt-2.5 text-xs">
            <div v-if="item.topic_title" class="truncate">
              <span class="text-muted-foreground">{{ t('chats.meta_topic') }}:</span>
              {{ item.topic_title }}
            </div>
            <div v-if="item.upload_telegram_chat_id" class="truncate font-mono">
              <span class="font-sans text-muted-foreground">{{ t('chats.meta_upload') }}:</span>
              {{ item.upload_telegram_chat_id }}
            </div>
            <div
              v-if="item.download_filter"
              class="truncate font-mono text-[11px] text-muted-foreground"
              :title="item.download_filter"
            >
              {{ item.download_filter }}
            </div>
          </div>
        </CardContent>

        <div class="flex items-center justify-between gap-2 border-t px-4 pt-3">
          <template v-if="pendingDeleteKey === item.key">
            <div class="flex w-full items-center justify-end gap-1.5">
              <Button
                variant="destructive"
                size="xs"
                type="button"
                :disabled="!!busyChatKeys[item.key]"
                @click="confirmDelete(item.key)"
              >
                {{ t('chats.confirm_delete') }}
              </Button>
              <Button
                variant="outline"
                size="xs"
                type="button"
                :disabled="!!busyChatKeys[item.key]"
                @click="pendingDeleteKey = null"
              >
                {{ t('chats.cancel') }}
              </Button>
            </div>
          </template>
          <template v-else>
            <Button
              v-if="isRunningStatus(item.status)"
              variant="outline"
              size="xs"
              class="gap-1"
              type="button"
              :disabled="
                !!busyChatKeys[item.key] ||
                !clientReady ||
                item.status === 'stopping'
              "
              @click="triggerStopChat(item.key)"
            >
              <Square class="size-3" />
              {{ t('chats.action_stop') }}
            </Button>
            <Button
              v-else
              variant="outline"
              size="xs"
              class="gap-1"
              type="button"
              :disabled="!!busyChatKeys[item.key] || !clientReady"
              @click="triggerStartChat(item.key)"
            >
              <Play class="size-3" />
              {{ t('chats.action_start') }}
            </Button>

            <div class="flex items-center gap-1">
              <Button
                variant="ghost"
                size="icon-xs"
                type="button"
                :disabled="!!busyChatKeys[item.key]"
                :title="t('chats.action_edit')"
                :aria-label="t('chats.action_edit')"
                @click="openEditForm(item)"
              >
                <Pencil class="size-3.5" />
              </Button>
              <Button
                variant="ghost"
                size="icon-xs"
                class="text-destructive hover:bg-destructive/10 hover:text-destructive"
                type="button"
                :disabled="!!busyChatKeys[item.key]"
                :title="t('chats.action_delete')"
                :aria-label="t('chats.action_delete')"
                @click="pendingDeleteKey = item.key"
              >
                <Trash2 class="size-3.5" />
              </Button>
            </div>
          </template>
        </div>
      </Card>
    </div>

    <!-- Table View -->
    <Card v-else class="gap-0 overflow-hidden py-0">
      <CardContent class="p-0">
        <Table>
          <TableHeader>
            <TableRow class="bg-muted/40 hover:bg-muted/40">
              <TableHead class="pl-5">{{ t('chats.col_chat') }}</TableHead>
              <TableHead>{{ t('chats.col_status') }}</TableHead>
              <TableHead>{{ t('chats.col_progress') }}</TableHead>
              <TableHead>{{ t('chats.col_rules') }}</TableHead>
              <TableHead class="pr-5 text-right">{{ t('chats.col_actions') }}</TableHead>
            </TableRow>
          </TableHeader>
          <TableBody>
            <TableRow v-for="item in filteredChats" :key="item.key">
              <TableCell class="pl-5 align-top">
                <div class="flex flex-wrap items-center gap-1.5">
                  <span class="font-mono text-sm font-medium">{{ item.chat_id }}</span>
                  <Badge
                    v-if="duplicateSuffix(item)"
                    variant="outline"
                    class="h-5 font-mono text-[10px]"
                  >
                    {{ duplicateSuffix(item) }}
                  </Badge>
                </div>
              </TableCell>

              <TableCell class="align-top">
                <Badge :variant="statusVariant(item.status)" class="text-[11px]">
                  {{ t(`chats.status.${item.status}`) }}
                </Badge>
              </TableCell>

              <TableCell class="align-top font-mono text-xs tabular-nums">
                <div class="flex flex-col gap-1">
                  <span>
                    {{ t('chats.cursor_label') }}: {{ item.last_read_message_id }}
                  </span>
                  <span class="text-muted-foreground">
                    {{ item.finish_task }} / {{ item.total_task }}
                    <Badge
                      v-if="item.retry_count > 0"
                      variant="outline"
                      class="ml-1 h-4 px-1 text-[10px]"
                    >
                      {{ t('chats.retry_badge', { count: item.retry_count }) }}
                    </Badge>
                  </span>
                </div>
              </TableCell>

              <TableCell class="max-w-[320px] align-top text-xs">
                <div v-if="hasMeta(item)" class="flex flex-col gap-1">
                  <span v-if="item.topic_title" class="truncate">
                    <span class="text-muted-foreground">{{ t('chats.meta_topic') }}:</span>
                    {{ item.topic_title }}
                  </span>
                  <span v-if="item.upload_telegram_chat_id" class="truncate font-mono">
                    <span class="font-sans text-muted-foreground">
                      {{ t('chats.meta_upload') }}:
                    </span>
                    {{ item.upload_telegram_chat_id }}
                  </span>
                  <span
                    v-if="item.download_filter"
                    class="truncate font-mono text-muted-foreground"
                    :title="item.download_filter"
                  >
                    {{ item.download_filter }}
                  </span>
                </div>
                <span v-else class="text-muted-foreground">—</span>
              </TableCell>

              <TableCell class="pr-5 text-right align-top">
                <div
                  v-if="pendingDeleteKey === item.key"
                  class="flex items-center justify-end gap-1.5"
                >
                  <Button
                    variant="destructive"
                    size="xs"
                    type="button"
                    :disabled="!!busyChatKeys[item.key]"
                    @click="confirmDelete(item.key)"
                  >
                    {{ t('chats.confirm_delete') }}
                  </Button>
                  <Button
                    variant="outline"
                    size="xs"
                    type="button"
                    :disabled="!!busyChatKeys[item.key]"
                    @click="pendingDeleteKey = null"
                  >
                    {{ t('chats.cancel') }}
                  </Button>
                </div>

                <div v-else class="flex items-center justify-end gap-1">
                  <Button
                    v-if="isRunningStatus(item.status)"
                    variant="outline"
                    size="icon-sm"
                    type="button"
                    :disabled="
                      !!busyChatKeys[item.key] ||
                      !clientReady ||
                      item.status === 'stopping'
                    "
                    :title="t('chats.action_stop')"
                    :aria-label="t('chats.action_stop')"
                    @click="triggerStopChat(item.key)"
                  >
                    <Square class="size-3.5" />
                  </Button>
                  <Button
                    v-else
                    variant="outline"
                    size="icon-sm"
                    type="button"
                    :disabled="!!busyChatKeys[item.key] || !clientReady"
                    :title="t('chats.action_start')"
                    :aria-label="t('chats.action_start')"
                    @click="triggerStartChat(item.key)"
                  >
                    <Play class="size-3.5" />
                  </Button>

                  <Button
                    variant="ghost"
                    size="icon-sm"
                    type="button"
                    :disabled="!!busyChatKeys[item.key]"
                    :title="t('chats.action_edit')"
                    :aria-label="t('chats.action_edit')"
                    @click="openEditForm(item)"
                  >
                    <Pencil class="size-3.5" />
                  </Button>

                  <Button
                    variant="ghost"
                    size="icon-sm"
                    class="text-destructive hover:bg-destructive/10 hover:text-destructive"
                    type="button"
                    :disabled="!!busyChatKeys[item.key]"
                    :title="t('chats.action_delete')"
                    :aria-label="t('chats.action_delete')"
                    @click="pendingDeleteKey = item.key"
                  >
                    <Trash2 class="size-3.5" />
                  </Button>
                </div>
              </TableCell>
            </TableRow>
          </TableBody>
        </Table>
      </CardContent>
    </Card>

    <!-- Slide-Over Create / Edit Drawer -->
    <SlideDrawer
      :open="formOpen"
      :title="editingKey === null ? t('chats.form_add_title') : t('chats.form_edit_title')"
      :description="
        editingKey === null
          ? t('chats.form_add_desc')
          : t('chats.form_edit_desc', { key: editingKey })
      "
      width-class="max-w-lg"
      @close="closeForm"
    >
      <div class="flex flex-col gap-5">
        <Alert v-if="chatsError" variant="destructive">
          <TriangleExclamationPoint class="size-4" />
          <AlertDescription>{{ t(chatsError) }}</AlertDescription>
        </Alert>

        <div class="grid gap-2">
          <Label for="chat-form-id">{{ t('chats.field_chat_id') }}</Label>
          <Input
            id="chat-form-id"
            v-model="form.chat_id"
            class="font-mono"
            type="text"
            spellcheck="false"
            autocomplete="off"
            :placeholder="t('chats.placeholder_chat_id')"
            :aria-invalid="!!fieldError('chat_id') || undefined"
            @input="clearChatFieldError('chat_id')"
          />
          <p v-if="fieldError('chat_id')" class="text-xs text-destructive">
            {{ fieldError('chat_id') }}
          </p>
          <p v-else class="text-xs text-muted-foreground">
            {{ t('chats.hint_chat_id') }}
          </p>
        </div>

        <div class="grid gap-2">
          <Label for="chat-form-last-id">
            {{ t('chats.field_last_read_message_id') }}
          </Label>
          <Input
            id="chat-form-last-id"
            :model-value="numberInputValue(form.last_read_message_id)"
            class="font-mono"
            type="number"
            min="0"
            step="1"
            :aria-invalid="!!fieldError('last_read_message_id') || undefined"
            @update:model-value="updateLastReadId"
          />
          <p v-if="fieldError('last_read_message_id')" class="text-xs text-destructive">
            {{ fieldError('last_read_message_id') }}
          </p>
          <p v-else class="text-xs text-muted-foreground">
            {{ t('chats.hint_last_read_message_id') }}
          </p>
        </div>

        <div class="grid gap-2">
          <Label for="chat-form-topic">{{ t('chats.field_topic_title') }}</Label>
          <Input
            id="chat-form-topic"
            v-model="form.topic_title"
            type="text"
            autocomplete="off"
            :placeholder="t('chats.placeholder_topic_title')"
            :aria-invalid="!!fieldError('topic_title') || undefined"
            @input="clearChatFieldError('topic_title')"
          />
          <p v-if="fieldError('topic_title')" class="text-xs text-destructive">
            {{ fieldError('topic_title') }}
          </p>
          <p v-else class="text-xs text-muted-foreground">
            {{ t('chats.hint_topic_title') }}
          </p>
        </div>

        <div class="grid gap-2">
          <Label for="chat-form-upload">
            {{ t('chats.field_upload_telegram_chat_id') }}
          </Label>
          <Input
            id="chat-form-upload"
            v-model="form.upload_telegram_chat_id"
            class="font-mono"
            type="text"
            spellcheck="false"
            autocomplete="off"
            :placeholder="t('chats.placeholder_upload_chat_id')"
            :aria-invalid="!!fieldError('upload_telegram_chat_id') || undefined"
            @input="clearChatFieldError('upload_telegram_chat_id')"
          />
          <p
            v-if="fieldError('upload_telegram_chat_id')"
            class="text-xs text-destructive"
          >
            {{ fieldError('upload_telegram_chat_id') }}
          </p>
          <p v-else class="text-xs text-muted-foreground">
            {{ t('chats.hint_upload_telegram_chat_id') }}
          </p>
        </div>

        <div class="grid gap-2">
          <Label for="chat-form-filter">{{ t('chats.field_download_filter') }}</Label>
          <Textarea
            id="chat-form-filter"
            v-model="form.download_filter"
            class="min-h-[96px] font-mono text-xs"
            rows="4"
            spellcheck="false"
            :placeholder="t('chats.placeholder_download_filter')"
            :aria-invalid="!!fieldError('download_filter') || undefined"
            @input="clearChatFieldError('download_filter')"
          />
          <p v-if="fieldError('download_filter')" class="text-xs text-destructive">
            {{ fieldError('download_filter') }}
          </p>
          <p v-else class="text-xs text-muted-foreground">
            {{ t('chats.hint_download_filter') }}
          </p>
        </div>

        <Label
          v-if="editingKey === null"
          class="flex w-fit cursor-pointer items-center gap-2 text-sm font-normal"
        >
          <Checkbox
            :model-value="form.start_now"
            @update:model-value="(checked) => (form.start_now = checked === true)"
          />
          <span>{{ t('chats.field_start_now') }}</span>
        </Label>
      </div>

      <template #footer>
        <div class="flex items-center justify-end gap-2">
          <Button
            variant="outline"
            size="sm"
            type="button"
            :disabled="chatsSaving"
            @click="closeForm"
          >
            {{ t('chats.cancel') }}
          </Button>
          <Button
            size="sm"
            type="button"
            :disabled="!canSubmit"
            @click="submitForm"
          >
            <LoaderCircle v-if="chatsSaving" class="size-4 animate-spin" />
            <Save v-else class="size-4" />
            {{ chatsSaving ? t('config.saving') : t('chats.save') }}
          </Button>
        </div>
      </template>
    </SlideDrawer>
  </div>
</template>
