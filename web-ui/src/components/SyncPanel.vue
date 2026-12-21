<script setup lang="ts">
import {
  computed,
  onActivated,
  onBeforeUnmount,
  onDeactivated,
  onMounted,
  ref,
} from 'vue'
import {
  CalendarClock,
  History,
  ListChecks,
  Pause,
  Pencil,
  Play,
  Plus,
  RefreshCw,
  Square,
  Trash2,
  TriangleExclamationPoint,
} from '@lucide/vue'
import { Alert, AlertDescription } from '@/components/ui/alert'
import { Badge } from '@/components/ui/badge'
import { Button } from '@/components/ui/button'
import { Card, CardContent } from '@/components/ui/card'
import { t } from '../i18n'
import {
  ApiError,
  cancelJob,
  deleteJob,
  deleteSubscription,
  getFilterPresets,
  getJobItems,
  getJobs,
  getSubscriptions,
  runSubscription,
  toggleSubscription,
} from '../api/client'
import type {
  FilterPresetsResponse,
  JobItem,
  SubscriptionItem,
  SyncJob,
} from '../types/sync'
import { formatBytes, formatUpdatedAt } from '../utils/format'
import PullDrawer from './PullDrawer.vue'
import SlideDrawer from './SlideDrawer.vue'
import SubscriptionDrawer from './SubscriptionDrawer.vue'

const activeTab = ref<'subscriptions' | 'jobs'>('subscriptions')
const loading = ref(false)
const errorMessage = ref('')

const presets = ref<FilterPresetsResponse | null>(null)
const subscriptions = ref<SubscriptionItem[]>([])
const jobs = ref<SyncJob[]>([])
const schedulerReady = ref(false)

const pullOpen = ref(false)
const subDrawerOpen = ref(false)
const editingSub = ref<SubscriptionItem | null>(null)
const inspectingJob = ref<SyncJob | null>(null)
const jobItems = ref<JobItem[]>([])
const jobItemsLoading = ref(false)
const busyIds = ref<Record<string, boolean>>({})
const confirmDeleteSubId = ref<string | null>(null)

let pollTimer: ReturnType<typeof setInterval> | null = null
let loadReqId = 0
let loadController: AbortController | null = null
let itemsReqId = 0
let itemsController: AbortController | null = null
let skipNextActivated = false

function abortRequests(): void {
  if (loadController) {
    loadController.abort()
    loadController = null
  }
  if (itemsController) {
    itemsController.abort()
    itemsController = null
  }
}

async function loadAll(silent = false): Promise<void> {
  const reqId = ++loadReqId
  if (loadController) {
    loadController.abort()
    loadController = null
  }
  const controller = new AbortController()
  loadController = controller
  if (!silent) loading.value = true
  try {
    const [subRes, jobRes, presetRes] = await Promise.all([
      getSubscriptions(controller.signal),
      getJobs({ limit: 50 }, controller.signal),
      getFilterPresets(controller.signal),
    ])
    if (reqId !== loadReqId) return
    subscriptions.value = subRes.items
    schedulerReady.value = subRes.scheduler_ready
    jobs.value = jobRes.items
    presets.value = presetRes
    errorMessage.value = ''
  } catch (err) {
    if (reqId !== loadReqId) return
    if (!silent) {
      errorMessage.value =
        err instanceof ApiError ? err.message : t('error.load')
    }
  } finally {
    if (reqId === loadReqId) {
      loadController = null
      if (!silent) loading.value = false
    }
  }
}

function startPolling(): void {
  if (pollTimer !== null) return
  pollTimer = setInterval(() => {
    void loadAll(true)
  }, 4000)
}

function stopPolling(): void {
  if (pollTimer !== null) {
    clearInterval(pollTimer)
    pollTimer = null
  }
  abortRequests()
}

onMounted(() => {
  skipNextActivated = true
  void loadAll()
  startPolling()
})
onActivated(() => {
  if (skipNextActivated) {
    skipNextActivated = false
    return
  }
  void loadAll(true)
  startPolling()
})
onDeactivated(stopPolling)
onBeforeUnmount(stopPolling)

const dedupSummary = computed(() => presets.value?.dedup_stats)

function scheduleLabel(sub: SubscriptionItem): string {
  const sched = sub.schedule
  if (sched.type === 'cron') return `cron: ${sched.expr} (${sched.timezone})`
  if (sched.type === 'daily') return `${sched.time_of_day} daily (${sched.timezone})`
  return `${sched.interval_minutes || 30}m interval`
}

function openAddSub(): void {
  editingSub.value = null
  subDrawerOpen.value = true
}

function openEditSub(sub: SubscriptionItem): void {
  editingSub.value = sub
  subDrawerOpen.value = true
}

async function runWithBusy(key: string, fn: () => Promise<void>): Promise<void> {
  if (busyIds.value[key]) return
  busyIds.value = { ...busyIds.value, [key]: true }
  errorMessage.value = ''
  try {
    await fn()
    await loadAll(true)
  } catch (err) {
    errorMessage.value =
      err instanceof ApiError ? err.message : t('error.control')
  } finally {
    const next = { ...busyIds.value }
    delete next[key]
    busyIds.value = next
  }
}

function handleToggle(sub: SubscriptionItem): Promise<void> {
  return runWithBusy(`sub:${sub.id}`, async () => {
    await toggleSubscription(sub.id)
  })
}

function handleRun(sub: SubscriptionItem): Promise<void> {
  return runWithBusy(`run:${sub.id}`, async () => {
    await runSubscription(sub.id)
  })
}

function handleDeleteSub(sub: SubscriptionItem): Promise<void> {
  if (confirmDeleteSubId.value !== sub.id) {
    confirmDeleteSubId.value = sub.id
    return Promise.resolve()
  }
  confirmDeleteSubId.value = null
  return runWithBusy(`del-sub:${sub.id}`, async () => {
    await deleteSubscription(sub.id)
  })
}

function handleCancelJob(job: SyncJob): Promise<void> {
  return runWithBusy(`job:${job.id}`, async () => {
    await cancelJob(job.id)
  })
}

function handleDeleteJob(job: SyncJob): Promise<void> {
  return runWithBusy(`del-job:${job.id}`, async () => {
    await deleteJob(job.id)
  })
}

function closeJobItems(): void {
  itemsReqId++
  if (itemsController) {
    itemsController.abort()
    itemsController = null
  }
  inspectingJob.value = null
  jobItems.value = []
  jobItemsLoading.value = false
}

async function openJobItems(job: SyncJob): Promise<void> {
  const reqId = ++itemsReqId
  if (itemsController) {
    itemsController.abort()
    itemsController = null
  }
  const controller = new AbortController()
  itemsController = controller
  inspectingJob.value = job
  jobItems.value = []
  jobItemsLoading.value = true
  try {
    const res = await getJobItems(job.id, undefined, controller.signal)
    if (reqId !== itemsReqId) return
    jobItems.value = res.items
  } catch (err) {
    if (reqId !== itemsReqId) return
    errorMessage.value =
      err instanceof ApiError ? err.message : t('error.load')
  } finally {
    if (reqId === itemsReqId) {
      itemsController = null
      jobItemsLoading.value = false
    }
  }
}
</script>

<template>
  <div class="flex flex-col gap-6 pb-3">
    <div class="flex flex-col gap-3 sm:flex-row sm:items-center sm:justify-between">
      <div class="space-y-1">
        <div class="flex flex-wrap items-center gap-2">
          <h1 class="text-2xl font-semibold text-balance">{{ t('sync.title') }}</h1>
          <Badge :variant="schedulerReady ? 'secondary' : 'outline'" class="text-[11px] font-normal">
            {{ schedulerReady ? t('sync.scheduler_on') : t('sync.scheduler_off') }}
          </Badge>
          <Badge v-if="dedupSummary" variant="outline" class="font-mono text-[10px]">
            dedup: {{ dedupSummary.entries }} / -{{ dedupSummary.duplicates_prevented }}
          </Badge>
        </div>
        <p class="text-sm text-muted-foreground text-pretty">{{ t('sync.subtitle') }}</p>
      </div>

      <div class="flex shrink-0 flex-wrap items-center gap-2">
        <Button variant="outline" size="sm" type="button" class="gap-1.5" @click="loadAll()">
          <RefreshCw class="size-4" :class="{ 'animate-spin': loading }" />
          {{ t('toolbar.refresh') }}
        </Button>
        <Button variant="outline" size="sm" type="button" class="gap-1.5" @click="pullOpen = true">
          <History class="size-4" />
          {{ t('sync.new_pull') }}
        </Button>
        <Button size="sm" type="button" class="gap-1.5" @click="openAddSub">
          <Plus class="size-4" />
          {{ t('sync.new_sub') }}
        </Button>
      </div>
    </div>

    <Alert v-if="errorMessage" variant="destructive">
      <TriangleExclamationPoint class="size-4" />
      <AlertDescription>{{ errorMessage }}</AlertDescription>
    </Alert>

    <div class="flex w-fit gap-1 rounded-lg bg-muted p-1" role="tablist">
      <button
        type="button"
        role="tab"
        :aria-selected="activeTab === 'subscriptions'"
        class="flex items-center gap-1.5 rounded-md px-3 py-1.5 text-sm font-medium transition-colors"
        :class="activeTab === 'subscriptions' ? 'bg-background text-foreground shadow-sm' : 'text-muted-foreground'"
        @click="activeTab = 'subscriptions'"
      >
        <CalendarClock class="size-4" />
        {{ t('sync.tab_subs') }} ({{ subscriptions.length }})
      </button>
      <button
        type="button"
        role="tab"
        :aria-selected="activeTab === 'jobs'"
        class="flex items-center gap-1.5 rounded-md px-3 py-1.5 text-sm font-medium transition-colors"
        :class="activeTab === 'jobs' ? 'bg-background text-foreground shadow-sm' : 'text-muted-foreground'"
        @click="activeTab = 'jobs'"
      >
        <ListChecks class="size-4" />
        {{ t('sync.tab_jobs') }} ({{ jobs.length }})
      </button>
    </div>

    <!-- Subscriptions Tab -->
    <template v-if="activeTab === 'subscriptions'">
      <Card v-if="!subscriptions.length" class="py-12">
        <CardContent class="flex flex-col items-center gap-2 text-center text-sm text-muted-foreground">
          <CalendarClock class="size-6" />
          <p>{{ t('sync.subs_empty') }}</p>
        </CardContent>
      </Card>
      <div v-else class="grid gap-4 sm:grid-cols-2">
        <Card v-for="sub in subscriptions" :key="sub.id" class="flex flex-col justify-between gap-3 py-4">
          <CardContent class="space-y-2 px-4 py-0">
            <div class="flex items-start justify-between gap-2">
              <div class="min-w-0">
                <div class="flex flex-wrap items-center gap-1.5">
                  <span class="truncate text-sm font-semibold">{{ sub.name }}</span>
                  <Badge variant="outline" class="text-[10px]">{{ sub.kind }}</Badge>
                </div>
                <p class="truncate font-mono text-[11px] text-muted-foreground">
                  {{ sub.chat_id }}
                  <span v-if="sub.upload_telegram_chat_id"> → {{ sub.upload_telegram_chat_id }}</span>
                </p>
              </div>
              <Badge :variant="sub.enabled ? 'default' : 'outline'" class="shrink-0 text-[10px]">
                {{ sub.last_status }}
              </Badge>
            </div>

            <div class="space-y-1 font-mono text-[11px] text-muted-foreground">
              <div>{{ scheduleLabel(sub) }}</div>
              <div v-if="sub.hashtags.length">
                {{ sub.hashtags.map((h) => `#${h.replace(/^#+/, '')}`).join(' ') }} ({{ sub.tag_mode }})
              </div>
              <div>
                ↓{{ sub.total_downloaded }} · ↪{{ sub.total_forwarded }} · ad:{{ sub.total_skipped_ad }} · dup:{{ sub.total_skipped_dup }}
              </div>
              <div v-if="sub.next_run_at">
                next: {{ formatUpdatedAt(sub.next_run_at) }}
              </div>
              <div v-if="sub.last_error" class="truncate text-destructive">
                {{ sub.last_error }}
              </div>
            </div>
          </CardContent>

          <div class="flex items-center justify-between gap-2 border-t px-4 pt-3">
            <div class="flex items-center gap-1">
              <Button
                variant="outline"
                size="xs"
                type="button"
                class="gap-1"
                :disabled="Boolean(busyIds[`run:${sub.id}`])"
                @click="handleRun(sub)"
              >
                <Play class="size-3" />
                {{ t('sync.run_now') }}
              </Button>
              <Button
                variant="ghost"
                size="icon-xs"
                type="button"
                :disabled="Boolean(busyIds[`sub:${sub.id}`])"
                :aria-label="sub.enabled ? t('action.pause_task') : t('action.resume_task')"
                @click="handleToggle(sub)"
              >
                <Pause v-if="sub.enabled" class="size-3.5" />
                <Play v-else class="size-3.5" />
              </Button>
            </div>
            <div class="flex items-center gap-1">
              <Button
                variant="ghost"
                size="icon-xs"
                type="button"
                :aria-label="t('sync.sub_edit_title')"
                @click="openEditSub(sub)"
              >
                <Pencil class="size-3.5" />
              </Button>
              <Button
                v-if="confirmDeleteSubId === sub.id"
                variant="destructive"
                size="xs"
                type="button"
                :disabled="Boolean(busyIds[`del-sub:${sub.id}`])"
                @click="handleDeleteSub(sub)"
              >
                {{ t('action.confirm_clear') }}
              </Button>
              <Button
                v-else
                variant="ghost"
                size="icon-xs"
                type="button"
                class="text-destructive"
                :aria-label="t('chats.action_delete')"
                @click="handleDeleteSub(sub)"
              >
                <Trash2 class="size-3.5" />
              </Button>
            </div>
          </div>
        </Card>
      </div>
    </template>

    <!-- Jobs Tab -->
    <template v-else>
      <Card v-if="!jobs.length" class="py-12">
        <CardContent class="flex flex-col items-center gap-2 text-center text-sm text-muted-foreground">
          <ListChecks class="size-6" />
          <p>{{ t('sync.jobs_empty') }}</p>
        </CardContent>
      </Card>
      <div v-else class="space-y-3">
        <Card v-for="job in jobs" :key="job.id" class="py-3">
          <CardContent class="flex flex-col justify-between gap-3 px-4 py-0 sm:flex-row sm:items-center">
            <div class="min-w-0 space-y-1">
              <div class="flex flex-wrap items-center gap-2">
                <span class="truncate text-sm font-semibold">{{ job.chat_title || job.chat_id }}</span>
                <Badge variant="outline" class="font-mono text-[10px]">{{ job.job_type }}</Badge>
                <Badge :variant="job.status === 'running' ? 'default' : 'secondary'" class="text-[10px]">
                  {{ job.status }}
                </Badge>
              </div>
              <div class="flex flex-wrap gap-x-3 gap-y-1 font-mono text-[11px] text-muted-foreground tabular-nums">
                <span>scan:{{ job.scanned_count }}</span>
                <span>↓{{ job.downloaded_count }}</span>
                <span>↪{{ job.forwarded_count }}</span>
                <span>type:{{ job.skipped_type_count }}</span>
                <span>ad:{{ job.skipped_ad_count }}</span>
                <span>dup:{{ job.skipped_dup_count }}</span>
                <span>fail:{{ job.failed_count }}</span>
                <span>{{ formatBytes(job.total_bytes) }}</span>
              </div>
              <p v-if="job.error" class="truncate text-xs text-destructive">{{ job.error }}</p>
            </div>

            <div class="flex shrink-0 items-center gap-1.5">
              <Button variant="outline" size="xs" type="button" @click="openJobItems(job)">
                {{ t('sync.inspect_items') }}
              </Button>
              <Button
                v-if="job.status === 'running' || job.status === 'queued' || job.status === 'paused'"
                variant="outline"
                size="icon-xs"
                type="button"
                :disabled="Boolean(busyIds[`job:${job.id}`])"
                :aria-label="t('action.cancel_task')"
                @click="handleCancelJob(job)"
              >
                <Square class="size-3" />
              </Button>
              <Button
                v-else
                variant="ghost"
                size="icon-xs"
                type="button"
                class="text-destructive"
                :disabled="Boolean(busyIds[`del-job:${job.id}`])"
                :aria-label="t('chats.action_delete')"
                @click="handleDeleteJob(job)"
              >
                <Trash2 class="size-3.5" />
              </Button>
            </div>
          </CardContent>
        </Card>
      </div>
    </template>

    <PullDrawer
      :open="pullOpen"
      :presets="presets"
      @close="pullOpen = false"
      @created="() => { activeTab = 'jobs'; void loadAll(true) }"
    />
    <SubscriptionDrawer
      :open="subDrawerOpen"
      :editing="editingSub"
      :presets="presets"
      @close="subDrawerOpen = false"
      @saved="() => { activeTab = 'subscriptions'; void loadAll(true) }"
    />

    <SlideDrawer
      :open="Boolean(inspectingJob)"
      :title="inspectingJob?.id || ''"
      :description="inspectingJob?.chat_title || inspectingJob?.chat_id || ''"
      width-class="max-w-xl"
      @close="closeJobItems"
    >
      <div v-if="jobItemsLoading" class="py-8 text-center text-xs text-muted-foreground">
        {{ t('loading') }}
      </div>
      <div v-else-if="!jobItems.length" class="py-8 text-center text-xs text-muted-foreground">
        {{ t('sync.no_items') }}
      </div>
      <div v-else class="divide-y text-xs">
        <div v-for="item in jobItems" :key="`${item.chat_id}:${item.message_id}`" class="space-y-1 py-2.5">
          <div class="flex items-center justify-between gap-2">
            <span class="truncate font-mono">
              #{{ item.message_id }} {{ item.file_name || item.file_unique_id || '—' }}
            </span>
            <Badge variant="outline" class="shrink-0 text-[10px]">
              {{ item.skip_reason || item.status }}
            </Badge>
          </div>
          <div class="flex flex-wrap gap-2 font-mono text-[10px] text-muted-foreground">
            <span v-if="item.ad_score">ad_score={{ item.ad_score }}</span>
            <span v-if="item.ad_rules.length">
              rules={{ item.ad_rules.map((r) => r.rule_id).join(',') }}
            </span>
            <span v-if="item.error" class="text-destructive">{{ item.error }}</span>
          </div>
        </div>
      </div>
    </SlideDrawer>
  </div>
</template>
