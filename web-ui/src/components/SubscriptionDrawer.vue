<script setup lang="ts">
import { computed, reactive, ref, watch } from 'vue'
import {
  CalendarClock,
  LoaderCircle,
  Save,
  TriangleExclamationPoint,
} from '@lucide/vue'
import { Alert, AlertDescription } from '@/components/ui/alert'
import { Button } from '@/components/ui/button'
import { Checkbox } from '@/components/ui/checkbox'
import { Input } from '@/components/ui/input'
import { Label } from '@/components/ui/label'
import {
  ApiError,
  createSubscription,
  updateSubscription,
  validateCron,
} from '../api/client'
import { t } from '../i18n'
import type {
  AdAction,
  AdMode,
  FilterPresetsResponse,
  InitialSyncMode,
  ScheduleSpec,
  ScheduleType,
  SubscriptionItem,
  SubscriptionKind,
  SubscriptionPayload,
  TagMode,
} from '../types/sync'
import SlideDrawer from './SlideDrawer.vue'

const props = defineProps<{
  open: boolean
  editing: SubscriptionItem | null
  presets: FilterPresetsResponse | null
}>()

const emit = defineEmits<{
  close: []
  saved: []
}>()

const localTz = Intl.DateTimeFormat().resolvedOptions().timeZone || 'UTC'

const form = reactive({
  name: '',
  kind: 'download' as SubscriptionKind,
  chat_id: '',
  source_topic_id: '0',
  upload_telegram_chat_id: '',
  target_topic_id: '0',
  hashtags_text: '',
  tag_mode: 'any' as TagMode,
  include_album: true,
  schedule_type: 'cron' as ScheduleType,
  interval_minutes: 30,
  time_of_day: '03:00',
  cron_expr: '*/30 * * * *',
  timezone: localTz,
  presets: [] as string[],
  exclude_exts: '',
  ad_mode: 'balanced' as AdMode,
  ad_action: 'skip' as AdAction,
  custom_filter: '',
  dedup_enabled: true,
  re_download_if_deleted: false,
  initial_sync: 'new_only' as InitialSyncMode,
  initial_lookback: '',
  enabled: true,
  run_now: false,
})

const nextRuns = ref<string[]>([])
const cronError = ref('')
const errorMessage = ref('')
const saving = ref(false)

watch(
  () => [props.open, props.editing] as const,
  ([isOpen, item]) => {
    if (!isOpen) return
    errorMessage.value = ''
    cronError.value = ''
    nextRuns.value = []
    if (item) {
      form.name = item.name
      form.kind = item.kind
      form.chat_id = item.chat_id
      form.source_topic_id = String(item.source_topic_id || 0)
      form.upload_telegram_chat_id = item.upload_telegram_chat_id || ''
      form.target_topic_id = String(item.target_topic_id || 0)
      form.hashtags_text = (item.hashtags || []).map((h) => `#${h}`).join(', ')
      form.tag_mode = item.tag_mode
      form.include_album = item.include_album
      form.schedule_type = item.schedule.type
      form.interval_minutes = item.schedule.interval_minutes || 30
      form.time_of_day = item.schedule.time_of_day || '03:00'
      form.cron_expr = item.schedule.expr || '*/30 * * * *'
      form.timezone = item.schedule.timezone || localTz
      form.presets = [...(item.filters?.media_filter?.presets || [])]
      form.exclude_exts = (item.filters?.media_filter?.exclude_exts || []).join(', ')
      form.ad_mode = item.ad_policy?.mode || 'balanced'
      form.ad_action = item.ad_policy?.action || 'skip'
      form.custom_filter = item.filters?.custom_filter || ''
      form.dedup_enabled = item.filters?.dedup_enabled !== false
      form.re_download_if_deleted = item.re_download_if_deleted
      form.initial_sync = item.initial_sync
      form.initial_lookback = item.initial_lookback || ''
      form.enabled = item.enabled
      form.run_now = false
    } else {
      form.name = ''
      form.kind = 'download'
      form.chat_id = ''
      form.source_topic_id = '0'
      form.upload_telegram_chat_id = ''
      form.target_topic_id = '0'
      form.hashtags_text = ''
      form.tag_mode = 'any'
      form.include_album = true
      form.schedule_type = 'cron'
      form.interval_minutes = 30
      form.time_of_day = '03:00'
      form.cron_expr = '*/30 * * * *'
      form.timezone = localTz
      form.presets = []
      form.exclude_exts = ''
      form.ad_mode = 'balanced'
      form.ad_action = 'skip'
      form.custom_filter = ''
      form.dedup_enabled = true
      form.re_download_if_deleted = false
      form.initial_sync = 'new_only'
      form.initial_lookback = ''
      form.enabled = true
      form.run_now = false
    }
  },
  { immediate: true },
)

function buildSchedule(): ScheduleSpec {
  if (form.schedule_type === 'interval') {
    const rawMin = Number(form.interval_minutes)
    return {
      type: 'interval',
      interval_minutes: Number.isFinite(rawMin) ? rawMin : 30,
      timezone: form.timezone.trim() || 'UTC',
    }
  }
  if (form.schedule_type === 'daily') {
    return {
      type: 'daily',
      time_of_day: form.time_of_day || '03:00',
      timezone: form.timezone.trim() || 'UTC',
    }
  }
  return {
    type: 'cron',
    expr: form.cron_expr.trim(),
    timezone: form.timezone.trim() || 'UTC',
  }
}

let cronReqId = 0

async function checkSchedule(): Promise<void> {
  const reqId = ++cronReqId
  cronError.value = ''
  nextRuns.value = []
  try {
    const res = await validateCron(buildSchedule())
    if (reqId !== cronReqId) return
    nextRuns.value = res.next_runs.map((run) => run.iso)
  } catch (err) {
    if (reqId !== cronReqId) return
    cronError.value =
      err instanceof ApiError
        ? Object.values(err.fields || {})[0] || err.message
        : t('error.generic')
  }
}

function parseList(raw: string): string[] {
  return raw
    .split(/[\s,;]+/)
    .map((item) => item.trim())
    .filter(Boolean)
}

function togglePreset(presetId: string, checked: boolean): void {
  if (checked && !form.presets.includes(presetId)) {
    form.presets = [...form.presets, presetId]
  } else if (!checked) {
    form.presets = form.presets.filter((id) => id !== presetId)
  }
}

const needsDestination = computed(() => form.kind === 'forward' || form.kind === 'both')

async function save(): Promise<void> {
  if (!form.chat_id.trim()) {
    errorMessage.value = t('sync.err_chat_required')
    return
  }
  if (needsDestination.value && !form.upload_telegram_chat_id.trim()) {
    errorMessage.value = t('sync.err_dst_required')
    return
  }
  errorMessage.value = ''
  saving.value = true
  const targetId = props.editing?.id ?? null
  const baseMedia = props.editing?.filters?.media_filter ?? {}
  const baseAd = props.editing?.ad_policy ?? {}
  const payload: SubscriptionPayload = {
    name: form.name.trim() || form.chat_id.trim(),
    kind: form.kind,
    chat_id: form.chat_id.trim(),
    source_topic_id: Number(form.source_topic_id) || 0,
    upload_telegram_chat_id: needsDestination.value
      ? form.upload_telegram_chat_id.trim()
      : '',
    target_topic_id: needsDestination.value ? Number(form.target_topic_id) || 0 : 0,
    hashtags: parseList(form.hashtags_text),
    tag_mode: form.tag_mode,
    include_album: form.include_album,
    schedule: buildSchedule(),
    filters: {
      ...(props.editing?.filters ?? {}),
      media_filter: {
        ...baseMedia,
        presets: form.presets,
        exclude_exts: parseList(form.exclude_exts),
      },
      custom_filter: form.custom_filter.trim(),
      dedup_enabled: form.dedup_enabled,
    },
    ad_policy: {
      ...baseAd,
      mode: form.ad_mode,
      action: form.ad_action,
    },
    initial_sync: form.initial_sync,
    initial_lookback: form.initial_lookback.trim(),
    re_download_if_deleted: form.re_download_if_deleted,
    enabled: form.enabled,
    run_now: props.editing ? undefined : form.run_now,
  }
  try {
    if (targetId) {
      await updateSubscription(targetId, payload)
    } else {
      await createSubscription(payload)
    }
    if ((props.editing?.id ?? null) !== targetId || !props.open) return
    emit('saved')
    emit('close')
  } catch (err) {
    if ((props.editing?.id ?? null) !== targetId) return
    errorMessage.value =
      err instanceof ApiError
        ? Object.values(err.fields || {})[0] || err.message
        : t('error.generic')
  } finally {
    saving.value = false
  }
}
</script>

<template>
  <SlideDrawer
    :open="open"
    :title="editing ? t('sync.sub_edit_title') : t('sync.sub_add_title')"
    :description="t('sync.sub_desc')"
    width-class="max-w-xl"
    @close="emit('close')"
  >
    <div class="flex flex-col gap-5">
      <Alert v-if="errorMessage" variant="destructive">
        <TriangleExclamationPoint class="size-4" />
        <AlertDescription>{{ errorMessage }}</AlertDescription>
      </Alert>

      <div class="grid gap-4 sm:grid-cols-2">
        <div class="grid gap-2">
          <Label for="sub-name">{{ t('sync.sub_name') }}</Label>
          <Input id="sub-name" v-model="form.name" placeholder="Design Channel" />
        </div>
        <div class="grid min-w-0 gap-2">
          <Label for="sub-kind">{{ t('sync.sub_kind') }}</Label>
          <select
            id="sub-kind"
            v-model="form.kind"
            class="h-9 w-full min-w-0 rounded-md border bg-background px-3 text-sm"
          >
            <option value="download">{{ t('sync.kind_download') }}</option>
            <option value="forward">{{ t('sync.kind_forward') }}</option>
            <option value="both">{{ t('sync.kind_both') }}</option>
          </select>
        </div>
      </div>

      <div class="grid gap-4 sm:grid-cols-3">
        <div class="grid gap-2 sm:col-span-2">
          <Label for="sub-chat">{{ t('sync.chat_id') }}</Label>
          <Input id="sub-chat" v-model="form.chat_id" class="font-mono" placeholder="@channel / -100..." />
        </div>
        <div class="grid gap-2">
          <Label for="sub-src-topic">{{ t('sync.source_topic') }}</Label>
          <Input id="sub-src-topic" v-model="form.source_topic_id" type="number" min="0" class="font-mono" />
        </div>
      </div>

      <div v-if="needsDestination" class="grid gap-4 sm:grid-cols-3">
        <div class="grid gap-2 sm:col-span-2">
          <Label for="sub-dst">{{ t('sync.target_chat') }}</Label>
          <Input id="sub-dst" v-model="form.upload_telegram_chat_id" class="font-mono" placeholder="@target / -100..." />
        </div>
        <div class="grid gap-2">
          <Label for="sub-dst-topic">{{ t('sync.target_topic') }}</Label>
          <Input id="sub-dst-topic" v-model="form.target_topic_id" type="number" min="0" class="font-mono" />
        </div>
      </div>

      <div class="space-y-3 rounded-lg border bg-muted/30 p-3.5">
        <div class="flex flex-wrap items-center justify-between gap-2">
          <Label class="flex items-center gap-1.5">
            <CalendarClock class="size-4" />
            {{ t('sync.schedule') }}
          </Label>
          <Button variant="outline" size="xs" type="button" @click="checkSchedule">
            {{ t('sync.preview_cron') }}
          </Button>
        </div>

        <div class="grid gap-3 sm:grid-cols-3">
          <select
            v-model="form.schedule_type"
            :aria-label="t('sync.schedule')"
            class="h-9 w-full min-w-0 rounded-md border bg-background px-3 text-sm"
          >
            <option value="cron">Cron (5-field)</option>
            <option value="interval">Interval (min)</option>
            <option value="daily">Daily (HH:MM)</option>
          </select>

          <Input
            v-if="form.schedule_type === 'cron'"
            v-model="form.cron_expr"
            :aria-label="t('sync.schedule')"
            class="font-mono text-xs"
            placeholder="*/30 * * * *"
          />
          <Input
            v-else-if="form.schedule_type === 'interval'"
            v-model.number="form.interval_minutes"
            type="number"
            min="1"
            max="10080"
            :aria-label="t('sync.schedule')"
            class="font-mono"
          />
          <Input
            v-else
            v-model="form.time_of_day"
            type="time"
            :aria-label="t('sync.schedule')"
            class="font-mono"
          />

          <Input
            v-model="form.timezone"
            :aria-label="t('sync.timezone')"
            class="font-mono text-xs"
            placeholder="Asia/Shanghai"
          />
        </div>

        <p v-if="cronError" class="text-xs text-destructive">{{ cronError }}</p>
        <div v-if="nextRuns.length" class="space-y-1 text-[11px] font-mono text-muted-foreground">
          <div class="font-sans font-medium text-foreground">{{ t('sync.next_runs') }}</div>
          <div v-for="iso in nextRuns" :key="iso">{{ iso }}</div>
        </div>
      </div>

      <div class="grid gap-2">
        <Label for="sub-tags">{{ t('sync.hashtags') }}</Label>
        <Input id="sub-tags" v-model="form.hashtags_text" placeholder="#news, #release" />
      </div>

      <div class="grid gap-4 sm:grid-cols-2">
        <div class="grid min-w-0 gap-2">
          <Label for="sub-ad">{{ t('sync.ad_mode') }}</Label>
          <select
            id="sub-ad"
            v-model="form.ad_mode"
            class="h-9 w-full min-w-0 rounded-md border bg-background px-3 text-sm"
          >
            <option value="balanced">balanced (≥4)</option>
            <option value="lenient">lenient (≥6)</option>
            <option value="strict">strict (≥2)</option>
            <option value="off">off</option>
          </select>
        </div>
        <div class="grid min-w-0 gap-2">
          <Label for="sub-ad-action">{{ t('config.ad_action') }}</Label>
          <select
            id="sub-ad-action"
            v-model="form.ad_action"
            class="h-9 w-full min-w-0 rounded-md border bg-background px-3 text-sm"
          >
            <option value="skip">{{ t('config.ad_action_skip') }}</option>
            <option value="strip">{{ t('config.ad_action_strip') }}</option>
          </select>
        </div>
      </div>

      <div class="grid gap-2">
        <Label>{{ t('sync.media_presets') }}</Label>
        <div class="flex flex-wrap gap-2">
          <Label
            v-for="preset in presets?.media_presets ?? []"
            :key="preset.id"
            class="flex cursor-pointer items-center gap-2 rounded-md border px-2.5 py-1.5 text-xs font-normal"
          >
            <Checkbox
              :model-value="form.presets.includes(preset.id)"
              @update:model-value="(val) => togglePreset(preset.id, val === true)"
            />
            <span>{{ preset.id }}</span>
          </Label>
        </div>
      </div>

      <div class="grid gap-4 sm:grid-cols-2">
        <div class="grid min-w-0 gap-2">
          <Label for="sub-init">{{ t('sync.initial_sync') }}</Label>
          <select
            id="sub-init"
            v-model="form.initial_sync"
            class="h-9 w-full min-w-0 rounded-md border bg-background px-3 text-sm"
          >
            <option value="new_only">{{ t('sync.init_new_only') }}</option>
            <option value="since_date">{{ t('sync.init_since_date') }}</option>
            <option value="backfill_n">{{ t('sync.init_backfill_n') }}</option>
          </select>
        </div>
        <div v-if="form.initial_sync !== 'new_only'" class="grid gap-2">
          <Label for="sub-lookback">{{ t('sync.initial_lookback') }}</Label>
          <Input
            id="sub-lookback"
            v-model="form.initial_lookback"
            :placeholder="form.initial_sync === 'since_date' ? '2026-01-01' : '50'"
            class="font-mono"
          />
        </div>
      </div>

      <div class="flex flex-wrap gap-5">
        <Label class="flex cursor-pointer items-center gap-2 text-xs font-normal">
          <Checkbox
            :model-value="form.dedup_enabled"
            @update:model-value="(v) => (form.dedup_enabled = v === true)"
          />
          <span>{{ t('sync.dedup_enabled') }}</span>
        </Label>
        <Label class="flex cursor-pointer items-center gap-2 text-xs font-normal">
          <Checkbox
            :model-value="form.re_download_if_deleted"
            @update:model-value="(v) => (form.re_download_if_deleted = v === true)"
          />
          <span>{{ t('sync.redownload_deleted') }}</span>
        </Label>
        <Label v-if="!editing" class="flex cursor-pointer items-center gap-2 text-xs font-normal">
          <Checkbox
            :model-value="form.run_now"
            @update:model-value="(v) => (form.run_now = v === true)"
          />
          <span>{{ t('sync.run_now_on_create') }}</span>
        </Label>
      </div>
    </div>

    <template #footer>
      <div class="flex items-center justify-end gap-2">
        <Button variant="outline" size="sm" type="button" @click="emit('close')">
          {{ t('chats.cancel') }}
        </Button>
        <Button size="sm" type="button" class="gap-1.5" :disabled="saving" @click="save">
          <LoaderCircle v-if="saving" class="size-4 animate-spin" />
          <Save v-else class="size-4" />
          {{ t('chats.save') }}
        </Button>
      </div>
    </template>
  </SlideDrawer>
</template>
