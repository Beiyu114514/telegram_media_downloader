<script setup lang="ts">
import { computed, onBeforeUnmount, onDeactivated, reactive, ref, watch } from 'vue'
import {
  Eye,
  LoaderCircle,
  Play,
  TriangleExclamationPoint,
} from '@lucide/vue'
import { Alert, AlertDescription } from '@/components/ui/alert'
import { Badge } from '@/components/ui/badge'
import { Button } from '@/components/ui/button'
import { Checkbox } from '@/components/ui/checkbox'
import { Input } from '@/components/ui/input'
import { Label } from '@/components/ui/label'
import {
  ApiError,
  createJob,
  getConfig,
  previewHistory,
} from '../api/client'
import { t } from '../i18n'
import type {
  AdFilterPolicy,
  AdMode,
  FilterPresetsResponse,
  HistoryPreviewResponse,
  HistoryQueryPayload,
  TagMode,
} from '../types/sync'
import { formatBytes } from '../utils/format'
import SlideDrawer from './SlideDrawer.vue'

const props = defineProps<{
  open: boolean
  presets: FilterPresetsResponse | null
}>()

const emit = defineEmits<{
  close: []
  created: []
}>()

const localTz = Intl.DateTimeFormat().resolvedOptions().timeZone || 'UTC'

const form = reactive({
  chat_id: '',
  source_topic_id: '',
  start_date: '',
  end_date: '',
  timezone: localTz,
  hashtags_text: '',
  tag_mode: 'any' as TagMode,
  include_album: true,
  presets: [] as string[],
  include_exts: '',
  exclude_exts: '',
  min_size_mb: '',
  max_size_mb: '',
  ad_mode: 'balanced' as AdMode,
  ad_action: 'skip' as 'skip' | 'strip',
  custom_filter: '',
  dedup_enabled: true,
  limit: '',
})

const preview = ref<HistoryPreviewResponse | null>(null)
const previewLoading = ref(false)
const submitting = ref(false)
const errorMessage = ref('')
const globalAdPolicy = ref<Partial<AdFilterPolicy> | null>(null)
let previewReqId = 0
let previewController: AbortController | null = null
let configController: AbortController | null = null

function abortPreview(): void {
  if (previewController) {
    previewController.abort()
    previewController = null
  }
}

function abortConfig(): void {
  if (configController) {
    configController.abort()
    configController = null
  }
}

function cleanupPending(): void {
  abortPreview()
  abortConfig()
  previewReqId++
  previewLoading.value = false
}

watch(
  () => props.open,
  (isOpen) => {
    cleanupPending()
    if (isOpen) {
      errorMessage.value = ''
      preview.value = null
      const controller = new AbortController()
      configController = controller
      void getConfig(controller.signal)
        .then((cfg) => {
          if (controller.signal.aborted) return
          const ad = cfg.values.ad_filter
          if (ad) {
            globalAdPolicy.value = { ...ad, enabled_packs: [...ad.enabled_packs] }
            form.ad_mode = ad.mode
            form.ad_action = ad.action
          }
        })
        .catch(() => {})
        .finally(() => {
          if (configController === controller) {
            configController = null
          }
        })
    }
  },
)

onDeactivated(cleanupPending)
onBeforeUnmount(cleanupPending)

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

function buildPayload(): HistoryQueryPayload {
  const minBytes = form.min_size_mb
    ? Math.max(0, Math.round(Number(form.min_size_mb) * 1024 * 1024))
    : null
  const maxBytes = form.max_size_mb
    ? Math.max(0, Math.round(Number(form.max_size_mb) * 1024 * 1024))
    : null
  return {
    chat_id: form.chat_id.trim(),
    source_topic_id: form.source_topic_id ? Number(form.source_topic_id) : 0,
    start_date: form.start_date || undefined,
    end_date: form.end_date || undefined,
    timezone: form.timezone.trim() || 'UTC',
    hashtags: parseList(form.hashtags_text),
    tag_mode: form.tag_mode,
    include_album: form.include_album,
    media_filter: {
      presets: form.presets,
      include_exts: parseList(form.include_exts),
      exclude_exts: parseList(form.exclude_exts),
      min_size_bytes: minBytes,
      max_size_bytes: maxBytes,
    },
    ad_policy: {
      ...(globalAdPolicy.value ?? {}),
      mode: form.ad_mode,
      action: form.ad_action,
    },
    custom_filter: form.custom_filter.trim(),
    dedup_enabled: form.dedup_enabled,
    limit: form.limit ? Number(form.limit) : 0,
  }
}

const canRun = computed(() => Boolean(form.chat_id.trim()) && !submitting.value)

async function runPreview(): Promise<void> {
  if (!form.chat_id.trim()) {
    errorMessage.value = t('sync.err_chat_required')
    return
  }
  abortPreview()
  const reqId = ++previewReqId
  const controller = new AbortController()
  previewController = controller
  errorMessage.value = ''
  previewLoading.value = true
  try {
    const res = await previewHistory(
      { ...buildPayload(), max_scan: 200 },
      controller.signal,
    )
    if (reqId !== previewReqId) return
    preview.value = res
  } catch (err) {
    if (reqId !== previewReqId) return
    errorMessage.value =
      err instanceof ApiError
        ? Object.values(err.fields || {})[0] || err.message
        : t('error.generic')
  } finally {
    if (reqId === previewReqId) {
      previewController = null
      previewLoading.value = false
    }
  }
}

async function submitJob(): Promise<void> {
  if (!canRun.value) return
  errorMessage.value = ''
  submitting.value = true
  try {
    await createJob(buildPayload())
    if (!props.open) return
    emit('created')
    emit('close')
  } catch (err) {
    errorMessage.value =
      err instanceof ApiError
        ? Object.values(err.fields || {})[0] || err.message
        : t('error.generic')
  } finally {
    submitting.value = false
  }
}
</script>

<template>
  <SlideDrawer
    :open="open"
    :title="t('sync.pull_title')"
    :description="t('sync.pull_desc')"
    width-class="max-w-xl"
    @close="emit('close')"
  >
    <div class="flex flex-col gap-5">
      <Alert v-if="errorMessage" variant="destructive">
        <TriangleExclamationPoint class="size-4" />
        <AlertDescription>{{ errorMessage }}</AlertDescription>
      </Alert>

      <div class="grid gap-4 sm:grid-cols-3">
        <div class="grid gap-2 sm:col-span-2">
          <Label for="pull-chat">{{ t('sync.chat_id') }}</Label>
          <Input
            id="pull-chat"
            v-model="form.chat_id"
            class="font-mono"
            placeholder="@channel / -100... / https://t.me/..."
          />
        </div>
        <div class="grid gap-2">
          <Label for="pull-topic">{{ t('sync.source_topic') }}</Label>
          <Input
            id="pull-topic"
            v-model="form.source_topic_id"
            type="number"
            min="0"
            class="font-mono"
            placeholder="0"
          />
        </div>
      </div>

      <div class="grid gap-4 sm:grid-cols-3">
        <div class="grid gap-2">
          <Label for="pull-start">{{ t('sync.start_date') }}</Label>
          <Input id="pull-start" v-model="form.start_date" type="date" />
        </div>
        <div class="grid gap-2">
          <Label for="pull-end">{{ t('sync.end_date') }}</Label>
          <Input id="pull-end" v-model="form.end_date" type="date" />
        </div>
        <div class="grid gap-2">
          <Label for="pull-tz">{{ t('sync.timezone') }}</Label>
          <Input id="pull-tz" v-model="form.timezone" class="font-mono text-xs" />
        </div>
      </div>

      <div class="grid gap-4 sm:grid-cols-3">
        <div class="grid gap-2 sm:col-span-2">
          <Label for="pull-tags">{{ t('sync.hashtags') }}</Label>
          <Input
            id="pull-tags"
            v-model="form.hashtags_text"
            placeholder="#design, #tutorial"
          />
        </div>
        <div class="grid min-w-0 gap-2">
          <Label for="pull-tag-mode">{{ t('sync.tag_mode') }}</Label>
          <select
            id="pull-tag-mode"
            v-model="form.tag_mode"
            class="h-9 w-full min-w-0 rounded-md border bg-background px-3 text-sm"
          >
            <option value="any">{{ t('sync.tag_any') }}</option>
            <option value="all">{{ t('sync.tag_all') }}</option>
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
        <div class="grid gap-2">
          <Label for="pull-inc-ext">{{ t('sync.include_exts') }}</Label>
          <Input id="pull-inc-ext" v-model="form.include_exts" placeholder="mp4, mkv, pdf" class="font-mono text-xs" />
        </div>
        <div class="grid gap-2">
          <Label for="pull-exc-ext">{{ t('sync.exclude_exts') }}</Label>
          <Input id="pull-exc-ext" v-model="form.exclude_exts" placeholder="apk, exe, url" class="font-mono text-xs" />
        </div>
      </div>

      <div class="grid gap-4 sm:grid-cols-3">
        <div class="grid gap-2">
          <Label for="pull-min-mb">{{ t('sync.min_size_mb') }}</Label>
          <Input id="pull-min-mb" v-model="form.min_size_mb" type="number" min="0" step="0.1" class="font-mono" />
        </div>
        <div class="grid gap-2">
          <Label for="pull-max-mb">{{ t('sync.max_size_mb') }}</Label>
          <Input id="pull-max-mb" v-model="form.max_size_mb" type="number" min="0" step="1" class="font-mono" />
        </div>
        <div class="grid min-w-0 gap-2">
          <Label for="pull-ad-mode">{{ t('sync.ad_mode') }}</Label>
          <select
            id="pull-ad-mode"
            v-model="form.ad_mode"
            class="h-9 w-full min-w-0 rounded-md border bg-background px-3 text-sm"
          >
            <option value="balanced">balanced (≥4)</option>
            <option value="lenient">lenient (≥6)</option>
            <option value="strict">strict (≥2)</option>
            <option value="off">off</option>
          </select>
        </div>
      </div>

      <div class="flex flex-wrap gap-5">
        <Label class="flex cursor-pointer items-center gap-2 text-xs font-normal">
          <Checkbox
            :model-value="form.include_album"
            @update:model-value="(v) => (form.include_album = v === true)"
          />
          <span>{{ t('sync.include_album') }}</span>
        </Label>
        <Label class="flex cursor-pointer items-center gap-2 text-xs font-normal">
          <Checkbox
            :model-value="form.dedup_enabled"
            @update:model-value="(v) => (form.dedup_enabled = v === true)"
          />
          <span>{{ t('sync.dedup_enabled') }}</span>
        </Label>
      </div>

      <div v-if="preview" class="space-y-3 rounded-lg border bg-muted/30 p-3.5 text-xs">
        <div class="flex flex-wrap items-center justify-between gap-2">
          <span class="font-semibold">{{ t('sync.preview_summary') }}</span>
          <Badge v-if="preview.truncated" variant="outline" class="text-[10px]">
            {{ t('sync.preview_truncated') }}
          </Badge>
        </div>
        <div class="grid grid-cols-2 gap-2 font-mono tabular-nums sm:grid-cols-4">
          <div>{{ t('sync.scanned') }}: {{ preview.scanned_count }}</div>
          <div>{{ t('sync.matched') }}: {{ preview.matched_count }}</div>
          <div>{{ formatBytes(preview.estimated_bytes) }}</div>
          <div>ad:{{ preview.skipped_ad }} dup:{{ preview.skipped_dup }}</div>
        </div>
        <div v-if="preview.samples.length" class="max-h-44 space-y-1.5 overflow-y-auto border-t pt-2">
          <div
            v-for="sample in preview.samples"
            :key="sample.message_id"
            class="flex items-center justify-between gap-2"
          >
            <span class="truncate font-mono">
              #{{ sample.message_id }} {{ sample.file_name || sample.category }}
            </span>
            <Badge
              :variant="sample.verdict === 'matched' || sample.verdict === 'download' ? 'secondary' : 'outline'"
              class="shrink-0 text-[10px]"
            >
              {{ sample.verdict === 'matched' || sample.verdict === 'download' ? sample.extension || 'ok' : sample.skip_reason || sample.verdict || 'skip' }}
            </Badge>
          </div>
        </div>
      </div>
    </div>

    <template #footer>
      <div class="flex items-center justify-between gap-2">
        <Button
          variant="outline"
          size="sm"
          type="button"
          class="gap-1.5"
          :disabled="previewLoading || !form.chat_id.trim()"
          @click="runPreview"
        >
          <LoaderCircle v-if="previewLoading" class="size-4 animate-spin" />
          <Eye v-else class="size-4" />
          {{ t('sync.preview_btn') }}
        </Button>

        <div class="flex items-center gap-2">
          <Button variant="outline" size="sm" type="button" @click="emit('close')">
            {{ t('chats.cancel') }}
          </Button>
          <Button
            size="sm"
            type="button"
            class="gap-1.5"
            :disabled="!canRun"
            @click="submitJob"
          >
            <LoaderCircle v-if="submitting" class="size-4 animate-spin" />
            <Play v-else class="size-4" />
            {{ t('sync.start_pull') }}
          </Button>
        </div>
      </div>
    </template>
  </SlideDrawer>
</template>
