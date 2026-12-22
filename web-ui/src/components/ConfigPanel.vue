<script setup lang="ts">
import { computed, onActivated, onDeactivated, onMounted, reactive, ref, watch } from 'vue'
import {
  CircleCheck,
  Download,
  Filter,
  FolderCog,
  Gauge,
  LoaderCircle,
  Lock,
  RefreshCw,
  RotateCcw,
  Save,
  ScrollText,
  Shield,
  ShieldAlert,
  TriangleExclamationPoint,
} from '@lucide/vue'
import { Alert, AlertDescription } from '@/components/ui/alert'
import { Badge } from '@/components/ui/badge'
import { Button } from '@/components/ui/button'
import { Card } from '@/components/ui/card'
import { Checkbox } from '@/components/ui/checkbox'
import { Input } from '@/components/ui/input'
import { Label } from '@/components/ui/label'
import { Textarea } from '@/components/ui/textarea'
import { t } from '../i18n'
import { ApiError, getFilterPresets, testFilters } from '../api/client'
import { useConfigStore } from '../stores/config'
import type { ConfigValues } from '../types/config'
import type {
  AdAction,
  AdFilterPolicy,
  AdMode,
  FilterPresetsResponse,
  FilterTestResponse,
  MediaFilterPolicy,
} from '../types/sync'
import ConfigSection from './ConfigSection.vue'
import LiveLogsSection from './LiveLogsSection.vue'
import NamingPreview from './NamingPreview.vue'
import OrderedOptions from './OrderedOptions.vue'
import ToggleField from './ToggleField.vue'
import Transport429Section from './Transport429Section.vue'

type ConfigTab =
  | 'storage'
  | 'download'
  | 'filter'
  | 'performance'
  | 'transport'
  | 'logs'
  | 'readonly'

const activeTab = ref<ConfigTab>('storage')

const {
  config,
  configDirty,
  configLoading,
  configSaving,
  configError,
  configSaved,
  restartRequired,
  configFieldErrors,
  loadConfig,
  saveConfig,
  clearFieldError,
  clearFieldErrors,
  resetConfigFeedback,
} = useConfigStore()

const defaultMediaFilter: MediaFilterPolicy = {
  presets: [],
  media_types: [],
  include_exts: [],
  exclude_exts: [],
  min_size_bytes: null,
  max_size_bytes: null,
  min_duration_sec: null,
  max_duration_sec: null,
  min_width: null,
  min_height: null,
  skip_no_extension: false,
}

const defaultAdFilter: AdFilterPolicy = {
  mode: 'balanced',
  action: 'skip',
  enabled_packs: [
    'tg_promo',
    'sponsor_marker',
    'gambling_adult_scam',
    'commercial_url',
    'inline_promo_buttons',
  ],
  blacklist_keywords: [],
  blacklist_regex: [],
  blocked_sender_ids: [],
  whitelist_keywords: [],
  whitelist_domains: [],
  whitelist_sender_ids: [],
}

const form = reactive<ConfigValues>({
  save_path: '',
  media_types: [],
  file_path_prefix: [],
  file_name_prefix: [],
  file_name_prefix_split: ' - ',
  hide_file_name: false,
  enable_download_txt: false,
  date_format: '%Y_%m',
  max_download_task: 5,
  max_concurrent_chats: 0,
  max_concurrent_transmissions: 25,
  download_speed_limit: 0,
  dc_pool_size_cap: 8,
  pipeline_depth: 4,
  transport_flood_base_delay: 2,
  transport_flood_max_delay: 60,
  download_byte_budget_mb: 0,
  download_small_bucket: true,
  download_pacing_ms: 0,
  filter_advertisement_list: [],
  replace_advertisement_list: [],
  ad_filter: { ...defaultAdFilter },
  default_media_filter: { ...defaultMediaFilter },
  dedup_enabled: true,
  re_download_if_deleted: false,
})

const filterText = ref('')
const panelActive = ref(true)
onActivated(() => {
  panelActive.value = true
})
onDeactivated(() => {
  panelActive.value = false
})
const replaceText = ref('')
const adRegexText = ref('')
const whitelistKeywordsText = ref('')
const whitelistDomainsText = ref('')
const excludeExtsText = ref('')
const filterPresets = ref<FilterPresetsResponse | null>(null)
const presetsLoadError = ref('')
const sampleText = ref('')
const sampleFileName = ref('video.mp4')
const sampleResult = ref<FilterTestResponse | null>(null)
const sampleError = ref('')
const testingFilter = ref(false)
const baseline = ref('')

function splitLines(value: string): string[] {
  return value
    .split(/\r?\n/)
    .map((line) => line.trim())
    .filter((line) => line.length > 0)
}

function splitTokens(value: string): string[] {
  return value
    .split(/[\s,;]+/)
    .map((item) => item.trim())
    .filter(Boolean)
}

function inferSampleMediaType(fileName: string): string {
  const lower = fileName.trim().toLowerCase()
  const ext = lower.includes('.') ? lower.split('.').pop() || '' : ''
  if (['mp4', 'mkv', 'mov', 'avi', 'webm', 'flv', 'm4v', 'ts', 'wmv', '3gp'].includes(ext)) {
    return 'video'
  }
  if (['jpg', 'jpeg', 'png', 'webp', 'bmp', 'tiff', 'heic', 'heif', 'avif', 'svg'].includes(ext)) {
    return 'photo'
  }
  if (['gif'].includes(ext)) return 'animation'
  if (['mp3', 'flac', 'wav', 'aac', 'm4a', 'opus'].includes(ext)) return 'audio'
  if (['ogg'].includes(ext)) return 'voice'
  return 'document'
}

function buildPayload(): ConfigValues {
  const ad = form.ad_filter ?? defaultAdFilter
  const mf = form.default_media_filter ?? defaultMediaFilter
  return {
    ...form,
    media_types: [...form.media_types],
    file_path_prefix: [...form.file_path_prefix],
    file_name_prefix: [...form.file_name_prefix],
    filter_advertisement_list: splitLines(filterText.value),
    replace_advertisement_list: splitLines(replaceText.value),
    ad_filter: {
      ...ad,
      enabled_packs: [...ad.enabled_packs],
      blacklist_keywords: [...(ad.blacklist_keywords || [])],
      blacklist_regex: splitLines(adRegexText.value),
      whitelist_keywords: splitLines(whitelistKeywordsText.value),
      whitelist_domains: splitTokens(whitelistDomainsText.value).map((d) =>
        d.toLowerCase(),
      ),
    },
    default_media_filter: {
      ...mf,
      presets: [...mf.presets],
      exclude_exts: splitTokens(excludeExtsText.value).map((item) =>
        item.toLowerCase().replace(/^\./, ''),
      ),
    },
    dedup_enabled: form.dedup_enabled !== false,
    re_download_if_deleted: Boolean(form.re_download_if_deleted),
  }
}

function serialize(): string {
  return JSON.stringify(buildPayload())
}

function applyFromConfig(): void {
  if (!config.value) return
  const values = config.value.values
  form.save_path = values.save_path
  form.media_types = [...values.media_types]
  form.file_path_prefix = [...values.file_path_prefix]
  form.file_name_prefix = [...values.file_name_prefix]
  form.file_name_prefix_split = values.file_name_prefix_split
  form.hide_file_name = values.hide_file_name
  form.enable_download_txt = values.enable_download_txt
  form.date_format = values.date_format
  form.max_download_task = values.max_download_task
  form.max_concurrent_chats = values.max_concurrent_chats
  form.max_concurrent_transmissions =
    values.max_concurrent_transmissions ?? values.max_download_task * 5
  form.download_speed_limit = values.download_speed_limit ?? 0
  form.dc_pool_size_cap = values.dc_pool_size_cap ?? 8
  form.pipeline_depth = values.pipeline_depth ?? 4
  form.transport_flood_base_delay = values.transport_flood_base_delay ?? 2
  form.transport_flood_max_delay = values.transport_flood_max_delay ?? 60
  form.download_byte_budget_mb = values.download_byte_budget_mb ?? 0
  form.download_small_bucket = values.download_small_bucket !== false
  form.download_pacing_ms = values.download_pacing_ms ?? 0
  form.filter_advertisement_list = [...values.filter_advertisement_list]
  form.replace_advertisement_list = [...values.replace_advertisement_list]
  filterText.value = values.filter_advertisement_list.join('\n')
  replaceText.value = values.replace_advertisement_list.join('\n')
  form.ad_filter = values.ad_filter
    ? { ...defaultAdFilter, ...values.ad_filter, enabled_packs: [...values.ad_filter.enabled_packs] }
    : { ...defaultAdFilter, enabled_packs: [...defaultAdFilter.enabled_packs] }
  form.default_media_filter = values.default_media_filter
    ? { ...defaultMediaFilter, ...values.default_media_filter, presets: [...values.default_media_filter.presets] }
    : { ...defaultMediaFilter, presets: [] }
  form.dedup_enabled = values.dedup_enabled !== false
  form.re_download_if_deleted = Boolean(values.re_download_if_deleted)
  adRegexText.value = (form.ad_filter.blacklist_regex || []).join('\n')
  whitelistKeywordsText.value = (form.ad_filter.whitelist_keywords || []).join('\n')
  whitelistDomainsText.value = (form.ad_filter.whitelist_domains || []).join(', ')
  excludeExtsText.value = (form.default_media_filter.exclude_exts || []).join(', ')
  baseline.value = serialize()
}

watch(config, applyFromConfig, { immediate: true })

function loadFilterPresets(): void {
  presetsLoadError.value = ''
  void getFilterPresets()
    .then((res) => {
      filterPresets.value = res
    })
    .catch((err) => {
      presetsLoadError.value = err instanceof ApiError ? err.message : t('error.load')
    })
}

onMounted(() => {
  resetConfigFeedback()
  void loadConfig()
  loadFilterPresets()
})

function toggleDefaultPreset(presetId: string, checked: boolean): void {
  if (!form.default_media_filter) form.default_media_filter = { ...defaultMediaFilter }
  const cur = form.default_media_filter.presets
  if (checked && !cur.includes(presetId)) {
    form.default_media_filter.presets = [...cur, presetId]
  } else if (!checked) {
    form.default_media_filter.presets = cur.filter((id) => id !== presetId)
  }
}

function toggleAdPack(packId: string, checked: boolean): void {
  if (!form.ad_filter) form.ad_filter = { ...defaultAdFilter }
  const cur = form.ad_filter.enabled_packs
  if (checked && !cur.includes(packId)) {
    form.ad_filter.enabled_packs = [...cur, packId]
  } else if (!checked) {
    form.ad_filter.enabled_packs = cur.filter((id) => id !== packId)
  }
}

function setAdMode(mode: string): void {
  if (!form.ad_filter) form.ad_filter = { ...defaultAdFilter }
  form.ad_filter.mode = mode as AdMode
}

function setAdAction(action: string): void {
  if (!form.ad_filter) form.ad_filter = { ...defaultAdFilter }
  form.ad_filter.action = action as AdAction
}

async function runFilterTest(): Promise<void> {
  testingFilter.value = true
  sampleError.value = ''
  try {
    const payload = buildPayload()
    sampleResult.value = await testFilters({
      sample: {
        text: sampleText.value,
        file_name: sampleFileName.value,
        media_type: inferSampleMediaType(sampleFileName.value),
        size_bytes: 1024 * 1024,
      },
      media_filter: payload.default_media_filter,
      ad_policy: payload.ad_filter,
    })
  } catch (err) {
    sampleResult.value = null
    sampleError.value =
      err instanceof ApiError
        ? Object.values(err.fields || {})[0] || err.message
        : t('error.generic')
  } finally {
    testingFilter.value = false
  }
}

const sectionTabs = computed(() => [
  { id: 'storage' as ConfigTab, label: t('config.section_storage'), icon: FolderCog },
  { id: 'download' as ConfigTab, label: t('config.section_download'), icon: Download },
  { id: 'filter' as ConfigTab, label: t('config.section_filter'), icon: Filter },
  { id: 'performance' as ConfigTab, label: t('config.section_performance'), icon: Gauge },
  { id: 'transport' as ConfigTab, label: t('config.section_transport'), icon: ShieldAlert },
  { id: 'logs' as ConfigTab, label: t('config.section_logs'), icon: ScrollText },
  { id: 'readonly' as ConfigTab, label: t('config.section_readonly'), icon: Shield },
])

const mediaOptions = computed(() => {
  const configured = config.value?.options.media_types ?? []
  const extra = form.media_types.filter((value) => !configured.includes(value))
  return [...configured, ...extra].map((value) => ({
    value,
    label: t(`option.media_types.${value}`),
  }))
})

const pathPrefixOptions = computed(() => {
  const configured = config.value?.options.file_path_prefix ?? []
  const extra = form.file_path_prefix.filter((value) => !configured.includes(value))
  return [...configured, ...extra].map((value) => ({
    value,
    label: t(`option.file_path_prefix.${value}`),
  }))
})

const namePrefixOptions = computed(() => {
  const configured = config.value?.options.file_name_prefix ?? []
  const extra = form.file_name_prefix.filter((value) => !configured.includes(value))
  return [...configured, ...extra].map((value) => ({
    value,
    label: t(`option.file_name_prefix.${value}`),
  }))
})

const secretRows = computed(() => {
  const secrets = config.value?.secrets
  if (!secrets) return []
  return [
    { key: 'api_id', label: t('secret.api_id'), state: secrets.api_id },
    { key: 'api_hash', label: t('secret.api_hash'), state: secrets.api_hash },
    { key: 'bot_token', label: t('secret.bot_token'), state: secrets.bot_token },
    {
      key: 'web_login_secret',
      label: t('secret.web_login_secret'),
      state: secrets.web_login_secret,
    },
  ]
})

const runtimeRows = computed(() => {
  const runtime = config.value?.runtime
  if (!runtime) return []
  return [
    {
      label: t('runtime.web_host'),
      value: `${runtime.web_host}:${runtime.web_port}`,
    },
    { label: t('runtime.language'), value: runtime.language },
    {
      label: t('runtime.upload_drive_enabled'),
      value: runtime.upload_drive_enabled
        ? t('config.configured')
        : t('config.not_configured'),
    },
    { label: t('runtime.version'), value: `v${runtime.version}` },
  ]
})

const validationErrors = computed<Record<string, string>>(() => {
  const errors: Record<string, string> = {}
  if (!form.save_path.trim()) {
    errors.save_path = t('config.err_save_path')
  }
  if (!form.media_types.length) {
    errors.media_types = t('config.err_media_types')
  }
  if (!form.file_name_prefix.length) {
    errors.file_name_prefix = t('config.err_file_name_prefix')
  }
  if (
    !form.date_format.trim() ||
    form.date_format.includes('/') ||
    form.date_format.includes('\\') ||
    form.date_format.includes('..')
  ) {
    errors.date_format = t('config.err_date_format')
  }
  if (
    !Number.isInteger(form.max_download_task) ||
    form.max_download_task < 1 ||
    form.max_download_task > 100
  ) {
    errors.max_download_task = t('config.err_max_download_task')
  }
  if (
    !Number.isInteger(form.max_concurrent_chats) ||
    form.max_concurrent_chats < 0 ||
    form.max_concurrent_chats > 1000
  ) {
    errors.max_concurrent_chats = t('config.err_max_concurrent_chats')
  }
  const maxTrans = form.max_concurrent_transmissions ?? Number.NaN
  if (!Number.isInteger(maxTrans) || maxTrans < 1 || maxTrans > 500) {
    errors.max_concurrent_transmissions = t('config.err_max_concurrent_transmissions')
  } else if (
    Number.isInteger(form.max_download_task) &&
    maxTrans < form.max_download_task
  ) {
    errors.max_concurrent_transmissions = t('config.err_max_concurrent_transmissions_min')
  }
  const speedLimit = form.download_speed_limit ?? 0
  if (!Number.isInteger(speedLimit) || speedLimit < 0 || speedLimit > 1048576) {
    errors.download_speed_limit = t('config.err_download_speed_limit')
  }
  const poolCap = form.dc_pool_size_cap ?? 8
  if (!Number.isInteger(poolCap) || poolCap < 1 || poolCap > 8) {
    errors.dc_pool_size_cap = t('config.err_dc_pool_size_cap')
  }
  const pipeDepth = form.pipeline_depth ?? 4
  if (!Number.isInteger(pipeDepth) || pipeDepth < 1 || pipeDepth > 32) {
    errors.pipeline_depth = t('config.err_pipeline_depth')
  }
  const floodBase = form.transport_flood_base_delay ?? 2
  if (!Number.isInteger(floodBase) || floodBase < 1 || floodBase > 60) {
    errors.transport_flood_base_delay = t('config.err_transport_flood_base_delay')
  }
  const floodMax = form.transport_flood_max_delay ?? 60
  if (!Number.isInteger(floodMax) || floodMax < 5 || floodMax > 600) {
    errors.transport_flood_max_delay = t('config.err_transport_flood_max_delay')
  } else if (Number.isInteger(floodBase) && floodMax < floodBase) {
    errors.transport_flood_max_delay = t('config.err_transport_flood_max_min')
  }
  const budgetMb = form.download_byte_budget_mb ?? 0
  if (!Number.isInteger(budgetMb) || budgetMb < 0 || budgetMb > 64) {
    errors.download_byte_budget_mb = t('config.err_download_byte_budget_mb')
  }
  const pacingMs = form.download_pacing_ms ?? 0
  if (!Number.isInteger(pacingMs) || pacingMs < 0 || pacingMs > 500) {
    errors.download_pacing_ms = t('config.err_download_pacing_ms')
  }
  return errors
})

const transportErrors = computed<Record<string, string>>(() => ({
  dc_pool_size_cap: fieldError('dc_pool_size_cap'),
  pipeline_depth: fieldError('pipeline_depth'),
  transport_flood_base_delay: fieldError('transport_flood_base_delay'),
  transport_flood_max_delay: fieldError('transport_flood_max_delay'),
  download_byte_budget_mb: fieldError('download_byte_budget_mb'),
  download_pacing_ms: fieldError('download_pacing_ms'),
}))

function fieldError(field: string): string {
  if (validationErrors.value[field]) return validationErrors.value[field]
  if (configFieldErrors[field]) return configFieldErrors[field]
  const prefix = `${field}[`
  const indexedKey = Object.keys(configFieldErrors).find((k) => k.startsWith(prefix))
  return indexedKey ? configFieldErrors[indexedKey] : ''
}

const dirtyByTab = computed<Record<ConfigTab, boolean>>(() => {
  const base = config.value?.values
  if (!base) {
    return {
      storage: false,
      download: false,
      filter: false,
      performance: false,
      transport: false,
      logs: false,
      readonly: false,
    }
  }
  const current = buildPayload()
  return {
    storage:
      form.save_path !== base.save_path ||
      form.date_format !== base.date_format ||
      form.file_name_prefix_split !== base.file_name_prefix_split ||
      JSON.stringify(form.file_path_prefix) !== JSON.stringify(base.file_path_prefix) ||
      JSON.stringify(form.file_name_prefix) !== JSON.stringify(base.file_name_prefix),
    download:
      form.hide_file_name !== base.hide_file_name ||
      form.enable_download_txt !== base.enable_download_txt ||
      JSON.stringify(form.media_types) !== JSON.stringify(base.media_types),
    filter:
      JSON.stringify(current.filter_advertisement_list) !==
        JSON.stringify(base.filter_advertisement_list) ||
      JSON.stringify(current.replace_advertisement_list) !==
        JSON.stringify(base.replace_advertisement_list) ||
      JSON.stringify(current.ad_filter) !==
        JSON.stringify(base.ad_filter ?? defaultAdFilter) ||
      JSON.stringify(current.default_media_filter) !==
        JSON.stringify(base.default_media_filter ?? defaultMediaFilter) ||
      Boolean(current.dedup_enabled) !== Boolean(base.dedup_enabled ?? true) ||
      Boolean(current.re_download_if_deleted) !==
        Boolean(base.re_download_if_deleted ?? false),
    performance:
      form.max_download_task !== base.max_download_task ||
      form.max_concurrent_chats !== base.max_concurrent_chats ||
      (form.max_concurrent_transmissions ?? form.max_download_task * 5) !==
        (base.max_concurrent_transmissions ?? base.max_download_task * 5) ||
      (form.download_speed_limit ?? 0) !== (base.download_speed_limit ?? 0),
    transport:
      (form.dc_pool_size_cap ?? 8) !== (base.dc_pool_size_cap ?? 8) ||
      (form.pipeline_depth ?? 4) !== (base.pipeline_depth ?? 4) ||
      (form.transport_flood_base_delay ?? 2) !== (base.transport_flood_base_delay ?? 2) ||
      (form.transport_flood_max_delay ?? 60) !== (base.transport_flood_max_delay ?? 60) ||
      (form.download_byte_budget_mb ?? 0) !== (base.download_byte_budget_mb ?? 0) ||
      (form.download_small_bucket !== false) !== (base.download_small_bucket !== false) ||
      (form.download_pacing_ms ?? 0) !== (base.download_pacing_ms ?? 0),
    logs: false,
    readonly: false,
  }
})

const hasValidationErrors = computed(
  () => Object.keys(validationErrors.value).length > 0,
)
const dirty = computed(() => !!config.value && serialize() !== baseline.value)
const canSave = computed(
  () => dirty.value && !hasValidationErrors.value && !configSaving.value,
)

watch(
  dirty,
  (value) => {
    configDirty.value = value
  },
  { immediate: true },
)

function onMediaToggle(value: string, checked: boolean): void {
  if (checked) {
    if (!form.media_types.includes(value)) {
      form.media_types = [...form.media_types, value]
    }
  } else {
    form.media_types = form.media_types.filter((item) => item !== value)
  }
  clearFieldError('media_types')
}

function updateList(
  field: 'file_path_prefix' | 'file_name_prefix',
  value: string[],
): void {
  form[field] = value
  clearFieldError(field)
}

function updateNumber(
  field:
    | 'max_download_task'
    | 'max_concurrent_chats'
    | 'max_concurrent_transmissions'
    | 'download_speed_limit'
    | 'dc_pool_size_cap'
    | 'pipeline_depth'
    | 'transport_flood_base_delay'
    | 'transport_flood_max_delay'
    | 'download_byte_budget_mb'
    | 'download_pacing_ms',
  value: string | number,
): void {
  form[field] = value === '' ? Number.NaN : Number(value)
  clearFieldError(field)
}

function updateTransportField(
  field:
    | 'dc_pool_size_cap'
    | 'pipeline_depth'
    | 'transport_flood_base_delay'
    | 'transport_flood_max_delay'
    | 'download_byte_budget_mb'
    | 'download_small_bucket'
    | 'download_pacing_ms',
  value: string | number | boolean,
): void {
  if (field === 'download_small_bucket') {
    form.download_small_bucket = Boolean(value)
    clearFieldError(field)
    return
  }
  updateNumber(field, value as string | number)
}

const speedLimitPresets = [
  { value: 0, labelKey: 'config.speed_preset_unlimited' },
  { value: 512, label: '512 KB/s' },
  { value: 1024, label: '1 MB/s' },
  { value: 5120, label: '5 MB/s' },
  { value: 10240, label: '10 MB/s' },
]

function formatSpeedLimitPreview(kbps: number): string {
  if (!Number.isFinite(kbps) || kbps <= 0) {
    return t('config.download_speed_limit_unlimited')
  }
  const rate =
    kbps >= 1024 ? `${(kbps / 1024).toFixed(kbps % 1024 === 0 ? 0 : 1)} MB/s` : `${kbps} KB/s`
  return t('config.download_speed_limit_preview', { rate })
}

function numberValue(value: number): number | string {
  return Number.isFinite(value) ? value : ''
}

function resetForm(): void {
  resetConfigFeedback()
  applyFromConfig()
  clearFieldErrors()
}

async function reload(): Promise<void> {
  if (dirty.value && typeof window !== 'undefined' && !window.confirm(t('config.unsaved'))) {
    return
  }
  resetConfigFeedback()
  await loadConfig()
}

async function submit(): Promise<void> {
  if (!canSave.value) return
  clearFieldErrors()
  await saveConfig(buildPayload())
}
</script>

<template>
  <div class="flex flex-col gap-6 pb-3">
    <div class="flex flex-col gap-3 sm:flex-row sm:items-center sm:justify-between">
      <div class="space-y-1">
        <h1 class="text-2xl font-semibold text-balance">{{ t('config.title') }}</h1>
        <p class="text-sm text-muted-foreground text-pretty">{{ t('config.subtitle') }}</p>
      </div>
      <Button
        v-if="config"
        variant="outline"
        size="sm"
        class="w-fit gap-1.5"
        type="button"
        :disabled="configLoading"
        @click="reload"
      >
        <RefreshCw class="size-4" :class="{ 'animate-spin': configLoading }" />
        {{ t('config.reload') }}
      </Button>
    </div>

    <Alert v-if="configError && config" variant="destructive">
      <TriangleExclamationPoint class="size-4" />
      <AlertDescription>{{ t(configError) }}</AlertDescription>
    </Alert>

    <Alert
      v-if="configSaved"
      class="border-emerald-500/30 bg-emerald-500/10 text-emerald-700 dark:text-emerald-400"
    >
      <CircleCheck class="size-4" />
      <AlertDescription class="text-emerald-700 dark:text-emerald-400">
        {{ restartRequired ? t('config.restart_notice') : t('config.saved') }}
      </AlertDescription>
    </Alert>

    <Card
      v-if="configLoading && !config"
      class="items-center justify-center gap-2 py-12 text-muted-foreground"
    >
      <LoaderCircle class="size-5 animate-spin" />
      <span class="text-sm">{{ t('loading') }}</span>
    </Card>

    <Card
      v-else-if="!config"
      class="items-center justify-center gap-3 py-12 text-muted-foreground"
    >
      <TriangleExclamationPoint class="size-5" />
      <span class="text-sm">{{ configError ? t(configError) : t('config.load_error') }}</span>
      <Button size="sm" type="button" @click="loadConfig">
        {{ t('config.retry') }}
      </Button>
    </Card>

    <template v-else>
      <!-- Section Tabs -->
      <div
        class="flex w-full gap-1 overflow-x-auto rounded-lg bg-muted p-1"
        role="tablist"
        :aria-label="t('config.title')"
      >
        <button
          v-for="tab in sectionTabs"
          :key="tab.id"
          type="button"
          role="tab"
          :aria-selected="activeTab === tab.id"
          class="relative flex shrink-0 items-center gap-1.5 rounded-md px-3 py-1.5 text-sm font-medium transition-colors"
          :class="
            activeTab === tab.id
              ? 'bg-background text-foreground shadow-sm'
              : 'text-muted-foreground hover:text-foreground'
          "
          @click="activeTab = tab.id"
        >
          <component :is="tab.icon" class="size-4" />
          <span>{{ tab.label }}</span>
          <span
            v-if="dirtyByTab[tab.id]"
            class="size-1.5 rounded-full bg-amber-500"
            aria-hidden="true"
          />
        </button>
      </div>

      <ConfigSection
        v-show="activeTab === 'storage'"
        :title="t('config.section_storage')"
        :description="t('config.section_storage_desc')"
      >
        <NamingPreview
          :save-path="form.save_path"
          :file-path-prefix="form.file_path_prefix"
          :file-name-prefix="form.file_name_prefix"
          :file-name-prefix-split="form.file_name_prefix_split"
          :date-format="form.date_format"
        />

        <div class="grid gap-2">
          <Label for="config-save-path">{{ t('config.save_path') }}</Label>
          <Input
            id="config-save-path"
            v-model="form.save_path"
            class="font-mono"
            :aria-invalid="!!fieldError('save_path') || undefined"
            type="text"
            spellcheck="false"
            autocomplete="off"
            @input="clearFieldError('save_path')"
          />
          <p v-if="fieldError('save_path')" class="text-xs text-destructive">
            {{ fieldError('save_path') }}
          </p>
          <p v-else class="text-xs text-muted-foreground">
            {{ t('config.save_path_hint') }}
          </p>
        </div>

        <div class="grid gap-5 lg:grid-cols-2">
          <div class="grid gap-2">
            <Label>{{ t('config.file_path_prefix') }}</Label>
            <OrderedOptions
              :model-value="form.file_path_prefix"
              :options="pathPrefixOptions"
              :error="fieldError('file_path_prefix')"
              @update:model-value="updateList('file_path_prefix', $event)"
            />
            <p v-if="!fieldError('file_path_prefix')" class="text-xs text-muted-foreground">
              {{ t('config.file_path_prefix_hint') }}
            </p>
          </div>

          <div class="grid gap-2">
            <Label>{{ t('config.file_name_prefix') }}</Label>
            <OrderedOptions
              :model-value="form.file_name_prefix"
              :options="namePrefixOptions"
              :error="fieldError('file_name_prefix')"
              @update:model-value="updateList('file_name_prefix', $event)"
            />
            <p v-if="!fieldError('file_name_prefix')" class="text-xs text-muted-foreground">
              {{ t('config.file_name_prefix_hint') }}
            </p>
          </div>
        </div>

        <div class="grid gap-5 md:grid-cols-2">
          <div class="grid gap-2">
            <Label for="config-prefix-split">
              {{ t('config.file_name_prefix_split') }}
            </Label>
            <Input
              id="config-prefix-split"
              v-model="form.file_name_prefix_split"
              class="font-mono"
              :aria-invalid="!!fieldError('file_name_prefix_split') || undefined"
              type="text"
              spellcheck="false"
              autocomplete="off"
              @input="clearFieldError('file_name_prefix_split')"
            />
            <p v-if="fieldError('file_name_prefix_split')" class="text-xs text-destructive">
              {{ fieldError('file_name_prefix_split') }}
            </p>
            <p v-else class="text-xs text-muted-foreground">
              {{ t('config.file_name_prefix_split_hint') }}
            </p>
          </div>

          <div class="grid gap-2">
            <Label for="config-date-format">{{ t('config.date_format') }}</Label>
            <Input
              id="config-date-format"
              v-model="form.date_format"
              class="font-mono"
              :aria-invalid="!!fieldError('date_format') || undefined"
              type="text"
              spellcheck="false"
              autocomplete="off"
              @input="clearFieldError('date_format')"
            />
            <p v-if="fieldError('date_format')" class="text-xs text-destructive">
              {{ fieldError('date_format') }}
            </p>
            <p v-else class="text-xs text-muted-foreground">
              {{ t('config.date_format_hint') }}
            </p>
          </div>
        </div>
      </ConfigSection>

      <ConfigSection
        v-show="activeTab === 'download'"
        :title="t('config.section_download')"
        :description="t('config.section_download_desc')"
      >
        <div class="grid gap-2">
          <Label>{{ t('config.media_types') }}</Label>
          <div class="flex flex-wrap gap-2">
            <Label
              v-for="option in mediaOptions"
              :key="option.value"
              class="flex cursor-pointer items-center gap-2 rounded-md border px-3 py-1.5 text-sm font-normal transition-colors"
              :class="
                form.media_types.includes(option.value)
                  ? 'border-foreground/20 bg-muted text-foreground'
                  : 'text-muted-foreground hover:bg-muted/50'
              "
            >
              <Checkbox
                :model-value="form.media_types.includes(option.value)"
                @update:model-value="(checked) => onMediaToggle(option.value, checked === true)"
              />
              <span>{{ option.label }}</span>
            </Label>
          </div>
          <p v-if="fieldError('media_types')" class="text-xs text-destructive">
            {{ fieldError('media_types') }}
          </p>
          <p v-else class="text-xs text-muted-foreground">
            {{ t('config.media_types_hint') }}
          </p>
        </div>

        <div class="flex flex-col gap-3">
          <ToggleField
            :model-value="form.hide_file_name"
            :label="t('config.hide_file_name')"
            :hint="t('config.hide_file_name_hint')"
            @update:model-value="
              (value) => {
                form.hide_file_name = value
                clearFieldError('hide_file_name')
              }
            "
          />
          <ToggleField
            :model-value="form.enable_download_txt"
            :label="t('config.enable_download_txt')"
            :hint="t('config.enable_download_txt_hint')"
            @update:model-value="
              (value) => {
                form.enable_download_txt = value
                clearFieldError('enable_download_txt')
              }
            "
          />
        </div>
      </ConfigSection>

      <ConfigSection
        v-show="activeTab === 'filter'"
        :title="t('config.section_filter')"
        :description="t('config.section_filter_desc')"
      >
        <div class="grid gap-5 md:grid-cols-2">
          <div class="grid gap-2">
            <Label for="config-filter-ads">
              {{ t('config.filter_advertisement_list') }}
            </Label>
            <Textarea
              id="config-filter-ads"
              v-model="filterText"
              class="min-h-[160px] font-mono text-xs"
              :aria-invalid="!!fieldError('filter_advertisement_list') || undefined"
              rows="7"
              spellcheck="false"
              @input="clearFieldError('filter_advertisement_list')"
            />
            <p v-if="fieldError('filter_advertisement_list')" class="text-xs text-destructive">
              {{ fieldError('filter_advertisement_list') }}
            </p>
            <p v-else class="text-xs text-muted-foreground">
              {{ t('config.filter_advertisement_list_hint') }}
            </p>
          </div>

          <div class="grid gap-2">
            <Label for="config-replace-ads">
              {{ t('config.replace_advertisement_list') }}
            </Label>
            <Textarea
              id="config-replace-ads"
              v-model="replaceText"
              class="min-h-[160px] font-mono text-xs"
              :aria-invalid="!!fieldError('replace_advertisement_list') || undefined"
              rows="7"
              spellcheck="false"
              @input="clearFieldError('replace_advertisement_list')"
            />
            <p v-if="fieldError('replace_advertisement_list')" class="text-xs text-destructive">
              {{ fieldError('replace_advertisement_list') }}
            </p>
            <p v-else class="text-xs text-muted-foreground">
              {{ t('config.replace_advertisement_list_hint') }}
            </p>
          </div>
        </div>

        <!-- Layered Ad Filter & Built-in Media Filter -->
        <div v-if="form.ad_filter && form.default_media_filter" class="space-y-5 border-t pt-5">
          <Alert v-if="presetsLoadError" variant="destructive">
            <TriangleExclamationPoint class="size-4" />
            <AlertDescription class="flex items-center justify-between gap-2">
              <span>{{ presetsLoadError }}</span>
              <Button variant="outline" size="xs" type="button" @click="loadFilterPresets">
                {{ t('toolbar.refresh') }}
              </Button>
            </AlertDescription>
          </Alert>

          <div class="grid gap-4 md:grid-cols-2">
            <div class="grid gap-2">
              <Label for="config-ad-mode">{{ t('config.ad_mode') }}</Label>
              <select
                id="config-ad-mode"
                :value="form.ad_filter.mode"
                class="h-9 rounded-md border bg-background px-3 text-sm"
                :aria-invalid="Boolean(fieldError('ad_filter.mode'))"
                @change="setAdMode(($event.target as HTMLSelectElement).value)"
              >
                <option value="balanced">balanced (≥4)</option>
                <option value="lenient">lenient (≥6)</option>
                <option value="strict">strict (≥2)</option>
                <option value="off">off</option>
              </select>
              <p v-if="fieldError('ad_filter.mode')" class="text-xs text-destructive">
                {{ fieldError('ad_filter.mode') }}
              </p>
            </div>
            <div class="grid gap-2">
              <Label for="config-ad-action">{{ t('config.ad_action') }}</Label>
              <select
                id="config-ad-action"
                :value="form.ad_filter.action"
                class="h-9 rounded-md border bg-background px-3 text-sm"
                :aria-invalid="Boolean(fieldError('ad_filter.action'))"
                @change="setAdAction(($event.target as HTMLSelectElement).value)"
              >
                <option value="skip">{{ t('config.ad_action_skip') }}</option>
                <option value="strip">{{ t('config.ad_action_strip') }}</option>
              </select>
              <p v-if="fieldError('ad_filter.action')" class="text-xs text-destructive">
                {{ fieldError('ad_filter.action') }}
              </p>
            </div>
          </div>

          <div v-if="filterPresets?.ad_packs.length" class="grid gap-2">
            <Label>{{ t('config.ad_packs') }}</Label>
            <div class="flex flex-wrap gap-2">
              <Label
                v-for="pack in filterPresets.ad_packs"
                :key="pack.id"
                class="flex cursor-pointer items-center gap-2 rounded-md border px-2.5 py-1.5 text-xs font-normal"
              >
                <Checkbox
                  :model-value="form.ad_filter.enabled_packs.includes(pack.id)"
                  @update:model-value="(val) => toggleAdPack(pack.id, val === true)"
                />
                <span>{{ pack.id }}</span>
              </Label>
            </div>
            <p v-if="fieldError('ad_filter.enabled_packs')" class="text-xs text-destructive">
              {{ fieldError('ad_filter.enabled_packs') }}
            </p>
          </div>

          <div v-if="filterPresets?.media_presets.length" class="grid gap-2">
            <Label>{{ t('config.default_media_presets') }}</Label>
            <div class="flex flex-wrap gap-2">
              <Label
                v-for="preset in filterPresets.media_presets"
                :key="preset.id"
                class="flex cursor-pointer items-center gap-2 rounded-md border px-2.5 py-1.5 text-xs font-normal"
              >
                <Checkbox
                  :model-value="form.default_media_filter.presets.includes(preset.id)"
                  @update:model-value="(val) => toggleDefaultPreset(preset.id, val === true)"
                />
                <span>{{ preset.id }}</span>
              </Label>
            </div>
            <p v-if="fieldError('media_filter.presets')" class="text-xs text-destructive">
              {{ fieldError('media_filter.presets') }}
            </p>
          </div>

          <div class="grid gap-4 md:grid-cols-2">
            <div class="grid gap-2">
              <Label for="config-exc-exts">{{ t('sync.exclude_exts') }}</Label>
              <Input
                id="config-exc-exts"
                v-model="excludeExtsText"
                class="font-mono text-xs"
                placeholder="apk, exe, bat, url"
                :aria-invalid="Boolean(fieldError('media_filter.exclude_exts'))"
              />
              <p v-if="fieldError('media_filter.exclude_exts')" class="text-xs text-destructive">
                {{ fieldError('media_filter.exclude_exts') }}
              </p>
            </div>
            <div class="grid gap-2">
              <Label for="config-wl-domains">{{ t('config.whitelist_domains') }}</Label>
              <Input
                id="config-wl-domains"
                v-model="whitelistDomainsText"
                class="font-mono text-xs"
                placeholder="github.com, arxiv.org"
                :aria-invalid="Boolean(fieldError('ad_filter.whitelist_domains'))"
              />
              <p v-if="fieldError('ad_filter.whitelist_domains')" class="text-xs text-destructive">
                {{ fieldError('ad_filter.whitelist_domains') }}
              </p>
            </div>
          </div>

          <div class="grid gap-4 md:grid-cols-2">
            <div class="grid gap-2">
              <Label for="config-ad-regex">{{ t('config.blacklist_regex') }}</Label>
              <Textarea
                id="config-ad-regex"
                v-model="adRegexText"
                class="min-h-[96px] font-mono text-xs"
                rows="4"
                spellcheck="false"
                :aria-invalid="Boolean(fieldError('ad_filter.blacklist_regex'))"
              />
              <p v-if="fieldError('ad_filter.blacklist_regex')" class="text-xs text-destructive">
                {{ fieldError('ad_filter.blacklist_regex') }}
              </p>
            </div>
            <div class="grid gap-2">
              <Label for="config-wl-kw">{{ t('config.whitelist_keywords') }}</Label>
              <Textarea
                id="config-wl-kw"
                v-model="whitelistKeywordsText"
                class="min-h-[96px] font-mono text-xs"
                rows="4"
                spellcheck="false"
                :aria-invalid="Boolean(fieldError('ad_filter.whitelist_keywords'))"
              />
              <p v-if="fieldError('ad_filter.whitelist_keywords')" class="text-xs text-destructive">
                {{ fieldError('ad_filter.whitelist_keywords') }}
              </p>
            </div>
          </div>

          <div class="flex flex-col gap-3">
            <ToggleField
              :model-value="form.dedup_enabled !== false"
              :label="t('config.dedup_enabled')"
              :hint="t('config.dedup_enabled_hint')"
              @update:model-value="(val) => (form.dedup_enabled = val)"
            />
            <ToggleField
              :model-value="Boolean(form.re_download_if_deleted)"
              :label="t('config.redownload_deleted')"
              :hint="t('config.redownload_deleted_hint')"
              @update:model-value="(val) => (form.re_download_if_deleted = val)"
            />
          </div>

          <div class="space-y-3 rounded-lg border bg-muted/30 p-4">
            <div class="flex flex-wrap items-center justify-between gap-2">
              <Label class="font-semibold">{{ t('config.rule_sandbox') }}</Label>
              <Button
                variant="outline"
                size="xs"
                type="button"
                :disabled="testingFilter"
                @click="runFilterTest"
              >
                {{ t('config.run_test') }}
              </Button>
            </div>
            <div class="grid gap-3 md:grid-cols-3">
              <Input
                v-model="sampleFileName"
                class="font-mono text-xs"
                placeholder="sample.mp4"
                :aria-label="t('table.file')"
              />
              <Input
                v-model="sampleText"
                class="md:col-span-2 text-xs"
                placeholder="Sample caption text..."
                :aria-label="t('config.rule_sandbox')"
              />
            </div>
            <p v-if="sampleError" class="text-xs text-destructive">{{ sampleError }}</p>
            <div v-if="sampleResult" class="flex flex-wrap gap-2 text-xs font-mono">
              <Badge :variant="sampleResult.media.allowed ? 'secondary' : 'destructive'">
                media: {{ sampleResult.media.allowed ? `allow (${sampleResult.media.extension})` : sampleResult.media.reason }}
              </Badge>
              <Badge :variant="sampleResult.ad.matched ? 'destructive' : 'secondary'">
                ad: {{ sampleResult.ad.action }} (score={{ sampleResult.ad.score }})
              </Badge>
              <span v-if="sampleResult.ad.reasons.length" class="text-muted-foreground">
                {{ sampleResult.ad.reasons.map((r) => `${r.rule_id}(+${r.score})`).join(', ') }}
              </span>
            </div>
          </div>
        </div>
      </ConfigSection>

      <ConfigSection
        v-show="activeTab === 'performance'"
        :title="t('config.section_performance')"
        :description="t('config.section_performance_desc')"
      >
        <div class="grid gap-5 md:grid-cols-2">
          <div class="grid gap-2">
            <Label for="config-max-download-task" class="flex-wrap">
              {{ t('config.max_download_task') }}
              <Badge variant="secondary" class="h-5 text-[10px] font-normal">
                {{ t('config.restart_badge') }}
              </Badge>
            </Label>
            <Input
              id="config-max-download-task"
              :model-value="numberValue(form.max_download_task)"
              class="font-mono md:max-w-[180px]"
              :aria-invalid="!!fieldError('max_download_task') || undefined"
              type="number"
              min="1"
              max="100"
              step="1"
              @update:model-value="(value) => updateNumber('max_download_task', value)"
            />
            <p v-if="fieldError('max_download_task')" class="text-xs text-destructive">
              {{ fieldError('max_download_task') }}
            </p>
            <p v-else class="text-xs text-muted-foreground">
              {{ t('config.max_download_task_hint') }}
            </p>
          </div>

          <div class="grid gap-2">
            <Label for="config-max-concurrent-chats" class="flex-wrap">
              {{ t('config.max_concurrent_chats') }}
              <Badge variant="secondary" class="h-5 text-[10px] font-normal">
                {{ t('config.restart_badge') }}
              </Badge>
            </Label>
            <Input
              id="config-max-concurrent-chats"
              :model-value="numberValue(form.max_concurrent_chats)"
              class="font-mono md:max-w-[180px]"
              :aria-invalid="!!fieldError('max_concurrent_chats') || undefined"
              type="number"
              min="0"
              max="1000"
              step="1"
              @update:model-value="(value) => updateNumber('max_concurrent_chats', value)"
            />
            <p v-if="fieldError('max_concurrent_chats')" class="text-xs text-destructive">
              {{ fieldError('max_concurrent_chats') }}
            </p>
            <p v-else class="text-xs text-muted-foreground">
              {{ t('config.max_concurrent_chats_hint') }}
            </p>
          </div>

          <div class="grid gap-2">
            <Label for="config-max-concurrent-transmissions" class="flex-wrap">
              {{ t('config.max_concurrent_transmissions') }}
              <Badge variant="secondary" class="h-5 text-[10px] font-normal">
                {{ t('config.restart_badge') }}
              </Badge>
            </Label>
            <Input
              id="config-max-concurrent-transmissions"
              :model-value="numberValue(form.max_concurrent_transmissions ?? Number.NaN)"
              class="font-mono md:max-w-[180px]"
              :aria-invalid="!!fieldError('max_concurrent_transmissions') || undefined"
              type="number"
              min="1"
              max="500"
              step="1"
              @update:model-value="(value) => updateNumber('max_concurrent_transmissions', value)"
            />
            <p v-if="fieldError('max_concurrent_transmissions')" class="text-xs text-destructive">
              {{ fieldError('max_concurrent_transmissions') }}
            </p>
            <p v-else class="text-xs text-muted-foreground">
              {{ t('config.max_concurrent_transmissions_hint') }}
            </p>
          </div>

          <div class="grid gap-2 md:col-span-2">
            <Label for="config-download-speed-limit" class="flex-wrap">
              {{ t('config.download_speed_limit') }}
              <Badge variant="outline" class="h-5 text-[10px] font-normal">
                {{ t('config.live_badge') }}
              </Badge>
            </Label>
            <div class="flex flex-wrap items-center gap-2">
              <Input
                id="config-download-speed-limit"
                :model-value="numberValue(form.download_speed_limit ?? 0)"
                class="font-mono md:max-w-[180px]"
                :aria-invalid="!!fieldError('download_speed_limit') || undefined"
                type="number"
                min="0"
                max="1048576"
                step="1"
                @update:model-value="(value) => updateNumber('download_speed_limit', value)"
              />
              <div class="flex flex-wrap gap-1.5">
                <Button
                  v-for="preset in speedLimitPresets"
                  :key="preset.value"
                  type="button"
                  size="xs"
                  :variant="(form.download_speed_limit ?? 0) === preset.value ? 'default' : 'outline'"
                  @click="updateNumber('download_speed_limit', preset.value)"
                >
                  {{ preset.labelKey ? t(preset.labelKey) : preset.label }}
                </Button>
              </div>
            </div>
            <p v-if="fieldError('download_speed_limit')" class="text-xs text-destructive">
              {{ fieldError('download_speed_limit') }}
            </p>
            <p v-else class="text-xs text-muted-foreground">
              {{ t('config.download_speed_limit_hint') }} ·
              {{ formatSpeedLimitPreview(form.download_speed_limit ?? 0) }}
            </p>
          </div>
        </div>
      </ConfigSection>

      <Transport429Section
        v-show="activeTab === 'transport'"
        :active="panelActive && activeTab === 'transport'"
        :dc-pool-size-cap="form.dc_pool_size_cap ?? 8"
        :pipeline-depth="form.pipeline_depth ?? 4"
        :transport-flood-base-delay="form.transport_flood_base_delay ?? 2"
        :transport-flood-max-delay="form.transport_flood_max_delay ?? 60"
        :download-byte-budget-mb="form.download_byte_budget_mb ?? 0"
        :download-small-bucket="form.download_small_bucket !== false"
        :download-pacing-ms="form.download_pacing_ms ?? 0"
        :errors="transportErrors"
        @update-field="updateTransportField"
      />

      <LiveLogsSection
        v-show="activeTab === 'logs'"
        :active="panelActive && activeTab === 'logs'"
      />

      <ConfigSection
        v-show="activeTab === 'readonly'"
        :title="t('config.section_readonly')"
        :description="t('config.section_readonly_desc')"
      >
        <div class="grid gap-5 md:grid-cols-2">
          <div class="space-y-2">
            <h3 class="text-xs font-medium uppercase text-muted-foreground">
              {{ t('config.secrets') }}
            </h3>
            <div class="divide-y rounded-lg border text-sm">
              <div
                v-for="row in secretRows"
                :key="row.key"
                class="flex items-center justify-between gap-3 px-4 py-2.5"
              >
                <span class="flex items-center gap-2 text-muted-foreground">
                  <Lock class="size-3.5" />
                  {{ row.label }}
                </span>
                <span class="flex min-w-0 items-center justify-end gap-2">
                  <span
                    v-if="row.state.configured"
                    class="truncate font-mono text-xs text-muted-foreground"
                  >
                    {{ row.state.masked }}
                  </span>
                  <Badge
                    :variant="row.state.configured ? 'secondary' : 'outline'"
                    class="shrink-0 text-[10px] font-normal"
                  >
                    {{
                      row.state.configured
                        ? t('config.configured')
                        : t('config.not_configured')
                    }}
                  </Badge>
                </span>
              </div>
            </div>
          </div>

          <div class="space-y-2">
            <h3 class="text-xs font-medium uppercase text-muted-foreground">
              {{ t('config.runtime') }}
            </h3>
            <div class="divide-y rounded-lg border text-sm">
              <div
                v-for="row in runtimeRows"
                :key="row.label"
                class="flex items-center justify-between gap-3 px-4 py-2.5"
              >
                <span class="text-muted-foreground">{{ row.label }}</span>
                <span class="truncate text-right font-mono text-xs">{{ row.value }}</span>
              </div>
            </div>
          </div>
        </div>
        <p class="text-xs text-muted-foreground">{{ t('config.readonly_note') }}</p>
      </ConfigSection>

      <Card class="gap-3 px-4 py-3 shadow-sm sm:flex-row sm:items-center sm:justify-between lg:sticky lg:bottom-4 lg:z-10 lg:shadow-lg">
        <div class="text-sm">
          <span
            v-if="dirty"
            class="flex items-center gap-2 font-medium text-amber-600 dark:text-amber-400"
          >
            <span class="size-1.5 rounded-full bg-current" />
            {{ t('config.unsaved') }}
          </span>
          <span
            v-else-if="configSaved"
            class="flex items-center gap-1.5 text-emerald-600 dark:text-emerald-400"
          >
            <CircleCheck class="size-4" />
            {{ restartRequired ? t('config.restart_notice') : t('config.saved') }}
          </span>
          <span v-else class="text-xs text-muted-foreground">
            {{ t('config.clean') }}
          </span>
        </div>
        <div class="flex items-center justify-end gap-2">
          <Button
            variant="outline"
            size="sm"
            type="button"
            :disabled="!dirty || configSaving"
            @click="resetForm"
          >
            <RotateCcw class="size-4" />
            {{ t('config.reset') }}
          </Button>
          <Button
            size="sm"
            type="button"
            :disabled="!canSave"
            @click="submit"
          >
            <LoaderCircle v-if="configSaving" class="size-4 animate-spin" />
            <Save v-else class="size-4" />
            {{ configSaving ? t('config.saving') : t('config.save') }}
          </Button>
        </div>
      </Card>
    </template>
  </div>
</template>
