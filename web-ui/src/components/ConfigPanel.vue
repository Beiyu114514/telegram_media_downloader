<script setup lang="ts">
import { computed, onMounted, reactive, ref, watch } from 'vue'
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
  Shield,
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
import { useConfigStore } from '../stores/config'
import type { ConfigValues } from '../types/config'
import ConfigSection from './ConfigSection.vue'
import NamingPreview from './NamingPreview.vue'
import OrderedOptions from './OrderedOptions.vue'
import ToggleField from './ToggleField.vue'

type ConfigTab = 'storage' | 'download' | 'filter' | 'performance' | 'readonly'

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
  filter_advertisement_list: [],
  replace_advertisement_list: [],
})

const filterText = ref('')
const replaceText = ref('')
const baseline = ref('')

function splitLines(value: string): string[] {
  return value
    .split(/\r?\n/)
    .map((line) => line.trim())
    .filter((line) => line.length > 0)
}

function buildPayload(): ConfigValues {
  return {
    ...form,
    media_types: [...form.media_types],
    file_path_prefix: [...form.file_path_prefix],
    file_name_prefix: [...form.file_name_prefix],
    filter_advertisement_list: splitLines(filterText.value),
    replace_advertisement_list: splitLines(replaceText.value),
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
  form.filter_advertisement_list = [...values.filter_advertisement_list]
  form.replace_advertisement_list = [...values.replace_advertisement_list]
  filterText.value = values.filter_advertisement_list.join('\n')
  replaceText.value = values.replace_advertisement_list.join('\n')
  baseline.value = serialize()
}

watch(config, applyFromConfig, { immediate: true })

onMounted(() => {
  resetConfigFeedback()
  void loadConfig()
})

const sectionTabs = computed(() => [
  { id: 'storage' as ConfigTab, label: t('config.section_storage'), icon: FolderCog },
  { id: 'download' as ConfigTab, label: t('config.section_download'), icon: Download },
  { id: 'filter' as ConfigTab, label: t('config.section_filter'), icon: Filter },
  { id: 'performance' as ConfigTab, label: t('config.section_performance'), icon: Gauge },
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
  return errors
})

function fieldError(field: string): string {
  return validationErrors.value[field] || configFieldErrors[field] || ''
}

const dirtyByTab = computed<Record<ConfigTab, boolean>>(() => {
  const base = config.value?.values
  if (!base) {
    return { storage: false, download: false, filter: false, performance: false, readonly: false }
  }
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
      JSON.stringify(splitLines(filterText.value)) !==
        JSON.stringify(base.filter_advertisement_list) ||
      JSON.stringify(splitLines(replaceText.value)) !==
        JSON.stringify(base.replace_advertisement_list),
    performance:
      form.max_download_task !== base.max_download_task ||
      form.max_concurrent_chats !== base.max_concurrent_chats,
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
  field: 'max_download_task' | 'max_concurrent_chats',
  value: string | number,
): void {
  form[field] = value === '' ? Number.NaN : Number(value)
  clearFieldError(field)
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
        </div>
      </ConfigSection>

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

      <Card class="sticky bottom-20 z-10 gap-3 px-4 py-3 shadow-lg sm:flex-row sm:items-center sm:justify-between lg:bottom-4">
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
