<script setup lang="ts">
import { computed, onBeforeUnmount, ref, watch } from 'vue'
import {
  Activity,
  CircleCheck,
  LoaderCircle,
  RefreshCw,
  RotateCcw,
  ShieldAlert,
  TriangleExclamationPoint,
} from '@lucide/vue'
import { Alert, AlertDescription } from '@/components/ui/alert'
import { Badge } from '@/components/ui/badge'
import { Button } from '@/components/ui/button'
import { Checkbox } from '@/components/ui/checkbox'
import { Input } from '@/components/ui/input'
import { Label } from '@/components/ui/label'
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from '@/components/ui/table'
import { ApiError, clearTransportCooldown, getTransportStatus } from '../api/client'
import { t } from '../i18n'
import type { TransportStatusResponse } from '../types/diagnostics'
import ConfigSection from './ConfigSection.vue'

const props = defineProps<{
  active: boolean
  dcPoolSizeCap: number
  pipelineDepth: number
  transportFloodBaseDelay: number
  transportFloodMaxDelay: number
  downloadByteBudgetMb: number
  downloadSmallBucket: boolean
  downloadPacingMs: number
  errors: Record<string, string>
}>()

const emit = defineEmits<{
  updateField: [
    field:
      | 'dc_pool_size_cap'
      | 'pipeline_depth'
      | 'transport_flood_base_delay'
      | 'transport_flood_max_delay'
      | 'download_byte_budget_mb'
      | 'download_small_bucket'
      | 'download_pacing_ms',
    value: string | number | boolean,
  ]
}>()

const status = ref<TransportStatusResponse | null>(null)
const loading = ref(false)
const clearing = ref(false)
const errorMsg = ref('')
const noticeMsg = ref('')

let pollTimer: ReturnType<typeof setInterval> | null = null
let noticeTimer: ReturnType<typeof setTimeout> | null = null

let statusController: AbortController | null = null

function abortStatusFetch(): void {
  if (statusController) {
    statusController.abort()
    statusController = null
  }
}

function stopPolling(): void {
  abortStatusFetch()
  if (pollTimer !== null) {
    clearInterval(pollTimer)
    pollTimer = null
  }
}

function clearNoticeTimer(): void {
  if (noticeTimer !== null) {
    clearTimeout(noticeTimer)
    noticeTimer = null
  }
}

async function fetchStatus(): Promise<void> {
  if (loading.value) return
  abortStatusFetch()
  const controller = new AbortController()
  statusController = controller
  loading.value = true
  errorMsg.value = ''
  try {
    const next = await getTransportStatus(controller.signal)
    if (controller.signal.aborted) return
    status.value = next
  } catch (err) {
    if (controller.signal.aborted) return
    if (!(err instanceof ApiError && err.status === 401)) {
      errorMsg.value =
        err instanceof ApiError && err.status === 403 && err.code === 'auth_required'
          ? t('error.remote_auth_required')
          : t('transport.load_error')
    }
  } finally {
    if (statusController === controller) {
      statusController = null
    }
    loading.value = false
  }
}

async function handleClearCooldown(resetEvents = false): Promise<void> {
  if (clearing.value) return
  clearing.value = true
  errorMsg.value = ''
  noticeMsg.value = ''
  clearNoticeTimer()
  try {
    status.value = await clearTransportCooldown(resetEvents)
    noticeMsg.value = t('transport.cleared')
    noticeTimer = setTimeout(() => {
      noticeMsg.value = ''
      noticeTimer = null
    }, 3500)
  } catch (err) {
    if (!(err instanceof ApiError && err.status === 401)) {
      errorMsg.value =
        err instanceof ApiError && err.status === 403 && err.code === 'auth_required'
          ? t('error.remote_auth_required')
          : err instanceof ApiError
            ? err.message
            : t('error.generic')
    }
  } finally {
    clearing.value = false
  }
}

function startPolling(): void {
  stopPolling()
  void fetchStatus()
  pollTimer = setInterval(() => {
    void fetchStatus()
  }, 5000)
}

watch(
  () => props.active,
  (isActive) => {
    if (isActive) {
      startPolling()
    } else {
      stopPolling()
    }
  },
  { immediate: true },
)

onBeforeUnmount(() => {
  stopPolling()
  clearNoticeTimer()
})

function numberValue(value: number): number | string {
  return Number.isFinite(value) ? value : ''
}

function formatBytes(bytes: number): string {
  if (!Number.isFinite(bytes) || bytes <= 0) return '0 B'
  if (bytes >= 1048576) return `${(bytes / 1048576).toFixed(1)} MB`
  if (bytes >= 1024) return `${Math.round(bytes / 1024)} KB`
  return `${Math.round(bytes)} B`
}

const activeCooldown = computed(
  () => status.value?.transport_flood.active_cooldown_seconds ?? 0,
)
const rpcRemaining = computed(
  () => status.value?.rpc_flood_wait.remaining_seconds ?? 0,
)
const isCooling = computed(
  () => activeCooldown.value > 0 || Boolean(status.value?.rpc_flood_wait.active),
)
const budgetUsedBytes = computed(() =>
  (status.value?.download_budget.buckets ?? []).reduce(
    (total, bucket) => total + bucket.used_bytes,
    0,
  ),
)
const budgetLimitLabel = computed(() =>
  formatBytes(status.value?.download_budget.limit_bytes ?? props.downloadByteBudgetMb * 1048576),
)
const speedMbps = computed(() => {
  const bps = status.value?.speed.bitrate_bps ?? 0
  return bps > 0 ? (bps / 1_000_000).toFixed(2) : '0.00'
})
</script>

<template>
  <ConfigSection
    :title="t('config.section_transport')"
    :description="t('config.section_transport_desc')"
  >
    <div class="flex flex-wrap items-center justify-between gap-2">
      <div class="flex flex-wrap items-center gap-2">
        <Badge
          :variant="isCooling ? 'destructive' : 'secondary'"
          class="gap-1.5 font-normal tabular-nums"
        >
          <ShieldAlert v-if="isCooling" class="size-3.5" />
          <Activity v-else class="size-3.5" />
          {{
            activeCooldown > 0
              ? t('transport.cooldown_active', { sec: activeCooldown })
              : t('transport.cooldown_idle')
          }}
        </Badge>
        <Badge
          v-if="status?.rpc_flood_wait.active"
          variant="outline"
          class="font-normal text-amber-600 dark:text-amber-400 tabular-nums"
        >
          RPC {{ rpcRemaining }}s
        </Badge>
      </div>
      <div class="flex flex-wrap items-center gap-2">
        <Button
          variant="outline"
          size="xs"
          type="button"
          class="gap-1.5"
          :disabled="loading"
          @click="fetchStatus"
        >
          <RefreshCw class="size-3.5" :class="{ 'animate-spin': loading }" />
          {{ t('transport.refresh') }}
        </Button>
        <Button
          variant="outline"
          size="xs"
          type="button"
          class="gap-1.5"
          :disabled="clearing"
          @click="handleClearCooldown(false)"
        >
          <LoaderCircle v-if="clearing" class="size-3.5 animate-spin" />
          <RotateCcw v-else class="size-3.5" />
          {{ t('transport.clear_cooldown') }}
        </Button>
        <Button
          v-if="(status?.transport_flood.total_events ?? 0) > 0"
          variant="ghost"
          size="xs"
          type="button"
          :disabled="clearing"
          @click="handleClearCooldown(true)"
        >
          {{ t('transport.clear_events') }}
        </Button>
      </div>
    </div>

    <Alert v-if="errorMsg" variant="destructive">
      <TriangleExclamationPoint class="size-4" />
      <AlertDescription>{{ errorMsg }}</AlertDescription>
    </Alert>

    <Alert
      v-if="noticeMsg"
      class="border-emerald-500/30 bg-emerald-500/10 text-emerald-700 dark:text-emerald-400"
    >
      <CircleCheck class="size-4" />
      <AlertDescription class="text-emerald-700 dark:text-emerald-400">
        {{ noticeMsg }}
      </AlertDescription>
    </Alert>

    <!-- Live telemetry cards -->
    <div class="grid gap-3 sm:grid-cols-2 lg:grid-cols-4">
      <div class="rounded-lg border bg-muted/20 p-3.5">
        <p class="text-xs text-muted-foreground">{{ t('transport.total_events') }}</p>
        <p class="mt-1 font-mono text-xl font-semibold tabular-nums">
          {{ status?.transport_flood.total_events ?? 0 }}
        </p>
      </div>
      <div class="rounded-lg border bg-muted/20 p-3.5">
        <p class="text-xs text-muted-foreground">{{ t('transport.rpc_flood') }}</p>
        <p class="mt-1 font-mono text-xl font-semibold tabular-nums">
          {{ status?.rpc_flood_wait.active ? `${rpcRemaining}s` : '0s' }}
        </p>
      </div>
      <div class="rounded-lg border bg-muted/20 p-3.5">
        <p class="text-xs text-muted-foreground">{{ t('transport.aimd_depth') }}</p>
        <p class="mt-1 font-mono text-xl font-semibold tabular-nums">
          {{ status?.aimd.current_depth ?? pipelineDepth }}
          <span class="text-sm font-normal text-muted-foreground">
            / {{ status?.aimd.base_depth ?? pipelineDepth }}
          </span>
        </p>
        <p class="mt-0.5 text-[11px] text-muted-foreground tabular-nums">
          {{
            t('transport.aimd_detail', {
              timeouts: status?.aimd.consecutive_timeouts ?? 0,
              recovery: status?.aimd.recovery_reads ?? 0,
            })
          }}
        </p>
      </div>
      <div class="rounded-lg border bg-muted/20 p-3.5">
        <p class="text-xs text-muted-foreground">{{ t('transport.active_pools') }}</p>
        <p class="mt-1 font-mono text-xl font-semibold tabular-nums">
          {{ status?.transport_flood.pools.length ?? 0 }}
        </p>
      </div>
      <div class="rounded-lg border bg-muted/20 p-3.5">
        <p class="text-xs text-muted-foreground">{{ t('transport.budget') }}</p>
        <p class="mt-1 font-mono text-xl font-semibold tabular-nums">
          {{ formatBytes(budgetUsedBytes) }}
          <span class="text-sm font-normal text-muted-foreground">
            / {{ budgetLimitLabel }}
          </span>
        </p>
        <p class="mt-0.5 text-[11px] text-muted-foreground tabular-nums">
          {{ t('transport.budget_waits', { waits: status?.download_budget.total_waits ?? 0 }) }}
        </p>
      </div>
      <div class="rounded-lg border bg-muted/20 p-3.5">
        <p class="text-xs text-muted-foreground">{{ t('transport.speed') }}</p>
        <p class="mt-1 font-mono text-xl font-semibold tabular-nums">{{ speedMbps }} Mbps</p>
        <p class="mt-0.5 text-[11px] text-muted-foreground">
          {{ status?.speed.is_fast ? t('transport.speed_fast') : t('transport.speed_slow') }}
        </p>
      </div>
      <div class="rounded-lg border bg-muted/20 p-3.5">
        <p class="text-xs text-muted-foreground">{{ t('transport.pacing') }}</p>
        <p class="mt-1 font-mono text-xl font-semibold tabular-nums">
          {{ status?.pacing.enabled ? `${status.pacing.initial_ms} ms` : t('transport.pacing_off') }}
        </p>
      </div>
    </div>

    <!-- Live-editable policy settings -->
    <div class="space-y-4 border-t pt-5">
      <h3 class="text-sm font-semibold">{{ t('transport.policy_title') }}</h3>
      <div class="grid gap-5 md:grid-cols-2">
        <div class="grid gap-2">
          <Label for="config-dc-pool-size-cap" class="flex-wrap">
            {{ t('config.dc_pool_size_cap') }}
            <Badge variant="outline" class="h-5 text-[10px] font-normal">
              {{ t('config.live_badge') }}
            </Badge>
          </Label>
          <Input
            id="config-dc-pool-size-cap"
            :model-value="numberValue(dcPoolSizeCap)"
            class="font-mono md:max-w-[180px]"
            :aria-invalid="!!errors.dc_pool_size_cap || undefined"
            type="number"
            min="1"
            max="8"
            step="1"
            @update:model-value="(val) => emit('updateField', 'dc_pool_size_cap', val)"
          />
          <p v-if="errors.dc_pool_size_cap" class="text-xs text-destructive">
            {{ errors.dc_pool_size_cap }}
          </p>
          <p v-else class="text-xs text-muted-foreground">
            {{ t('config.dc_pool_size_cap_hint') }}
          </p>
        </div>

        <div class="grid gap-2">
          <Label for="config-pipeline-depth" class="flex-wrap">
            {{ t('config.pipeline_depth') }}
            <Badge variant="outline" class="h-5 text-[10px] font-normal">
              {{ t('config.live_badge') }}
            </Badge>
          </Label>
          <Input
            id="config-pipeline-depth"
            :model-value="numberValue(pipelineDepth)"
            class="font-mono md:max-w-[180px]"
            :aria-invalid="!!errors.pipeline_depth || undefined"
            type="number"
            min="1"
            max="32"
            step="1"
            @update:model-value="(val) => emit('updateField', 'pipeline_depth', val)"
          />
          <p v-if="errors.pipeline_depth" class="text-xs text-destructive">
            {{ errors.pipeline_depth }}
          </p>
          <p v-else class="text-xs text-muted-foreground">
            {{ t('config.pipeline_depth_hint') }}
          </p>
        </div>

        <div class="grid gap-2">
          <Label for="config-flood-base-delay" class="flex-wrap">
            {{ t('config.transport_flood_base_delay') }}
            <Badge variant="outline" class="h-5 text-[10px] font-normal">
              {{ t('config.live_badge') }}
            </Badge>
          </Label>
          <Input
            id="config-flood-base-delay"
            :model-value="numberValue(transportFloodBaseDelay)"
            class="font-mono md:max-w-[180px]"
            :aria-invalid="!!errors.transport_flood_base_delay || undefined"
            type="number"
            min="1"
            max="60"
            step="1"
            @update:model-value="
              (val) => emit('updateField', 'transport_flood_base_delay', val)
            "
          />
          <p v-if="errors.transport_flood_base_delay" class="text-xs text-destructive">
            {{ errors.transport_flood_base_delay }}
          </p>
          <p v-else class="text-xs text-muted-foreground">
            {{ t('config.transport_flood_base_delay_hint') }}
          </p>
        </div>

        <div class="grid gap-2">
          <Label for="config-flood-max-delay" class="flex-wrap">
            {{ t('config.transport_flood_max_delay') }}
            <Badge variant="outline" class="h-5 text-[10px] font-normal">
              {{ t('config.live_badge') }}
            </Badge>
          </Label>
          <Input
            id="config-flood-max-delay"
            :model-value="numberValue(transportFloodMaxDelay)"
            class="font-mono md:max-w-[180px]"
            :aria-invalid="!!errors.transport_flood_max_delay || undefined"
            type="number"
            min="5"
            max="600"
            step="1"
            @update:model-value="
              (val) => emit('updateField', 'transport_flood_max_delay', val)
            "
          />
          <p v-if="errors.transport_flood_max_delay" class="text-xs text-destructive">
            {{ errors.transport_flood_max_delay }}
          </p>
          <p v-else class="text-xs text-muted-foreground">
            {{ t('config.transport_flood_max_delay_hint') }}
          </p>
        </div>

        <div class="grid gap-2">
          <Label for="config-download-byte-budget-mb" class="flex-wrap">
            {{ t('config.download_byte_budget_mb') }}
            <Badge variant="outline" class="h-5 text-[10px] font-normal">
              {{ t('config.live_badge') }}
            </Badge>
          </Label>
          <Input
            id="config-download-byte-budget-mb"
            :model-value="numberValue(downloadByteBudgetMb)"
            class="font-mono md:max-w-[180px]"
            :aria-invalid="!!errors.download_byte_budget_mb || undefined"
            type="number"
            min="0"
            max="64"
            step="1"
            @update:model-value="
              (val) => emit('updateField', 'download_byte_budget_mb', val)
            "
          />
          <p v-if="errors.download_byte_budget_mb" class="text-xs text-destructive">
            {{ errors.download_byte_budget_mb }}
          </p>
          <p v-else class="text-xs text-muted-foreground">
            {{ t('config.download_byte_budget_mb_hint') }}
          </p>
        </div>

        <div class="grid gap-2">
          <Label for="config-download-pacing-ms" class="flex-wrap">
            {{ t('config.download_pacing_ms') }}
            <Badge variant="outline" class="h-5 text-[10px] font-normal">
              {{ t('config.live_badge') }}
            </Badge>
          </Label>
          <Input
            id="config-download-pacing-ms"
            :model-value="numberValue(downloadPacingMs)"
            class="font-mono md:max-w-[180px]"
            :aria-invalid="!!errors.download_pacing_ms || undefined"
            type="number"
            min="0"
            max="500"
            step="1"
            @update:model-value="
              (val) => emit('updateField', 'download_pacing_ms', val)
            "
          />
          <p v-if="errors.download_pacing_ms" class="text-xs text-destructive">
            {{ errors.download_pacing_ms }}
          </p>
          <p v-else class="text-xs text-muted-foreground">
            {{ t('config.download_pacing_ms_hint') }}
          </p>
        </div>

        <div class="grid gap-2">
          <Label class="flex-wrap">{{ t('config.download_small_bucket') }}</Label>
          <label class="flex items-center gap-2 text-sm font-normal">
            <Checkbox
              :model-value="downloadSmallBucket"
              @update:model-value="
                (checked) => emit('updateField', 'download_small_bucket', checked === true)
              "
            />
            <span>{{ t('config.download_small_bucket_hint') }}</span>
          </label>
        </div>
      </div>
    </div>

    <!-- Per-DC pool table -->
    <div class="space-y-2 border-t pt-5">
      <h3 class="text-sm font-semibold">{{ t('transport.pools_title') }}</h3>
      <div
        v-if="!status?.transport_flood.pools.length"
        class="rounded-lg border border-dashed px-4 py-6 text-center text-xs text-muted-foreground"
      >
        {{ t('transport.pools_empty') }}
      </div>
      <div v-else class="overflow-x-auto rounded-lg border">
        <Table>
          <TableHeader>
            <TableRow>
              <TableHead>{{ t('transport.col_dc') }}</TableHead>
              <TableHead>{{ t('transport.col_slots') }}</TableHead>
              <TableHead>{{ t('transport.col_episodes') }}</TableHead>
              <TableHead>{{ t('transport.col_cooldown') }}</TableHead>
            </TableRow>
          </TableHeader>
          <TableBody>
            <TableRow v-for="pool in status.transport_flood.pools" :key="pool.dc_id">
              <TableCell class="font-mono text-xs">DC{{ pool.dc_id }}</TableCell>
              <TableCell class="font-mono text-xs tabular-nums">
                {{ pool.slots }} / {{ pool.max_size }}
              </TableCell>
              <TableCell class="font-mono text-xs tabular-nums">
                {{ pool.flood_episodes }}
              </TableCell>
              <TableCell class="font-mono text-xs tabular-nums">
                <Badge
                  :variant="pool.cooldown_remaining > 0 ? 'destructive' : 'secondary'"
                  class="text-[10px] font-normal"
                >
                  {{
                    pool.cooldown_remaining > 0
                      ? `${pool.cooldown_remaining}s`
                      : t('transport.cooldown_idle')
                  }}
                </Badge>
              </TableCell>
            </TableRow>
          </TableBody>
        </Table>
      </div>
    </div>

    <!-- Per-DC byte budget buckets -->
    <div class="space-y-2 border-t pt-5">
      <h3 class="text-sm font-semibold">{{ t('transport.buckets_title') }}</h3>
      <div
        v-if="!status?.download_budget.buckets.length"
        class="rounded-lg border border-dashed px-4 py-6 text-center text-xs text-muted-foreground"
      >
        {{ t('transport.buckets_empty') }}
      </div>
      <div v-else class="overflow-x-auto rounded-lg border">
        <Table>
          <TableHeader>
            <TableRow>
              <TableHead>{{ t('transport.col_dc') }}</TableHead>
              <TableHead>{{ t('transport.col_bucket') }}</TableHead>
              <TableHead>{{ t('transport.col_used') }}</TableHead>
              <TableHead>{{ t('transport.col_waiting') }}</TableHead>
              <TableHead>{{ t('transport.col_waits') }}</TableHead>
            </TableRow>
          </TableHeader>
          <TableBody>
            <TableRow
              v-for="bucket in status.download_budget.buckets"
              :key="`${bucket.client_index}-${bucket.dc_id}-${bucket.small}`"
            >
              <TableCell class="font-mono text-xs">DC{{ bucket.dc_id }}</TableCell>
              <TableCell class="font-mono text-xs">
                {{ bucket.small ? t('transport.bucket_small') : t('transport.bucket_large') }}
              </TableCell>
              <TableCell class="font-mono text-xs tabular-nums">
                {{ formatBytes(bucket.used_bytes) }} / {{ formatBytes(bucket.limit_bytes) }}
              </TableCell>
              <TableCell class="font-mono text-xs tabular-nums">{{ bucket.waiting }}</TableCell>
              <TableCell class="font-mono text-xs tabular-nums">{{ bucket.waits }}</TableCell>
            </TableRow>
          </TableBody>
        </Table>
      </div>
    </div>

    <!-- Recent -429 events -->
    <div class="space-y-2 border-t pt-5">
      <h3 class="text-sm font-semibold">{{ t('transport.events_title') }}</h3>
      <div
        v-if="!status?.transport_flood.recent_events.length"
        class="rounded-lg border border-dashed px-4 py-6 text-center text-xs text-muted-foreground"
      >
        {{ t('transport.events_empty') }}
      </div>
      <div v-else class="overflow-x-auto rounded-lg border">
        <Table>
          <TableHeader>
            <TableRow>
              <TableHead>{{ t('transport.col_time') }}</TableHead>
              <TableHead>{{ t('transport.col_dc') }}</TableHead>
              <TableHead>{{ t('transport.col_source') }}</TableHead>
              <TableHead>{{ t('transport.col_attempt') }}</TableHead>
              <TableHead>{{ t('transport.col_backoff') }}</TableHead>
            </TableRow>
          </TableHeader>
          <TableBody>
            <TableRow
              v-for="(ev, idx) in status.transport_flood.recent_events"
              :key="`${ev.ts}-${ev.dc_id}-${ev.attempt}-${idx}`"
            >
              <TableCell class="font-mono text-xs tabular-nums whitespace-nowrap">
                {{ ev.ts }}
              </TableCell>
              <TableCell class="font-mono text-xs">DC{{ ev.dc_id }}</TableCell>
              <TableCell class="font-mono text-xs">{{ ev.source }}</TableCell>
              <TableCell class="font-mono text-xs tabular-nums">#{{ ev.attempt }}</TableCell>
              <TableCell class="font-mono text-xs tabular-nums">{{ ev.delay_s }}s</TableCell>
            </TableRow>
          </TableBody>
        </Table>
      </div>
    </div>
  </ConfigSection>
</template>
