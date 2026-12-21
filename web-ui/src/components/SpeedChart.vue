<script setup lang="ts">
import { computed } from 'vue'
import { t } from '../i18n'
import type { SpeedSample } from '../types/download'
import { formatSpeed } from '../utils/format'

const props = defineProps<{
  samples: SpeedSample[]
  paused?: boolean
}>()

const WIDTH = 520
const HEIGHT = 108
const PAD_TOP = 10
const PAD_BOTTOM = 10

const points = computed(() => {
  const list = props.samples
  if (!list.length) return []
  const maxBps = Math.max(...list.map((item) => item.bps), 1024)
  const usableH = HEIGHT - PAD_TOP - PAD_BOTTOM
  if (list.length === 1) {
    const y = PAD_TOP + usableH * (1 - list[0].bps / maxBps)
    return [
      { x: 0, y, bps: list[0].bps },
      { x: WIDTH, y, bps: list[0].bps },
    ]
  }
  return list.map((item, index) => {
    const x = (index / (list.length - 1)) * WIDTH
    const y = PAD_TOP + usableH * (1 - item.bps / maxBps)
    return { x, y, bps: item.bps }
  })
})

const linePath = computed(() => {
  if (!points.value.length) return ''
  return points.value
    .map((pt, idx) => `${idx === 0 ? 'M' : 'L'}${pt.x.toFixed(1)},${pt.y.toFixed(1)}`)
    .join(' ')
})

const areaPath = computed(() => {
  if (!points.value.length) return ''
  const last = points.value[points.value.length - 1]
  const first = points.value[0]
  return `${linePath.value} L${last.x.toFixed(1)},${HEIGHT} L${first.x.toFixed(1)},${HEIGHT} Z`
})

const peakBps = computed(() =>
  props.samples.length ? Math.max(...props.samples.map((item) => item.bps), 0) : 0,
)
</script>

<template>
  <div class="relative w-full overflow-hidden rounded-md border bg-muted/30 px-2 pt-2 pb-1">
    <div
      v-if="samples.length === 0"
      class="flex h-[108px] items-center justify-center text-xs text-muted-foreground"
    >
      {{ t('overview.waiting_samples') }}
    </div>
    <template v-else>
      <svg
        :viewBox="`0 0 ${WIDTH} ${HEIGHT}`"
        class="block h-[108px] w-full overflow-visible"
        preserveAspectRatio="none"
        role="img"
        :aria-label="`${t('overview.throughput')} · ${t('overview.peak')} ${formatSpeed(peakBps)}`"
      >
        <line
          x1="0"
          :y1="PAD_TOP"
          :x2="WIDTH"
          :y2="PAD_TOP"
          stroke="currentColor"
          stroke-dasharray="3 4"
          class="text-border"
        />
        <line
          x1="0"
          :y1="HEIGHT / 2"
          :x2="WIDTH"
          :y2="HEIGHT / 2"
          stroke="currentColor"
          stroke-dasharray="3 4"
          class="text-border/70"
        />
        <path
          :d="areaPath"
          :class="paused ? 'fill-amber-500/12' : 'fill-primary/10'"
        />
        <path
          :d="linePath"
          fill="none"
          stroke-width="2"
          stroke-linejoin="round"
          stroke-linecap="round"
          vector-effect="non-scaling-stroke"
          :class="paused ? 'stroke-amber-500' : 'stroke-primary'"
        />
      </svg>
      <div class="mt-0.5 flex items-center justify-between text-[11px] text-muted-foreground tabular-nums">
        <span>0 B/s</span>
        <span>{{ t('overview.peak') }}: {{ formatSpeed(peakBps) }}</span>
      </div>
    </template>
  </div>
</template>
