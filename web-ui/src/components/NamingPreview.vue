<script setup lang="ts">
import { computed } from 'vue'
import { FolderTree } from '@lucide/vue'
import { t } from '../i18n'

const props = defineProps<{
  savePath: string
  filePathPrefix: string[]
  fileNamePrefix: string[]
  fileNamePrefixSplit: string
  dateFormat: string
}>()

function formatSampleDate(fmt: string): string {
  const now = new Date(2026, 11, 22, 14, 30, 0)
  const pad = (n: number) => String(n).padStart(2, '0')
  const map: Record<string, string> = {
    '%Y': String(now.getFullYear()),
    '%y': String(now.getFullYear()).slice(-2),
    '%m': pad(now.getMonth() + 1),
    '%d': pad(now.getDate()),
    '%H': pad(now.getHours()),
    '%M': pad(now.getMinutes()),
    '%S': pad(now.getSeconds()),
  }
  let out = fmt || '%Y_%m'
  for (const [token, val] of Object.entries(map)) {
    out = out.split(token).join(val)
  }
  return out
}

const previewPath = computed(() => {
  const root = (props.savePath || './downloads').replace(/[/\\]+$/, '')
  const sampleDate = formatSampleDate(props.dateFormat)
  const dirTokens: Record<string, string> = {
    chat_title: t('config.preview_sample_chat'),
    media_datetime: sampleDate,
    media_type: 'video',
  }
  const dirs = props.filePathPrefix.map((key) => dirTokens[key] || key)

  const nameTokens: Record<string, string> = {
    message_id: '1042',
    file_name: t('config.preview_sample_file').replace('.mp4', ''),
    caption: t('config.preview_sample_caption'),
  }
  const sep = props.fileNamePrefixSplit ?? ' - '
  const stemParts = props.fileNamePrefix.map((key) => nameTokens[key] || key)
  const fileName = `${stemParts.length ? stemParts.join(sep) : '1042'}.mp4`
  return [root, ...dirs, fileName].join('/')
})
</script>

<template>
  <div class="rounded-lg border bg-muted/35 p-4 space-y-2">
    <div class="flex items-center gap-2 text-xs font-medium text-muted-foreground">
      <FolderTree class="size-3.5" />
      <span>{{ t('config.preview_title') }}</span>
    </div>
    <div class="rounded-md border bg-background px-3 py-2 font-mono text-xs break-all text-foreground">
      {{ previewPath }}
    </div>
    <p class="text-[11px] text-muted-foreground">
      {{ t('config.preview_desc') }}
    </p>
  </div>
</template>
