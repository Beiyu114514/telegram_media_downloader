<script setup lang="ts">
import { computed } from 'vue'
import {
  FileArchive,
  FileAudio,
  FileText,
  FileVideo,
  Image as ImageIcon,
  Paperclip,
} from '@lucide/vue'
import { inferMediaCategory } from '../utils/media'

const props = defineProps<{
  fileName: string
}>()

const category = computed(() => inferMediaCategory(props.fileName))

const iconComponent = computed(() => {
  switch (category.value) {
    case 'video':
      return FileVideo
    case 'photo':
      return ImageIcon
    case 'audio':
      return FileAudio
    case 'archive':
      return FileArchive
    case 'text':
    case 'document':
      return FileText
    default:
      return Paperclip
  }
})
</script>

<template>
  <div
    class="flex size-8 shrink-0 items-center justify-center rounded-md border bg-muted text-muted-foreground"
  >
    <component :is="iconComponent" class="size-4" />
  </div>
</template>
