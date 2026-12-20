<script setup lang="ts">
import {
  Card,
  CardContent,
  CardDescription,
  CardHeader,
  CardTitle,
} from '@/components/ui/card'

defineProps<{
  title: string
  description?: string
}>()
</script>

<template>
  <Card class="gap-0 overflow-hidden py-0">
    <CardHeader class="border-b px-6 py-4">
      <CardTitle class="text-base font-semibold">{{ title }}</CardTitle>
      <CardDescription v-if="description">{{ description }}</CardDescription>
    </CardHeader>
    <CardContent class="flex flex-col gap-5 px-6 py-5">
      <slot />
    </CardContent>
  </Card>
</template>
