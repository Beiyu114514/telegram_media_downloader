<script setup lang="ts">
import { computed } from 'vue'
import { ChevronDown, ChevronUp } from '@lucide/vue'
import { Badge } from '@/components/ui/badge'
import { Button } from '@/components/ui/button'
import { Checkbox } from '@/components/ui/checkbox'

interface Option {
  value: string
  label: string
}

interface Row {
  value: string
  label: string
  selected: boolean
  index: number
}

const props = defineProps<{
  modelValue: string[]
  options: Option[]
  error?: string
}>()

const emit = defineEmits<{
  'update:modelValue': [value: string[]]
}>()

const rows = computed<Row[]>(() => {
  const selected = props.modelValue
    .map((value) => {
      const option = props.options.find((item) => item.value === value)
      return option
        ? {
            value: option.value,
            label: option.label,
            selected: true,
            index: props.modelValue.indexOf(value),
          }
        : null
    })
    .filter((row): row is Row => row !== null)
  const rest = props.options
    .filter((option) => !props.modelValue.includes(option.value))
    .map((option) => ({
      value: option.value,
      label: option.label,
      selected: false,
      index: -1,
    }))
  return [...selected, ...rest]
})

function onToggle(value: string, checked: boolean): void {
  if (checked) {
    if (!props.modelValue.includes(value)) {
      emit('update:modelValue', [...props.modelValue, value])
    }
  } else {
    emit(
      'update:modelValue',
      props.modelValue.filter((item) => item !== value),
    )
  }
}

function move(index: number, delta: number): void {
  const next = [...props.modelValue]
  const target = index + delta
  if (target < 0 || target >= next.length) return
  ;[next[index], next[target]] = [next[target], next[index]]
  emit('update:modelValue', next)
}
</script>

<template>
  <div class="space-y-1.5">
    <div
      class="divide-y overflow-hidden rounded-lg border"
      :class="{ 'border-destructive': !!error }"
    >
      <div
        v-for="row in rows"
        :key="row.value"
        class="flex items-center justify-between gap-3 px-4 py-2.5"
        :class="{ 'bg-muted/40': row.selected }"
      >
        <label class="flex min-w-0 cursor-pointer items-center gap-3">
          <Checkbox
            :model-value="row.selected"
            @update:model-value="(checked) => onToggle(row.value, checked === true)"
          />
          <span
            class="text-sm"
            :class="row.selected ? 'font-medium' : 'text-muted-foreground'"
          >
            {{ row.label }}
          </span>
        </label>

        <div v-if="row.selected" class="flex items-center gap-1">
          <Badge variant="outline" class="h-5 w-5 justify-center p-0 font-mono text-[10px]">
            {{ row.index + 1 }}
          </Badge>
          <Button
            variant="ghost"
            size="icon-xs"
            type="button"
            :disabled="row.index <= 0"
            aria-label="Move up"
            @click="move(row.index, -1)"
          >
            <ChevronUp class="size-3.5" />
          </Button>
          <Button
            variant="ghost"
            size="icon-xs"
            type="button"
            :disabled="row.index >= modelValue.length - 1"
            aria-label="Move down"
            @click="move(row.index, 1)"
          >
            <ChevronDown class="size-3.5" />
          </Button>
        </div>
      </div>
    </div>
    <p v-if="error" class="text-xs text-destructive">{{ error }}</p>
  </div>
</template>
