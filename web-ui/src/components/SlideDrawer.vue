<script setup lang="ts">
import { onActivated, onBeforeUnmount, onDeactivated, watch } from 'vue'
import { X } from '@lucide/vue'
import { Button } from '@/components/ui/button'
import { t } from '../i18n'

const props = withDefaults(
  defineProps<{
    open: boolean
    title: string
    description?: string
    widthClass?: string
  }>(),
  {
    description: '',
    widthClass: 'max-w-lg',
  },
)

const emit = defineEmits<{
  close: []
}>()

function onKeydown(event: KeyboardEvent): void {
  if (event.key === 'Escape' && props.open) {
    emit('close')
  }
}

function attachListeners(): void {
  if (typeof window === 'undefined') return
  window.addEventListener('keydown', onKeydown)
  document.body.style.overflow = 'hidden'
}

function detachListeners(): void {
  if (typeof window === 'undefined') return
  window.removeEventListener('keydown', onKeydown)
  document.body.style.overflow = ''
}

watch(
  () => props.open,
  (isOpen) => {
    if (isOpen) {
      attachListeners()
    } else {
      detachListeners()
    }
  },
  { immediate: true },
)

onActivated(() => {
  if (props.open) {
    attachListeners()
  }
})

onDeactivated(() => {
  detachListeners()
})

onBeforeUnmount(() => {
  detachListeners()
})
</script>

<template>
  <div>
    <Transition name="drawer-fade">
      <div
        v-if="open"
        class="fixed inset-0 z-40 bg-background/70 backdrop-blur-[2px]"
        aria-hidden="true"
        @click="emit('close')"
      />
    </Transition>
    <Transition name="drawer-slide">
      <aside
        v-if="open"
        role="dialog"
        aria-modal="true"
        :aria-label="title"
        class="fixed inset-y-0 right-0 z-50 flex w-full flex-col border-l bg-background shadow-xl"
        :class="widthClass"
      >
        <div class="flex shrink-0 items-start justify-between gap-4 border-b px-5 py-4">
          <div class="min-w-0 space-y-0.5">
            <h2 class="truncate text-base font-semibold leading-tight text-balance">
              {{ title }}
            </h2>
            <p v-if="description" class="text-xs text-muted-foreground text-pretty">
              {{ description }}
            </p>
          </div>
          <Button
            variant="ghost"
            size="icon-sm"
            type="button"
            class="shrink-0"
            :aria-label="t('action.close')"
            @click="emit('close')"
          >
            <X class="size-4" />
          </Button>
        </div>

        <div class="min-h-0 flex-1 overflow-y-auto px-5 py-5">
          <slot />
        </div>

        <div
          v-if="$slots.footer"
          class="shrink-0 border-t bg-background px-5 py-3 pb-[max(0.75rem,env(safe-area-inset-bottom))]"
        >
          <slot name="footer" />
        </div>
      </aside>
    </Transition>
  </div>
</template>

<style scoped>
.drawer-fade-enter-active,
.drawer-fade-leave-active {
  transition: opacity 0.16s ease-out;
}
.drawer-fade-enter-from,
.drawer-fade-leave-to {
  opacity: 0;
}
.drawer-slide-enter-active,
.drawer-slide-leave-active {
  transition: transform 0.18s ease-out;
}
.drawer-slide-enter-from,
.drawer-slide-leave-to {
  transform: translateX(100%);
}
@media (prefers-reduced-motion: reduce) {
  .drawer-fade-enter-active,
  .drawer-fade-leave-active,
  .drawer-slide-enter-active,
  .drawer-slide-leave-active {
    transition: none;
  }
}
</style>
