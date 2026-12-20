<script setup lang="ts">
import { onMounted } from 'vue'
import { LoaderCircle, TriangleExclamationPoint, X } from '@lucide/vue'
import { Button } from '@/components/ui/button'
import { t } from './i18n'
import AppShell from './components/AppShell.vue'
import LoginView from './components/LoginView.vue'
import { useDownloadStore } from './stores/downloads'

const {
  meta,
  authChecked,
  authenticated,
  error,
  dismissError,
  bootstrap,
} = useDownloadStore()

onMounted(() => {
  void bootstrap()
})
</script>

<template>
  <div class="min-h-screen bg-background">
    <div
      v-if="!authChecked"
      class="flex min-h-screen flex-col items-center justify-center gap-3 text-muted-foreground"
    >
      <LoaderCircle class="size-6 animate-spin" />
      <p class="text-sm">{{ t('loading') }}</p>
    </div>

    <template v-else-if="meta?.auth_required && !authenticated">
      <LoginView />
    </template>

    <template v-else>
      <AppShell />
    </template>

    <transition name="toast">
      <div
        v-if="error"
        class="fixed bottom-4 left-1/2 z-50 flex max-w-[min(92vw,32rem)] -translate-x-1/2 items-center gap-2 rounded-lg border bg-background px-3 py-2 text-sm text-destructive shadow-lg"
        role="alert"
      >
        <TriangleExclamationPoint class="size-4 shrink-0" />
        <span class="min-w-0 flex-1">{{ error }}</span>
        <Button
          variant="ghost"
          size="icon-xs"
          class="-mr-1 size-6 shrink-0"
          type="button"
          :aria-label="t('error.dismiss')"
          @click="dismissError"
        >
          <X class="size-3.5" />
        </Button>
      </div>
    </transition>
  </div>
</template>

<style scoped>
.toast-enter-active,
.toast-leave-active {
  transition:
    opacity 0.18s ease,
    transform 0.18s ease;
}

.toast-enter-from,
.toast-leave-to {
  opacity: 0;
  transform: translate(-50%, 8px);
}
</style>
