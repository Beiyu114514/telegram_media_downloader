<script setup lang="ts">
import { computed, onBeforeUnmount, onMounted, ref } from 'vue'
import {
  Download,
  Languages,
  LogOut,
  Moon,
  Pause,
  Play,
  Settings,
  Sun,
} from '@lucide/vue'
import { Badge } from '@/components/ui/badge'
import { Button } from '@/components/ui/button'
import { locale, t, toggleLocale } from '../i18n'
import { useDownloadStore, type ConnectionState } from '../stores/downloads'
import { useUiStore } from '../stores/ui'
import { formatSpeed } from '../utils/format'
import ConfigPanel from './ConfigPanel.vue'
import DownloadBoard from './DownloadBoard.vue'
import SummaryBar from './SummaryBar.vue'

const {
  meta,
  summary,
  authenticated,
  connection,
  busyControl,
  toggleControl,
  logout,
} = useDownloadStore()
const { theme, toggleTheme } = useUiStore()

const CONNECTION_KEYS: Record<ConnectionState, string> = {
  idle: 'header.connecting',
  connecting: 'header.connecting',
  connected: 'header.connected',
  reconnecting: 'header.reconnecting',
  polling: 'header.polling',
}

const paused = computed(() => summary.value?.state === 'paused')
const connectionLabel = computed(() => t(CONNECTION_KEYS[connection.value]))
const connectionDotClass = computed(() => {
  if (connection.value === 'connected') return 'bg-emerald-500'
  if (connection.value === 'polling') return 'bg-amber-500'
  return 'animate-pulse motion-reduce:animate-none bg-muted-foreground'
})

const view = ref<'downloads' | 'settings'>(
  typeof window !== 'undefined' && window.location.hash === '#/settings'
    ? 'settings'
    : 'downloads',
)

function setView(next: 'downloads' | 'settings'): void {
  view.value = next
  if (typeof window !== 'undefined') {
    const hash = next === 'settings' ? '#/settings' : '#/'
    if (window.location.hash !== hash) {
      window.location.hash = hash
    }
  }
}

function syncViewFromHash(): void {
  view.value = window.location.hash === '#/settings' ? 'settings' : 'downloads'
}

onMounted(() => {
  window.addEventListener('hashchange', syncViewFromHash)
})

onBeforeUnmount(() => {
  window.removeEventListener('hashchange', syncViewFromHash)
})
</script>

<template>
  <div class="flex min-h-screen flex-col bg-background">
    <header class="sticky top-0 z-30 border-b bg-background/95 backdrop-blur supports-[backdrop-filter]:bg-background/80">
      <div class="mx-auto flex h-16 w-full max-w-6xl items-center justify-between gap-4 px-4 sm:px-6">
        <div class="flex min-w-0 items-center gap-3">
          <div class="flex size-9 shrink-0 items-center justify-center rounded-lg bg-primary text-primary-foreground">
            <Download class="size-4" />
          </div>
          <div class="hidden min-w-0 sm:block">
            <h1 class="truncate text-sm font-semibold leading-tight">
              Telegram Media Downloader
            </h1>
            <p class="truncate text-xs text-muted-foreground">
              v{{ meta?.version ?? '—' }} ·
              {{ paused ? t('summary.paused') : t('summary.running') }}
            </p>
          </div>
        </div>

        <div class="flex shrink-0 items-center gap-2">
          <Badge variant="outline" class="gap-1.5 px-2 font-normal" :title="connectionLabel">
            <span class="size-1.5 rounded-full" :class="connectionDotClass" />
            <span class="hidden sm:inline">{{ connectionLabel }}</span>
          </Badge>

          <div
            v-if="summary"
            class="hidden h-8 items-center gap-1.5 rounded-md border px-2.5 text-xs text-muted-foreground md:flex"
          >
            <span>{{ t('summary.speed') }}</span>
            <strong class="font-mono font-medium text-foreground">
              {{ formatSpeed(summary.speed_bps) }}
            </strong>
          </div>

          <Button
            size="sm"
            class="gap-1.5"
            type="button"
            :disabled="busyControl || !summary"
            @click="toggleControl"
          >
            <Play v-if="paused" class="size-4" />
            <Pause v-else class="size-4" />
            {{ paused ? t('header.resume') : t('header.pause') }}
          </Button>

          <Button
            variant="outline"
            size="icon"
            type="button"
            :title="t('header.theme')"
            :aria-label="t('header.theme')"
            @click="toggleTheme"
          >
            <Moon v-if="theme === 'light'" class="size-4" />
            <Sun v-else class="size-4" />
          </Button>

          <Button
            variant="outline"
            size="icon"
            class="w-auto gap-1 px-2"
            type="button"
            :title="t('header.language')"
            :aria-label="t('header.language')"
            @click="toggleLocale"
          >
            <Languages class="size-4" />
            <span class="text-xs font-medium">{{ locale === 'zh' ? '中' : 'EN' }}</span>
          </Button>

          <Button
            v-if="meta?.auth_required && authenticated"
            variant="outline"
            size="icon"
            type="button"
            :title="t('header.logout')"
            :aria-label="t('header.logout')"
            @click="logout"
          >
            <LogOut class="size-4" />
          </Button>
        </div>
      </div>
    </header>

    <main class="mx-auto flex w-full max-w-6xl flex-1 flex-col gap-6 px-4 py-6 sm:px-6">
      <nav
        class="inline-flex w-fit items-center gap-1 rounded-lg bg-muted p-1 text-muted-foreground"
        :aria-label="`${t('nav.downloads')} / ${t('nav.settings')}`"
      >
        <Button
          :variant="view === 'downloads' ? 'secondary' : 'ghost'"
          size="sm"
          class="gap-1.5"
          :class="view === 'downloads' ? 'bg-background text-foreground shadow-sm hover:bg-background' : ''"
          type="button"
          :aria-current="view === 'downloads' ? 'page' : undefined"
          @click="setView('downloads')"
        >
          <Download class="size-4" />
          {{ t('nav.downloads') }}
        </Button>
        <Button
          :variant="view === 'settings' ? 'secondary' : 'ghost'"
          size="sm"
          class="gap-1.5"
          :class="view === 'settings' ? 'bg-background text-foreground shadow-sm hover:bg-background' : ''"
          type="button"
          :aria-current="view === 'settings' ? 'page' : undefined"
          @click="setView('settings')"
        >
          <Settings class="size-4" />
          {{ t('nav.settings') }}
        </Button>
      </nav>

      <template v-if="view === 'downloads'">
        <SummaryBar />
        <DownloadBoard />
      </template>
      <KeepAlive v-else>
        <ConfigPanel />
      </KeepAlive>

      <footer class="flex justify-center gap-1.5 py-2 text-xs text-muted-foreground">
        <span>{{ t('footer') }}</span>
        <span>·</span>
        <span>v{{ meta?.version ?? '—' }}</span>
      </footer>
    </main>
  </div>
</template>
