<script setup lang="ts">
import { computed, onBeforeUnmount, onMounted, ref } from 'vue'
import {
  Bot,
  CalendarClock,
  Download,
  Languages,
  LogOut,
  MessageSquare,
  Moon,
  Pause,
  Play,
  Settings,
  Sun,
} from '@lucide/vue'
import { Badge } from '@/components/ui/badge'
import { Button } from '@/components/ui/button'
import { locale, t, toggleLocale } from '../i18n'
import { useConfigStore } from '../stores/config'
import { useDownloadStore, type ConnectionState } from '../stores/downloads'
import { useUiStore } from '../stores/ui'
import { formatSpeed } from '../utils/format'
import BotPanel from './BotPanel.vue'
import ChatsPanel from './ChatsPanel.vue'
import ConfigPanel from './ConfigPanel.vue'
import DownloadBoard from './DownloadBoard.vue'
import SummaryBar from './SummaryBar.vue'
import SyncPanel from './SyncPanel.vue'

const {
  meta,
  summary,
  authenticated,
  connection,
  busyControl,
  toggleControl,
  logout,
} = useDownloadStore()
const { configDirty } = useConfigStore()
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

type AppView = 'downloads' | 'sync' | 'chats' | 'bot' | 'settings'

function viewFromHash(hash: string): AppView {
  if (hash === '#/sync') return 'sync'
  if (hash === '#/chats') return 'chats'
  if (hash === '#/bot') return 'bot'
  if (hash === '#/settings') return 'settings'
  return 'downloads'
}

const view = ref<AppView>(
  typeof window !== 'undefined' ? viewFromHash(window.location.hash) : 'downloads',
)

function setView(next: AppView): void {
  view.value = next
  if (typeof window !== 'undefined') {
    const hash = next === 'downloads' ? '#/' : `#/${next}`
    if (window.location.hash !== hash) {
      window.location.hash = hash
    }
  }
}

function syncViewFromHash(): void {
  view.value = viewFromHash(window.location.hash)
}

onMounted(() => {
  window.addEventListener('hashchange', syncViewFromHash)
})

onBeforeUnmount(() => {
  window.removeEventListener('hashchange', syncViewFromHash)
})

const navItems = computed(() => [
  {
    id: 'downloads' as AppView,
    label: t('nav.downloads'),
    icon: Download,
    badge: summary.value?.active_count || 0,
    dot: false,
  },
  {
    id: 'sync' as AppView,
    label: t('nav.sync'),
    icon: CalendarClock,
    badge: 0,
    dot: false,
  },
  {
    id: 'chats' as AppView,
    label: t('nav.chats'),
    icon: MessageSquare,
    badge: summary.value?.chat_counts?.running || 0,
    dot: false,
  },
  {
    id: 'bot' as AppView,
    label: t('nav.bot'),
    icon: Bot,
    badge:
      (summary.value?.bot_counts?.active_count || 0) +
      (summary.value?.bot_counts?.listen_count || 0),
    dot: false,
  },
  {
    id: 'settings' as AppView,
    label: t('nav.settings'),
    icon: Settings,
    badge: 0,
    dot: configDirty.value,
  },
])
</script>

<template>
  <div class="flex min-h-dvh bg-background">
    <!-- Desktop Sidebar -->
    <aside class="hidden lg:sticky lg:top-0 lg:flex lg:h-dvh lg:w-60 lg:shrink-0 lg:flex-col lg:border-r lg:bg-sidebar">
      <div class="flex h-16 shrink-0 items-center gap-3 border-b px-4">
        <div class="flex size-9 shrink-0 items-center justify-center rounded-lg bg-primary text-primary-foreground">
          <Download class="size-4" />
        </div>
        <div class="min-w-0">
          <div class="truncate text-sm font-semibold leading-tight">TMD Console</div>
          <div class="mt-0.5 flex items-center gap-1.5 text-[11px] text-muted-foreground">
            <span class="size-1.5 rounded-full" :class="connectionDotClass" />
            <span class="truncate">{{ connectionLabel }} · v{{ meta?.version ?? '—' }}</span>
          </div>
        </div>
      </div>

      <div class="flex-1 overflow-y-auto px-3 py-4">
        <div class="px-2 pb-2 text-[11px] font-medium uppercase text-muted-foreground">
          {{ t('sidebar.workspace') }}
        </div>
        <nav class="flex flex-col gap-1" :aria-label="t('sidebar.workspace')">
          <button
            v-for="item in navItems"
            :key="item.id"
            type="button"
            class="flex items-center justify-between gap-2 rounded-md px-2.5 py-2 text-sm font-medium transition-colors"
            :class="
              view === item.id
                ? 'bg-sidebar-accent text-sidebar-accent-foreground'
                : 'text-muted-foreground hover:bg-sidebar-accent/60 hover:text-foreground'
            "
            :aria-current="view === item.id ? 'page' : undefined"
            @click="setView(item.id)"
          >
            <span class="flex items-center gap-2.5">
              <component :is="item.icon" class="size-4 shrink-0" />
              <span class="truncate">{{ item.label }}</span>
            </span>
            <Badge
              v-if="item.badge > 0"
              variant="secondary"
              class="h-5 min-w-5 justify-center rounded-full px-1.5 font-mono text-[10px] tabular-nums"
            >
              {{ item.badge }}
            </Badge>
            <span
              v-else-if="item.dot"
              class="size-2 rounded-full bg-amber-500"
              aria-hidden="true"
            />
          </button>
        </nav>
      </div>

      <div class="shrink-0 space-y-3 border-t p-3">
        <div class="rounded-md border bg-background px-3 py-2.5 space-y-2">
          <div class="flex items-center justify-between text-xs text-muted-foreground">
            <span>{{ t('summary.speed') }}</span>
            <span class="font-mono font-medium tabular-nums text-foreground">
              {{ formatSpeed(summary?.speed_bps ?? 0) }}
            </span>
          </div>
          <Button
            size="sm"
            class="w-full gap-1.5"
            type="button"
            :variant="paused ? 'default' : 'outline'"
            :disabled="busyControl || !summary"
            @click="toggleControl"
          >
            <Play v-if="paused" class="size-4" />
            <Pause v-else class="size-4" />
            {{ paused ? t('header.resume') : t('header.pause') }}
          </Button>
        </div>

        <div class="flex items-center justify-between gap-1.5">
          <Button
            variant="ghost"
            size="sm"
            class="flex-1 gap-1.5 text-muted-foreground"
            type="button"
            :title="t('header.theme')"
            :aria-label="t('header.theme')"
            @click="toggleTheme"
          >
            <Moon v-if="theme === 'light'" class="size-4" />
            <Sun v-else class="size-4" />
            <span class="text-xs">{{ theme === 'light' ? t('header.theme_dark') : t('header.theme_light') }}</span>
          </Button>

          <Button
            variant="ghost"
            size="sm"
            class="gap-1 px-2 text-muted-foreground"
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
            variant="ghost"
            size="icon-sm"
            class="text-muted-foreground"
            type="button"
            :title="t('header.logout')"
            :aria-label="t('header.logout')"
            @click="logout"
          >
            <LogOut class="size-4" />
          </Button>
        </div>
      </div>
    </aside>

    <!-- Main Content Column -->
    <div class="flex min-w-0 flex-1 flex-col">
      <!-- Mobile Header -->
      <header class="sticky top-0 z-30 flex h-14 items-center justify-between gap-3 border-b bg-background/95 px-4 backdrop-blur lg:hidden">
        <div class="flex min-w-0 items-center gap-2.5">
          <div class="flex size-8 shrink-0 items-center justify-center rounded-md bg-primary text-primary-foreground">
            <Download class="size-4" />
          </div>
          <div class="min-w-0">
            <div class="truncate text-sm font-semibold leading-tight">TMD Console</div>
            <div class="flex items-center gap-1.5 text-[11px] text-muted-foreground tabular-nums">
              <span class="size-1.5 rounded-full" :class="connectionDotClass" />
              <span>{{ formatSpeed(summary?.speed_bps ?? 0) }}</span>
            </div>
          </div>
        </div>

        <div class="flex shrink-0 items-center gap-1.5">
          <Button
            size="icon-sm"
            type="button"
            :variant="paused ? 'default' : 'outline'"
            :disabled="busyControl || !summary"
            :aria-label="paused ? t('header.resume') : t('header.pause')"
            @click="toggleControl"
          >
            <Play v-if="paused" class="size-4" />
            <Pause v-else class="size-4" />
          </Button>
          <Button
            variant="outline"
            size="icon-sm"
            type="button"
            :aria-label="t('header.theme')"
            @click="toggleTheme"
          >
            <Moon v-if="theme === 'light'" class="size-4" />
            <Sun v-else class="size-4" />
          </Button>
          <Button
            variant="outline"
            size="icon-sm"
            class="w-auto gap-1 px-2"
            type="button"
            :aria-label="t('header.language')"
            @click="toggleLocale"
          >
            <span class="text-xs font-medium">{{ locale === 'zh' ? '中' : 'EN' }}</span>
          </Button>
          <Button
            v-if="meta?.auth_required && authenticated"
            variant="outline"
            size="icon-sm"
            type="button"
            :aria-label="t('header.logout')"
            @click="logout"
          >
            <LogOut class="size-4" />
          </Button>
        </div>
      </header>

      <main class="mx-auto flex w-full max-w-6xl flex-1 flex-col gap-6 px-4 py-6 pb-24 sm:px-6 lg:pb-8">
        <template v-if="view === 'downloads'">
          <div class="flex flex-col gap-1 sm:flex-row sm:items-end sm:justify-between">
            <div class="space-y-1">
              <h1 class="text-2xl font-semibold text-balance">{{ t('nav.overview_title') }}</h1>
              <p class="text-sm text-muted-foreground text-pretty">
                {{ t('nav.overview_subtitle') }}
              </p>
            </div>
          </div>
          <SummaryBar />
          <DownloadBoard />
        </template>
        <KeepAlive v-else-if="view === 'sync'">
          <SyncPanel />
        </KeepAlive>
        <KeepAlive v-else-if="view === 'chats'">
          <ChatsPanel />
        </KeepAlive>
        <KeepAlive v-else-if="view === 'bot'">
          <BotPanel />
        </KeepAlive>
        <KeepAlive v-else>
          <ConfigPanel />
        </KeepAlive>
      </main>
    </div>

    <!-- Mobile Bottom Navigation -->
    <nav
      class="fixed inset-x-0 bottom-0 z-30 flex items-stretch border-t bg-background/95 backdrop-blur pb-[env(safe-area-inset-bottom)] lg:hidden"
      :aria-label="t('sidebar.workspace')"
    >
      <button
        v-for="item in navItems"
        :key="`mob-${item.id}`"
        type="button"
        class="relative flex flex-1 flex-col items-center justify-center gap-0.5 py-2 text-[11px] font-medium transition-colors"
        :class="view === item.id ? 'text-foreground' : 'text-muted-foreground'"
        :aria-current="view === item.id ? 'page' : undefined"
        @click="setView(item.id)"
      >
        <component :is="item.icon" class="size-4" />
        <span class="truncate">{{ item.label }}</span>
        <span
          v-if="item.badge > 0"
          class="absolute right-3 top-1.5 flex h-4 min-w-4 items-center justify-center rounded-full bg-primary px-1 font-mono text-[9px] text-primary-foreground tabular-nums"
        >
          {{ item.badge }}
        </span>
        <span
          v-else-if="item.dot"
          class="absolute right-4 top-2 size-1.5 rounded-full bg-amber-500"
          aria-hidden="true"
        />
      </button>
    </nav>
  </div>
</template>
