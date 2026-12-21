<script setup lang="ts">
import {
  computed,
  onActivated,
  onBeforeUnmount,
  onDeactivated,
  onMounted,
  ref,
  watch,
} from 'vue'
import {
  Bot,
  CircleCheck,
  Filter,
  LoaderCircle,
  Radio,
  RefreshCw,
  Save,
  Square,
  Terminal,
  Trash2,
  TriangleExclamationPoint,
} from '@lucide/vue'
import { Alert, AlertDescription } from '@/components/ui/alert'
import { Badge } from '@/components/ui/badge'
import { Button } from '@/components/ui/button'
import {
  Card,
  CardContent,
  CardDescription,
  CardHeader,
  CardTitle,
} from '@/components/ui/card'
import { Input } from '@/components/ui/input'
import { t } from '../i18n'
import { useBotStore } from '../stores/bot'
import { formatBytes } from '../utils/format'

const {
  botStatus,
  botLoading,
  botSavingFilter,
  botError,
  botNotice,
  botBusyIds,
  loadBotStatus,
  saveBotFilter,
  triggerStopBotTask,
  triggerStopListenRule,
  resetBotFeedback,
} = useBotStore()

const filterInput = ref('')
const filterDirty = ref(false)
let pollTimer: ReturnType<typeof setInterval> | null = null
let skipNextActivated = false

watch(
  () => botStatus.value?.default_filter,
  (val) => {
    if (typeof val === 'string' && !filterDirty.value && !botSavingFilter.value) {
      filterInput.value = val
    }
  },
  { immediate: true },
)

function startPolling(): void {
  if (pollTimer !== null) return
  pollTimer = setInterval(() => {
    void loadBotStatus(true)
  }, 4000)
}

function stopPolling(): void {
  if (pollTimer !== null) {
    clearInterval(pollTimer)
    pollTimer = null
  }
}

onMounted(() => {
  skipNextActivated = true
  resetBotFeedback()
  void loadBotStatus()
  startPolling()
})

onActivated(() => {
  if (skipNextActivated) {
    skipNextActivated = false
    return
  }
  void loadBotStatus(true)
  startPolling()
})

onDeactivated(stopPolling)
onBeforeUnmount(stopPolling)

const activeTasks = computed(() => botStatus.value?.active_tasks ?? [])
const listenRules = computed(() => botStatus.value?.listen_rules ?? [])

const commandGroups = computed(() => [
  {
    title: t('bot.cmd_group_control'),
    items: [
      { cmd: '/start · /help', desc: t('bot.cmd_start') },
      { cmd: '/status', desc: t('bot.cmd_status') },
      { cmd: '/pause · /resume', desc: t('bot.cmd_pause') },
      { cmd: '/stop', desc: t('bot.cmd_stop') },
    ],
  },
  {
    title: t('bot.cmd_group_transfer'),
    items: [
      { cmd: '/download [url N M]', desc: t('bot.cmd_download') },
      { cmd: '/pull url [--from --to --tag]', desc: t('bot.cmd_pull') },
      { cmd: '/sub [list|add|run|del]', desc: t('bot.cmd_sub') },
      { cmd: '/forward [src dst N M]', desc: t('bot.cmd_forward') },
      { cmd: '/listen_forward [src dst]', desc: t('bot.cmd_listen') },
      { cmd: '/forward_to_comments', desc: t('bot.cmd_comments') },
    ],
  },
  {
    title: t('bot.cmd_group_rules'),
    items: [
      { cmd: '/add_filter [expr]', desc: t('bot.cmd_filter') },
      { cmd: '/set_language [code]', desc: t('bot.cmd_lang') },
      { cmd: '/get_info url', desc: t('bot.cmd_info') },
      { cmd: '/cancel', desc: t('bot.cmd_cancel') },
    ],
  },
])

function isI18nKey(value: string): boolean {
  return value.startsWith('bot.') || value.startsWith('error.')
}

async function applyFilter(): Promise<void> {
  const ok = await saveBotFilter(filterInput.value)
  if (ok) {
    filterDirty.value = false
  }
}

async function clearFilter(): Promise<void> {
  const ok = await saveBotFilter('')
  if (ok) {
    filterInput.value = ''
    filterDirty.value = false
  }
}
</script>

<template>
  <div class="flex flex-col gap-6 pb-3">
    <div class="flex flex-col gap-3 sm:flex-row sm:items-center sm:justify-between">
      <div class="space-y-1">
        <div class="flex flex-wrap items-center gap-2">
          <h1 class="text-2xl font-semibold text-balance">{{ t('bot.title') }}</h1>
          <Badge
            :variant="botStatus?.ready ? 'secondary' : 'outline'"
            class="gap-1.5 text-[11px] font-normal"
          >
            <span
              class="size-1.5 rounded-full"
              :class="botStatus?.ready ? 'bg-emerald-500' : 'bg-muted-foreground'"
            />
            {{ botStatus?.ready ? t('bot.online') : t('bot.offline') }}
            <span v-if="botStatus?.username" class="font-mono">@{{ botStatus.username }}</span>
          </Badge>
        </div>
        <p class="text-sm text-muted-foreground text-pretty">{{ t('bot.subtitle') }}</p>
      </div>

      <div class="flex shrink-0 items-center gap-2">
        <Button
          variant="outline"
          size="sm"
          class="gap-1.5"
          type="button"
          :disabled="botLoading"
          @click="loadBotStatus()"
        >
          <RefreshCw class="size-4" :class="{ 'animate-spin': botLoading }" />
          {{ t('toolbar.refresh') }}
        </Button>
      </div>
    </div>

    <Alert v-if="botError" variant="destructive">
      <TriangleExclamationPoint class="size-4" />
      <AlertDescription>
        {{ isI18nKey(botError) ? t(botError) : botError }}
      </AlertDescription>
    </Alert>

    <Alert
      v-if="botNotice"
      class="border-emerald-500/30 bg-emerald-500/10 text-emerald-700 dark:text-emerald-400"
    >
      <CircleCheck class="size-4" />
      <AlertDescription class="text-emerald-700 dark:text-emerald-400">
        {{ t(botNotice) }}
      </AlertDescription>
    </Alert>

    <Card class="gap-0 overflow-hidden py-0">
      <CardHeader class="border-b px-5 py-4">
        <CardTitle class="flex items-center gap-2 text-base font-semibold">
          <Filter class="size-4" />
          {{ t('bot.default_filter') }}
        </CardTitle>
        <CardDescription>{{ t('bot.default_filter_desc') }}</CardDescription>
      </CardHeader>
      <CardContent class="flex flex-col gap-3 px-5 py-4 sm:flex-row sm:items-center">
        <Input
          v-model="filterInput"
          type="text"
          class="flex-1 font-mono text-xs"
          spellcheck="false"
          :placeholder="t('bot.default_filter_placeholder')"
          :disabled="!botStatus?.ready || botSavingFilter"
          @input="filterDirty = true"
        />
        <div class="flex shrink-0 items-center gap-2">
          <Button
            size="sm"
            type="button"
            class="gap-1.5"
            :disabled="!botStatus?.ready || botSavingFilter"
            @click="applyFilter"
          >
            <LoaderCircle v-if="botSavingFilter" class="size-4 animate-spin" />
            <Save v-else class="size-4" />
            {{ t('bot.filter_save') }}
          </Button>
          <Button
            variant="outline"
            size="sm"
            type="button"
            class="gap-1.5"
            :disabled="!botStatus?.ready || botSavingFilter || !filterInput"
            @click="clearFilter"
          >
            <Trash2 class="size-4" />
            {{ t('bot.filter_clear') }}
          </Button>
        </div>
      </CardContent>
    </Card>

    <div class="grid gap-6 lg:grid-cols-2">
      <!-- Active Bot Tasks -->
      <Card class="gap-0 overflow-hidden py-0">
        <CardHeader class="flex flex-row items-center justify-between gap-3 border-b px-5 py-4">
          <div class="flex items-center gap-2">
            <Bot class="size-4 text-muted-foreground" />
            <CardTitle class="text-base font-semibold">{{ t('bot.active_tasks') }}</CardTitle>
            <Badge variant="secondary" class="h-5 rounded-full px-1.5 font-mono text-[10px] tabular-nums">
              {{ activeTasks.length }}
            </Badge>
          </div>
          <Button
            v-if="activeTasks.length > 0"
            variant="outline"
            size="xs"
            type="button"
            class="gap-1"
            :disabled="!!botBusyIds['task:all']"
            @click="triggerStopBotTask('all')"
          >
            <Square class="size-3" />
            {{ t('bot.stop_all_tasks') }}
          </Button>
        </CardHeader>
        <CardContent class="p-0">
          <div
            v-if="!activeTasks.length"
            class="px-5 py-10 text-center text-xs text-muted-foreground"
          >
            {{ t('bot.active_tasks_empty') }}
          </div>
          <div v-else class="divide-y">
            <div
              v-for="task in activeTasks"
              :key="task.task_id"
              class="flex items-start justify-between gap-3 px-5 py-3.5"
            >
              <div class="min-w-0 flex-1 space-y-1">
                <div class="flex flex-wrap items-center gap-1.5">
                  <Badge variant="outline" class="h-5 font-mono text-[10px]">
                    #{{ task.task_id }}
                  </Badge>
                  <Badge variant="secondary" class="h-5 text-[10px]">
                    {{ task.task_type }}
                  </Badge>
                  <span class="truncate text-sm font-medium">{{ task.chat_title }}</span>
                </div>
                <div class="flex flex-wrap items-center gap-x-3 gap-y-1 font-mono text-[11px] text-muted-foreground tabular-nums">
                  <span>
                    {{
                      task.task_type === 'Download'
                        ? `${task.success_download_task}/${task.total_task || task.total_download_task}`
                        : `${task.success_forward_task}/${task.total_forward_task}`
                    }}
                  </span>
                  <span>{{ formatBytes(task.total_download_byte) }}</span>
                  <span v-if="task.download_filter" class="truncate max-w-[200px]">
                    {{ task.download_filter }}
                  </span>
                </div>
              </div>

              <Button
                variant="outline"
                size="icon-sm"
                type="button"
                :disabled="!!botBusyIds[`task:${task.task_id}`]"
                :aria-label="t('chats.action_stop')"
                @click="triggerStopBotTask(task.task_id)"
              >
                <Square class="size-3.5" />
              </Button>
            </div>
          </div>
        </CardContent>
      </Card>

      <!-- Listen-Forward Rules -->
      <Card class="gap-0 overflow-hidden py-0">
        <CardHeader class="flex flex-row items-center justify-between gap-3 border-b px-5 py-4">
          <div class="flex items-center gap-2">
            <Radio class="size-4 text-muted-foreground" />
            <CardTitle class="text-base font-semibold">{{ t('bot.listen_rules') }}</CardTitle>
            <Badge variant="secondary" class="h-5 rounded-full px-1.5 font-mono text-[10px] tabular-nums">
              {{ listenRules.length }}
            </Badge>
          </div>
        </CardHeader>
        <CardContent class="p-0">
          <div
            v-if="!listenRules.length"
            class="px-5 py-10 text-center text-xs text-muted-foreground text-pretty"
          >
            {{ t('bot.listen_rules_empty') }}
          </div>
          <div v-else class="divide-y">
            <div
              v-for="rule in listenRules"
              :key="rule.sub_id || rule.chat_id"
              class="flex items-start justify-between gap-3 px-5 py-3.5"
            >
              <div class="min-w-0 flex-1 space-y-1">
                <div class="flex flex-wrap items-center gap-1.5">
                  <span class="truncate text-sm font-medium">{{ rule.chat_title }}</span>
                  <Badge v-if="rule.persisted" variant="secondary" class="h-4 px-1.5 text-[10px] font-normal">
                    SQLite
                  </Badge>
                </div>
                <div class="flex flex-wrap items-center gap-x-2 gap-y-1 text-xs text-muted-foreground">
                  <span class="font-mono">{{ t('bot.target') }}: {{ rule.upload_telegram_chat_id }}</span>
                  <span>·</span>
                  <span class="tabular-nums">
                    {{ t('bot.forwarded', { count: rule.forwarded_count }) }}
                  </span>
                </div>
                <p
                  v-if="rule.download_filter"
                  class="truncate font-mono text-[11px] text-muted-foreground"
                >
                  {{ rule.download_filter }}
                </p>
              </div>
              <Button
                variant="outline"
                size="icon-sm"
                type="button"
                class="text-destructive hover:bg-destructive/10 hover:text-destructive"
                :disabled="!!botBusyIds[`listen:${rule.sub_id || rule.chat_id}`]"
                :aria-label="t('chats.action_stop')"
                @click="triggerStopListenRule(rule.sub_id || rule.chat_id)"
              >
                <Square class="size-3.5" />
              </Button>
            </div>
          </div>
        </CardContent>
      </Card>
    </div>

    <!-- Command Quick Reference -->
    <Card class="gap-0 overflow-hidden py-0">
      <CardHeader class="border-b px-5 py-4">
        <CardTitle class="flex items-center gap-2 text-base font-semibold">
          <Terminal class="size-4 text-muted-foreground" />
          {{ t('bot.commands_title') }}
        </CardTitle>
        <CardDescription>{{ t('bot.commands_desc') }}</CardDescription>
      </CardHeader>
      <CardContent class="grid gap-5 px-5 py-5 md:grid-cols-3">
        <div v-for="group in commandGroups" :key="group.title" class="space-y-2.5">
          <h3 class="text-xs font-medium uppercase text-muted-foreground">
            {{ group.title }}
          </h3>
          <div class="divide-y rounded-lg border text-xs">
            <div
              v-for="item in group.items"
              :key="item.cmd"
              class="flex flex-col gap-0.5 px-3 py-2"
            >
              <code class="font-mono font-medium text-foreground">{{ item.cmd }}</code>
              <span class="text-muted-foreground">{{ item.desc }}</span>
            </div>
          </div>
        </div>
      </CardContent>
    </Card>
  </div>
</template>
