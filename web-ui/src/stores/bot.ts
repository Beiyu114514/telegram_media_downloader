import { reactive, ref } from 'vue'
import * as api from '../api/client'
import { ApiError } from '../api/client'
import type { BotStatusResponse } from '../types/bot'

export const botStatus = ref<BotStatusResponse | null>(null)
export const botLoading = ref(false)
export const botSavingFilter = ref(false)
export const botError = ref('')
export const botNotice = ref('')
export const botBusyIds = reactive<Record<string, boolean>>({})

let noticeTimer: ReturnType<typeof setTimeout> | null = null
let loadReqId = 0

function clearNoticeTimer(): void {
  if (noticeTimer !== null) {
    clearTimeout(noticeTimer)
    noticeTimer = null
  }
}

function showNotice(key: string): void {
  botNotice.value = key
  clearNoticeTimer()
  noticeTimer = setTimeout(() => {
    botNotice.value = ''
    noticeTimer = null
  }, 3500)
}

function mapBotError(err: unknown, fallbackKey: string): string {
  if (err instanceof ApiError) {
    if (err.status === 403 && err.code === 'auth_required') {
      return 'error.remote_auth_required'
    }
    if (err.status === 503 && err.code === 'not_ready') {
      return 'bot.unavailable'
    }
    if (err.status === 400 && err.message) {
      return err.message
    }
  }
  return fallbackKey
}

export async function loadBotStatus(silent = false): Promise<void> {
  const reqId = ++loadReqId
  if (!silent) {
    botLoading.value = true
    botError.value = ''
  }
  try {
    const result = await api.getBotStatus()
    if (reqId !== loadReqId) return
    botStatus.value = result
  } catch (err) {
    if (reqId !== loadReqId) return
    if (!silent && !(err instanceof ApiError && err.status === 401)) {
      botError.value = mapBotError(err, 'bot.load_error')
    }
  } finally {
    if (reqId === loadReqId) {
      botLoading.value = false
    }
  }
}

export async function saveBotFilter(expr: string): Promise<boolean> {
  if (botSavingFilter.value) return false
  loadReqId++
  botLoading.value = false
  botSavingFilter.value = true
  botError.value = ''
  botNotice.value = ''
  clearNoticeTimer()
  try {
    botStatus.value = await api.updateBotFilter(expr)
    showNotice(expr.trim() ? 'bot.filter_saved' : 'bot.filter_cleared')
    return true
  } catch (err) {
    if (!(err instanceof ApiError && err.status === 401)) {
      botError.value = mapBotError(err, 'bot.filter_error')
    }
    return false
  } finally {
    botSavingFilter.value = false
  }
}

export async function triggerStopBotTask(taskId: string | number): Promise<boolean> {
  const key = `task:${taskId}`
  if (botBusyIds[key]) return false
  loadReqId++
  botLoading.value = false
  botBusyIds[key] = true
  botError.value = ''
  botNotice.value = ''
  clearNoticeTimer()
  try {
    botStatus.value = await api.stopBotTask(taskId)
    showNotice('bot.task_stopped')
    return true
  } catch (err) {
    if (!(err instanceof ApiError && err.status === 401)) {
      botError.value = mapBotError(err, 'bot.action_error')
    }
    return false
  } finally {
    delete botBusyIds[key]
  }
}

export async function triggerStopListenRule(chatId: string): Promise<boolean> {
  const key = `listen:${chatId}`
  if (botBusyIds[key]) return false
  loadReqId++
  botLoading.value = false
  botBusyIds[key] = true
  botError.value = ''
  botNotice.value = ''
  clearNoticeTimer()
  try {
    botStatus.value = await api.stopBotListenRule(chatId)
    showNotice('bot.listen_stopped')
    return true
  } catch (err) {
    if (!(err instanceof ApiError && err.status === 401)) {
      botError.value = mapBotError(err, 'bot.action_error')
    }
    return false
  } finally {
    delete botBusyIds[key]
  }
}

export function resetBotFeedback(): void {
  clearNoticeTimer()
  botError.value = ''
  botNotice.value = ''
}

export function resetBotState(): void {
  loadReqId++
  clearNoticeTimer()
  botStatus.value = null
  botLoading.value = false
  botSavingFilter.value = false
  botError.value = ''
  botNotice.value = ''
  for (const key of Object.keys(botBusyIds)) {
    delete botBusyIds[key]
  }
}

export function useBotStore() {
  return {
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
    resetBotState,
  }
}
