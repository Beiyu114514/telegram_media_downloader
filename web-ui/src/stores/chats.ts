import { reactive, ref } from 'vue'
import * as api from '../api/client'
import { ApiError } from '../api/client'
import type { ChatItem, ChatPayload } from '../types/chat'

export const chats = ref<ChatItem[]>([])
export const clientReady = ref(false)
export const chatsLoading = ref(false)
export const chatsSaving = ref(false)
export const chatsError = ref('')
export const chatsNotice = ref('')
export const chatFieldErrors = reactive<Record<string, string>>({})
export const busyChatKeys = reactive<Record<string, boolean>>({})

let noticeTimer: ReturnType<typeof setTimeout> | null = null
let loadRequestId = 0
let onChatsChanged: (() => void) | null = null

export function setOnChatsChanged(handler: (() => void) | null): void {
  onChatsChanged = handler
}

function clearNoticeTimer(): void {
  if (noticeTimer !== null) {
    clearTimeout(noticeTimer)
    noticeTimer = null
  }
}

export function clearChatFieldErrors(): void {
  for (const key of Object.keys(chatFieldErrors)) {
    delete chatFieldErrors[key]
  }
}

export function clearChatFieldError(field: string): void {
  delete chatFieldErrors[field]
  chatsError.value = ''
}

function showNotice(key: string): void {
  chatsNotice.value = key
  clearNoticeTimer()
  noticeTimer = setTimeout(() => {
    chatsNotice.value = ''
    noticeTimer = null
  }, 4000)
}

function applyList(items: ChatItem[], ready: boolean): void {
  chats.value = items
  clientReady.value = ready
}

function mapChatError(err: unknown, fallbackKey: string): string {
  if (err instanceof ApiError) {
    if (err.fields) {
      Object.assign(chatFieldErrors, err.fields)
    }
    if (err.status === 403 && err.code === 'auth_required') {
      return 'error.remote_auth_required'
    }
    if (err.status === 503 && err.code === 'client_not_ready') {
      return 'chats.client_not_ready'
    }
    if (err.status === 404) {
      return 'chats.not_found'
    }
  }
  return fallbackKey
}

export async function loadChats(silent = false): Promise<void> {
  const reqId = ++loadRequestId
  if (!silent) {
    chatsLoading.value = true
    chatsError.value = ''
  }
  try {
    const result = await api.getChats()
    if (reqId !== loadRequestId) return
    applyList(result.items, result.client_ready)
  } catch (err) {
    if (reqId !== loadRequestId) return
    if (!silent && !(err instanceof ApiError && err.status === 401)) {
      chatsError.value = mapChatError(err, 'chats.load_error')
    }
  } finally {
    if (reqId === loadRequestId) {
      chatsLoading.value = false
    }
  }
}

export async function saveNewChat(payload: ChatPayload): Promise<boolean> {
  if (chatsSaving.value) return false
  loadRequestId++
  chatsLoading.value = false
  chatsSaving.value = true
  chatsError.value = ''
  chatsNotice.value = ''
  clearNoticeTimer()
  clearChatFieldErrors()
  try {
    const res = await api.createChat(payload)
    applyList(res.items, res.client_ready)
    showNotice(res.started ? 'chats.created_started' : 'chats.created')
    return true
  } catch (err) {
    if (!(err instanceof ApiError && err.status === 401)) {
      chatsError.value = mapChatError(err, 'chats.save_error')
    }
    return false
  } finally {
    chatsSaving.value = false
  }
}

export async function saveEditedChat(
  key: string,
  payload: ChatPayload,
): Promise<boolean> {
  if (chatsSaving.value) return false
  loadRequestId++
  chatsLoading.value = false
  chatsSaving.value = true
  chatsError.value = ''
  chatsNotice.value = ''
  clearNoticeTimer()
  clearChatFieldErrors()
  try {
    const res = await api.updateChat(key, payload)
    applyList(res.items, res.client_ready)
    onChatsChanged?.()
    showNotice('chats.updated')
    return true
  } catch (err) {
    if (!(err instanceof ApiError && err.status === 401)) {
      chatsError.value = mapChatError(err, 'chats.save_error')
    }
    return false
  } finally {
    chatsSaving.value = false
  }
}

export async function removeChat(key: string): Promise<boolean> {
  if (busyChatKeys[key]) return false
  loadRequestId++
  chatsLoading.value = false
  busyChatKeys[key] = true
  chatsError.value = ''
  chatsNotice.value = ''
  clearNoticeTimer()
  try {
    const res = await api.deleteChat(key)
    applyList(res.items, res.client_ready)
    onChatsChanged?.()
    showNotice('chats.deleted')
    return true
  } catch (err) {
    if (!(err instanceof ApiError && err.status === 401)) {
      chatsError.value = mapChatError(err, 'chats.delete_error')
    }
    return false
  } finally {
    delete busyChatKeys[key]
  }
}

export async function triggerStartChat(key: string): Promise<boolean> {
  if (busyChatKeys[key]) return false
  loadRequestId++
  chatsLoading.value = false
  busyChatKeys[key] = true
  chatsError.value = ''
  chatsNotice.value = ''
  clearNoticeTimer()
  try {
    const res = await api.startChat(key)
    applyList(res.items, res.client_ready)
    showNotice('chats.started')
    return true
  } catch (err) {
    if (!(err instanceof ApiError && err.status === 401)) {
      chatsError.value = mapChatError(err, 'chats.action_error')
    }
    return false
  } finally {
    delete busyChatKeys[key]
  }
}

export async function triggerStopChat(key: string): Promise<boolean> {
  if (busyChatKeys[key]) return false
  loadRequestId++
  chatsLoading.value = false
  busyChatKeys[key] = true
  chatsError.value = ''
  chatsNotice.value = ''
  clearNoticeTimer()
  try {
    const res = await api.stopChat(key)
    applyList(res.items, res.client_ready)
    showNotice('chats.stopped')
    return true
  } catch (err) {
    if (!(err instanceof ApiError && err.status === 401)) {
      chatsError.value = mapChatError(err, 'chats.action_error')
    }
    return false
  } finally {
    delete busyChatKeys[key]
  }
}

export function resetChatsFeedback(): void {
  clearNoticeTimer()
  chatsError.value = ''
  chatsNotice.value = ''
  clearChatFieldErrors()
}

export function resetChatsState(): void {
  loadRequestId++
  clearNoticeTimer()
  chats.value = []
  clientReady.value = false
  chatsLoading.value = false
  chatsSaving.value = false
  chatsError.value = ''
  chatsNotice.value = ''
  clearChatFieldErrors()
  for (const key of Object.keys(busyChatKeys)) {
    delete busyChatKeys[key]
  }
}

export function useChatsStore() {
  return {
    chats,
    clientReady,
    chatsLoading,
    chatsSaving,
    chatsError,
    chatsNotice,
    chatFieldErrors,
    busyChatKeys,
    loadChats,
    saveNewChat,
    saveEditedChat,
    removeChat,
    triggerStartChat,
    triggerStopChat,
    clearChatFieldError,
    clearChatFieldErrors,
    resetChatsFeedback,
    resetChatsState,
  }
}
