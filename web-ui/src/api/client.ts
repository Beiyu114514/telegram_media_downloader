import type { BotStatusResponse } from '../types/bot'
import type {
  ChatCreateResponse,
  ChatDeleteResponse,
  ChatMutationResponse,
  ChatPayload,
  ChatsResponse,
} from '../types/chat'
import type {
  ConfigResponse,
  ConfigUpdateResponse,
  ConfigValues,
} from '../types/config'
import type {
  LogsResponse,
  TransportStatusResponse,
} from '../types/diagnostics'
import type {
  BatchDownloadAction,
  BatchDownloadResult,
  DownloadBatchFilter,
  Meta,
  Summary,
  TaskListResponse,
} from '../types/download'
import type {
  AdFilterPolicy,
  CronValidationResponse,
  FilterPresetsResponse,
  FilterTestResponse,
  HistoryPreviewResponse,
  HistoryQueryPayload,
  JobItem,
  MediaFilterPolicy,
  ScheduleSpec,
  SubscriptionItem,
  SubscriptionPayload,
  SyncJob,
} from '../types/sync'

export class ApiError extends Error {
  status: number
  code: string
  fields?: Record<string, string>

  constructor(
    status: number,
    code: string,
    message: string,
    fields?: Record<string, string>,
  ) {
    super(message)
    this.name = 'ApiError'
    this.status = status
    this.code = code
    this.fields = fields
  }
}

let unauthorizedHandler: (() => void) | null = null
const DEFAULT_TIMEOUT_MS = 15_000

export function setUnauthorizedHandler(handler: (() => void) | null): void {
  unauthorizedHandler = handler
}

export function triggerUnauthorized(): void {
  unauthorizedHandler?.()
}

interface ErrorPayload {
  code: string
  message: string
  fields?: Record<string, string>
}

function isPlainRecord(value: unknown): value is Record<string, string> {
  return Boolean(value) && typeof value === 'object' && !Array.isArray(value)
}

async function readError(response: Response): Promise<ErrorPayload> {
  try {
    const data = (await response.json()) as {
      error?: unknown
      message?: unknown
      fields?: unknown
    }
    return {
      code: typeof data.error === 'string' && data.error ? data.error : 'request_failed',
      message:
        typeof data.message === 'string' && data.message
          ? data.message
          : response.statusText,
      fields: isPlainRecord(data.fields) ? data.fields : undefined,
    }
  } catch {
    return { code: 'request_failed', message: response.statusText }
  }
}

async function request<T>(
  path: string,
  init: RequestInit = {},
  timeoutMs: number = DEFAULT_TIMEOUT_MS,
): Promise<T> {
  const headers = new Headers(init.headers)
  headers.set('X-Requested-With', 'XMLHttpRequest')
  if (init.body && !headers.has('Content-Type')) {
    headers.set('Content-Type', 'application/json')
  }

  const controller = new AbortController()
  const externalSignal = init.signal
  const onExternalAbort = () => controller.abort()
  if (externalSignal) {
    if (externalSignal.aborted) {
      controller.abort()
    } else {
      externalSignal.addEventListener('abort', onExternalAbort, { once: true })
    }
  }
  const timeoutTimer = setTimeout(() => controller.abort(), timeoutMs)

  let response: Response
  try {
    response = await fetch(path, {
      credentials: 'same-origin',
      ...init,
      headers,
      signal: controller.signal,
    })
  } catch {
    throw new ApiError(0, 'network_error', 'network error')
  } finally {
    clearTimeout(timeoutTimer)
    if (externalSignal) {
      externalSignal.removeEventListener('abort', onExternalAbort)
    }
  }

  if (response.status === 401) {
    const info = await readError(response)
    if (!path.startsWith('/api/v1/auth/')) {
      unauthorizedHandler?.()
    }
    throw new ApiError(401, info.code, info.message, info.fields)
  }

  if (!response.ok) {
    const info = await readError(response)
    throw new ApiError(response.status, info.code, info.message, info.fields)
  }

  try {
    return (await response.json()) as T
  } catch {
    throw new ApiError(response.status, 'invalid_response', 'invalid JSON response')
  }
}

export interface DownloadQuery {
  tab?: 'active' | 'queued' | 'paused' | 'failed' | 'done' | 'all'
  q?: string
  status?: string
  source?: string
  page?: number
  page_size?: number
  sort?: string
  order?: 'asc' | 'desc'
  signal?: AbortSignal
}

export function getMeta(): Promise<Meta> {
  return request<Meta>('/api/v1/meta')
}

export function login(password: string): Promise<{ authenticated: boolean }> {
  return request<{ authenticated: boolean }>('/api/v1/auth/login', {
    method: 'POST',
    body: JSON.stringify({ password }),
  })
}

export function logout(): Promise<{ authenticated: boolean }> {
  return request<{ authenticated: boolean }>('/api/v1/auth/logout', {
    method: 'POST',
    body: JSON.stringify({}),
  })
}

export function getSummary(options?: { signal?: AbortSignal }): Promise<Summary> {
  return request<Summary>('/api/v1/summary', { signal: options?.signal })
}

export function getDownloads(params: DownloadQuery): Promise<TaskListResponse> {
  const search = new URLSearchParams()
  if (params.tab) search.set('tab', params.tab)
  if (params.q) search.set('q', params.q)
  if (params.status) search.set('status', params.status)
  if (params.source) search.set('source', params.source)
  if (params.page) search.set('page', String(params.page))
  if (params.page_size) search.set('page_size', String(params.page_size))
  if (params.sort) search.set('sort', params.sort)
  if (params.order) search.set('order', params.order)
  const query = search.toString()
  return request<TaskListResponse>(`/api/v1/downloads${query ? `?${query}` : ''}`, {
    signal: params.signal,
  })
}

export function control(action: 'pause' | 'resume'): Promise<Summary> {
  return request<Summary>('/api/v1/control', {
    method: 'POST',
    body: JSON.stringify({ action }),
  })
}

export function getConfig(signal?: AbortSignal): Promise<ConfigResponse> {
  return request<ConfigResponse>('/api/v1/config', { signal })
}

export function updateConfig(
  values: Partial<ConfigValues>,
): Promise<ConfigUpdateResponse> {
  return request<ConfigUpdateResponse>('/api/v1/config', {
    method: 'PATCH',
    body: JSON.stringify({ values }),
  })
}

export function getChats(): Promise<ChatsResponse> {
  return request<ChatsResponse>('/api/v1/chats')
}

export function createChat(payload: ChatPayload): Promise<ChatCreateResponse> {
  return request<ChatCreateResponse>('/api/v1/chats', {
    method: 'POST',
    body: JSON.stringify(payload),
  })
}

export function updateChat(
  key: string,
  payload: ChatPayload,
): Promise<ChatMutationResponse> {
  return request<ChatMutationResponse>(`/api/v1/chats/${encodeURIComponent(key)}`, {
    method: 'PATCH',
    body: JSON.stringify(payload),
  })
}

export function deleteChat(key: string): Promise<ChatDeleteResponse> {
  return request<ChatDeleteResponse>(`/api/v1/chats/${encodeURIComponent(key)}`, {
    method: 'DELETE',
  })
}

export function startChat(key: string): Promise<ChatMutationResponse> {
  return request<ChatMutationResponse>(
    `/api/v1/chats/${encodeURIComponent(key)}/start`,
    {
      method: 'POST',
      body: JSON.stringify({}),
    },
  )
}

export function stopChat(key: string): Promise<ChatMutationResponse> {
  return request<ChatMutationResponse>(
    `/api/v1/chats/${encodeURIComponent(key)}/stop`,
    {
      method: 'POST',
      body: JSON.stringify({}),
    },
  )
}

export function cancelDownload(taskId: string): Promise<Summary> {
  return request<Summary>(`/api/v1/downloads/${encodeURIComponent(taskId)}/cancel`, {
    method: 'POST',
    body: JSON.stringify({}),
  })
}

export function pauseDownload(taskId: string): Promise<Summary> {
  return request<Summary>(`/api/v1/downloads/${encodeURIComponent(taskId)}/pause`, {
    method: 'POST',
    body: JSON.stringify({}),
  })
}

export function resumeDownload(taskId: string, force = false): Promise<Summary> {
  return request<Summary>(`/api/v1/downloads/${encodeURIComponent(taskId)}/resume`, {
    method: 'POST',
    body: JSON.stringify({ force }),
  })
}

export function retryDownload(taskId: string, force = false): Promise<Summary> {
  return request<Summary>(`/api/v1/downloads/${encodeURIComponent(taskId)}/retry`, {
    method: 'POST',
    body: JSON.stringify({ force }),
  })
}

export function retryAllFailedDownloads(payload?: {
  chat_id?: string | number
  source?: string
  media_group_id?: string
  message_ids?: Array<string | number>
  force?: boolean
}): Promise<{
  job_id?: string
  status?: string
  queued?: number
  retried: number
  failed: number
  errors: Array<{ key: string; reason: string }>
  summary: Summary
}> {
  return request('/api/v1/downloads/retry-failed', {
    method: 'POST',
    body: JSON.stringify(payload ?? {}),
  })
}

export function batchDownloadAction(
  action: BatchDownloadAction,
  taskKeys: string[],
  force = false,
): Promise<BatchDownloadResult> {
  return request<BatchDownloadResult>('/api/v1/downloads/batch', {
    method: 'POST',
    body: JSON.stringify({ action, task_keys: taskKeys, force }),
  })
}

export function batchFilteredDownloadAction(
  action: BatchDownloadAction,
  filter: DownloadBatchFilter,
  force = false,
): Promise<BatchDownloadResult> {
  return request<BatchDownloadResult>('/api/v1/downloads/batch', {
    method: 'POST',
    body: JSON.stringify({ action, filter, force }),
  })
}

export function getBatchDownloadJob(jobId: string): Promise<BatchDownloadResult> {
  return request<BatchDownloadResult>(
    `/api/v1/downloads/batch/${encodeURIComponent(jobId)}`,
  )
}

export function clearQueuedDownloads(): Promise<{ cleared: number; summary: Summary }> {
  return request<{ cleared: number; summary: Summary }>(
    '/api/v1/downloads/clear-queued',
    {
      method: 'POST',
      body: JSON.stringify({}),
    },
  )
}

export function clearDoneDownloads(): Promise<{ cleared: number; summary: Summary }> {
  return request<{ cleared: number; summary: Summary }>(
    '/api/v1/downloads/clear-done',
    {
      method: 'POST',
      body: JSON.stringify({}),
    },
  )
}

export function getBotStatus(): Promise<BotStatusResponse> {
  return request<BotStatusResponse>('/api/v1/bot')
}

export function updateBotFilter(downloadFilter: string): Promise<BotStatusResponse> {
  return request<BotStatusResponse>('/api/v1/bot/filter', {
    method: 'PATCH',
    body: JSON.stringify({ download_filter: downloadFilter }),
  })
}

export function stopBotTask(taskId: string | number): Promise<BotStatusResponse> {
  return request<BotStatusResponse>(
    `/api/v1/bot/tasks/${encodeURIComponent(String(taskId))}/stop`,
    {
      method: 'POST',
      body: JSON.stringify({}),
    },
  )
}

export function stopBotListenRule(chatId: string): Promise<BotStatusResponse> {
  return request<BotStatusResponse>(
    `/api/v1/bot/listen/${encodeURIComponent(chatId)}`,
    {
      method: 'DELETE',
    },
  )
}

export function getFilterPresets(signal?: AbortSignal): Promise<FilterPresetsResponse> {
  return request<FilterPresetsResponse>('/api/v1/filters/presets', { signal })
}

export function testFilters(
  payload: {
    sample: Record<string, unknown>
    media_filter?: Partial<MediaFilterPolicy>
    ad_policy?: Partial<AdFilterPolicy>
  },
  signal?: AbortSignal,
): Promise<FilterTestResponse> {
  return request<FilterTestResponse>('/api/v1/filters/test', {
    method: 'POST',
    body: JSON.stringify(payload),
    signal,
  })
}

export function previewHistory(
  payload: HistoryQueryPayload,
  signal?: AbortSignal,
): Promise<HistoryPreviewResponse> {
  return request<HistoryPreviewResponse>(
    '/api/v1/history/preview',
    {
      method: 'POST',
      body: JSON.stringify(payload),
      signal,
    },
    65_000,
  )
}

export function getJobs(
  params?: {
    status?: string
    job_type?: string
    limit?: number
  },
  signal?: AbortSignal,
): Promise<{ items: SyncJob[] }> {
  const search = new URLSearchParams()
  if (params?.status) search.set('status', params.status)
  if (params?.job_type) search.set('job_type', params.job_type)
  if (params?.limit) search.set('limit', String(params.limit))
  const qs = search.toString()
  return request<{ items: SyncJob[] }>(`/api/v1/jobs${qs ? `?${qs}` : ''}`, { signal })
}

export function createJob(payload: HistoryQueryPayload): Promise<{ item: SyncJob }> {
  return request<{ item: SyncJob }>('/api/v1/jobs', {
    method: 'POST',
    body: JSON.stringify(payload),
  })
}

export function getJobItems(
  jobId: string,
  status?: string,
  signal?: AbortSignal,
): Promise<{ items: JobItem[] }> {
  const qs = status ? `?status=${encodeURIComponent(status)}` : ''
  return request<{ items: JobItem[] }>(
    `/api/v1/jobs/${encodeURIComponent(jobId)}/items${qs}`,
    { signal },
  )
}

export function cancelJob(jobId: string): Promise<{ item: SyncJob }> {
  return request<{ item: SyncJob }>(`/api/v1/jobs/${encodeURIComponent(jobId)}/cancel`, {
    method: 'POST',
    body: JSON.stringify({}),
  })
}

export function deleteJob(jobId: string): Promise<{ deleted: string }> {
  return request<{ deleted: string }>(`/api/v1/jobs/${encodeURIComponent(jobId)}`, {
    method: 'DELETE',
  })
}

export function getSubscriptions(signal?: AbortSignal): Promise<{
  items: SubscriptionItem[]
  scheduler_ready: boolean
}> {
  return request<{ items: SubscriptionItem[]; scheduler_ready: boolean }>(
    '/api/v1/subscriptions',
    { signal },
  )
}

export function createSubscription(
  payload: SubscriptionPayload,
): Promise<{ item: SubscriptionItem; items: SubscriptionItem[] }> {
  return request<{ item: SubscriptionItem; items: SubscriptionItem[] }>(
    '/api/v1/subscriptions',
    {
      method: 'POST',
      body: JSON.stringify(payload),
    },
  )
}

export function updateSubscription(
  id: string,
  payload: SubscriptionPayload,
): Promise<{ item: SubscriptionItem; items: SubscriptionItem[] }> {
  return request<{ item: SubscriptionItem; items: SubscriptionItem[] }>(
    `/api/v1/subscriptions/${encodeURIComponent(id)}`,
    {
      method: 'PATCH',
      body: JSON.stringify(payload),
    },
  )
}

export function deleteSubscription(
  id: string,
): Promise<{ deleted: string; items: SubscriptionItem[] }> {
  return request<{ deleted: string; items: SubscriptionItem[] }>(
    `/api/v1/subscriptions/${encodeURIComponent(id)}`,
    {
      method: 'DELETE',
    },
  )
}

export function toggleSubscription(
  id: string,
): Promise<{ item: SubscriptionItem; items: SubscriptionItem[] }> {
  return request<{ item: SubscriptionItem; items: SubscriptionItem[] }>(
    `/api/v1/subscriptions/${encodeURIComponent(id)}/toggle`,
    {
      method: 'POST',
      body: JSON.stringify({}),
    },
  )
}

export function runSubscription(
  id: string,
): Promise<{ triggered: boolean; item: SubscriptionItem }> {
  return request<{ triggered: boolean; item: SubscriptionItem }>(
    `/api/v1/subscriptions/${encodeURIComponent(id)}/run`,
    {
      method: 'POST',
      body: JSON.stringify({}),
    },
  )
}

export function validateCron(
  schedule: ScheduleSpec,
): Promise<CronValidationResponse> {
  return request<CronValidationResponse>('/api/v1/subscriptions/validate-cron', {
    method: 'POST',
    body: JSON.stringify({ schedule }),
  })
}

export function getTransportStatus(
  signal?: AbortSignal,
): Promise<TransportStatusResponse> {
  return request<TransportStatusResponse>('/api/v1/transport/status', { signal })
}

export function clearTransportCooldown(
  resetEvents = false,
): Promise<TransportStatusResponse> {
  return request<TransportStatusResponse>('/api/v1/transport/clear-cooldown', {
    method: 'POST',
    body: JSON.stringify({ reset_events: resetEvents }),
  })
}

export function getLogs(
  params?: {
    after_id?: number
    limit?: number
    level?: string
    q?: string
  },
  signal?: AbortSignal,
): Promise<LogsResponse> {
  const search = new URLSearchParams()
  if (params?.after_id && params.after_id > 0) {
    search.set('after_id', String(params.after_id))
  }
  if (params?.limit) search.set('limit', String(params.limit))
  if (params?.level) search.set('level', params.level)
  if (params?.q) search.set('q', params.q)
  const qs = search.toString()
  return request<LogsResponse>(`/api/v1/logs${qs ? `?${qs}` : ''}`, { signal })
}

export function clearLogs(): Promise<{
  cleared: number
  buffered: number
  max_size: number
  latest_id: number
}> {
  return request('/api/v1/logs/clear', {
    method: 'POST',
    body: JSON.stringify({}),
  })
}
