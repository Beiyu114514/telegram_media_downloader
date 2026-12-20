import type {
  ConfigResponse,
  ConfigUpdateResponse,
  ConfigValues,
} from '../types/config'
import type { Meta, Summary, TaskListResponse } from '../types/download'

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

export function setUnauthorizedHandler(handler: (() => void) | null): void {
  unauthorizedHandler = handler
}

interface ErrorPayload {
  code: string
  message: string
  fields?: Record<string, string>
}

async function readError(response: Response): Promise<ErrorPayload> {
  try {
    const data = (await response.json()) as {
      error?: string
      message?: string
      fields?: Record<string, string>
    }
    return {
      code: data.error || 'request_failed',
      message: data.message || response.statusText,
      fields: data.fields,
    }
  } catch {
    return { code: 'request_failed', message: response.statusText }
  }
}

async function request<T>(path: string, init: RequestInit = {}): Promise<T> {
  const headers = new Headers(init.headers)
  if (init.body && !headers.has('Content-Type')) {
    headers.set('Content-Type', 'application/json')
  }

  let response: Response
  try {
    response = await fetch(path, {
      credentials: 'same-origin',
      ...init,
      headers,
    })
  } catch {
    throw new ApiError(0, 'network_error', 'network error')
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

  return (await response.json()) as T
}

export interface DownloadQuery {
  tab?: 'active' | 'done' | 'all'
  q?: string
  page?: number
  page_size?: number
  sort?: string
  order?: 'asc' | 'desc'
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

export function getSummary(): Promise<Summary> {
  return request<Summary>('/api/v1/summary')
}

export function getDownloads(params: DownloadQuery): Promise<TaskListResponse> {
  const search = new URLSearchParams()
  if (params.tab) search.set('tab', params.tab)
  if (params.q) search.set('q', params.q)
  if (params.page) search.set('page', String(params.page))
  if (params.page_size) search.set('page_size', String(params.page_size))
  if (params.sort) search.set('sort', params.sort)
  if (params.order) search.set('order', params.order)
  const query = search.toString()
  return request<TaskListResponse>(`/api/v1/downloads${query ? `?${query}` : ''}`)
}

export function control(action: 'pause' | 'resume'): Promise<Summary> {
  return request<Summary>('/api/v1/control', {
    method: 'POST',
    body: JSON.stringify({ action }),
  })
}

export function getConfig(): Promise<ConfigResponse> {
  return request<ConfigResponse>('/api/v1/config')
}

export function updateConfig(
  values: Partial<ConfigValues>,
): Promise<ConfigUpdateResponse> {
  return request<ConfigUpdateResponse>('/api/v1/config', {
    method: 'PATCH',
    body: JSON.stringify({ values }),
  })
}
