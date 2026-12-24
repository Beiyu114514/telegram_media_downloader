import type { LogsResponse } from '../types/diagnostics'
import type { LiveSnapshot } from '../types/download'

export type StreamStatus = 'connecting' | 'connected' | 'reconnecting' | 'closed'

export interface StreamHandlers {
  onSnapshot: (snapshot: LiveSnapshot) => void
  onStatus: (status: StreamStatus) => void
  onUnauthorized?: () => void
}

export interface StreamHandle {
  close: () => void
}

function isValidSnapshot(value: unknown): value is LiveSnapshot {
  if (!value || typeof value !== 'object') return false
  const record = value as Record<string, unknown>
  return (
    Boolean(record.summary) &&
    typeof record.summary === 'object' &&
    Array.isArray(record.tasks)
  )
}

export function createEventStream(handlers: StreamHandlers): StreamHandle {
  if (typeof EventSource === 'undefined') {
    handlers.onStatus('reconnecting')
    return { close: () => undefined }
  }

  let closed = false
  let source: EventSource | null = null
  let reconnectTimer: ReturnType<typeof setTimeout> | null = null
  let retryDelayMs = 1000

  const clearReconnect = () => {
    if (reconnectTimer !== null) {
      clearTimeout(reconnectTimer)
      reconnectTimer = null
    }
  }

  const connect = () => {
    if (closed) return
    clearReconnect()
    handlers.onStatus(retryDelayMs === 1000 ? 'connecting' : 'reconnecting')
    const current = new EventSource('/api/v1/events', { withCredentials: true })
    source = current

    current.addEventListener('open', () => {
      if (closed || source !== current) return
      retryDelayMs = 1000
      handlers.onStatus('connected')
    })

    current.addEventListener('snapshot', (event) => {
      if (closed || source !== current) return
      try {
        const payload: unknown = JSON.parse((event as MessageEvent<string>).data)
        if (isValidSnapshot(payload)) {
          handlers.onSnapshot(payload)
        }
      } catch {
        // Ignore malformed frames and keep the stream alive.
      }
    })

    current.addEventListener('unauthorized', () => {
      if (closed || source !== current) return
      closed = true
      clearReconnect()
      current.close()
      source = null
      handlers.onStatus('closed')
      handlers.onUnauthorized?.()
    })

    current.addEventListener('error', () => {
      if (closed || source !== current) return
      handlers.onStatus('reconnecting')
      if (current.readyState === EventSource.CLOSED) {
        current.close()
        source = null
        const waitMs = retryDelayMs
        retryDelayMs = Math.min(retryDelayMs * 2, 30_000)
        reconnectTimer = setTimeout(connect, waitMs)
      }
    })
  }

  connect()

  return {
    close: () => {
      closed = true
      clearReconnect()
      source?.close()
      source = null
      handlers.onStatus('closed')
    },
  }
}

export interface LogStreamOptions {
  afterId?: number
  level?: string
  query?: string
  onBatch: (batch: LogsResponse) => void
  onStatus: (status: StreamStatus) => void
  onUnauthorized?: () => void
}

function isValidLogsBatch(value: unknown): value is LogsResponse {
  if (!value || typeof value !== 'object') return false
  const record = value as Record<string, unknown>
  return Array.isArray(record.items) && typeof record.latest_id === 'number'
}

export function createLogStream(options: LogStreamOptions): StreamHandle {
  if (typeof EventSource === 'undefined') {
    options.onStatus('reconnecting')
    return { close: () => undefined }
  }

  let closed = false
  let source: EventSource | null = null
  let reconnectTimer: ReturnType<typeof setTimeout> | null = null
  let retryDelayMs = 1000
  let cursor = Math.max(0, options.afterId ?? 0)
  let consecutiveFailures = 0
  let openedOnce = false

  const clearReconnect = () => {
    if (reconnectTimer !== null) {
      clearTimeout(reconnectTimer)
      reconnectTimer = null
    }
  }

  const buildUrl = () => {
    const params = new URLSearchParams()
    if (cursor > 0) params.set('after_id', String(cursor))
    if (options.level) params.set('level', options.level)
    if (options.query) params.set('q', options.query)
    const qs = params.toString()
    return `/api/v1/logs/stream${qs ? `?${qs}` : ''}`
  }

  const connect = () => {
    if (closed) return
    clearReconnect()
    options.onStatus(retryDelayMs === 1000 ? 'connecting' : 'reconnecting')
    const current = new EventSource(buildUrl(), { withCredentials: true })
    source = current

    current.addEventListener('open', () => {
      if (closed || source !== current) return
      openedOnce = true
      consecutiveFailures = 0
      retryDelayMs = 1000
      options.onStatus('connected')
    })

    current.addEventListener('logs', (event) => {
      if (closed || source !== current) return
      try {
        const payload: unknown = JSON.parse((event as MessageEvent<string>).data)
        if (isValidLogsBatch(payload)) {
          consecutiveFailures = 0
          cursor = Math.max(cursor, payload.latest_id)
          options.onBatch(payload)
        }
      } catch {
        // Ignore malformed frames and keep the stream alive.
      }
    })

    current.addEventListener('unauthorized', () => {
      if (closed || source !== current) return
      closed = true
      clearReconnect()
      current.close()
      source = null
      options.onStatus('closed')
      options.onUnauthorized?.()
    })

    current.addEventListener('error', () => {
      if (closed || source !== current) return
      // Close explicitly; otherwise the browser keeps retrying a 401/429
      // response forever and never surfaces a terminal state.
      current.close()
      source = null
      consecutiveFailures += 1
      const maxFailures = openedOnce ? 10 : 5
      if (consecutiveFailures >= maxFailures) {
        closed = true
        options.onStatus('closed')
        return
      }
      options.onStatus('reconnecting')
      const waitMs = retryDelayMs
      retryDelayMs = Math.min(retryDelayMs * 2, 30_000)
      reconnectTimer = setTimeout(connect, waitMs)
    })
  }

  connect()

  return {
    close: () => {
      closed = true
      clearReconnect()
      source?.close()
      source = null
      options.onStatus('closed')
    },
  }
}
