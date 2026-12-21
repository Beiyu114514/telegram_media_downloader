import type { LiveSnapshot } from '../types/download'

export type StreamStatus = 'connecting' | 'connected' | 'reconnecting' | 'closed'

export interface StreamHandlers {
  onSnapshot: (snapshot: LiveSnapshot) => void
  onStatus: (status: StreamStatus) => void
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
