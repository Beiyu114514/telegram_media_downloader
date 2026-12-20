import type { LiveSnapshot } from '../types/download'

export type StreamStatus = 'connecting' | 'connected' | 'reconnecting' | 'closed'

export interface StreamHandlers {
  onSnapshot: (snapshot: LiveSnapshot) => void
  onStatus: (status: StreamStatus) => void
}

export interface StreamHandle {
  close: () => void
}

export function createEventStream(handlers: StreamHandlers): StreamHandle {
  if (typeof EventSource === 'undefined') {
    handlers.onStatus('reconnecting')
    return { close: () => undefined }
  }

  let closed = false
  let source: EventSource | null = null

  handlers.onStatus('connecting')
  source = new EventSource('/api/v1/events', { withCredentials: true })

  source.addEventListener('open', () => {
    if (!closed) handlers.onStatus('connected')
  })

  source.addEventListener('snapshot', (event) => {
    if (closed) return
    try {
      const payload = JSON.parse((event as MessageEvent<string>).data) as LiveSnapshot
      handlers.onSnapshot(payload)
    } catch {
      // Ignore malformed frames and keep the stream alive.
    }
  })

  source.addEventListener('error', () => {
    if (!closed) handlers.onStatus('reconnecting')
  })

  return {
    close: () => {
      closed = true
      source?.close()
      source = null
      handlers.onStatus('closed')
    },
  }
}
