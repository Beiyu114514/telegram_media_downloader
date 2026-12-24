import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { createEventStream, createLogStream } from './events'

class FakeEventSource {
  static readonly CONNECTING = 0
  static readonly OPEN = 1
  static readonly CLOSED = 2
  static instances: FakeEventSource[] = []

  readonly url: string
  readyState = FakeEventSource.CONNECTING
  private listeners = new Map<string, Array<(event: Event) => void>>()

  constructor(url: string) {
    this.url = url
    FakeEventSource.instances.push(this)
  }

  addEventListener(type: string, listener: (event: Event) => void): void {
    const bucket = this.listeners.get(type) ?? []
    bucket.push(listener)
    this.listeners.set(type, bucket)
  }

  close(): void {
    this.readyState = FakeEventSource.CLOSED
  }

  emit(type: string): void {
    for (const listener of this.listeners.get(type) ?? []) {
      listener(new Event(type))
    }
  }
}

describe('createLogStream', () => {
  beforeEach(() => {
    FakeEventSource.instances = []
    vi.stubGlobal('EventSource', FakeEventSource)
    vi.useFakeTimers()
  })

  afterEach(() => {
    vi.useRealTimers()
    vi.unstubAllGlobals()
  })

  it('stops retrying a rejected stream instead of looping on 401/429', async () => {
    const statuses: string[] = []
    createLogStream({
      onBatch: vi.fn(),
      onStatus: (status) => statuses.push(status),
    })

    const delays = [1000, 2000, 4000, 8000]
    for (const delay of delays) {
      FakeEventSource.instances.at(-1)!.emit('error')
      await vi.advanceTimersByTimeAsync(delay)
    }
    FakeEventSource.instances.at(-1)!.emit('error')

    expect(statuses.at(-1)).toBe('closed')
    expect(FakeEventSource.instances).toHaveLength(5)
  })

  it('closes and triggers onUnauthorized without reconnecting on unauthorized event', async () => {
    const onUnauthorized = vi.fn()
    const statuses: string[] = []
    createLogStream({
      onBatch: vi.fn(),
      onStatus: (status) => statuses.push(status),
      onUnauthorized,
    })

    const es = FakeEventSource.instances[0]!
    es.emit('open')
    es.emit('unauthorized')
    await vi.advanceTimersByTimeAsync(60_000)

    expect(onUnauthorized).toHaveBeenCalledTimes(1)
    expect(statuses.at(-1)).toBe('closed')
    expect(FakeEventSource.instances).toHaveLength(1)
  })

  it('stops retrying after 10 consecutive post-open failures instead of looping forever', async () => {
    const statuses: string[] = []
    createLogStream({
      onBatch: vi.fn(),
      onStatus: (status) => statuses.push(status),
    })

    FakeEventSource.instances[0]!.emit('open')
    for (let i = 0; i < 10; i++) {
      FakeEventSource.instances.at(-1)!.emit('error')
      await vi.advanceTimersByTimeAsync(30_000)
    }
    const countAfterCap = FakeEventSource.instances.length
    await vi.advanceTimersByTimeAsync(120_000)

    expect(statuses.at(-1)).toBe('closed')
    expect(countAfterCap).toBe(10)
    expect(FakeEventSource.instances).toHaveLength(10)
  })
})

describe('createEventStream', () => {
  beforeEach(() => {
    FakeEventSource.instances = []
    vi.stubGlobal('EventSource', FakeEventSource)
    vi.useFakeTimers()
  })

  afterEach(() => {
    vi.useRealTimers()
    vi.unstubAllGlobals()
  })

  it('closes permanently and invokes onUnauthorized on unauthorized event', async () => {
    const onUnauthorized = vi.fn()
    const statuses: string[] = []
    createEventStream({
      onSnapshot: vi.fn(),
      onStatus: (status) => statuses.push(status),
      onUnauthorized,
    })

    FakeEventSource.instances[0]!.emit('open')
    FakeEventSource.instances[0]!.emit('unauthorized')
    await vi.advanceTimersByTimeAsync(60_000)

    expect(onUnauthorized).toHaveBeenCalledTimes(1)
    expect(statuses.at(-1)).toBe('closed')
    expect(FakeEventSource.instances).toHaveLength(1)
  })
})
