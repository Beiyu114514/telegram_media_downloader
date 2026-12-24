import { beforeEach, describe, expect, it, vi } from 'vitest'
import * as api from '../api/client'
import type { Summary, Task } from '../types/download'
import {
  activeTasks,
  activeTotalPages,
  bootstrap,
  cancelTask,
  clearSelection,
  done,
  goToPage,
  loadDone,
  paginatedActive,
  pauseTask,
  query,
  resumeTask,
  retryAllFailed,
  retryTask,
  selectedCount,
  selectedTask,
  selectedTaskKeys,
  setTaskSelected,
  stopLive,
  summary,
  toggleControl,
} from './downloads'

vi.mock('../api/client', async () => {
  const actual = await vi.importActual<typeof import('../api/client')>('../api/client')
  return {
    ...actual,
    getMeta: vi.fn(),
    getSummary: vi.fn(),
    getDownloads: vi.fn(),
    pauseDownload: vi.fn(),
    resumeDownload: vi.fn(),
    retryDownload: vi.fn(),
    retryAllFailedDownloads: vi.fn(),
    cancelDownload: vi.fn(),
    control: vi.fn(),
  }
})

const mockedApi = vi.mocked(api)

const baseSummary: Summary = {
  version: '3.0.0',
  state: 'running',
  speed_bps: 100,
  active_count: 1,
  paused_count: 0,
  completed_count: 0,
  failed_count: 1,
  skipped_count: 0,
  total_downloaded_bytes: 50,
  active_total_bytes: 100,
  active_downloaded_bytes: 50,
  updated_at: 100,
}

const sampleTask: Task = {
  id: '10:1',
  chat_id: '10',
  message_id: 1,
  file_name: 'a.mp4',
  save_path: '/downloads/a.mp4',
  total_bytes: 100,
  downloaded_bytes: 50,
  progress: 50,
  speed_bps: 100,
  eta_seconds: 1,
  status: 'downloading',
  source: 'dm_forward',
  started_at: 1,
  updated_at: 100,
}

describe('downloads store', () => {
  beforeEach(() => {
    vi.clearAllMocks()
    query.tab = 'done'
    query.search = ''
    query.statusFilter = 'all'
    query.sourceFilter = ''
    query.page = 1
    summary.value = { ...baseSummary }
    activeTasks.value = [{ ...sampleTask }]
    done.items = []
    selectedTask.value = { ...sampleTask }
    mockedApi.getDownloads.mockResolvedValue({
      items: [],
      page: 1,
      page_size: 25,
      total: 0,
      total_pages: 1,
    })
  })

  it('sends status separately from search query q', async () => {
    query.search = 'lecture'
    query.statusFilter = 'skipped'
    await loadDone()

    expect(mockedApi.getDownloads).toHaveBeenCalledWith(
      expect.objectContaining({
        tab: 'done',
        q: 'lecture',
        status: 'skipped',
      }),
    )

    query.statusFilter = 'all'
    await loadDone()

    expect(mockedApi.getDownloads).toHaveBeenLastCalledWith(
      expect.objectContaining({
        tab: 'done',
        q: 'lecture',
        status: undefined,
      }),
    )
  })

  it('pauseTask removes task from activeTasks and updates selectedTask', async () => {
    mockedApi.pauseDownload.mockResolvedValue({
      ...baseSummary,
      active_count: 0,
      paused_count: 1,
    })
    query.tab = 'active'
    const ok = await pauseTask('10:1')
    expect(ok).toBe(true)
    expect(activeTasks.value).toHaveLength(0)
    expect(selectedTask.value?.status).toBe('paused')
    expect(selectedTask.value?.paused_by).toBe('task')
    expect(summary.value?.paused_count).toBe(1)
  })

  it('resumeTask removes item from paused tab and updates selectedTask', async () => {
    mockedApi.resumeDownload.mockResolvedValue({
      ...baseSummary,
      active_count: 1,
      paused_count: 0,
    })
    query.tab = 'paused'
    done.items = [{ ...sampleTask, status: 'paused', paused_by: 'task' }]
    selectedTask.value = { ...sampleTask, status: 'paused', paused_by: 'task' }

    const ok = await resumeTask('10:1')
    expect(ok).toBe(true)
    expect(done.items).toHaveLength(0)
    expect(selectedTask.value?.status).toBe('downloading')
    expect(selectedTask.value?.paused_by).toBe('')
    expect(mockedApi.getDownloads).toHaveBeenCalledWith(
      expect.objectContaining({ tab: 'paused' }),
    )
  })

  it('retryTask, retryAllFailed, and cancelTask call API and update state', async () => {
    mockedApi.retryDownload.mockResolvedValue({ ...baseSummary, failed_count: 0 })
    mockedApi.retryAllFailedDownloads.mockResolvedValue({
      job_id: 'job-1',
      status: 'queued',
      queued: 1,
      retried: 0,
      failed: 0,
      errors: [],
      summary: { ...baseSummary, failed_count: 0 },
    })
    mockedApi.cancelDownload.mockResolvedValue({
      ...baseSummary,
      active_count: 0,
      skipped_count: 1,
    })

    query.tab = 'failed'
    expect(await retryTask('10:1', true)).toBe(true)
    expect(mockedApi.retryDownload).toHaveBeenCalledWith('10:1', true)

    expect(await retryAllFailed({ source: 'dm_forward' })).toBe(true)
    expect(mockedApi.retryAllFailedDownloads).toHaveBeenCalledWith({
      source: 'dm_forward',
    })

    activeTasks.value = [{ ...sampleTask }]
    selectedTask.value = { ...sampleTask }
    expect(await cancelTask('10:1')).toBe(true)
    expect(activeTasks.value).toHaveLength(0)
    expect(selectedTask.value?.status).toBe('skipped')
  })

  it('toggleControl clears activeTasks when globally paused', async () => {
    mockedApi.control.mockResolvedValue({
      ...baseSummary,
      state: 'paused',
      active_count: 0,
      paused_count: 1,
    })
    query.tab = 'active'
    await toggleControl()
    expect(mockedApi.control).toHaveBeenCalledWith('pause')
    expect(activeTasks.value).toHaveLength(0)
    expect(selectedTask.value?.status).toBe('paused')
    expect(selectedTask.value?.paused_by).toBe('global')
  })

  it('paginates activeTasks locally without refetching and removes queued items on pause/cancel', async () => {
    query.tab = 'active'
    query.page = 1
    query.pageSize = 25
    activeTasks.value = Array.from({ length: 60 }, (_, idx) => ({
      ...sampleTask,
      id: `10:${idx + 1}`,
      message_id: idx + 1,
      updated_at: 1000 - idx,
    }))
    expect(activeTotalPages.value).toBe(3)
    expect(paginatedActive.value).toHaveLength(25)

    await goToPage(3)
    expect(query.page).toBe(3)
    expect(paginatedActive.value).toHaveLength(10)
    expect(mockedApi.getDownloads).not.toHaveBeenCalled()

    query.tab = 'queued'
    done.items = [{ ...sampleTask, id: '10:99', message_id: 99, status: 'pending' }]
    mockedApi.pauseDownload.mockResolvedValue({ ...baseSummary, queued_count: 0, paused_count: 1 })
    expect(await pauseTask('10:99')).toBe(true)
    expect(done.items).toHaveLength(0)

    done.items = [{ ...sampleTask, id: '10:100', message_id: 100, status: 'pending' }]
    mockedApi.cancelDownload.mockResolvedValue({ ...baseSummary, queued_count: 0, skipped_count: 1 })
    expect(await cancelTask('10:100')).toBe(true)
    expect(done.items).toHaveLength(0)
  })

  it('prevents duplicate polling chains on SSE flapping and prunes stale selectedTaskIds', async () => {
    class FakeEventSource {
      static readonly CONNECTING = 0
      static readonly OPEN = 1
      static readonly CLOSED = 2
      static instances: FakeEventSource[] = []
      readyState = FakeEventSource.OPEN
      private listeners = new Map<string, Array<(e: Event) => void>>()
      constructor() {
        FakeEventSource.instances.push(this)
      }
      addEventListener(type: string, fn: (e: Event) => void): void {
        const list = this.listeners.get(type) ?? []
        list.push(fn)
        this.listeners.set(type, list)
      }
      close(): void {
        this.readyState = FakeEventSource.CLOSED
      }
      emit(type: string, data?: unknown): void {
        const ev =
          data !== undefined
            ? new MessageEvent(type, { data: JSON.stringify(data) })
            : new Event(type)
        for (const fn of this.listeners.get(type) ?? []) fn(ev)
      }
    }

    vi.useFakeTimers()
    vi.stubGlobal('EventSource', FakeEventSource)
    try {
      clearSelection()
      query.tab = 'active'
      mockedApi.getMeta.mockResolvedValue({
        version: '3.2.0',
        auth_required: false,
        authenticated: true,
      })

      const pendingResolvers: Array<(val: Summary) => void> = []
      const abortedSignals: boolean[] = []
      mockedApi.getSummary.mockImplementation((opts?: { signal?: AbortSignal }) => {
        if (opts?.signal) {
          opts.signal.addEventListener('abort', () => abortedSignals.push(true))
        }
        return new Promise<Summary>((resolve) => {
          pendingResolvers.push(resolve)
        })
      })
      mockedApi.getDownloads.mockResolvedValue({
        items: [{ ...sampleTask, id: '10:1' }],
        page: 1,
        page_size: 50,
        total: 1,
        total_pages: 1,
      })

      const bootPromise = bootstrap()
      await Promise.resolve()
      await Promise.resolve()
      // Resolve initial enterApp getSummary
      pendingResolvers.shift()?.({ ...baseSummary })
      await bootPromise

      const es = FakeEventSource.instances[0]!
      // Select two active tasks, then receive snapshot with only '10:2'
      setTaskSelected('10:1', true)
      setTaskSelected('10:2', true)
      expect(selectedCount.value).toBe(2)
      es.emit('snapshot', {
        summary: { ...baseSummary },
        tasks: [{ ...sampleTask, id: '10:2', message_id: 2 }],
      })
      expect(selectedTaskKeys.value).toEqual(['10:2'])
      expect(selectedCount.value).toBe(1)

      // Flap SSE while first polling tick is in flight: error -> open -> error
      const callsBeforeFlap = mockedApi.getSummary.mock.calls.length
      es.emit('error') // starts poll #1
      await Promise.resolve()
      const poll1Resolve = pendingResolvers.shift()!
      es.emit('open') // stops poll #1 and aborts its AbortController
      es.emit('error') // starts poll #2
      await Promise.resolve()
      const poll2Resolve = pendingResolvers.shift()!

      expect(abortedSignals.length).toBeGreaterThanOrEqual(1)
      // Resolve BOTH poll #1 (stale) and poll #2 (current)
      poll1Resolve({ ...baseSummary })
      poll2Resolve({ ...baseSummary })
      await Promise.resolve()
      await Promise.resolve()

      // Advance 2000ms: ONLY ONE polling chain should fire (not 2!)
      const callsBeforeTick = mockedApi.getSummary.mock.calls.length
      expect(callsBeforeTick - callsBeforeFlap).toBe(2)
      await vi.advanceTimersByTimeAsync(2000)
      expect(mockedApi.getSummary.mock.calls.length - callsBeforeTick).toBe(1)
    } finally {
      stopLive()
      vi.useRealTimers()
      vi.unstubAllGlobals()
    }
  })
})
