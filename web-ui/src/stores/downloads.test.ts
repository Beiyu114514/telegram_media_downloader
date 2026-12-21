import { beforeEach, describe, expect, it, vi } from 'vitest'
import * as api from '../api/client'
import type { Summary, Task } from '../types/download'
import {
  activeTasks,
  activeTotalPages,
  cancelTask,
  done,
  goToPage,
  loadDone,
  paginatedActive,
  pauseTask,
  query,
  resumeTask,
  retryAllFailed,
  retryTask,
  selectedTask,
  summary,
  toggleControl,
} from './downloads'

vi.mock('../api/client', async () => {
  const actual = await vi.importActual<typeof import('../api/client')>('../api/client')
  return {
    ...actual,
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
})
