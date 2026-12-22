import { flushPromises, mount } from '@vue/test-utils'
import { beforeEach, describe, expect, it, vi } from 'vitest'
import * as api from '../api/client'
import { activeTasks, clearSelection, done, query, summary } from '../stores/downloads'
import type { Summary, Task } from '../types/download'
import DownloadBoard from './DownloadBoard.vue'

vi.mock('../api/client', async (importOriginal) => {
  const actual = await importOriginal<typeof import('../api/client')>()
  return {
    ...actual,
    getDownloads: vi.fn(),
    clearQueuedDownloads: vi.fn(),
    clearDoneDownloads: vi.fn(),
    retryAllFailedDownloads: vi.fn(),
    batchDownloadAction: vi.fn(),
    batchFilteredDownloadAction: vi.fn(),
  }
})

const mockedApi = vi.mocked(api)

const mockSummary: Summary = {
  version: '3.0.0',
  state: 'running',
  speed_bps: 512,
  active_count: 1,
  queued_count: 5000,
  paused_count: 2,
  completed_count: 3,
  failed_count: 1,
  skipped_count: 0,
  total_downloaded_bytes: 1024,
  active_total_bytes: 2048,
  active_downloaded_bytes: 1024,
  updated_at: 200,
}

const activeTask: Task = {
  id: '100:1',
  chat_id: '100',
  message_id: 1,
  file_name: 'active.mp4',
  save_path: '/downloads/active.mp4',
  total_bytes: 2048,
  downloaded_bytes: 1024,
  progress: 50,
  speed_bps: 512,
  eta_seconds: 2,
  status: 'downloading',
  source: 'dm_forward',
  started_at: 100,
  updated_at: 200,
}

const pausedTask: Task = {
  ...activeTask,
  id: '100:2',
  message_id: 2,
  file_name: 'paused.mp4',
  status: 'paused',
  speed_bps: 0,
  source: 'config',
}

const failedTask: Task = {
  ...activeTask,
  id: '100:3',
  message_id: 3,
  file_name: 'failed.mp4',
  status: 'failed',
  speed_bps: 0,
  error: 'timeout',
}

describe('DownloadBoard', () => {
  beforeEach(() => {
    vi.clearAllMocks()
    summary.value = { ...mockSummary }
    activeTasks.value = [{ ...activeTask }]
    query.tab = 'active'
    query.statusFilter = 'all'
    query.sourceFilter = ''
    query.search = ''
    query.page = 1
    done.items = []
    done.total = 0
    done.totalPages = 1
    clearSelection()
    mockedApi.getDownloads.mockImplementation(async (params) => {
      if (params.tab === 'queued') {
        return {
          items: [{ ...activeTask, id: '100:9', message_id: 9, file_name: 'queued.mp4', status: 'pending', speed_bps: 0 }],
          page: 1,
          page_size: 25,
          total: 5000,
          total_pages: 200,
        }
      }
      if (params.tab === 'paused') {
        return {
          items: [pausedTask],
          page: 1,
          page_size: 25,
          total: 1,
          total_pages: 1,
        }
      }
      if (params.tab === 'failed') {
        return {
          items: [failedTask],
          page: 1,
          page_size: 25,
          total: 1,
          total_pages: 1,
        }
      }
      return { items: [], page: 1, page_size: 25, total: 0, total_pages: 1 }
    })
    mockedApi.clearQueuedDownloads.mockResolvedValue({
      cleared: 5000,
      summary: { ...mockSummary, queued_count: 0 },
    })
    mockedApi.retryAllFailedDownloads.mockResolvedValue({
      job_id: 'j1',
      status: 'queued',
      queued: 1,
      retried: 0,
      failed: 0,
      errors: [],
      summary: { ...mockSummary, failed_count: 0 },
    })
    mockedApi.batchDownloadAction.mockImplementation(async (action, keys) => ({
      action,
      succeeded: keys.length,
      failed: 0,
      results: keys.map((key) => ({ key, ok: true, reason: 'ok' })),
      summary: { ...mockSummary },
    }))
    mockedApi.batchFilteredDownloadAction.mockImplementation(async (action) => ({
      action,
      succeeded: 1,
      failed: 0,
      matched: 1,
      results: [],
      summary: { ...mockSummary },
    }))
  })

  it('shows non-overlapping active, queued, paused, failed, and done counts and switches tabs', async () => {
    const wrapper = mount(DownloadBoard)
    const buttons = wrapper.findAll('[role="group"] button')
    expect(buttons).toHaveLength(5)
    expect(buttons[0].text()).toContain('1')
    expect(buttons[1].text()).toContain('5000')
    expect(buttons[2].text()).toContain('2')
    expect(buttons[3].text()).toContain('1')
    expect(buttons[4].text()).toContain('4')

    // Active tab does not render a redundant paused status pill.
    expect(wrapper.findAll('button').some((b) => b.text() === 'Paused')).toBe(false)

    await buttons[1].trigger('click')
    await flushPromises()
    expect(mockedApi.getDownloads).toHaveBeenCalledWith(
      expect.objectContaining({ tab: 'queued' }),
    )
    expect(wrapper.text()).toContain('queued.mp4')

    await buttons[2].trigger('click')
    await flushPromises()
    expect(mockedApi.getDownloads).toHaveBeenCalledWith(
      expect.objectContaining({ tab: 'paused' }),
    )
    expect(wrapper.text()).toContain('paused.mp4')

    await buttons[3].trigger('click')
    await flushPromises()
    expect(mockedApi.getDownloads).toHaveBeenCalledWith(
      expect.objectContaining({ tab: 'failed' }),
    )
    expect(wrapper.text()).toContain('failed.mp4')
  })

  it('paginates active tasks to 25 rows and shows truncation notice when live list is capped', async () => {
    summary.value = {
      ...mockSummary,
      active_count: 120,
      live_tasks_truncated: true,
    }
    activeTasks.value = Array.from({ length: 50 }, (_, idx) => ({
      ...activeTask,
      id: `100:${idx + 1}`,
      message_id: idx + 1,
      file_name: `clip-${idx + 1}.mp4`,
      updated_at: 1000 - idx,
    }))
    const wrapper = mount(DownloadBoard)
    expect(wrapper.findAll('tbody tr')).toHaveLength(25)
    expect(wrapper.text()).toContain('120')
    expect(wrapper.text()).toContain('50')
    expect(wrapper.text()).toContain('Page 1 of 2, 50 total')

    const nextBtn = wrapper.findAll('button').find((b) => b.text().includes('Next'))!
    await nextBtn.trigger('click')
    await flushPromises()
    expect(query.page).toBe(2)
    expect(wrapper.findAll('tbody tr')).toHaveLength(25)
    expect(wrapper.text()).toContain('clip-50.mp4')
  })

  it('filters active tasks by source and triggers retry all failed', async () => {
    const otherTask: Task = {
      ...activeTask,
      id: '200:1',
      chat_id: '200',
      file_name: 'config.mp4',
      source: 'config',
    }
    activeTasks.value = [activeTask, otherTask]
    const wrapper = mount(DownloadBoard)
    expect(wrapper.text()).toContain('active.mp4')
    expect(wrapper.text()).toContain('config.mp4')

    query.sourceFilter = 'dm_forward'
    await flushPromises()
    expect(wrapper.text()).toContain('active.mp4')
    expect(wrapper.text()).not.toContain('config.mp4')

    const retryAllBtn = wrapper
      .findAll('button')
      .find((b) => b.text().includes('Retry all failed'))
    expect(retryAllBtn).toBeTruthy()
    await retryAllBtn!.trigger('click')
    await flushPromises()
    expect(mockedApi.retryAllFailedDownloads).toHaveBeenCalledWith({
      source: 'dm_forward',
    })
  })

  it('shows clear queue button only on queued tab and clears after confirmation', async () => {
    const wrapper = mount(DownloadBoard)
    expect(wrapper.findAll('button').some((b) => b.text().includes('Clear queue'))).toBe(false)

    const queuedTab = wrapper.findAll('[role="group"] button')[1]
    await queuedTab.trigger('click')
    await flushPromises()

    const clearBtn = wrapper.findAll('button').find((b) => b.text().includes('Clear queue'))
    expect(clearBtn).toBeTruthy()
    await clearBtn!.trigger('click')
    await flushPromises()

    const confirmBtn = wrapper.findAll('button').find((b) => b.text().includes('Confirm clear'))
    expect(confirmBtn).toBeTruthy()
    await confirmBtn!.trigger('click')
    await flushPromises()

    expect(mockedApi.clearQueuedDownloads).toHaveBeenCalledTimes(1)
    expect(summary.value?.queued_count).toBe(0)
    expect(done.items).toHaveLength(0)
    expect(done.total).toBe(0)
  })

  it('selects rows and runs batch pause on active tasks', async () => {
    const wrapper = mount(DownloadBoard)
    const checkbox = wrapper.find('[role="checkbox"][aria-label="Select task"]')
    expect(checkbox.exists()).toBe(true)
    await checkbox.trigger('click')
    await flushPromises()

    expect(wrapper.text()).toContain('1 selected')
    const pauseBtn = wrapper
      .findAll('button')
      .find((b) => b.text().includes('Pause selected'))
    expect(pauseBtn).toBeTruthy()
    await pauseBtn!.trigger('click')
    await flushPromises()

    expect(mockedApi.batchDownloadAction).toHaveBeenCalledWith('pause', ['100:1'], false)
  })

  it('confirms before batch deleting failed tasks', async () => {
    const wrapper = mount(DownloadBoard)
    const failedTab = wrapper.findAll('[role="group"] button')[3]
    await failedTab.trigger('click')
    await flushPromises()

    const checkbox = wrapper.find('[role="checkbox"][aria-label="Select task"]')
    await checkbox.trigger('click')
    await flushPromises()

    const deleteBtn = wrapper
      .findAll('button')
      .find((b) => b.text().includes('Delete selected'))
    expect(deleteBtn).toBeTruthy()
    await deleteBtn!.trigger('click')
    await flushPromises()
    expect(mockedApi.batchDownloadAction).not.toHaveBeenCalled()

    const confirmBtn = wrapper
      .findAll('button')
      .find((b) => b.text().includes('Confirm delete 1'))
    expect(confirmBtn).toBeTruthy()
    await confirmBtn!.trigger('click')
    await flushPromises()
    expect(mockedApi.batchDownloadAction).toHaveBeenCalledWith('delete', ['100:3'], false)
  })

  it('selects all tasks under the current filter across pages', async () => {
    const wrapper = mount(DownloadBoard)
    const queuedTab = wrapper.findAll('[role="group"] button')[1]
    await queuedTab.trigger('click')
    await flushPromises()

    const selectAll = wrapper.find(
      '[role="checkbox"][aria-label="Select all filtered results"]',
    )
    expect(selectAll.exists()).toBe(true)
    await selectAll.trigger('click')
    await flushPromises()

    expect(wrapper.text()).toContain('5000 of 5000 filtered selected')
    const pauseBtn = wrapper
      .findAll('button')
      .find((b) => b.text().includes('Pause selected'))
    expect(pauseBtn).toBeTruthy()
    await pauseBtn!.trigger('click')
    await flushPromises()

    expect(mockedApi.batchFilteredDownloadAction).toHaveBeenCalledWith(
      'pause',
      {
        tab: 'queued',
        q: undefined,
        status: undefined,
        source: undefined,
      },
      false,
    )
  })
})
