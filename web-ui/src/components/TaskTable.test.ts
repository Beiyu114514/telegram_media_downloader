import { flushPromises, mount } from '@vue/test-utils'
import { beforeEach, describe, expect, it, vi } from 'vitest'
import * as api from '../api/client'
import type { Summary, Task } from '../types/download'
import TaskTable from './TaskTable.vue'

vi.mock('../api/client', async (importOriginal) => {
  const actual = await importOriginal<typeof import('../api/client')>()
  return {
    ...actual,
    pauseDownload: vi.fn(),
    resumeDownload: vi.fn(),
    retryDownload: vi.fn(),
  }
})

const mockSummary: Summary = {
  version: '3.0.0',
  state: 'running',
  speed_bps: 0,
  active_count: 1,
  paused_count: 0,
  completed_count: 0,
  failed_count: 0,
  skipped_count: 0,
  total_downloaded_bytes: 0,
  active_total_bytes: 2048,
  active_downloaded_bytes: 1024,
  updated_at: 200,
}

const task: Task = {
  id: '100:1',
  chat_id: '100',
  message_id: 1,
  file_name: '<img src=x onerror=alert(1)>.mp4',
  save_path: '/downloads/<img src=x onerror=alert(1)>.mp4',
  total_bytes: 2048,
  downloaded_bytes: 1024,
  progress: 50,
  speed_bps: 512,
  eta_seconds: 30,
  status: 'downloading',
  source: 'dm_forward',
  ad_notice: {
    score: 8,
    rules: [
      {
        rule_id: 'tg_invite_link',
        category: 'tg_promo',
        score: 3,
        evidence: 'https://t.me/+abc123',
      },
    ],
  },
  started_at: 100,
  updated_at: 200,
}

describe('TaskTable', () => {
  beforeEach(() => {
    vi.clearAllMocks()
    vi.mocked(api.pauseDownload).mockResolvedValue(mockSummary)
    vi.mocked(api.resumeDownload).mockResolvedValue(mockSummary)
    vi.mocked(api.retryDownload).mockResolvedValue(mockSummary)
  })

  it('renders task data as text without interpreting markup', () => {
    const wrapper = mount(TaskTable, { props: { tasks: [task] } })
    expect(wrapper.find('tbody tr').exists()).toBe(true)
    expect(wrapper.find('tbody img').exists()).toBe(false)
    expect(wrapper.text()).toContain(task.file_name)
    expect(wrapper.text()).toContain('100 : 1')
    expect(wrapper.text()).toContain('1 KB / 2 KB')
    expect(wrapper.text()).toContain('DM Forward')
    expect(wrapper.text()).toContain('Ad notice')
    expect(wrapper.find('[role="progressbar"]').attributes('aria-valuenow')).toBe('50')
  })

  it('renders an empty tbody when there are no tasks', () => {
    const wrapper = mount(TaskTable, { props: { tasks: [] } })
    expect(wrapper.findAll('tbody tr')).toHaveLength(0)
  })

  it('triggers pause, resume, and retry actions per status', async () => {
    const pausedTask: Task = { ...task, id: '100:2', message_id: 2, status: 'paused', speed_bps: 0 }
    const failedTask: Task = {
      ...task,
      id: '100:3',
      message_id: 3,
      status: 'failed',
      speed_bps: 0,
      error: 'file reference expired',
    }
    const wrapper = mount(TaskTable, { props: { tasks: [task, pausedTask, failedTask] } })
    expect(wrapper.text()).toContain('file reference expired')

    await wrapper.find('tbody tr:nth-child(1) button[aria-label="Pause task"]').trigger('click')
    await wrapper.find('tbody tr:nth-child(2) button[aria-label="Resume task"]').trigger('click')
    await wrapper.find('tbody tr:nth-child(3) button[aria-label="Retry task"]').trigger('click')
    await flushPromises()

    expect(api.pauseDownload).toHaveBeenCalledWith('100:1')
    expect(api.resumeDownload).toHaveBeenCalledWith('100:2', false)
    expect(api.retryDownload).toHaveBeenCalledWith('100:3', false)
  })

  it('mounts only desktop or mobile layout and supports actions on queued tasks', async () => {
    const pendingTask: Task = {
      ...task,
      id: '100:9',
      message_id: 9,
      status: 'pending',
      speed_bps: 0,
      eta_seconds: null,
    }
    const desktopWrapper = mount(TaskTable, { props: { tasks: [pendingTask] } })
    expect(desktopWrapper.find('table').exists()).toBe(true)
    expect(desktopWrapper.findAll('[aria-label="Pause task"]')).toHaveLength(1)
    expect(desktopWrapper.findAll('[aria-label="Cancel task"]')).toHaveLength(1)

    const origMatchMedia = window.matchMedia
    Object.defineProperty(window, 'matchMedia', {
      writable: true,
      configurable: true,
      value: vi.fn().mockReturnValue({
        matches: false,
        addEventListener: vi.fn(),
        removeEventListener: vi.fn(),
      }),
    })
    try {
      const mobileWrapper = mount(TaskTable, { props: { tasks: [pendingTask] } })
      await flushPromises()
      expect(mobileWrapper.find('table').exists()).toBe(false)
      expect(mobileWrapper.findAll('[aria-label="Pause task"]')).toHaveLength(1)
      expect(mobileWrapper.findAll('[aria-label="Cancel task"]')).toHaveLength(1)
    } finally {
      Object.defineProperty(window, 'matchMedia', {
        writable: true,
        configurable: true,
        value: origMatchMedia,
      })
    }
  })
})
