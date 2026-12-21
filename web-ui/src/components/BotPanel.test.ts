import { flushPromises, mount } from '@vue/test-utils'
import { beforeEach, describe, expect, it, vi } from 'vitest'
import * as api from '../api/client'
import { resetBotState } from '../stores/bot'
import BotPanel from './BotPanel.vue'

vi.mock('../api/client', async () => {
  const actual = await vi.importActual<typeof import('../api/client')>('../api/client')
  return {
    ...actual,
    getBotStatus: vi.fn(),
    updateBotFilter: vi.fn(),
    stopBotTask: vi.fn(),
    stopBotListenRule: vi.fn(),
  }
})

const mockedApi = vi.mocked(api)

describe('BotPanel', () => {
  beforeEach(() => {
    vi.clearAllMocks()
    resetBotState()
  })

  it('renders bot tasks, listen rules, and updates filter', async () => {
    mockedApi.getBotStatus.mockResolvedValue({
      ready: true,
      username: 'my_tmd_bot',
      default_filter: "media_type == 'video'",
      active_tasks: [
        {
          task_id: 7,
          task_type: 'Download',
          chat_id: '-100123',
          chat_title: 'Course Channel',
          upload_telegram_chat_id: '',
          download_filter: '',
          total_task: 10,
          total_download_task: 4,
          success_download_task: 4,
          failed_download_task: 0,
          skip_download_task: 0,
          total_forward_task: 0,
          success_forward_task: 0,
          total_download_byte: 2048,
          is_running: true,
        },
      ],
      listen_rules: [
        {
          chat_id: '-100456',
          chat_title: 'News Feed',
          upload_telegram_chat_id: '-100789',
          download_filter: 'media_file_size >= 1048576',
          task_id: 9,
          forwarded_count: 12,
          total_forward_task: 12,
        },
      ],
    })
    mockedApi.stopBotListenRule.mockResolvedValue({
      ready: true,
      username: 'my_tmd_bot',
      default_filter: "media_type == 'video'",
      active_tasks: [],
      listen_rules: [],
    })

    const wrapper = mount(BotPanel)
    await flushPromises()

    expect(wrapper.text()).toContain('@my_tmd_bot')
    expect(wrapper.text()).toContain('Course Channel')
    expect(wrapper.text()).toContain('News Feed')
    expect(wrapper.text()).toContain('-100789')
    expect(wrapper.find('input').element.value).toBe("media_type == 'video'")
  })

  it('preserves unsaved filter draft during silent background polling', async () => {
    mockedApi.getBotStatus
      .mockResolvedValueOnce({
        ready: true,
        username: 'my_tmd_bot',
        default_filter: "media_type == 'video'",
        active_tasks: [],
        listen_rules: [],
      })
      .mockResolvedValueOnce({
        ready: true,
        username: 'my_tmd_bot',
        default_filter: "media_type == 'photo'",
        active_tasks: [],
        listen_rules: [],
      })

    const wrapper = mount(BotPanel)
    await flushPromises()

    const input = wrapper.find('input')
    await input.setValue('media_file_size >= 1024')
    await input.trigger('input')

    // Trigger refresh polling response with different remote default_filter
    const refreshBtn = wrapper
      .findAll('button')
      .find((btn) => btn.text().includes('Refresh') || btn.text().includes('刷新'))!
    await refreshBtn.trigger('click')
    await flushPromises()

    expect(input.element.value).toBe('media_file_size >= 1024')
  })

  it('keys and stops multiple listen rules sharing the same chat_id by sub_id', async () => {
    mockedApi.getBotStatus.mockResolvedValueOnce({
      ready: true,
      username: 'my_tmd_bot',
      default_filter: '',
      active_tasks: [],
      listen_rules: [
        {
          sub_id: 'sub_a',
          persisted: true,
          chat_id: '-100500',
          chat_title: 'Source Channel',
          upload_telegram_chat_id: '-100601',
          download_filter: '',
          task_id: 0,
          forwarded_count: 1,
          total_forward_task: 1,
        },
        {
          sub_id: 'sub_b',
          persisted: true,
          chat_id: '-100500',
          chat_title: 'Source Channel',
          upload_telegram_chat_id: '-100602',
          download_filter: '',
          task_id: 0,
          forwarded_count: 2,
          total_forward_task: 2,
        },
      ],
    })
    mockedApi.stopBotListenRule.mockResolvedValueOnce({
      ready: true,
      username: 'my_tmd_bot',
      default_filter: '',
      active_tasks: [],
      listen_rules: [],
    })

    const wrapper = mount(BotPanel)
    await flushPromises()

    const stopBtns = wrapper.findAll('button[aria-label="Stop"]')
    await stopBtns[1].trigger('click')
    await flushPromises()
    expect(mockedApi.stopBotListenRule).toHaveBeenCalledWith('sub_b')
  })
})
