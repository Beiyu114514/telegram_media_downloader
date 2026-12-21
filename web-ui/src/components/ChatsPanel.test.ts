import { flushPromises, mount } from '@vue/test-utils'
import { beforeEach, describe, expect, it, vi } from 'vitest'
import * as api from '../api/client'
import { ApiError } from '../api/client'
import { resetChatsState } from '../stores/chats'
import type { ChatItem } from '../types/chat'
import ChatsPanel from './ChatsPanel.vue'

vi.mock('../api/client', async () => {
  const actual = await vi.importActual<typeof import('../api/client')>('../api/client')
  return {
    ...actual,
    getChats: vi.fn(),
    createChat: vi.fn(),
    updateChat: vi.fn(),
    deleteChat: vi.fn(),
    startChat: vi.fn(),
    stopChat: vi.fn(),
  }
})

const mockedApi = vi.mocked(api)

const sampleChat: ChatItem = {
  key: '-100111#1',
  chat_id: '-100111',
  last_read_message_id: 42,
  download_filter: 'topic_id == 5',
  topic_title: '<img src=x onerror=alert(1)>',
  upload_telegram_chat_id: '-100999',
  total_task: 10,
  finish_task: 4,
  retry_count: 2,
  status: 'running',
}

describe('ChatsPanel', () => {
  beforeEach(() => {
    vi.clearAllMocks()
    resetChatsState()
  })

  it('renders empty state when no chats exist', async () => {
    mockedApi.getChats.mockResolvedValue({ items: [], client_ready: false })
    const wrapper = mount(ChatsPanel)
    await flushPromises()
    expect(wrapper.find('table').exists()).toBe(false)
    expect(wrapper.findAll('button').length).toBeGreaterThanOrEqual(2)
  })

  it('renders chat data safely as plain text with duplicate key badge', async () => {
    mockedApi.getChats.mockResolvedValue({ items: [sampleChat], client_ready: true })
    const wrapper = mount(ChatsPanel)
    await flushPromises()
    expect(wrapper.find('tbody img').exists()).toBe(false)
    expect(wrapper.text()).toContain('-100111')
    expect(wrapper.text()).toContain('#1')
    expect(wrapper.text()).toContain(sampleChat.topic_title)
    expect(wrapper.text()).toContain('4 / 10')
    expect(wrapper.text()).toContain('-100999')
    expect(wrapper.text()).toContain('topic_id == 5')
  })

  it('creates a new chat and surfaces server validation errors', async () => {
    mockedApi.getChats.mockResolvedValue({ items: [], client_ready: true })
    mockedApi.createChat
      .mockRejectedValueOnce(
        new ApiError(400, 'invalid_request', 'invalid', {
          download_filter: 'Syntax error at @',
        }),
      )
      .mockResolvedValueOnce({
        item: { ...sampleChat, key: 'demo', chat_id: 'demo', status: 'idle' },
        items: [{ ...sampleChat, key: 'demo', chat_id: 'demo', status: 'idle' }],
        client_ready: true,
        started: true,
      })

    const wrapper = mount(ChatsPanel)
    await flushPromises()

    await wrapper.findAll('button').find((btn) => btn.text().includes('Add') || btn.text().includes('添加'))!.trigger('click')
    await wrapper.find('#chat-form-id').setValue('https://t.me/demo')
    await wrapper.find('#chat-form-last-id').setValue('15')
    await wrapper.find('#chat-form-topic').setValue('Docs')
    await wrapper.find('#chat-form-upload').setValue('@target')
    await wrapper.find('#chat-form-filter').setValue('bad @')

    const submitBtn = () =>
      wrapper.findAll('button').find((btn) => btn.text().includes('Save') || btn.text().includes('保存'))!
    await submitBtn().trigger('click')
    await flushPromises()
    expect(wrapper.text()).toContain('Syntax error at @')

    await wrapper.find('#chat-form-filter').setValue("media_type == 'video'")
    await submitBtn().trigger('click')
    await flushPromises()

    expect(mockedApi.createChat).toHaveBeenLastCalledWith({
      chat_id: 'https://t.me/demo',
      last_read_message_id: 15,
      download_filter: "media_type == 'video'",
      topic_title: 'Docs',
      upload_telegram_chat_id: '@target',
      start_now: true,
    })
    expect(wrapper.find('#chat-form-id').exists()).toBe(false)
  })

  it('supports stop, start, and two-step delete', async () => {
    const idleChat: ChatItem = { ...sampleChat, key: 'c2', chat_id: 'c2', status: 'idle' }
    mockedApi.getChats.mockResolvedValue({
      items: [sampleChat, idleChat],
      client_ready: true,
    })
    mockedApi.stopChat.mockResolvedValue({
      item: { ...sampleChat, status: 'stopped' },
      items: [{ ...sampleChat, status: 'stopped' }, idleChat],
      client_ready: true,
    })
    mockedApi.startChat.mockResolvedValue({
      item: { ...idleChat, status: 'running' },
      items: [{ ...sampleChat, status: 'stopped' }, { ...idleChat, status: 'running' }],
      client_ready: true,
    })
    mockedApi.deleteChat.mockResolvedValue({
      deleted: 'c2',
      items: [{ ...sampleChat, status: 'stopped' }],
      client_ready: true,
    })

    const wrapper = mount(ChatsPanel)
    await flushPromises()

    const rows = wrapper.findAll('tbody tr')
    await rows[0].findAll('button')[0].trigger('click')
    await flushPromises()
    expect(mockedApi.stopChat).toHaveBeenCalledWith('-100111#1')

    await wrapper.findAll('tbody tr')[1].findAll('button')[0].trigger('click')
    await flushPromises()
    expect(mockedApi.startChat).toHaveBeenCalledWith('c2')

    await wrapper.findAll('tbody tr')[1].findAll('button')[2].trigger('click')
    await flushPromises()
    await wrapper.findAll('tbody tr')[1].findAll('button')[0].trigger('click')
    await flushPromises()
    expect(mockedApi.deleteChat).toHaveBeenCalledWith('c2')
  })

  it('shows stopping status filter pill when a chat is stopping', async () => {
    const stoppingChat: ChatItem = {
      ...sampleChat,
      key: 'c-stop',
      chat_id: 'c-stop',
      status: 'stopping',
    }
    mockedApi.getChats.mockResolvedValue({
      items: [stoppingChat],
      client_ready: true,
    })

    const wrapper = mount(ChatsPanel)
    await flushPromises()

    const stoppingPill = wrapper
      .findAll('button')
      .find((btn) => btn.text().includes('Stopping') || btn.text().includes('停止中'))
    expect(stoppingPill).toBeDefined()
    await stoppingPill!.trigger('click')
    expect(wrapper.findAll('tbody tr')).toHaveLength(1)
  })

  it('notifies downloads store listener when a chat is deleted', async () => {
    const { setOnChatsChanged } = await import('../stores/chats')
    const onChanged = vi.fn()
    setOnChatsChanged(onChanged)
    try {
      mockedApi.getChats.mockResolvedValue({
        items: [sampleChat],
        client_ready: true,
      })
      mockedApi.deleteChat.mockResolvedValue({
        deleted: sampleChat.key,
        items: [],
        client_ready: true,
      })
      const wrapper = mount(ChatsPanel)
      await flushPromises()
      await wrapper.findAll('tbody tr')[0].findAll('button')[2].trigger('click')
      await flushPromises()
      await wrapper.findAll('tbody tr')[0].findAll('button')[0].trigger('click')
      await flushPromises()
      expect(mockedApi.deleteChat).toHaveBeenCalledWith(sampleChat.key)
      expect(onChanged).toHaveBeenCalledTimes(1)
    } finally {
      setOnChatsChanged(null)
    }
  })
})
