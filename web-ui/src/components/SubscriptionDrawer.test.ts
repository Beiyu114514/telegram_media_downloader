import { flushPromises, mount } from '@vue/test-utils'
import { beforeEach, describe, expect, it, vi } from 'vitest'
import * as api from '../api/client'
import { ApiError } from '../api/client'
import type { FilterPresetsResponse, SubscriptionItem } from '../types/sync'
import SubscriptionDrawer from './SubscriptionDrawer.vue'

vi.mock('../api/client', async () => {
  const actual = await vi.importActual<typeof import('../api/client')>('../api/client')
  return {
    ...actual,
    createSubscription: vi.fn(),
    updateSubscription: vi.fn(),
    validateCron: vi.fn(),
  }
})

const mockedApi = vi.mocked(api)

const samplePresets: FilterPresetsResponse = {
  media_presets: [
    { id: 'video', label_key: 'video', media_types: ['video'], extensions: ['mp4'] },
  ],
  ad_packs: [],
  ad_modes: [{ id: 'balanced', threshold: 4 }],
  ad_actions: ['skip', 'strip'],
  dedup_stats: { entries: 0, duplicates_prevented: 0 },
}

const existingSub: SubscriptionItem = {
  id: 'sub_1',
  name: 'Existing Sub',
  enabled: true,
  kind: 'forward',
  chat_id: '-100111',
  chat_title: 'Src',
  source_topic_id: 5,
  source_topic_title: '',
  upload_telegram_chat_id: '-100222',
  target_topic_id: 9,
  has_protected_content: false,
  hashtags: ['news'],
  tag_mode: 'any',
  include_album: true,
  schedule: { type: 'cron', expr: '0 3 * * *', timezone: 'Asia/Shanghai' },
  filters: {
    media_filter: {
      presets: ['video'],
      media_types: [],
      include_exts: [],
      exclude_exts: ['apk'],
      min_size_bytes: null,
      max_size_bytes: null,
      min_duration_sec: null,
      max_duration_sec: null,
      min_width: null,
      min_height: null,
      skip_no_extension: false,
    },
    custom_filter: '',
    dedup_enabled: true,
  },
  ad_policy: {
    mode: 'balanced',
    action: 'skip',
    enabled_packs: ['tg_promo'],
    blacklist_keywords: [],
    blacklist_regex: [],
    blocked_sender_ids: [],
    whitelist_keywords: [],
    whitelist_domains: [],
    whitelist_sender_ids: [],
  },
  initial_sync: 'new_only',
  initial_lookback: '',
  re_download_if_deleted: false,
  last_seen_message_id: 100,
  last_seen_ts: null,
  next_run_at: 1700000000,
  last_run_at: null,
  last_status: 'ok',
  last_error: '',
  consecutive_failures: 0,
  total_downloaded: 0,
  total_forwarded: 4,
  total_skipped_ad: 1,
  total_skipped_dup: 0,
  created_at: 1,
  updated_at: 1,
}

describe('SubscriptionDrawer', () => {
  beforeEach(() => {
    vi.clearAllMocks()
  })

  it('validates cron schedule and displays next 5 run times or error', async () => {
    mockedApi.validateCron
      .mockRejectedValueOnce(
        new ApiError(400, 'invalid_request', 'invalid schedule', {
          'schedule.expr': 'invalid cron expression',
        }),
      )
      .mockResolvedValueOnce({
        valid: true,
        schedule: { type: 'cron', expr: '*/15 * * * *', timezone: 'UTC' },
        next_runs: [
          { epoch: 1, iso: '2026-12-22T00:15:00+00:00', timezone: 'UTC' },
          { epoch: 2, iso: '2026-12-22T00:30:00+00:00', timezone: 'UTC' },
        ],
      })

    const wrapper = mount(SubscriptionDrawer, {
      props: { open: true, editing: null, presets: samplePresets },
    })

    const checkBtn = wrapper
      .findAll('button')
      .find((btn) => btn.text().includes('next 5') || btn.text().includes('未来 5 次'))!
    await checkBtn.trigger('click')
    await flushPromises()
    expect(wrapper.text()).toContain('invalid cron expression')

    await checkBtn.trigger('click')
    await flushPromises()
    expect(wrapper.text()).toContain('2026-12-22T00:15:00+00:00')
    expect(wrapper.text()).toContain('2026-12-22T00:30:00+00:00')
  })

  it('requires destination chat for forward mode and creates subscription', async () => {
    mockedApi.createSubscription.mockResolvedValue({
      item: existingSub,
      items: [existingSub],
    })

    const wrapper = mount(SubscriptionDrawer, {
      props: { open: true, editing: null, presets: samplePresets },
    })

    await wrapper.find('#sub-name').setValue('Mirror Feed')
    await wrapper.find('#sub-chat').setValue('@src_feed')
    await wrapper.find('#sub-kind').setValue('forward')

    const saveBtn = () =>
      wrapper.findAll('button').find((btn) => btn.text().includes('Save') || btn.text().includes('保存'))!
    await saveBtn().trigger('click')
    await flushPromises()
    expect(mockedApi.createSubscription).not.toHaveBeenCalled()

    await wrapper.find('#sub-dst').setValue('@dst_feed')
    await wrapper.find('#sub-dst-topic').setValue('7')
    await saveBtn().trigger('click')
    await flushPromises()

    expect(mockedApi.createSubscription).toHaveBeenCalledWith(
      expect.objectContaining({
        name: 'Mirror Feed',
        kind: 'forward',
        chat_id: '@src_feed',
        upload_telegram_chat_id: '@dst_feed',
        target_topic_id: 7,
      }),
    )
    expect(wrapper.emitted('saved')).toHaveLength(1)
    expect(wrapper.emitted('close')).toHaveLength(1)
  })

  it('loads editing subscription and calls updateSubscription', async () => {
    mockedApi.updateSubscription.mockResolvedValue({
      item: { ...existingSub, name: 'Renamed Sub' },
      items: [{ ...existingSub, name: 'Renamed Sub' }],
    })

    const wrapper = mount(SubscriptionDrawer, {
      props: { open: true, editing: existingSub, presets: samplePresets },
    })

    expect((wrapper.find('#sub-name').element as HTMLInputElement).value).toBe('Existing Sub')
    expect((wrapper.find('#sub-dst').element as HTMLInputElement).value).toBe('-100222')

    await wrapper.find('#sub-name').setValue('Renamed Sub')
    const saveBtn = wrapper
      .findAll('button')
      .find((btn) => btn.text().includes('Save') || btn.text().includes('保存'))!
    await saveBtn.trigger('click')
    await flushPromises()

    expect(mockedApi.updateSubscription).toHaveBeenCalledWith(
      'sub_1',
      expect.objectContaining({
        name: 'Renamed Sub',
        kind: 'forward',
        chat_id: '-100111',
        source_topic_id: 5,
        target_topic_id: 9,
      }),
    )
    expect(wrapper.emitted('saved')).toHaveLength(1)
  })

  it('preserves non-UI media_filter and ad_policy fields including strip action on edit', async () => {
    const richSub: SubscriptionItem = {
      ...existingSub,
      filters: {
        media_filter: {
          presets: ['video'],
          media_types: ['video'],
          include_exts: ['mkv'],
          exclude_exts: ['avi'],
          min_size_bytes: 1024,
          max_size_bytes: null,
          min_duration_sec: 10,
          max_duration_sec: null,
          min_width: 720,
          min_height: null,
          skip_no_extension: true,
        },
        custom_filter: '',
        dedup_enabled: true,
      },
      ad_policy: {
        mode: 'strict',
        action: 'strip',
        enabled_packs: ['tg_promo'],
        blacklist_keywords: ['spam'],
        blacklist_regex: [],
        blocked_sender_ids: [],
        whitelist_keywords: ['keep'],
        whitelist_domains: ['github.com'],
        whitelist_sender_ids: [],
      },
    }
    mockedApi.updateSubscription.mockResolvedValue({
      item: richSub,
      items: [richSub],
    })

    const wrapper = mount(SubscriptionDrawer, {
      props: { open: true, editing: richSub, presets: samplePresets },
    })

    expect((wrapper.find('#sub-ad-action').element as HTMLSelectElement).value).toBe('strip')
    const saveBtn = wrapper
      .findAll('button')
      .find((btn) => btn.text().includes('Save') || btn.text().includes('保存'))!
    await saveBtn.trigger('click')
    await flushPromises()

    expect(mockedApi.updateSubscription).toHaveBeenCalledWith(
      'sub_1',
      expect.objectContaining({
        filters: expect.objectContaining({
          media_filter: expect.objectContaining({
            include_exts: ['mkv'],
            min_size_bytes: 1024,
            min_width: 720,
            skip_no_extension: true,
          }),
        }),
        ad_policy: expect.objectContaining({
          mode: 'strict',
          action: 'strip',
          enabled_packs: ['tg_promo'],
          blacklist_keywords: ['spam'],
          whitelist_domains: ['github.com'],
        }),
      }),
    )
  })
})
