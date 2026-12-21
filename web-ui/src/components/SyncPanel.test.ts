import { flushPromises, mount } from '@vue/test-utils'
import { beforeEach, describe, expect, it, vi } from 'vitest'
import * as api from '../api/client'
import { ApiError } from '../api/client'
import type {
  FilterPresetsResponse,
  SubscriptionItem,
  SyncJob,
} from '../types/sync'
import SyncPanel from './SyncPanel.vue'

vi.mock('../api/client', async () => {
  const actual = await vi.importActual<typeof import('../api/client')>('../api/client')
  return {
    ...actual,
    getSubscriptions: vi.fn(),
    getJobs: vi.fn(),
    getFilterPresets: vi.fn(),
    getJobItems: vi.fn(),
    toggleSubscription: vi.fn(),
    runSubscription: vi.fn(),
    deleteSubscription: vi.fn(),
    cancelJob: vi.fn(),
    deleteJob: vi.fn(),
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
  dedup_stats: { entries: 42, duplicates_prevented: 9 },
}

const sampleSub: SubscriptionItem = {
  id: 'sub_abc',
  name: 'Tech Channel',
  enabled: true,
  kind: 'download',
  chat_id: '@tech_ch',
  chat_title: 'Tech Channel',
  source_topic_id: 0,
  source_topic_title: '',
  upload_telegram_chat_id: '',
  target_topic_id: 0,
  has_protected_content: false,
  hashtags: ['python'],
  tag_mode: 'any',
  include_album: true,
  schedule: { type: 'cron', expr: '*/30 * * * *', timezone: 'Asia/Shanghai' },
  filters: { custom_filter: '', dedup_enabled: true },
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
  last_seen_message_id: 50,
  last_seen_ts: null,
  next_run_at: 1700000000,
  last_run_at: null,
  last_status: 'ok',
  last_error: '',
  consecutive_failures: 0,
  total_downloaded: 12,
  total_forwarded: 0,
  total_skipped_ad: 3,
  total_skipped_dup: 2,
  created_at: 1,
  updated_at: 1,
}

const sampleJob: SyncJob = {
  id: 'job_99',
  subscription_id: 'sub_abc',
  job_type: 'history_pull',
  status: 'running',
  chat_id: '@tech_ch',
  chat_title: 'Tech Channel',
  source_topic_id: 0,
  spec: {},
  scanned_count: 20,
  matched_count: 10,
  queued_count: 10,
  downloaded_count: 7,
  forwarded_count: 0,
  failed_count: 0,
  skipped_type_count: 2,
  skipped_ad_count: 5,
  skipped_dup_count: 3,
  total_bytes: 4096,
  error: '',
  created_at: 1,
  started_at: 1,
  finished_at: null,
  updated_at: 2,
}

describe('SyncPanel', () => {
  beforeEach(() => {
    vi.clearAllMocks()
    mockedApi.getFilterPresets.mockResolvedValue(samplePresets)
    mockedApi.getSubscriptions.mockResolvedValue({
      items: [sampleSub],
      scheduler_ready: true,
    })
    mockedApi.getJobs.mockResolvedValue({ items: [sampleJob] })
  })

  it('renders subscriptions, dedup stats, and triggers run/toggle/delete', async () => {
    mockedApi.runSubscription.mockResolvedValue({ triggered: true, item: sampleSub })
    mockedApi.toggleSubscription.mockResolvedValue({
      item: { ...sampleSub, enabled: false },
      items: [{ ...sampleSub, enabled: false }],
    })
    mockedApi.deleteSubscription.mockResolvedValue({ deleted: 'sub_abc', items: [] })

    const wrapper = mount(SyncPanel)
    await flushPromises()

    expect(wrapper.text()).toContain('Tech Channel')
    expect(wrapper.text()).toContain('cron: */30 * * * * (Asia/Shanghai)')
    expect(wrapper.text()).toContain('#python (any)')
    expect(wrapper.text()).toContain('dedup: 42 / -9')

    const runBtn = wrapper
      .findAll('button')
      .find((btn) => btn.text().includes('Run now') || btn.text().includes('立即同步'))!
    await runBtn.trigger('click')
    await flushPromises()
    expect(mockedApi.runSubscription).toHaveBeenCalledWith('sub_abc')

    const cardFooterBtns = wrapper.findAll('.border-t button')
    await cardFooterBtns[1].trigger('click')
    await flushPromises()
    expect(mockedApi.toggleSubscription).toHaveBeenCalledWith('sub_abc')

    await cardFooterBtns[3].trigger('click')
    await flushPromises()
    expect(mockedApi.deleteSubscription).not.toHaveBeenCalled()
    await wrapper.findAll('.border-t button')[3].trigger('click')
    await flushPromises()
    expect(mockedApi.deleteSubscription).toHaveBeenCalledWith('sub_abc')
  })

  it('switches to jobs tab, inspects item diagnostics, and cancels active job', async () => {
    mockedApi.getJobItems.mockResolvedValue({
      items: [
        {
          job_id: 'job_99',
          chat_id: '@tech_ch',
          message_id: 22,
          media_group_id: '',
          file_unique_id: 'uid_spam',
          status: 'skipped',
          skip_reason: 'ad:sponsor_tag',
          ad_score: 4,
          ad_rules: [{ rule_id: 'sponsor_tag', category: 'sponsor_marker', score: 4, evidence: '#ad' }],
          file_name: 'ad.mp4',
          file_path: '',
          size_bytes: 100,
          error: '',
          updated_at: 2,
        },
      ],
    })
    mockedApi.cancelJob.mockResolvedValue({
      item: { ...sampleJob, status: 'cancelled' },
    })

    const wrapper = mount(SyncPanel)
    await flushPromises()

    const jobsTab = wrapper
      .findAll('[role="tab"]')
      .find((btn) => btn.text().includes('Sync Jobs') || btn.text().includes('同步任务'))!
    await jobsTab.trigger('click')
    await flushPromises()

    expect(wrapper.text()).toContain('scan:20')
    expect(wrapper.text()).toContain('ad:5')
    expect(wrapper.text()).toContain('dup:3')

    const inspectBtn = wrapper
      .findAll('button')
      .find((btn) => btn.text().includes('Details') || btn.text().includes('明细'))!
    await inspectBtn.trigger('click')
    await flushPromises()
    expect(mockedApi.getJobItems).toHaveBeenCalledWith(
      'job_99',
      undefined,
      expect.any(AbortSignal),
    )
    expect(wrapper.text()).toContain('ad:sponsor_tag')
    expect(wrapper.text()).toContain('ad_score=4')
    expect(wrapper.text()).toContain('rules=sponsor_tag')

    const jobRowBtns = wrapper.findAll('button')
    const cancelBtn = jobRowBtns.find((btn) => btn.find('svg.lucide-square').exists())!
    await cancelBtn.trigger('click')
    await flushPromises()
    expect(mockedApi.cancelJob).toHaveBeenCalledWith('job_99')
  })

  it('surfaces load error alert when API fails', async () => {
    mockedApi.getSubscriptions.mockRejectedValueOnce(
      new ApiError(500, 'server_error', 'database unavailable'),
    )
    const wrapper = mount(SyncPanel)
    await flushPromises()
    expect(wrapper.text()).toContain('database unavailable')
  })
})
