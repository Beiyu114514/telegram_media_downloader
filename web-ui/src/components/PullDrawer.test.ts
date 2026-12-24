import { flushPromises, mount } from '@vue/test-utils'
import { beforeEach, describe, expect, it, vi } from 'vitest'
import * as api from '../api/client'
import { ApiError } from '../api/client'
import type { FilterPresetsResponse } from '../types/sync'
import PullDrawer from './PullDrawer.vue'

vi.mock('../api/client', async () => {
  const actual = await vi.importActual<typeof import('../api/client')>('../api/client')
  return {
    ...actual,
    previewHistory: vi.fn(),
    createJob: vi.fn(),
  }
})

const mockedApi = vi.mocked(api)

const samplePresets: FilterPresetsResponse = {
  media_presets: [
    { id: 'video', label_key: 'video', media_types: ['video'], extensions: ['mp4', 'mkv'] },
    { id: 'document', label_key: 'document', media_types: ['document'], extensions: ['pdf'] },
  ],
  ad_packs: [{ id: 'tg_promo', label_key: 'tg_promo', default_enabled: true, rule_count: 3 }],
  ad_modes: [
    { id: 'balanced', threshold: 4 },
    { id: 'off', threshold: null },
  ],
  ad_actions: ['skip', 'strip'],
  dedup_stats: { entries: 10, duplicates_prevented: 3 },
}

describe('PullDrawer', () => {
  beforeEach(() => {
    vi.clearAllMocks()
  })

  it('previews history with normalized payload and renders match breakdown', async () => {
    mockedApi.previewHistory.mockResolvedValue({
      scanned_count: 5,
      matched_count: 2,
      estimated_bytes: 2048,
      by_category: { video: 2 },
      skipped_type: 1,
      skipped_ad: 1,
      skipped_dup: 1,
      truncated: true,
      samples: [
        {
          message_id: 101,
          date: 1700000000,
          file_name: 'demo.mp4',
          category: 'video',
          extension: 'mp4',
          size_bytes: 1024,
          verdict: 'matched',
          skip_reason: '',
          ad_score: 0,
          ad_reasons: [],
        },
        {
          message_id: 102,
          date: 1700000010,
          file_name: 'promo.mp4',
          category: 'video',
          extension: 'mp4',
          size_bytes: 1024,
          verdict: 'skipped_ad',
          skip_reason: 'ad:sponsor_tag',
          ad_score: 4,
          ad_reasons: [{ rule_id: 'sponsor_tag', category: 'sponsor_marker', score: 4, evidence: '#ad' }],
        },
      ],
    })

    const wrapper = mount(PullDrawer, {
      props: { open: true, presets: samplePresets },
    })

    await wrapper.find('#pull-chat').setValue('@design_ch')
    await wrapper.find('#pull-topic').setValue('12')
    await wrapper.find('#pull-start').setValue('2026-01-01')
    await wrapper.find('#pull-end').setValue('2026-02-01')
    await wrapper.find('#pull-tags').setValue('#design, #tutorial')
    await wrapper.find('#pull-tag-mode').setValue('all')
    await wrapper.find('#pull-inc-ext').setValue('mp4, mkv')
    await wrapper.find('#pull-exc-ext').setValue('apk')
    await wrapper.find('#pull-min-mb').setValue('1')
    await wrapper.find('#pull-max-mb').setValue('100')
    await wrapper.find('#pull-ad-mode').setValue('strict')

    const previewBtn = wrapper
      .findAll('button')
      .find((btn) => btn.text().includes('Preview') || btn.text().includes('预览'))!
    await previewBtn.trigger('click')
    await flushPromises()

    expect(mockedApi.previewHistory).toHaveBeenCalledWith(
      expect.objectContaining({
        chat_id: '@design_ch',
        source_topic_id: 12,
        start_date: '2026-01-01',
        end_date: '2026-02-01',
        hashtags: ['#design', '#tutorial'],
        tag_mode: 'all',
        ad_policy: expect.objectContaining({ mode: 'strict', action: 'skip' }),
        max_scan: 200,
        media_filter: expect.objectContaining({
          include_exts: ['mp4', 'mkv'],
          exclude_exts: ['apk'],
          min_size_bytes: 1024 * 1024,
          max_size_bytes: 100 * 1024 * 1024,
        }),
      }),
      expect.any(AbortSignal),
    )
    expect(wrapper.text()).toContain('demo.mp4')
    expect(wrapper.text()).toContain('ad:sponsor_tag')
  })

  it('creates a job and emits created/close, and displays ApiError on failure', async () => {
    mockedApi.createJob
      .mockRejectedValueOnce(new ApiError(503, 'client_not_ready', 'telegram client is not ready'))
      .mockResolvedValueOnce({
        item: {
          id: 'job_1',
          subscription_id: null,
          job_type: 'history_pull',
          status: 'queued',
          chat_id: '@demo',
          chat_title: 'Demo',
          source_topic_id: 0,
          spec: {},
          scanned_count: 0,
          matched_count: 0,
          queued_count: 0,
          downloaded_count: 0,
          forwarded_count: 0,
          failed_count: 0,
          skipped_type_count: 0,
          skipped_ad_count: 0,
          skipped_dup_count: 0,
          total_bytes: 0,
          error: '',
          created_at: 1,
          started_at: null,
          finished_at: null,
          updated_at: 1,
        },
      })

    const wrapper = mount(PullDrawer, {
      props: { open: true, presets: samplePresets },
    })

    await wrapper.find('#pull-chat').setValue('@demo')
    const startBtn = wrapper
      .findAll('button')
      .find((btn) => btn.text().includes('Start pull') || btn.text().includes('启动拉取'))!

    await startBtn.trigger('click')
    await flushPromises()
    expect(wrapper.text()).toContain('telegram client is not ready')

    await startBtn.trigger('click')
    await flushPromises()
    expect(wrapper.emitted('created')).toHaveLength(1)
    expect(wrapper.emitted('close')).toHaveLength(1)
  })

  it('aborts in-flight history preview request on unmount', async () => {
    let previewSignal: AbortSignal | undefined
    mockedApi.previewHistory.mockImplementation((_payload, signal) => {
      previewSignal = signal
      return new Promise(() => {})
    })

    const wrapper = mount(PullDrawer, {
      props: { open: true, presets: samplePresets },
    })
    await wrapper.find('#pull-chat').setValue('@demo')
    const previewBtn = wrapper
      .findAll('button')
      .find((btn) => btn.text().includes('Preview') || btn.text().includes('预览'))!
    await previewBtn.trigger('click')

    expect(previewSignal).toBeDefined()
    expect(previewSignal?.aborted).toBe(false)
    wrapper.unmount()
    expect(previewSignal?.aborted).toBe(true)
  })
})
