import { flushPromises, mount } from '@vue/test-utils'
import { beforeEach, describe, expect, it, vi } from 'vitest'
import * as api from '../api/client'
import { config, configFieldErrors } from '../stores/config'
import ConfigPanel from './ConfigPanel.vue'

vi.mock('../api/client', async (importOriginal) => {
  const actual = await importOriginal<typeof import('../api/client')>()
  return {
    ...actual,
    getConfig: vi.fn(),
    updateConfig: vi.fn(),
    getFilterPresets: vi.fn(),
    testFilters: vi.fn(),
  }
})

const mockedApi = vi.mocked(api)

const mockConfigResponse = {
  values: {
    save_path: '/downloads',
    media_types: ['video'],
    file_path_prefix: ['chat_title'],
    file_name_prefix: ['message_id'],
    file_name_prefix_split: ' - ',
    hide_file_name: false,
    enable_download_txt: false,
    date_format: '%Y_%m',
    max_download_task: 5,
    max_concurrent_chats: 2,
    max_concurrent_transmissions: 25,
    download_speed_limit: 0,
    filter_advertisement_list: ['legacy-ad'],
    replace_advertisement_list: [],
    ad_filter: {
      mode: 'balanced' as const,
      action: 'skip' as const,
      enabled_packs: ['tg_promo'],
      blacklist_keywords: ['only-in-ad-filter'],
      blacklist_regex: [],
      blocked_sender_ids: [],
      whitelist_keywords: [],
      whitelist_domains: ['github.com', 'arxiv.org'],
      whitelist_sender_ids: [],
    },
    default_media_filter: {
      presets: ['video'],
      media_types: [],
      include_exts: [],
      exclude_exts: [],
      min_size_bytes: null,
      max_size_bytes: null,
      min_duration_sec: null,
      max_duration_sec: null,
      min_width: null,
      min_height: null,
      skip_no_extension: false,
    },
    dedup_enabled: true,
    re_download_if_deleted: false,
  },
  options: {
    media_types: ['video', 'photo', 'document'],
    file_path_prefix: ['chat_title'],
    file_name_prefix: ['message_id'],
  },
  secrets: {
    api_id: true,
    api_hash: true,
    bot_token: false,
    web_login_secret: false,
  },
  runtime: {
    web_host: '127.0.0.1',
    web_port: 5000,
    language: 'EN',
    upload_drive_enabled: false,
    version: '3.0.0',
  },
  restart_required_fields: [
    'max_download_task',
    'max_concurrent_chats',
    'max_concurrent_transmissions',
  ],
}

describe('ConfigPanel filter fixes', () => {
  beforeEach(() => {
    vi.clearAllMocks()
    for (const k of Object.keys(configFieldErrors)) delete configFieldErrors[k]
    config.value = JSON.parse(JSON.stringify(mockConfigResponse))
    mockedApi.getConfig.mockResolvedValue(JSON.parse(JSON.stringify(mockConfigResponse)))
    mockedApi.updateConfig.mockResolvedValue({
      ...JSON.parse(JSON.stringify(mockConfigResponse)),
      restart_required: false,
    })
    mockedApi.getFilterPresets.mockResolvedValue({
      media_presets: [{ id: 'video', label_key: 'video', media_types: ['video'], extensions: ['mp4'] }],
      ad_packs: [{ id: 'tg_promo', label_key: 'tg_promo', default_enabled: true, rule_count: 0 }],
      ad_modes: [{ id: 'balanced', threshold: 4 }],
      ad_actions: ['skip', 'strip'],
      dedup_stats: { entries: 0, duplicates_prevented: 0 },
    })
    mockedApi.testFilters.mockResolvedValue({
      media: {
        allowed: true,
        reason: '',
        media_type: 'video',
        extension: 'mp4',
        category: 'video',
        size_bytes: 1024 * 1024,
      },
      ad: {
        matched: false,
        action: 'allow',
        score: 0,
        threshold: 4,
        whitelisted: false,
        reasons: [],
      },
    })
  })

  it('uses comma-separated whitelist_domains, preserves ad_filter.blacklist_keywords, infers video media_type, and surfaces indexed regex errors', async () => {
    const wrapper = mount(ConfigPanel)
    await flushPromises()

    const filterTab = wrapper
      .findAll('button')
      .find((b) => b.text().toLowerCase().includes('filter') || b.text().includes('过滤'))!
    await filterTab.trigger('click')
    await flushPromises()

    const wlInput = wrapper.find('#config-wl-domains')
    expect((wlInput.element as HTMLInputElement).value).toBe('github.com, arxiv.org')

    await wlInput.setValue('github.com, docs.python.org')
    await flushPromises()

    const runTestBtn = wrapper
      .findAll('button')
      .find((b) => b.text().includes('Test') || b.text().includes('测试'))!
    await runTestBtn.trigger('click')
    await flushPromises()

    expect(mockedApi.testFilters).toHaveBeenCalledWith(
      expect.objectContaining({
        sample: expect.objectContaining({
          file_name: 'video.mp4',
          media_type: 'video',
        }),
        ad_policy: expect.objectContaining({
          blacklist_keywords: ['only-in-ad-filter'],
          whitelist_domains: ['github.com', 'docs.python.org'],
        }),
      }),
    )

    // Indexed backend regex error renders inline under #config-ad-regex
    configFieldErrors['ad_filter.blacklist_regex[0]'] = 'regex ReDoS risk'
    await flushPromises()
    expect(wrapper.text()).toContain('regex ReDoS risk')

    // Invalid sandbox test clears stale result and shows error
    mockedApi.testFilters.mockRejectedValueOnce(
      new api.ApiError(400, 'invalid_request', 'bad regex', {
        'ad_filter.blacklist_regex[0]': 'unsafe pattern',
      }),
    )
    await runTestBtn.trigger('click')
    await flushPromises()
    expect(wrapper.text()).toContain('unsafe pattern')
  })

  it('exposes max_concurrent_transmissions and validates floor >= max_download_task', async () => {
    const wrapper = mount(ConfigPanel)
    await flushPromises()

    const perfTab = wrapper
      .findAll('button')
      .find((b) => b.text().toLowerCase().includes('performance') || b.text().includes('并发与性能'))!
    await perfTab.trigger('click')
    await flushPromises()

    const transInput = wrapper.find('#config-max-concurrent-transmissions')
    expect(transInput.exists()).toBe(true)
    expect((transInput.element as HTMLInputElement).value).toBe('25')

    await transInput.setValue('2')
    await flushPromises()
    expect(transInput.attributes('aria-invalid')).toBe('true')

    const speedInput = wrapper.find('#config-download-speed-limit')
    expect(speedInput.exists()).toBe(true)
    expect((speedInput.element as HTMLInputElement).value).toBe('0')

    const preset1mb = wrapper.findAll('button').find((b) => b.text() === '1 MB/s')!
    await preset1mb.trigger('click')
    await flushPromises()
    expect((speedInput.element as HTMLInputElement).value).toBe('1024')
    expect(wrapper.text()).toContain('1 MB/s')

    await speedInput.setValue('-1')
    await flushPromises()
    expect(speedInput.attributes('aria-invalid')).toBe('true')
  })

  it('accepts pipeline_depth up to 32 matching backend MAX_PIPELINE_DEPTH', async () => {
    const cfg32 = JSON.parse(JSON.stringify(mockConfigResponse))
    cfg32.values.pipeline_depth = 32
    config.value = cfg32
    mockedApi.getConfig.mockResolvedValue(JSON.parse(JSON.stringify(cfg32)))

    const wrapper = mount(ConfigPanel)
    await flushPromises()

    const transportTab = wrapper
      .findAll('button')
      .find((b) => b.text().includes('429'))!
    await transportTab.trigger('click')
    await flushPromises()

    const pipeInput = wrapper.find('#config-pipeline-depth')
    expect(pipeInput.exists()).toBe(true)
    expect(pipeInput.attributes('max')).toBe('32')
    expect(pipeInput.attributes('aria-invalid')).toBeUndefined()

    await pipeInput.setValue('33')
    await flushPromises()
    expect(pipeInput.attributes('aria-invalid')).toBe('true')
  })
})
