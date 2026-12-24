import { flushPromises, mount } from '@vue/test-utils'
import { beforeEach, describe, expect, it, vi } from 'vitest'
import * as api from '../api/client'
import * as events from '../api/events'
import type { LogsResponse, TransportStatusResponse } from '../types/diagnostics'
import LiveLogsSection from './LiveLogsSection.vue'
import Transport429Section from './Transport429Section.vue'

vi.mock('../api/client', async (importOriginal) => {
  const actual = await importOriginal<typeof import('../api/client')>()
  return {
    ...actual,
    getTransportStatus: vi.fn(),
    clearTransportCooldown: vi.fn(),
    clearLogs: vi.fn(),
  }
})

vi.mock('../api/events', async (importOriginal) => {
  const actual = await importOriginal<typeof import('../api/events')>()
  return {
    ...actual,
    createLogStream: vi.fn(),
  }
})

const mockedApi = vi.mocked(api)
const mockedEvents = vi.mocked(events)

const sampleStatus: TransportStatusResponse = {
  transport_flood: {
    total_events: 3,
    active_cooldown_seconds: 12.5,
    recent_events: [
      { ts: '2026-12-22 16:45:00', dc_id: 2, attempt: 2, delay_s: 4.1, source: 'media' },
    ],
    pools: [{ dc_id: 2, slots: 2, max_size: 4, flood_episodes: 2, cooldown_remaining: 12.5 }],
  },
  rpc_flood_wait: { active: true, remaining_seconds: 8.0 },
  aimd: {
    current_depth: 2,
    base_depth: 4,
    flood_episodes: 1,
    consecutive_timeouts: 0,
    recovery_reads: 5,
  },
  download_budget: {
    enabled: true,
    limit_bytes: 16 * 1024 * 1024,
    small_bucket: true,
    total_waits: 4,
    buckets: [
      {
        client_index: 0,
        dc_id: 2,
        small: false,
        used_bytes: 1024 * 1024,
        limit_bytes: 16 * 1024 * 1024,
        waiting: 1,
        reservations: 8,
        waits: 4,
        releases: 7,
      },
    ],
  },
  pacing: { enabled: true, initial_ms: 50, min_ms: 3 },
  speed: { bitrate_bps: 12_500_000, is_fast: true, fresh: true, samples: 5, sample_age_seconds: 2.0 },
  config: {
    dc_pool_size_cap: 4,
    pipeline_depth: 4,
    transport_flood_base_delay: 2,
    transport_flood_max_delay: 60,
    download_byte_budget_mb: 16,
    download_small_bucket: true,
    download_pacing_ms: 50,
  },
}

describe('Transport429Section', () => {
  beforeEach(() => {
    vi.clearAllMocks()
    mockedApi.getTransportStatus.mockResolvedValue(sampleStatus)
    mockedApi.clearTransportCooldown.mockResolvedValue({
      ...sampleStatus,
      transport_flood: { ...sampleStatus.transport_flood, active_cooldown_seconds: 0 },
      rpc_flood_wait: { active: false, remaining_seconds: 0 },
    })
  })

  it('loads 429 telemetry, emits field edits, and clears cooldowns', async () => {
    const wrapper = mount(Transport429Section, {
      props: {
        active: true,
        dcPoolSizeCap: 4,
        pipelineDepth: 4,
        transportFloodBaseDelay: 2,
        transportFloodMaxDelay: 60,
        downloadByteBudgetMb: 16,
        downloadSmallBucket: true,
        downloadPacingMs: 50,
        errors: {},
      },
    })
    await flushPromises()

    expect(mockedApi.getTransportStatus).toHaveBeenCalledTimes(1)
    expect(wrapper.text()).toContain('DC2')
    expect(wrapper.text()).toContain('12.5s')
    expect(wrapper.text()).toContain('8s')
    expect(wrapper.text()).toContain('12.50 Mbps')
    expect(wrapper.text()).toContain('16.0 MB')

    const poolInput = wrapper.find('#config-dc-pool-size-cap')
    await poolInput.setValue('2')
    expect(wrapper.emitted('updateField')?.[0]).toEqual(['dc_pool_size_cap', 2])

    const budgetInput = wrapper.find('#config-download-byte-budget-mb')
    await budgetInput.setValue('8')
    expect(wrapper.emitted('updateField')?.at(-1)).toEqual(['download_byte_budget_mb', 8])

    const clearBtn = wrapper
      .findAll('button')
      .find((b) => b.text().includes('清除冷却') || b.text().includes('Clear cooldown'))!
    await clearBtn.trigger('click')
    await flushPromises()
    expect(mockedApi.clearTransportCooldown).toHaveBeenCalledWith(false)
    wrapper.unmount()
  })
})

describe('LiveLogsSection', () => {
  let closeSpy: ReturnType<typeof vi.fn<() => void>>
  let capturedOptions: events.LogStreamOptions | null

  beforeEach(() => {
    vi.clearAllMocks()
    closeSpy = vi.fn<() => void>()
    capturedOptions = null
    mockedEvents.createLogStream.mockImplementation((opts) => {
      capturedOptions = opts
      return { close: closeSpy }
    })
    mockedApi.clearLogs.mockResolvedValue({
      cleared: 2,
      buffered: 0,
      max_size: 1000,
      latest_id: 2,
    })
  })

  it('streams logs, pauses by closing SSE, resumes from latestId, and clears buffer', async () => {
    const wrapper = mount(LiveLogsSection, {
      props: { active: true },
    })
    await flushPromises()

    expect(mockedEvents.createLogStream).toHaveBeenCalledTimes(1)
    const batch: LogsResponse = {
      items: [
        {
          id: 5,
          ts: '2026-12-22 16:45:01',
          level: 'WARNING',
          source: 'pyrogram.session.session',
          message: 'Server sent transport error: 429 (transport flood)',
        },
      ],
      latest_id: 5,
      buffered: 1,
      max_size: 1000,
      dropped: false,
    }
    capturedOptions!.onStatus('connected')
    capturedOptions!.onBatch(batch)
    await flushPromises()

    expect(wrapper.text()).toContain('429 (transport flood)')

    // Pause closes the SSE handle.
    await wrapper.get('[data-testid="logs-toggle-pause"]').trigger('click')
    expect(closeSpy).toHaveBeenCalledTimes(1)

    // Resume reconnects from afterId=5 so no duplicate lines appear.
    await wrapper.get('[data-testid="logs-toggle-pause"]').trigger('click')
    expect(mockedEvents.createLogStream).toHaveBeenCalledTimes(2)
    expect(mockedEvents.createLogStream).toHaveBeenLastCalledWith(
      expect.objectContaining({ afterId: 5 }),
    )

    // Clear buffer calls backend endpoint and empties viewport.
    await wrapper.get('[data-testid="logs-clear-button"]').trigger('click')
    await flushPromises()
    expect(mockedApi.clearLogs).toHaveBeenCalledTimes(1)
    expect(wrapper.text()).not.toContain('429 (transport flood)')

    // Switching tab off closes the active SSE stream and releases rendered entries.
    await wrapper.setProps({ active: false })
    expect(closeSpy).toHaveBeenCalledTimes(2)
    expect(wrapper.text()).not.toContain('429 (transport flood)')

    // Re-activating tab opens a fresh stream from afterId=0.
    await wrapper.setProps({ active: true })
    expect(mockedEvents.createLogStream).toHaveBeenCalledTimes(3)
    expect(mockedEvents.createLogStream).toHaveBeenLastCalledWith(
      expect.objectContaining({ afterId: 0 }),
    )
    wrapper.unmount()
  })
})
