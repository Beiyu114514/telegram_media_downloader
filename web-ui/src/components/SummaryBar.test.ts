import { mount } from '@vue/test-utils'
import { describe, expect, it } from 'vitest'
import { summary } from '../stores/downloads'
import SummaryBar from './SummaryBar.vue'

describe('SummaryBar byte semantics', () => {
  it('shows completed_downloaded_bytes and downloading-only progress separately from paused bytes', () => {
    summary.value = {
      version: '3.0.0',
      state: 'running',
      speed_bps: 1024,
      active_count: 1,
      queued_count: 0,
      paused_count: 2,
      completed_count: 1,
      failed_count: 0,
      skipped_count: 0,
      total_downloaded_bytes: 500 * 1024 * 1024,
      completed_downloaded_bytes: 10 * 1024 * 1024,
      downloading_total_bytes: 20 * 1024 * 1024,
      downloading_downloaded_bytes: 5 * 1024 * 1024,
      paused_total_bytes: 100 * 1024 * 1024,
      paused_downloaded_bytes: 40 * 1024 * 1024,
      active_total_bytes: 120 * 1024 * 1024,
      active_downloaded_bytes: 45 * 1024 * 1024,
      updated_at: 200,
    }

    const wrapper = mount(SummaryBar)
    const text = wrapper.text()
    expect(text).toContain('10 MB')
    expect(text).not.toContain('500 MB')
    expect(text).toContain('5 MB / 20 MB')
    expect(text).toContain('40 MB / 100 MB')
    expect(text).not.toContain('45 MB / 120 MB')
  })

  it('shows pending sizes label instead of misleading 0.0% when byte_progress_known is false', () => {
    summary.value = {
      version: '3.0.0',
      state: 'running',
      speed_bps: 0,
      active_count: 5,
      queued_count: 10,
      paused_count: 0,
      completed_count: 0,
      failed_count: 0,
      skipped_count: 0,
      total_downloaded_bytes: 0,
      downloading_total_bytes: 0,
      downloading_downloaded_bytes: 0,
      byte_progress_known: false,
      active_total_bytes: 0,
      active_downloaded_bytes: 0,
      updated_at: 200,
    }

    const wrapper = mount(SummaryBar)
    const text = wrapper.text()
    expect(text).toContain('Pending sizes')
    expect(text).not.toContain('0.0%')
  })
})
