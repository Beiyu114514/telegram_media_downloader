import { describe, expect, it } from 'vitest'
import {
  formatBytes,
  formatDuration,
  formatPercent,
  formatSpeed,
  formatUpdatedAt,
} from './format'

describe('formatBytes', () => {
  it('formats zero and negative values as 0 B', () => {
    expect(formatBytes(0)).toBe('0 B')
    expect(formatBytes(-10)).toBe('0 B')
    expect(formatBytes(Number.NaN)).toBe('0 B')
  })

  it('uses binary units with trimmed decimals', () => {
    expect(formatBytes(512)).toBe('512 B')
    expect(formatBytes(1024)).toBe('1 KB')
    expect(formatBytes(1536)).toBe('1.5 KB')
    expect(formatBytes(1048576)).toBe('1 MB')
    expect(formatBytes(5 * 1024 ** 3)).toBe('5 GB')
  })

  it('respects the digits option', () => {
    expect(formatBytes(1536, 2)).toBe('1.5 KB')
    expect(formatBytes(1234567, 2)).toBe('1.18 MB')
  })
})

describe('formatSpeed', () => {
  it('appends per-second suffix', () => {
    expect(formatSpeed(2048)).toBe('2 KB/s')
    expect(formatSpeed(0)).toBe('0 B/s')
  })
})

describe('formatDuration', () => {
  it('handles empty and zero', () => {
    expect(formatDuration(null)).toBe('—')
    expect(formatDuration(undefined)).toBe('—')
    expect(formatDuration(0)).toBe('0s')
  })

  it('formats seconds, minutes, hours and days', () => {
    expect(formatDuration(45)).toBe('45s')
    expect(formatDuration(125)).toBe('2m 5s')
    expect(formatDuration(3725)).toBe('1h 2m')
    expect(formatDuration(90000)).toBe('1d 1h')
  })
})

describe('formatPercent', () => {
  it('clamps values to 0-100 and keeps one decimal', () => {
    expect(formatPercent(50)).toBe('50.0%')
    expect(formatPercent(150)).toBe('100.0%')
    expect(formatPercent(-3)).toBe('0.0%')
    expect(formatPercent(Number.NaN)).toBe('0%')
  })
})

describe('formatUpdatedAt', () => {
  it('returns a dash for missing timestamps', () => {
    expect(formatUpdatedAt(null)).toBe('—')
    expect(formatUpdatedAt(0)).toBe('—')
  })

  it('formats a unix timestamp in seconds', () => {
    const timestamp = new Date(2026, 0, 2, 3, 4, 5).getTime() / 1000
    expect(formatUpdatedAt(timestamp)).toBe('01-02 03:04')
  })
})
