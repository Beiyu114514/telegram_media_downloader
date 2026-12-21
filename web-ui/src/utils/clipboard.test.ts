import { afterEach, describe, expect, it, vi } from 'vitest'
import { copyToClipboard } from './clipboard'

describe('copyToClipboard', () => {
  const originalClipboard = navigator.clipboard
  const originalExecCommand = document.execCommand

  afterEach(() => {
    Object.defineProperty(navigator, 'clipboard', {
      value: originalClipboard,
      configurable: true,
    })
    document.execCommand = originalExecCommand
  })

  it('falls back to execCommand when navigator.clipboard is unavailable', async () => {
    Object.defineProperty(navigator, 'clipboard', {
      value: undefined,
      configurable: true,
    })
    const execMock = vi.fn().mockReturnValue(true)
    document.execCommand = execMock

    const ok = await copyToClipboard('/downloads/demo.mp4')
    expect(ok).toBe(true)
    expect(execMock).toHaveBeenCalledWith('copy')
  })

  it('returns false for empty text', async () => {
    expect(await copyToClipboard('')).toBe(false)
  })
})
