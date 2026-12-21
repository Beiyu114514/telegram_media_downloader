import { beforeEach, describe, expect, it, vi } from 'vitest'
import * as api from '../api/client'
import { loadDone, query } from './downloads'

vi.mock('../api/client', async () => {
  const actual = await vi.importActual<typeof import('../api/client')>('../api/client')
  return {
    ...actual,
    getDownloads: vi.fn(),
  }
})

const mockedApi = vi.mocked(api)

describe('downloads store loadDone', () => {
  beforeEach(() => {
    vi.clearAllMocks()
    query.tab = 'done'
    query.search = ''
    query.statusFilter = 'all'
    query.page = 1
  })

  it('sends status separately from search query q', async () => {
    mockedApi.getDownloads.mockResolvedValue({
      items: [],
      page: 1,
      page_size: 25,
      total: 0,
      total_pages: 1,
    })

    query.search = 'lecture'
    query.statusFilter = 'skipped'
    await loadDone()

    expect(mockedApi.getDownloads).toHaveBeenCalledWith(
      expect.objectContaining({
        tab: 'done',
        q: 'lecture',
        status: 'skipped',
      }),
    )

    query.statusFilter = 'all'
    await loadDone()

    expect(mockedApi.getDownloads).toHaveBeenLastCalledWith(
      expect.objectContaining({
        tab: 'done',
        q: 'lecture',
        status: undefined,
      }),
    )
  })
})
