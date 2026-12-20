import { describe, expect, it } from 'vitest'
import type { Task } from '../types/download'
import { matchesQuery, sortTasks } from './task'

function makeTask(overrides: Partial<Task>): Task {
  return {
    id: '1:1',
    chat_id: '1',
    message_id: 1,
    file_name: 'file.mp4',
    save_path: '/downloads/file.mp4',
    total_bytes: 100,
    downloaded_bytes: 50,
    progress: 50,
    speed_bps: 10,
    eta_seconds: 5,
    status: 'downloading',
    started_at: 100,
    updated_at: 100,
    ...overrides,
  }
}

describe('matchesQuery', () => {
  const task = makeTask({ file_name: 'Holiday Video.mp4', chat_id: '123', message_id: 456 })

  it('matches empty queries', () => {
    expect(matchesQuery(task, '')).toBe(true)
    expect(matchesQuery(task, '   ')).toBe(true)
  })

  it('matches filename, path, chat and message id case-insensitively', () => {
    expect(matchesQuery(task, 'holiday')).toBe(true)
    expect(matchesQuery(task, 'MESSAGE')).toBe(false)
    expect(matchesQuery(task, '/downloads')).toBe(true)
    expect(matchesQuery(task, '123')).toBe(true)
    expect(matchesQuery(task, '456')).toBe(true)
    expect(matchesQuery(task, 'missing')).toBe(false)
  })
})

describe('sortTasks', () => {
  const tasks = [
    makeTask({ id: 'a', file_name: 'file-10.mp4', progress: 10, updated_at: 300 }),
    makeTask({ id: 'b', file_name: 'file-2.mp4', progress: 30, updated_at: 100 }),
    makeTask({ id: 'c', file_name: 'file-1.mp4', progress: 20, updated_at: 200 }),
  ]

  it('sorts numbers in both directions', () => {
    expect(sortTasks(tasks, 'progress', 'desc').map((t) => t.id)).toEqual(['b', 'c', 'a'])
    expect(sortTasks(tasks, 'progress', 'asc').map((t) => t.id)).toEqual(['a', 'c', 'b'])
  })

  it('sorts strings naturally', () => {
    expect(sortTasks(tasks, 'file_name', 'asc').map((t) => t.id)).toEqual(['c', 'b', 'a'])
  })

  it('does not mutate the input array', () => {
    const original = tasks.map((task) => task.id)
    sortTasks(tasks, 'updated_at', 'asc')
    expect(tasks.map((task) => task.id)).toEqual(original)
  })

  it('keeps null values at the end regardless of direction', () => {
    const withNull = [
      makeTask({ id: 'null', eta_seconds: null }),
      makeTask({ id: 'five', eta_seconds: 5 }),
      makeTask({ id: 'one', eta_seconds: 1 }),
    ]
    expect(sortTasks(withNull, 'eta_seconds', 'asc').map((t) => t.id)).toEqual(['one', 'five', 'null'])
    expect(sortTasks(withNull, 'eta_seconds', 'desc').map((t) => t.id)).toEqual(['five', 'one', 'null'])
  })
})
