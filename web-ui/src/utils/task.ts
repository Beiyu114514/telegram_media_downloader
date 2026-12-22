import type { Task } from '../types/download'

export function matchesQuery(task: Task, rawQuery: string): boolean {
  const needle = rawQuery.trim().toLowerCase()
  if (!needle) return true
  return [
    task.file_name,
    task.save_path,
    task.chat_id,
    String(task.message_id),
    task.status,
    task.source || '',
    task.error || '',
    task.skip_reason || '',
    task.media_group_id || '',
  ].some((value) => value.toLowerCase().includes(needle))
}

export function sortTasks(
  tasks: Task[],
  sort: string,
  order: 'asc' | 'desc',
): Task[] {
  const copy = [...tasks]
  const direction = order === 'asc' ? 1 : -1

  copy.sort((a, b) => {
    const aValue = (a as unknown as Record<string, unknown>)[sort]
    const bValue = (b as unknown as Record<string, unknown>)[sort]
    if (aValue == null && bValue == null) return 0
    if (aValue == null) return 1
    if (bValue == null) return -1
    let comparison: number
    if (typeof aValue === 'number' && typeof bValue === 'number') {
      comparison = aValue - bValue
    } else {
      comparison = String(aValue).localeCompare(String(bValue), undefined, {
        numeric: true,
        sensitivity: 'base',
      })
    }
    return comparison * direction
  })

  return copy
}
