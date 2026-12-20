export type TaskStatus =
  | 'downloading'
  | 'paused'
  | 'completed'
  | 'failed'
  | 'skipped'

export interface Task {
  id: string
  chat_id: string
  message_id: number | string
  task_id?: number | null
  file_name: string
  save_path: string
  total_bytes: number
  downloaded_bytes: number
  progress: number
  speed_bps: number
  eta_seconds: number | null
  status: TaskStatus
  started_at: number | null
  updated_at: number | null
}

export interface Summary {
  version: string
  state: 'running' | 'paused'
  speed_bps: number
  active_count: number
  completed_count: number
  failed_count: number
  skipped_count: number
  total_downloaded_bytes: number
  active_total_bytes: number
  active_downloaded_bytes: number
  updated_at: number
}

export interface TaskListResponse {
  items: Task[]
  page: number
  page_size: number
  total: number
  total_pages: number
}

export interface Meta {
  version: string
  auth_required: boolean
  authenticated: boolean
}

export interface LiveSnapshot {
  summary: Summary
  tasks: Task[]
}
