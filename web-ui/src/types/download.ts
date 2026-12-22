export type TaskStatus =
  | 'downloading'
  | 'pending'
  | 'paused'
  | 'completed'
  | 'failed'
  | 'skipped'

export interface SpeedSample {
  ts: number
  bps: number
}

export interface ChatCounts {
  total: number
  running: number
  idle: number
  stopped: number
  completed: number
}

export interface BotCounts {
  ready: boolean
  active_count: number
  listen_count: number
}

export interface AdNoticeRule {
  rule_id?: string
  category?: string
  score?: number
  evidence?: string
  rule?: string
  weight?: number
  detail?: string
}

export interface AdNotice {
  score: number
  rules?: AdNoticeRule[]
}

export interface Task {
  id: string
  chat_id: string
  chat_title?: string
  message_id: number | string
  task_id?: number | null
  file_name: string
  save_path: string
  total_bytes: number
  downloaded_bytes: number
  resume_bytes?: number
  progress: number
  speed_bps: number
  eta_seconds: number | null
  status: TaskStatus
  source?: string
  media_group_id?: string
  file_unique_id?: string
  error?: string
  skip_reason?: string
  retry_count?: number
  paused_by?: string
  ad_notice?: AdNotice | null
  can_retry?: boolean
  started_at: number | null
  updated_at: number | null
}

export interface Summary {
  version: string
  state: 'running' | 'paused'
  speed_bps: number
  speed_history?: SpeedSample[]
  active_count: number
  queued_count?: number
  paused_count?: number
  completed_count: number
  failed_count: number
  skipped_count: number
  total_downloaded_bytes: number
  completed_downloaded_bytes?: number
  downloading_total_bytes?: number
  downloading_downloaded_bytes?: number
  byte_progress_known?: boolean
  paused_total_bytes?: number
  paused_downloaded_bytes?: number
  active_total_bytes: number
  active_downloaded_bytes: number
  live_tasks_truncated?: boolean
  chat_counts?: ChatCounts
  bot_counts?: BotCounts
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

export type BatchDownloadAction = 'pause' | 'resume' | 'retry' | 'cancel' | 'delete'

export interface BatchDownloadResultItem {
  key: string
  ok: boolean
  reason: string
}

export interface DownloadBatchFilter {
  tab: string
  q?: string
  status?: string
  source?: string
  excluded_task_keys?: string[]
}

export interface BatchDownloadResult {
  action: BatchDownloadAction
  succeeded: number
  failed: number
  matched?: number
  results: BatchDownloadResultItem[]
  summary: Summary
  job_id?: string
  status?: 'queued' | 'running' | 'done' | 'failed'
}
