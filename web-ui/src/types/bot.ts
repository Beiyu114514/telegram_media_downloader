export interface BotTaskItem {
  task_id: number
  task_type: string
  chat_id: string
  chat_title: string
  upload_telegram_chat_id: string
  download_filter: string
  total_task: number
  total_download_task: number
  success_download_task: number
  failed_download_task: number
  skip_download_task: number
  total_forward_task: number
  success_forward_task: number
  total_download_byte: number
  is_running: boolean
}

export interface BotListenRule {
  sub_id?: string
  persisted?: boolean
  kind?: string
  schedule?: { type?: string; interval_minutes?: number; expr?: string; time_of_day?: string }
  chat_id: string
  chat_title: string
  upload_telegram_chat_id: string
  download_filter: string
  task_id: number
  forwarded_count: number
  total_forward_task: number
}

export interface BotStatusResponse {
  ready: boolean
  username: string
  default_filter: string
  active_tasks: BotTaskItem[]
  listen_rules: BotListenRule[]
}
